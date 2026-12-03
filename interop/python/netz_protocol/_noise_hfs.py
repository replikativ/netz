"""Fixed Noise XXhfs token sequence from the Noise HFS revision 1 draft."""

from .crypto import NOISE_PROLOGUE, NOISE_PROTOCOL_NAME

_DH = 32
_TAG = 16
_KEM_PUBLIC = 1184
_KEM_CIPHERTEXT = 1088


class XXhfs:
    """Handshake and transport state for a single XXhfs connection."""

    def __init__(self, initiator: bool, static_private: bytes) -> None:
        from cryptography.hazmat.primitives.asymmetric import mlkem, x25519
        from noise.connection import NoiseConnection
        from noise.state import SymmetricState

        self._mlkem = mlkem
        self._x25519 = x25519
        self.initiator = initiator
        self._static = x25519.X25519PrivateKey.from_private_bytes(static_private)
        self.local_static = self._static.public_key().public_bytes_raw()
        self._ephemeral = x25519.X25519PrivateKey.generate()
        self._remote_ephemeral = None
        self.remote_static = None
        self._kem_private = None
        self._kem_public = None
        self._step = 0

        # Reuse the backend's Noise cipher, hash and HKDF primitives. Its
        # pattern parser only knows classical Noise, so we own token ordering.
        self._protocol = NoiseConnection.from_name(
            b"Noise_XX_25519_AESGCM_SHA256"
        ).noise_protocol
        self._protocol.name = NOISE_PROTOCOL_NAME
        self._symmetric = SymmetricState.initialize_symmetric(self._protocol)
        self._symmetric.mix_hash(NOISE_PROLOGUE)

    @property
    def handshake_finished(self) -> bool:
        return self._step == 3

    def get_handshake_hash(self) -> bytes:
        return self._handshake_hash

    def _write_e(self) -> bytes:
        encoded = self._ephemeral.public_key().public_bytes_raw()
        self._symmetric.mix_hash(encoded)
        return encoded

    def _read_e(self, encoded: bytes) -> None:
        self._remote_ephemeral = self._x25519.X25519PublicKey.from_public_bytes(encoded)
        self._symmetric.mix_hash(encoded)

    def _read_static(self, encrypted: bytes):
        self.remote_static = self._symmetric.decrypt_and_hash(encrypted)
        return self._x25519.X25519PublicKey.from_public_bytes(self.remote_static)

    def _write_static(self) -> bytes:
        return self._symmetric.encrypt_and_hash(self.local_static)

    def _advance(self) -> None:
        self._step += 1
        if self.handshake_finished:
            from noise.state import CipherState

            self._handshake_hash = self._symmetric.h
            keys = self._protocol.hkdf(self._symmetric.ck, b"", 2)
            send_key, receive_key = keys if self.initiator else keys[::-1]
            self._send = CipherState(self._protocol)
            self._receive = CipherState(self._protocol)
            self._send.initialize_key(send_key)
            self._receive.initialize_key(receive_key)
            self._protocol.cipher_state_handshake = None
            self._symmetric = None
            self._static = None
            self._ephemeral = None

    def write_message(self, payload: bytes) -> bytes:
        sym = self._symmetric
        if self.initiator and self._step == 0:
            # e, e1
            prefix = self._write_e()
            self._kem_private = self._mlkem.MLKEM768PrivateKey.generate()
            prefix += sym.encrypt_and_hash(self._kem_private.public_key().public_bytes_raw())
        elif not self.initiator and self._step == 1:
            # e, ee, ekem1, s, es
            prefix = self._write_e()
            sym.mix_key(self._ephemeral.exchange(self._remote_ephemeral))
            secret, ciphertext = self._kem_public.encapsulate()
            self._kem_public = None
            prefix += sym.encrypt_and_hash(ciphertext)
            sym.mix_key(secret)
            prefix += self._write_static()
            sym.mix_key(self._static.exchange(self._remote_ephemeral))
        elif self.initiator and self._step == 2:
            # s, se
            prefix = self._write_static()
            sym.mix_key(self._static.exchange(self._remote_ephemeral))
        else:
            raise ValueError("XXhfs write called out of turn")
        message = prefix + sym.encrypt_and_hash(payload)
        self._advance()
        return message

    def read_message(self, message: bytes) -> bytes:
        sym = self._symmetric
        if not self.initiator and self._step == 0:
            offset = _DH + _KEM_PUBLIC
            if len(message) < offset:
                raise ValueError("Truncated XXhfs first message")
            self._read_e(message[:_DH])
            public = sym.decrypt_and_hash(message[_DH:offset])
            self._kem_public = self._mlkem.MLKEM768PublicKey.from_public_bytes(public)
        elif self.initiator and self._step == 1:
            static_offset = _DH + _KEM_CIPHERTEXT + _TAG
            offset = static_offset + _DH + _TAG
            if len(message) < offset + _TAG:
                raise ValueError("Truncated XXhfs second message")
            self._read_e(message[:_DH])
            sym.mix_key(self._ephemeral.exchange(self._remote_ephemeral))
            ciphertext = sym.decrypt_and_hash(message[_DH:static_offset])
            sym.mix_key(self._kem_private.decapsulate(ciphertext))
            self._kem_private = None
            remote = self._read_static(message[static_offset:offset])
            sym.mix_key(self._ephemeral.exchange(remote))
        elif not self.initiator and self._step == 2:
            offset = _DH + _TAG
            if len(message) < offset + _TAG:
                raise ValueError("Truncated XXhfs third message")
            remote = self._read_static(message[:offset])
            sym.mix_key(self._ephemeral.exchange(remote))
        else:
            raise ValueError("XXhfs read called out of turn")
        payload = sym.decrypt_and_hash(message[offset:])
        self._advance()
        return payload

    def encrypt(self, plaintext: bytes) -> bytes:
        return self._send.encrypt_with_ad(b"", plaintext)

    def decrypt(self, ciphertext: bytes) -> bytes:
        return self._receive.decrypt_with_ad(b"", ciphertext)
