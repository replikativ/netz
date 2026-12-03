# Release readiness

Target: the Apache-2.0 `0.1.<commit-count>` alpha series for
`org.replikativ/netz` and `netz-protocol`.

## Completed in the alpha hardening pass

- [x] License and Maven/npm metadata agree on Apache-2.0.
- [x] Decoded message shapes, collection sizes, strings and nesting are bounded.
- [x] Unknown overlay message types are rejected before negotiation exists.
- [x] Application delivery overflow escalates to state synchronization.
- [x] New identities persist only hot material in the ordinary peer store.
- [x] Runtime has idempotent shutdown and adapter cleanup.
- [x] Dialing has an explicit operator policy and safe ws/wss syntax default.
- [x] Identity handshakes are attempt-limited, deadline-bound and complete once.
- [x] Subtree sessions have deadlines and retry alternate providers.
- [x] JVM, browser/Node, optional store, Python fixture, mixed JVM/Python, and
      jar build are CI gates.
- [x] A language-neutral draft and deterministic-CBOR fixture exist.
- [x] Point-to-point sync sessions are pure, bounded, acknowledged, atomic at
      profile commit, and exercised with fenced-root and join-semilattice
      reference profiles.
- [x] A pure per-profile apply owner separates admission from successful
      application, serializes snapshot/live effects, bounds item/byte and
      duplicate-receipt backlog, fences apply and sync completions by
      generation/owner attempt, enforces portable integer and frontier bounds,
      and advances only locally bound, application-committed frontiers.
- [x] An optional stack integration gate composes a real Urd/Raft fence with a
      Datahike commit root and heals durable Yggdrasil G-Sets through Spindel's
      delta hook, against released stack artifacts.
- [x] JVM, JavaScript and Python pin the same canonical `sync/open` and
      frontier-bearing `sync/done` bytes; Python also exercises ordered,
      atomic profile application and pre-commit claim validation.
- [x] JVM and Python enforce the same deterministic control-envelope scalar,
      depth, item and frame limits; Python requires exact sync frame schemas.
- [x] The Python package pins both raw WebSocket-CBOR and Kabel serializer-14
      carrier framing without folding the carrier prefix into signed objects.
- [x] Clojure exposes a strict internal-map/profile-1 sync-frame boundary,
      validates sender frontier claims before profile code, and computes
      receipt sizes from locally encoded canonical bytes. The dependency-free
      Python core builds as the Apache-2.0 `netz-protocol` wheel.
- [x] Overlay delivery preserves authenticated publication identity through the
      asynchronous application receipt. Only exact local apply success advances
      synchronization frontiers; remote `sync/done` claims are inert unless an
      opted-in local profile validates and returns them. Kabel CBOR supplies
      exact receiver-local frame accounting without relaying it.

## Known core limitations

- The JVM/CLJS portable dissemination adapter emits one repair digest per
  peer. If the selected history exceeds 1,024 streams or 1,024 intervals in
  total, encoding that digest fails and the receiving peer cannot use it
  to request missing publications.
- JVM/CLJS sync timeouts identify a session by its ID. Applications supplying
  their own IDs should use a fresh one for each attempt. Reusing an ID before
  the previous timeout expires can abort the replacement session.
- The JVM/CLJS overlay records an address-book update as saved before the
  asynchronous store write completes. A failed write can leave the book
  stale after restart until another change triggers a successful write.

## Required before exposing to untrusted peers

- [x] Bind the identity proof to a cryptographic transport/session and
      authenticate every subsequent Netz control frame. The two-identity,
      two-nonce transcript rejects replay and a chosen-nonce signing oracle,
      but a live adversary can splice the complete public handshake between two
      sockets and then inject unsigned membership/content/sync frames. Candidate
      profile: `Noise_XXhfs_25519+MLKEM768_AESGCM_SHA256` below Kabel serialization, with
      serialized transport ownership and Netz identity/capability payloads.
      The direct middleware, exact capability intersection, full-Authority
      binding, encrypted Kabel-envelope fragmentation, JVM/CLJS adversarial
      tests, and a real http-kit/Kabel/CBOR/Noise overlay test now exist behind
      `:secure-test`. `netz.transport.secure/start!` consumes the authenticated
      connection context without the transitional hello/proof exchange. This
      Kabel 0.3.134 contains the required transport context, Python carrier,
      idempotent generation-safe unsubscribe, and asynchronous policy gates;
      Geheimnis 0.2.42 supplies the hybrid Noise binding.
- [x] Publication sequence, deduplication, repair, and bounded ordered delivery
      are scoped per origin/topic stream.
- [x] Kabel routes external and direct application through one peer/topic
      serializer and lets Netz reject identity-less direct live frames while
      the overlay owns delivery.
- [x] Horizon and overflow recovery signals are coalesced behind the ordered
      delivery backlog on a one-slot control lane; one worker awaits actual
      snapshot drain for each topic/generation before another attempt can
      start, buffered values are intent/generation-owned, subscription interest
      is rolled back reliably, shutdown cannot open the lifecycle semaphore,
      and terminal failure is observable by status/callback.
- [x] Route every Netz-managed Kabel-v0 topic through one `netz.apply-owner`
      generation. Initial and recovery snapshots gate overlay live delivery;
      slow live applies, snapshot completion, queued suffix drain, receipts,
      recovery, unsubscribe, and shutdown are serialized by the owner lane.
      Apply and sync completions are attempt-fenced, and only exact local
      application success advances a publication frontier.
- [x] Kabel 0.3.124 supplies bounded 5 MiB frames/queues and consumes
      `org.replikativ/http-kit 2.9.0-beta4-replikativ.1`, whose server adapter
      bounds queued bytes. Netz consumes the released Kabel coordinate; Jetty
      remains supported and its writes await adapter completion.
- [x] Public gateways can use `public-gateway-address-policy`, which accepts
      only exact operator-configured `(peer-id, wss-address)` pairs and cannot
      be expanded by peer exchange. Dynamic dialing of discovered public
      hostnames remains explicitly unsupported until a socket adapter validates
      and pins resolved IPs; a pre-dial hostname check cannot prevent DNS
      rebinding.
- [x] Subtree disconnect handling retries an alternate provider immediately,
      resets attempt-local counters after partial delivery, and leaves stale
      deadlines unable to complete the replacement attempt.
- [x] Portable root records have deterministic opaque-byte transcripts,
      embedded self-certifying publisher material, and a verify-before-accept
      API; tampered roots, versions, databases, and signatures cannot advance
      the pure root-chain verifier.
- [x] Rotation-chain and revocation distribution remain explicitly unsupported
      in draft-00. Their message types are reserved, unknown frames are
      rejected before negotiation, and the documentation makes no rotation
      interoperability claim.

## Experimental durable-blob extension

This extension is not part of the alpha interoperability claim yet.

- [x] Separate immutable blob durability from `konserve-sync` logical-key and
      database synchronization.
- [x] Define deterministic rendezvous placement over verified full Authority
      IDs with explicit owner/site constraints and shared Clojure/Python
      fixtures.
- [x] Enforce a durable-outbox transition before network stores, fence retries
      by attempt, and simulate crash recovery, partitions, disk loss, full and
      failed disks, corruption notification, and repair.
- [x] Freeze portable object, piece and transfer-manifest addresses plus the
      bounded resume bitmap in JVM/JavaScript/Python fixtures.
- [x] Provide an explicit optional Konserve immutable-write seam and a runnable
      three-private-device demonstration without claiming a transparent store.
- [x] Freeze authenticated offer/piece, retention-manifest, signed storage
      receipt, lease, deletion-marker and deletion-receipt schemas plus a
      JVM/JavaScript/Python-compatible deterministic fixture. The capability
      remains unadvertised until the runtime and lifecycle gates below pass.
- [x] Implement a bounded pure receiver that resumes verified staging, applies
      one-piece persistence backpressure, ACKs only staged pieces, requires an
      accepted install durability level, and signs receipts only afterwards.
- [x] Implement a bounded pure sender that retains no piece bytes in control
      state, obeys one-piece receiver backpressure, fences authenticated
      receipts by session/layout/attempt, and durably records a verified signed
      receipt before releasing it to quorum accounting.
- [x] Define the portable asynchronous transfer-store API and implement the JVM
      reference file store with independently verified content-addressed
      staging, atomic/fsynced installation markers, bounded cryptographically
      verified receipt replay, and restart-resume integration tests.
- [x] Implement a dependency-free asynchronous Python filesystem repository
      with JVM-compatible piece paths and deterministic installation markers,
      explicit fsync/best-effort claims, restart/resume, bounded inventory,
      scrubbing and bounded reads.
- [x] Implement independent one-session Python sender and receiver machines.
      They expose typed carrier/storage/signing actions, preserve one-piece
      staging backpressure and authenticated session/attempt fences, and gate
      controller delivery on durable receipt persistence. JVM, JavaScript and
      Python pin the same need/piece/ACK/commit trace bytes. A reconnecting
      general-purpose Python carrier runtime remains a separate gate.
- [x] Implement a journal-first lifecycle machine with monotone leases,
      same-revision equivocation evidence, expiry, deletion retry, absorbing
      tombstones, and persist-before-emit deletion receipts. Simulator tests
      cover crash recovery and bulk expiry without sockets.
- [ ] Restore same-revision lifecycle conflict evidence after restart. The
      machine retains fingerprints in memory. The file journal rejects its
      evidence key, and Konserve omits evidence entries during restoration.
- [x] Implement the JVM Kabel/Noise transfer runtime through a generic
      capability-gated overlay extension dispatcher. Real-carrier tests cover
      explicit negotiation, multi-piece fsync installation, policy rejection,
      invalid-signature disconnect, receipt persistence and unsupported-peer
      refusal. The capability remains absent from Noise defaults.
- [x] Bind named extensions to the language-neutral wire profile with the
      separately negotiated `netz/extension-cbor/1` carrier and a closed
      deterministic inner envelope. JVM/JavaScript/Python pin identical
      preferred bytes; negotiated JVM transfers use the portable path while
      older Clojure peers retain an explicit transitional fallback. Python
      enforces the transcript capability set and exposes bounded carrier codecs
      for its secure WebSocket client, but not yet the reconnecting runtime.
- [x] Run a real Python sender against the JVM/http-kit receiver: Noise XX
      authenticates both Authority IDs, the portable carrier moves the complete
      piece/ACK/commit flow, the JVM fsyncs and signs its receipt, and Python
      verifies and fsyncs that receipt before declaring completion. This is a
      dedicated CI job with independently provisioned Python dependencies.
- [x] Run the reverse fetch path from an installed JVM object into the Python
      fsync repository. A minimal test controller first fsyncs the exact
      admitted retention envelope; Python then verifies the matching offer,
      persists each piece before ACK, verifies the complete object, and signs
      the receipt. The independently configured JVM read policy pins the
      requester, cluster, manifest and layout epoch before serving and durably
      journals the returned receipt. The JVM then reopens and verifies Python's
      store layout. A process-level retry also stops after fsyncing the first
      piece but before ACK, reconnects under a fresh session/attempt, and
      transfers only the missing tail. This is conformance scaffolding, not yet
      a reusable Python lifecycle/carrier runtime.
- [x] Implement a portable production lifecycle-policy adapter which restores
      before authorization, journals the exact retention statement before byte
      transfer, verifies reconciled lease/deletion envelopes, and fails closed
      when backend erasure is not explicitly implemented. JVM and Node
      Konserve memory backends cover restart ordering.
- [x] Implement the lifecycle boundary in the JVM filesystem repository.
      Staging descriptors make partial transfers attributable; a durable
      deletion-work record survives marker removal and process restart; pieces
      and matching storage receipts cross the configured persistence barrier
      before success. Shared content-addressed pieces fail closed instead of
      producing a false deletion receipt.
- [ ] Fence in-flight transfers against physical erasure. Offer authorization
      precedes staging and installation. A transfer admitted before a deletion
      can write bytes after the lifecycle runtime emits a deletion receipt.
      Deployments relying on that receipt must quiesce transfers first.
- [ ] Guarantee delivery of expiry and deletion-retry timers under load. A
      full lifecycle event queue can drop the only scheduled tick. On Node,
      deadlines beyond the signed 32-bit millisecond timer range can also
      wake early. The record can remain pending until another tick or restart.
- [x] Implement controller-side erasure convergence with an explicit monotone
      holder set, persist-before-dispatch retries, verified persist-before-count
      deletion receipts, late-holder reopening, and fail-closed restart. File
      and Konserve repositories share a text-keyed portable campaign record;
      two live lifecycle runtimes exercise automatic erase-and-receipt flow.
- [x] Persist a bounded monotone holder history in each replication intent.
      Every selected target is recorded before its first offer, former layout
      members survive revisions and restart, and the controller exposes the
      conservative set directly to erasure campaigns.
- [x] Carry deletion commands and receipts over the real authenticated Netz
      extension carrier. Both directions pin signed replica/controller
      Authorities to one negotiated portable connection; a secure integration
      test drives a durable campaign through lifecycle erasure of an installed
      fsynced object, verifies every piece is gone, and reaches completion only
      after the signed receipt returns.
- [x] Implement bounded, sorted local installed-manifest inventory and
      full-object scrubbing for the JVM file and portable Konserve stores.
      JVM corruption tests and Node Konserve tests share the same API.
- [x] Implement authenticated provider retrieval with separate read and offer
      authorization, exact pending-request fencing, bounded timeout/capacity,
      and reuse of the receipt-producing transfer path. JVM and Python pin the
      fetch frame, JavaScript runs the same fixture, and a real Kabel/Noise test
      covers success and policy denial.
- [x] Add a result-bearing fetch API and portable, bounded local-first
      `ensure-local!`: scrub local storage, try only caller-selected
      authenticated providers, scrub after install, and report explicit local,
      fetched or unavailable outcomes. JVM/JavaScript cover retry and
      fail-closed post-install validation.
- [x] Add the closed application-object binding and explicit bounded
      materializer. The binding matches an authenticated catalog key/codec to
      the exact retained object and manifest; JVM/JavaScript/Python share its
      deterministic-CBOR and domain-separated-address fixture.
- [x] Freeze a closed signed replica-layout statement and domain-separated
      address, exact hash-chained epoch reconciliation, bounded fork evidence,
      and fail-closed deterministic-target admission. JVM/JavaScript/Python
      share the layout/address/signature vector. The lifecycle runtime exposes
      a migration-safe synchronous layout-state fence.
- [x] Persist and restore the bounded, ordered signed-layout transcript before
      it authorizes an epoch. The serialized runtime re-verifies every envelope
      and predecessor on startup, persists before activation, and fails startup
      closed on corruption; the portable Konserve adapter passes JVM/Node
      restart tests.
- [x] Define signed controller-fork recovery as a terminal rollover to a fresh
      cluster identity. The procedure preserves the old transcript and
      lifecycle obligations, requires out-of-band authorization and fresh
      retention evidence, and never chooses a branch by arrival order or LWW.
- [x] Choose authenticated targeted re-offer as the draft remote repair/audit
      primitive. Local inventory is not exposed over the network; broad or
      Merkle inventory is a later optimization requiring explicit privacy
      scope, authorization, freshness and resource bounds.
- [x] Persist retry generations before re-offer. Per-target attempts and the
      intent revision cross the durable outbox before network actions; stale
      persistence completions and old receipts cannot satisfy a new repair.
- [x] Define a closed portable controller-intent record and asynchronous store
      contract. Restore re-verifies signed layout/retention, addresses, policy
      and exact targets; the Konserve implementation has bounded JVM/Node
      restart and replacement coverage.
- [x] Implement the serialized explicit controller runtime. Startup restores
      intents before receipts and readiness; begin and repair persist before
      dispatch, failed writes retry the identical generation, and the transfer
      runtime can delegate receipt replay to this single owner. The JVM file
      repository supplies the default atomic/fsync controller store, while
      Konserve is an explicitly accepted best-effort option.
- [x] Implement crash-safe signed intent revision for repairable retention and
      non-forked layout/policy migration. The immutable manifest and controller
      stream remain fixed, prior receipts are invalidated, target attempts are
      fenced, and the complete replacement persists before re-offer. Compact
      leases remain limited to already admitted replicas.
- [x] Implement portable bounded scheduling for controller-known missing
      replicas. It waits for controller recovery, protects initial transfers
      with a grace interval, globally bounds outstanding controller repair
      calls, backs off retries, and fences late results by the exact intent
      generation. Transfer-runtime session bounds remain independently active.
- [x] Derive bounded connection demand from current persisted controller
      intents so exact placement targets receive full-Authority dial priority.
      Demand leases expire, shutdown releases them, and they do not bypass
      capacity, backoff, address policy, authentication, or diversity rules.
- [x] Persist surplus-holder migration through distinct planned, deleting and
      retired generations. Eligibility requires all N current receipts,
      placement/domain coverage, grace, exact transition binding and a fresh
      protection set; crash replay deliberately requires idempotent deletion.
- [x] Define a portable signed `blob/retirement` command and independent
      Clojure/ClojureScript and Python verification. A retiring replica checks
      its exact current layout/controller set, current retention, every one of
      the N selected non-volatile receipts, expiry and domain coverage. The
      result is advisory evidence; no unfenced physical-delete runtime is
      enabled.
- [x] Extend deterministic JVM/JavaScript simulation with asymmetric directed
      latency, throughput shaping and per-link byte accounting. Three-site and
      concurrent-object workloads distinguish W-quorum from all-N completion
      and measure deterministic p50/p95/p99 plus queue bounds.
- [ ] Implement Node/browser durable storage and backend erasure, then qualify
      offline-peer reconciliation over a real authenticated carrier.
- [ ] Implement and validate any later transparent Konserve wrapper semantics
      for binary streams, multi-key root-last batches, nested updates and read
      repair.
- [x] Decide the initial Konserve integration boundary: explicit immutable
      object exchange first, with transport pieces hidden below application
      keys and root publication; write-hook, tiered and transparent wrappers
      remain later convenience layers.
- [ ] Pass real three-device JVM/JavaScript/Python conformance and operational
      lease/deletion tests before advertising the capability.

## Required before calling wire profile 1 interoperable

- [x] Authority derivation and identity-record transcripts use the draft's
      deterministic-CBOR v1 object. JVM/JS/Python pin the same genesis bytes,
      full Authority ID, routing projection, and record-signing bytes.
- [x] Authentication uses the full 32-byte Authority ID; the compact UUID is
      retained only as Kabel's routing projection.
- [x] Convert gossip signature bytes from host-native `hasch/edn-hash` to the
      deterministic profile-1 envelope and publish a JVM/JS/Python signature
      fixture. The native Kabel adapter remains an explicitly transitional
      compatibility profile.
- [x] Move publication values across the standards boundary as opaque bytes so
      registered Boring tags survive unchanged and relays never reconstruct
      host-language values for signature verification. Strict encode/decode,
      self-verifying envelope, and bounded Python ordered receiver now exist.
- [ ] Route handshake, dissemination, content, and sync runtime messages through
      `netz.wire` rather than native Clojure values. Sync now selects its strict
      frame conversion through the separately negotiated `netz/sync/1` named
      extension, wire-profile and carrier capabilities; byte-array sessions are
      keyed by tagged content on the JVM. Named extension traffic uses the same
      portable carrier. Dissemination now routes strict JVM/JS/Python interests,
      signed publications, flattened `have`, and bounded `want` through exact
      three-capability negotiation. Its full-Authority/routing-ID adapter rejects
      collisions, native downgrade is closed, and bounded boolean/channel policy
      gates fail closed. A real Noise/Kabel test repairs an offline publication
      through portable `have`/`want`. A separately installed portable content
      service now authorizes before storage/provider lookup and serves verified
      CIDv1/raw blocks through the same authenticated carrier. Mixed-runtime
      gates now fetch in both directions: Python verifies a JVM-served block,
      and the bounded JVM requester verifies a Python-served block. That
      requester returns explicit completion channels and correlates peer,
      request, CID and operation across timeout and disconnect. Base membership
      and the legacy Hasch-value content machine remain native.
- [x] Add canonical identity, publication signature and malformed-input
      fixtures.
- [x] Implement cryptographically bound capability/version negotiation in the
      Noise handshake. Runtime codec selection remains the separate item above;
      `wire/netz-cbor/1` is not aliased to the transitional `netz/1` token.
- [x] Complete a Python identity/handshake/dissemination/sync/content client. The
      identity, secure carrier, signed publisher, bounded ordered receiver,
      strict interests/have/want codecs, and reusable reconnecting
      dissemination client now exist. Its mandatory asynchronous policy,
      bounded queues/history/repair, periodic anti-entropy and explicit state
      sync escalation pass an offline-root Python/JVM test. The bounded
      cumulative-ACK sync sender/atomic receiver also exist. Real peers exercise both
      Python-initiated JVM-to-Python and JVM-initiated Python-to-JVM
      join-semilattice transfers. Application-explicit delivery commits now use
      a pluggable frontier store; the fsynced file reference restores before
      dialing and passes restart and persist-before-advance tests. The live
      client now multiplexes bounded, authorized outbound sync pulls and
      commits locally validated frontiers. Fixed authorized sources provide
      bounded inbound serving and load consistent snapshots only after policy.
      Strict single-block content frames, bounded request correlation, and an
      authorization-first service now exist, including real Python-to-JVM and
      JVM-to-Python fetches. The JVM/JS requester now retains provider hints
      under TTL, per-CID, per-provider, and total-CID bounds and can try a
      randomized bounded candidate set after timeout, disconnect, or
      `dont-have`; concurrent requests cannot race past the outstanding cap.
      The reconnecting Python client now multiplexes direct find/fetch and
      authorization-first serving on its existing authenticated carrier, with
      separate transport/storage policy, bounded request/backend timeouts and
      bounded service tasks so slow storage cannot block dissemination. This
      is a complete bounded single-peer application client; its multi-peer
      composition remains application policy.
- [x] Implement active portable two-hop discovery: authorization-first
      `content/announce` ingestion, bounded local provider records, capped
      parallel `content/find` fanout, early completion, and provider retry on
      the JVM/JavaScript node layer. Only already authenticated connections
      with the exact portable wire/carrier/content capabilities participate;
      there is no implicit dialing. Python can compose multiple complete
      single-peer clients under the same policy; a DHT remains optional.
- [x] The optional Python secure-client prototype signs and verifies identity
      records, binds Authority IDs to authenticated Noise statics, enforces the
      expected dial target, fragments bounded inner frames, and passes a real
      asyncio WebSocket round trip plus the same Cacophony vector as Geheimnis.
      The reconnecting client now carries dissemination plus bounded sync pull
      and serving sessions plus direct content find/fetch and serving. Both
      content directions use this lifecycle in the Python/JVM gate. Multi-peer
      node orchestration remains outside the single-peer client.
- [x] JVM, Node/ClojureScript and Python consume the same deterministic direct-binding fixture,
      covering both identity records and binding signatures, the offer, all
      three Noise messages, handshake hash, encrypted serializer-14 fragment,
      and serializer-0 outer carrier. The shared JVM/Node test consumes the
      JSON fixture and runs all handshake and transport steps; Python checks
      it independently through noiseprotocol. This known-answer gate does not
      replace the live three-runtime peer conformance gate below.
- [ ] Pass independent JVM/JS/Python two-peer conformance tests. The durable
      blob subset now runs both Python/JVM directions and process-level resume;
      synchronization now runs both Python/JVM directions, and portable
      dissemination repairs an offline JVM publication into the reusable
      Python client. Portable raw-CID content fetches now pass in both
      Python/JVM directions. A separately compiled Node/ClojureScript peer now
      fetches and serves verified JVM content over the production Kabel/CBOR/Noise
      stack, with explicit serving authorization. A live Node receiver also
      pulls and commits JVM join-semilattice state over the portable sync
      carrier; the provider pins its full test Authority, topic and profile.
      The reverse JVM pull from Node also passes, including sender authorization,
      application commit and closed sessions. A live Node subscriber repairs
      an offline JVM publication, validates its origin and payload, and records
      its application-committed frontier. Both offline subscriber tests wait
      for retained history before connecting. The reverse Node publication also
      reaches the JVM with verified origin/payload and an application-committed
      frontier before the publisher exits. Python then repairs that Node-origin
      publication through the JVM while Node remains live, pinning the distinct
      transport peer and publication origin. This verifies a three-runtime
      dissemination relay, not full three-runtime base/content/sync conformance;
      those broader gates remain.
- [x] Pass a real three-peer offline/rejoin test over http-kit, Kabel CBOR and
      authenticated Noise for both a fenced single-writer root and a
      multiwriter join-semilattice.
- [x] The deterministic production-state-machine simulator passes three-peer
      partition/rejoin scenarios for both profiles, and the secure WebSocket
      test exercises the corresponding runtime layer.

## Artifact commands

```sh
clojure -X:test :dirs '["test"]'
# Released Kabel and Geheimnis versions pinned in deps.edn:
clojure -X:secure-test :dirs '["test" "test-secure"]'
# After installing `.[secure-client]` into the selected interpreter:
NETZ_PYTHON=python3 clojure -X:secure-test:mixed-test :dirs '["test-mixed"]'
clojure -X:konserve:test :dirs '["test" "test-konserve"]'
# Released stack, with :stack-local available for sibling Urd/Spindel checkouts:
clojure -X:stack :dirs '["test-stack"]'
npm ci
clojure -M:test:secure-test:konserve:cljs -m shadow.cljs.devtools.cli compile node-test
node target/node-tests.js
python3 -m unittest discover -s interop/python -v
python3 -m pip wheel . --no-deps --wheel-dir /tmp/netz-python-dist
clojure -M:format
clojure -T:build verify
```

Pull requests never deploy. Every green `main` pipeline publishes its unique
Git commit-count version to PyPI through GitHub Actions trusted publishing,
then to Clojars through CircleCI. Alpha is the maturity status; it is not encoded as a
manually advanced suffix. Tags and GitHub releases are intentionally omitted
for now; see `docs/releasing.md`.

## CircleCI setup

Netz uses `replikativ/clj-tools@0` and the `docker-deploy` context, matching
Konserve's organization setup. The custom jobs retain separate secure transport,
process-crash, checkpoint, Datahike replica, Node, Python and mixed-runtime gates.
Konserve provisioning uses released 0.9.395; Git dependency preparation is no
longer required for it. The Node compilation commands explicitly select their
Clojure aliases, including the mixed-client source path where appropriate.

The repository must be enabled in CircleCI and allowed to use `docker-deploy`.
Configuring YAML alone does not install the project integration or make checks
appear on GitHub. A successful local YAML parse is not CircleCI execution proof.

The build jobs retain the JVM JAR and Python wheel as CI artifacts. Both builds
derive `0.1.<commit-count>` from the same Git checkout. `build/verify` validates
the JVM metadata, and the Python CI gate rejects a cross-builder disagreement.
Advancing the release family is the deliberate edit
of `VERSION_PREFIX` from `0.1` to `0.2`, and does not require tagging every
published commit.
