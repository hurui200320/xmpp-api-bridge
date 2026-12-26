# TODO

This file records deliberately deferred bridge work and its prerequisites. Items already scheduled in
[10-XMPP-Roadmap.md](10-XMPP-Roadmap.md) are not duplicated here. NATS stream retention, archival, downstream snapshots,
and additional fan-out are deployment or logical-downstream responsibilities rather than deferred bridge features; the
ownership contract lives in [20-NATS-Producer.md](20-NATS-Producer.md).

## Downstream-Handled Asynchronous Inbound IQ

The base API answers protocol IQ inside the XMPP layer and exposes synchronous outbound IQ through `iq.send`. Unsupported
inbound IQ `get` and `set` receive an appropriate XMPP error. No current phase requires the logical downstream to answer
a custom inbound IQ.

If that requirement arises, first define and document the complete request lifecycle before adding a NATS operation or
event type:

- persistent request identity independent of the remote stanza ID;
- routing by IQ payload namespace/name without taking over bridge-owned protocols;
- configurable deadlines and automatic XMPP error responses;
- an atomic one-response decision, including races between downstream replies and timeout handling;
- behavior during temporary disconnect, successful XEP-0198 resumption, and fresh-stream invalidation;
- recovery of still-pending requests across bridge and downstream restarts without relying on ordinary consumer replay;
- duplicate delivery and application-level retry semantics for IQ `set`;
- separation between accepting a downstream response, handing it to XMPP, and transport acknowledgement;
- a dedicated request/response channel if the ordinary at-least-once event stream cannot provide the required lifecycle.

The synchronous outbound `iq.send` API is not a substitute for this lifecycle, and the feature MUST NOT be implemented by
placing unanswered IQ requests on the ordinary event stream.

## Deferred IQ Identifier Registry Bounding

A stream-scoped used-identifier registry cannot evict completed or timed-out tombstones without allowing identifier reuse
and unsafe late-response correlation. The base design therefore retains every identifier used during one logical XMPP
stream.

When the registry needs a capacity bound, first define and document the complete mechanism rather than silently evicting
entries:

- the configured identifier capacity and an estimate of its memory budget;
- deterministic `IQ_ID_REGISTRY_EXHAUSTED` rejection of new internal or downstream requests once capacity is reached;
- distinction between rejecting a new request, failing existing pending requests, and deliberately reconnecting with a
  fresh XMPP stream;
- recovery of pending Core NATS RPC waiters during any controlled reconnect;
- operator-visible readiness and status reporting if exhaustion makes the stream unusable;
- preservation of every no-reuse guarantee in [30-NATS-RPC.md, IQ Handling](30-NATS-RPC.md#iq-handling).

JetStream retention or capacity controls cannot bound this in-memory XMPP correlation registry.

## Phase 2: MUC NATS Payload Surface

The protocol work for MUC is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 2. This entry defers only the
NATS payload design for that phase. Until Phase 2, the base contract models no decoded MUC state: the bridge never joins
a room, `PresenceStanza` has no `muc` projection, and an inbound groupchat stanza remains an ordinary observation whose
payload stays visible as raw XML.

Restore and finalize the following decisions in [20-NATS-Producer.md](20-NATS-Producer.md),
[30-NATS-RPC.md](30-NATS-RPC.md), and [nats-schema.yaml](nats-schema.yaml) when implementing Phase 2:

- the `muc` projection on inbound presence: muc#user item affiliation, role, real-JID visibility, nick, actor, reason,
  and XEP-0045 status codes, with self-presence detected by status code `110`;
- the `mucJoin` request field for typed presence, including history bounds and the rule that joining uses `AVAILABLE`
  directed presence addressed to the desired occupant Full JID while leaving uses `UNAVAILABLE` addressed to the current
  occupant JID;
- transfer of `http://jabber.org/protocol/muc` element `x` from rejected typed-presence extension to the owned `mucJoin`
  channel;
- the fact that XEP-0410 MUC Self-Ping uses built-in XEP-0199 ping and XEP-0030 discovery paths;
- MUC self-echo and lifecycle exposure through factual identifiers, self-presence `110`, raw status codes, and stream
  epochs, with echo filtering and automatic rejoin remaining explicit operator policies;
- separation of initial-presence policy from automatic MUC rejoin policy;
- logical-downstream reconstruction of room and occupant state from events, including self-presence `110` boundaries
  and fresh-stream invalidation. Durable derived state and acknowledgement timing remain governed by
  [20-NATS-Producer.md](20-NATS-Producer.md).

Protocol-level MUC facts remain defined in [10-XMPP-Roadmap.md, Key Protocol Semantics and Edge
Cases](10-XMPP-Roadmap.md#key-protocol-semantics-and-edge-cases). The `MessageType` schema retains `GROUPCHAT` across
this deferral because it represents factual wire normalization, not an already implemented MUC projection.

## Phase 3: Modern IM Extension NATS Payload Surface

The protocol work for modern interactions is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 3. The Phase 1
scope retains only the rule that an inbound message is dispatched by its present payloads. Finalize these decisions in
the producer/RPC documents and schema when implementing Phase 3:

- chat states, delivery receipts, displayed markers, reactions, corrections, and retractions can share a stanza with a
  body or occur without one, and all remain observations inside `MessageEvent`;
- reactions expose the sender's complete current emoji set for the target message rather than an invented incremental
  delta from a private bridge cache;
- XEP-0428 fallback ranges remain structured extension data, and convenience fallback-stripping behavior must be
  explicitly configurable by the operator.

## Deferred Phase 4 Media RPC Contract

XEP-0363 upload/download remains an HTTP client operation used by the XMPP protocol; removing the HTTP service facade
does not remove those remote HTTP transfers. Before implementing Phase 4, define the NATS representation for:

- upload/download request and response metadata;
- bounded binary transfer that does not place arbitrarily large files inside a JetStream event or Core NATS JSON reply;
- temporary-file ownership, streaming, lifetime, cleanup, and cancellation between the logical downstream and bridge;
- encrypted media under XEP-0454 and its successors without silent plaintext fallback;
- request timeouts and distinction among XMPP slot acquisition, remote HTTP transfer, and outbound stanza admission.

The base JSON event/RPC schemas carry no media-specific binary fields until that contract exists.

## Deferred API-Level End-to-End Encryption Boundary

The protocol work for end-to-end encryption is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 5. This
entry defers only the NATS payload and recovery-contract design. Every earlier phase is plaintext, so the base API has
no encryption fields.

Before Phase 5, inbound encrypted stanzas are ordinary observations. Their complete raw XML is published, `bodies` is
empty when no decodable body child exists, and no plaintext is inferred from an outer fallback.

Before implementing Phase 5, define and document all of the following:

- inbound `EncryptionInfo` payload with `PLAINTEXT`, `DECRYPTED`, and `UNDECRYPTABLE` states, detected mechanism
  namespace, stable failure codes, sender device, fingerprint, and trust metadata;
- outbound `EncryptionIntent` in the RPC request with an exact requested mechanism, no silent downgrade or fallback
  list, fail-closed trust handling, and rejection when the mechanism cannot faithfully encode every requested body and
  language variant;
- inbound emission when decryption is unsupported, refused by trust policy, or unsuccessful: publish the accepted
  observation as `UNDECRYPTABLE`, retain ciphertext and outer fallback only in raw protocol data, and never expose those
  bytes as decoded plaintext;
- ownership of encryption-generated children by typed-send schemas, while retaining `stanza.send` as the controlled raw
  path;
- immediate per-key durable behavior of the local OMEMO storage backend, including atomic replacement, filesystem
  durability, exclusive access, restrictive permissions, backup, and corruption detection;
- inbound ordering: decrypt and advance OMEMO state, build the complete event, publish it in the single ordered path,
  and receive `PubAck` before marking the XMPP stanza handled. Decryption and publication on independent tasks MUST NOT
  reorder events;
- a crash-detectable recovery record that distinguishes decryption started from event publication confirmed. On restart,
  an incomplete record MUST fail loudly rather than silently continuing after plaintext has become unrecoverable;
- if recovery must proceed without operator reconciliation, a mechanism that restores the exact pre-decryption ratchet
  state or durably preserves the decrypted payload across the publication boundary. Replaying ciphertext against an
  already advanced Double Ratchet is not a valid general recovery mechanism.

## Deferred Deployment and Integration-Test Infrastructure

The repository contains no bridge implementation yet, so no runtime packaging exists. The behavioral contracts it must
obey are already fixed by [20-NATS-Producer.md](20-NATS-Producer.md) and [40-Health-Probe.md](40-Health-Probe.md), and
[00-Intro.md](00-Intro.md) Milestone 3 schedules the production deployment work. The integration-test broker fixtures
already exist in `tests/xmpp_server/` (Prosody plus a JetStream-enabled NATS Server 2.15 with scoped credentials and
per-test stream/consumer fixtures, see that directory's README). When implementation begins, create and document:

- the bridge's Dockerfile and its compose service, including base image, runtime user, and a container healthcheck
  against the probe routes as directed by
  [40-Health-Probe.md, Container and Orchestrator Use](40-Health-Probe.md#container-and-orchestrator-use).

## NATS Stream Inspection Failure Classification

`ValidationFailureReason.INSPECTION_UNAUTHORIZED` currently covers both a missing stream-info permission and a
JetStream API that could not serve the request at all: nats-py surfaces a denied request as silence (a timeout) and
an unavailable API as a `ServiceUnavailableError`, so the bridge cannot tell the two causes apart (see
`src/xmpp_api_bridge/nats_io/wire.py`). No consumer branches on the reason today, so the classification is
diagnostic only and the enum docstring forbids treating the reason as a definitive permission verdict. If a later
slice must act differently on a permission gap versus a transient outage, split the reason at that point using a
cause signal the inspection path actually provides, and update the enum and wire seam together.

## XMPP Connect Failure Classification for Credential Preparation

slixmpp's SASL machinery applies SASLprep to the configured credentials and, when a value fails preparation, disconnects
without firing any SASL event (`feature_mechanisms/mechanisms.py`, `_send_auth`, the `StringPrepError` branch). The
wrapper therefore classifies such a connect failure through the `disconnected` event as `XmppConnectionError` ("stream
closed before a session was established", see `on_disconnected` in `src/xmpp_api_bridge/xmpp/client.py`), although the
operator-actionable cause is the configured JID or password, not the network. NUL-bearing credentials are rejected at
configuration load (`XmppConfig`), so this gap concerns only values that fail SASLprep for other reasons.

If a later slice tightens this, first decide and document the mechanism — for example pre-validating the credential
charset at configuration time (which cannot replace SASLprep, only narrow it) or mapping the silent-disconnect shape
onto `XmppAuthenticationError` — because a wrong typed error steers operators toward the wrong subsystem. The failure is
typed and loud either way; only its label is imprecise.

## Integration Coverage Threshold Ratchet

The integration coverage gate produces data since Phase 0.2.2, when the `nats_io` wrapper became the first
integration-counted bridge code driven against the real broker; the former no-data escape hatch was removed in the
same change, so a suite that fails before exercising counted code fails the gate instead of passing with a warning.

The threshold ratchets up as integration-counted layers gain their drivers: it started at 32% with only the
`nats_io` wrapper counted, Phase 0.3.1 (issue #12) added the `xmpp/` wrapper driver and raised it to 50%, and
Phase 0.3.2 (issue #13) added the admission driver to the same counted scope, raising it to 55%; Phase 0.3.3
(issue #14) added the disco/caps driver and raised it to the newly measured 55.8% (`omemo_storage` and the
`probe` listener still read 0% until their stack-level suites exist: OMEMO storage waits for the `xmpp/` wrapper
to register the slixmpp-omemo plugin, and the probe listener for its own suite).
Each new driver raises the `--fail-under` value in the `Enforce integration coverage threshold` step of
`.github/workflows/tests.yml` to the newly measured total, so the gate tightens with every counted module
instead of letting untested layers hide behind a stale number.

Phase 0.3.4 adds real server and peer ping, pending IQ cleanup, and transport recovery scenarios. The current
threshold and the independent unit and integration coverage data filenames live in `.github/workflows/tests.yml`.

## Upstream slixmpp Stream-Error Serializer Defect

slixmpp 1.18's `tostring` (`xmlstream/tostring.py`) contains a duplicated prefix-mapping block, so every
top-level stream element — including slixmpp's own stock stream errors — serializes with a doubled stream
prefix and reaches the wire as a malformed `<stream:stream:error>`. The admission layer bypasses the stanza
serializer for its own stream-error closes by writing the RFC 6120 element raw
(`src/xmpp_api_bridge/xmpp/admission.py`, `_close_stream_with_error`); slixmpp's stock parse-error close still
goes through the broken serializer.

Impact on the wire: the doubled prefix puts two colons into the element name, which violates namespace
well-formedness, so a conforming peer parser cannot read the error element at all and only observes the
connection close; the stream error condition is lost to the peer. No bridge functionality depends on the peer
reading the condition: the stock close always follows a framing violation the peer itself produced, and the
bridge's own admission closes bypass the serializer and stay well-formed. The defect is therefore accepted as
an upstream issue and only tracked here.

Worth reporting upstream and revisiting on the next slixmpp upgrade: if the serializer is fixed, the raw write
in `_close_stream_with_error` can be dropped and slixmpp's stock parse-error close regains a well-formed wire
form.

## slixmpp Caps Hash Generation Supports Only sha-1/md5

slixmpp 1.18's XEP-0115 implementation generates capability verification strings with sha-1 or md5 only
(`slixmpp/plugins/xep_0115/caps.py`, the `XEP_0115.hashes` map) and defaults to sha-1; the current XEP-0115 revision
prefers sha-256. The bridge publishes the library's sha-1 verification string as-is (docs/00-Intro.md), which stays
interoperable with the mainstream client ecosystem that still publishes sha-1 caps. When a peer advertises caps with
an unsupported hash, the library falls back to a full disco#info query and never caches or assigns a verification
string — the behavior verified by the Phase 0.3.3 tests.

Worth revisiting on the next slixmpp upgrade: if the library learns sha-256 generation, switch the advertised hash
deliberately as a compatibility decision (it changes every published verification string), not silently.

## Peer Caps Presences Trigger One Disco Query per Unique Verification String

Any peer that can reach the bridge with directed presence can carry a `<c/>` caps element whose verification string
is unique per presence; slixmpp's XEP-0115 processing (`slixmpp/plugins/xep_0115/caps.py`,
`_process_caps_wrapped`) issues one disco#info query for every verification string it has not yet seen, with no rate
limit. The per-verstring lock deduplicates only concurrent processing of the same string, so a flood of unique
strings becomes a flood of bridge-initiated queries. This is the library's standard client behavior — every
slixmpp-based client shares the exposure — and the stanza flood itself is already bounded by the admission layer's
XML budgets; only the per-unique-string query amplification is unbounded.

The wrapper's one-fresh-client-per-connect lifecycle gives the same exposure a second, benign face: every reconnect
discards the library's in-memory peer-caps cache (`MemoryCache`), so after a reconnect each peer's next caps
presence re-issues its verification-string query. The keepalive recovery slice keeps this cache scoped to the
current connection. Evaluate cache retention for successful resumption when implementing XEP-0198.

Worth revisiting when the rejection-flood governance work lands or on the next slixmpp upgrade: if the library grows
a caps-processing rate limit or a per-peer cooldown, adopt it instead of building a second path around it.

## Rejection Reply and Log Volume Under Violation Floods

The admission layer answers every rejected stanza with a `resource-constraint` stanza error where the protocol
permits one (20-NATS-Producer.md, Inbound XML Admission) and records one WARNING log line per rejection
(`src/xmpp_api_bridge/xmpp/admission.py`, `_reply_rejection`). Depth, attribute, and extension violations can
condemn stanzas far below `max_stanza_bytes`: a minimal depth-violating stanza is tens of bytes on the wire while
each reply is one to two hundred, so a remote entity pumping such stanzas through the server obtains a bounded but
repeated reply amplification and a log record per rejected stanza. The behavior matches the documented contract;
this entry records the operational characteristic so a later slice can decide whether rejection replies or
admission log records need their own rate bound.

## Concurrent Integration Runs: Random Compose Project Name and Ports

The test stack currently runs under the fixed compose project name `xmppbridge-test` with fixed `127.0.0.1` host
port bindings (`tests/xmpp_server/compose.yaml`), so one host supports exactly one integration run at a time; a
second concurrent run wipes the first one's stack mid-run (`tests/xmpp_server/README.md`, "Test-owned
lifecycle"). The current single-issue-per-host development workflow does not hit this, and both fixtures read
the fixed port constants (`tests/integration/nats_server.py`, `tests/integration/xmpp_server.py`), so the
change is deliberately deferred until concurrent runs become a real workflow.

When they do, switch the stack launch to a testcontainers-style model:

- derive a unique compose project name per run (for example from the stack directory plus a run identifier)
  instead of the fixed `name:` in `compose.yaml`;
- let docker allocate free host ports dynamically instead of the fixed bindings, and have the fixtures discover
  the allocated ports per run instead of using the fixed `NATS_PORT` / `STARTTLS_PORT` / `DIRECT_TLS_PORT`
  constants;
- scope the wipe-leftover and teardown logic in `tests/integration/compose_stack.py` to the run's own project,
  so one run can never destroy another run's stack, and reconsider whether the XMPP_TEST_KEEP leftover wipe
  should match by project name or by an explicit marker.
