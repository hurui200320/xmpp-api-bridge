# TODO

This file records deliberately deferred tasks and their prerequisites. Items that are already scheduled in the protocol
phases in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md) are not duplicated here.

## Downstream-Handled Asynchronous Inbound IQ

The base API handles protocol IQ internally and exposes synchronous outbound IQ only. It deliberately returns an XMPP
error for unsupported inbound IQ `get`/`set` requests. No current phase requires downstream HTTP consumers to answer a
custom inbound IQ.

If such a requirement arises, first define and document the complete request lifecycle before adding endpoints:

- persistent request identity independent of the remote stanza ID;
- routing by IQ payload namespace/name without taking over bridge-owned protocols;
- configurable deadlines and automatic XMPP error responses;
- an atomic one-response decision, including races between HTTP replies and timeout handling;
- behavior for temporary disconnect, successful XEP-0198 resumption, and fresh-stream invalidation;
- recovery of still-pending requests independently of the event-log cursor;
- duplicate delivery and application-level retry semantics for IQ `set`;
- separation between accepting an HTTP response, handing it to XMPP, and transport acknowledgement.

The prior synchronous outbound IQ API is not a substitute for this lifecycle, and the deferred feature must not be
implemented by simply placing unanswered IQ requests on the ordinary event stream.

## Optional Presence Snapshot QoL

The base API intentionally omits a bridge-maintained presence snapshot. Clients paginate from `start=stream`, replay
the complete current-stream raw presence history, and persist their derived state together with the returned cursor.
This avoids a second representation of presence and an atomic snapshot/cursor protocol before startup replay cost has
been measured.

If replay latency or response volume becomes a practical problem, a later snapshot feature may provide a derived
in-memory projection. Its design must define:

- an atomic snapshot position that guarantees every concurrent event is either included in the snapshot or returned
  strictly after the snapshot cursor;
- explicit separation between the snapshot cursor (which skips earlier message history) and the stream bootstrap
  position used for full raw-presence replay;
- rebuilding after XEP-0198 resumption, invalidation on a fresh stream, and staleness during disconnection;
- preservation of complete raw stanzas and unknown extensions rather than only fields decoded by the bridge;
- per-room MUC synchronization state and self-presence `110` boundaries;
- the distinction between catching up with the local log and the absence of a global completion marker for ordinary
  federated IM presence probes.

The snapshot must remain a derived QoL view. It must not weaken current-stream presence retention or replace the unified
event log as the replay source of truth.

## Deferred Resource Bounding: Stream Rotation and Storage Limits

The current design assumes effectively unbounded durable storage. Presence and connection-lifecycle records of the
current stream are retained in full without a time-to-live or a replay-record limit, the used-identifier IQ registry is
unbounded with non-evicting tombstones, and no aggregate durable byte budget exists. The base API therefore has no
mechanism that rejects, rotates, or degrades because of accumulated volume; the `retainedCurrentStreamReplayRecords`
status field exposes the growth for monitoring.

When real bounds become necessary, first define and document the complete mechanism set before implementing any part:

- an aggregate durable event-log byte budget with a deterministic admission gate: admission headroom for the maximum
  persisted event size, XMPP rejection behavior while gated, and a dynamic `EVENT_STORAGE_LIMIT_EXCEEDED` degraded
  state that keeps historical event reads available;
- startup and running replay-record limits for current-stream presence and connection-lifecycle records, including
  abandoning XEP-0198 resumption when the candidate stream already exceeds the startup limit;
- the controlled rotation lifecycle: atomic rotation claim, one final `DISCONNECTED` in the old epoch, the outbound
  admission drain rule before transport close, closing without resumption, and the `RECONNECTED_FRESH` boundary with
  superseded-stream TTL recalculation;
- rotation backoff, consecutive-rotation counting with a stable-stream reset interval, a maximum consecutive-rotation
  count, and the durable `STREAM_ROTATION_LIMIT_EXCEEDED` latch that survives restart and is cleared only by an explicit
  operator change to an applicable limit;
- a bounded IQ identifier registry capacity and its overflow policy. Because tombstones are never evicted within a
  stream, a full registry is terminal for that stream without rotation;
- restoration of the `STREAM_ROTATING` error code, the `/ready` conditions contributed by these mechanisms, and the
  corresponding `degradedReason` values.

## Phase 2: MUC HTTP API Surface

The protocol work for MUC is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 2; this entry defers only the
HTTP API design for that phase, not the protocol work itself. Until Phase 2, the base API models no decoded MUC state:
the bridge never joins a room, the presence schema carries no `muc` projection, and an inbound groupchat-typed stanza
remains an ordinary observation whose payload stays visible as raw XML. The following API design decisions were removed
from [20-API-Style.md](20-API-Style.md) in the Phase 1 scope reduction; restore them to that document and to
[openapi-schema.yaml](openapi-schema.yaml) when implementing Phase 2:

- the `muc` projection on inbound presence events: the muc#user item (affiliation, role, real JID visibility, nick,
  actor, reason) and the XEP-0045 status-code list, with self-presence detected through status code `110`;
- the `mucJoin` request field for typed presence, including its history bounds and its validity rule: join only through
  AVAILABLE directed presence whose `to` address is the desired occupant Full JID, and leave through UNAVAILABLE
  addressed to the current occupant JID. It becomes the accepted typed channel for the reserved `x` in
  `http://jabber.org/protocol/muc`, which typed presence rejects with HTTP 400 until then;
- the note that XEP-0410 MUC Self-Ping relies on the built-in XEP-0199 ping and XEP-0030 discovery reply paths;
- MUC self-echo and lifecycle exposure: factual identifiers, self-presence `110`, raw status codes, and connection
  epochs, with automatic echo filtering and automatic rejoin remaining toggleable policies per [00-Intro.md](00-Intro.md);
- the rule that the initial-presence bootstrap policy does not imply automatic MUC rejoin; MUC membership and rejoin
  policy are separate concerns from `initialPresenceMode`;
- client-side MUC state reconstruction from the event log: room/occupant identity, role, affiliation, status codes, and
  raw stanza data, with initial MUC room membership delimited by self-presence status `110`, and fresh-stream
  invalidation applying to derived MUC state exactly as it applies to presence state.

Protocol-level MUC facts (room-assigned `stanza-id` preference, self-echo identification, transient membership) are
defined in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Key Protocol Semantics, and are not duplicated here. The message
`type` enum in [openapi-schema.yaml](openapi-schema.yaml) retains the `GROUPCHAT` value across this deferral because it
is factual wire-attribute normalization, not a Phase 2 feature.

## Phase 3: Modern IM Extension API Surface

The protocol work for modern chat interactions is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 3; this
entry defers only the HTTP API design for those extensions, not the protocol work itself. The Phase 1 scope reduction
removed the following decisions from [20-API-Style.md](20-API-Style.md), which retains only the general rule that a
message stanza is dispatched by its present payloads:

- polymorphic message semantics: chat states, delivery receipts, displayed markers, reactions, corrections, and
  retractions may share a stanza with a body or occur without one, and all of them remain observations inside one
  MessageEvent instead of becoming separate endpoints or event kinds;
- reactions (XEP-0444) represent the sender's complete current emoji set for a target message; the bridge does not
  maintain a private reaction cache and does not synthesize add/remove deltas;
- XEP-0428 fallback indication ranges remain structured extension data, and any convenience stripping of fallback text
  from `<body>` must be explicitly toggleable.

When implementing Phase 3, restore these decisions to [20-API-Style.md](20-API-Style.md) together with the typed fields
and event projections each extension requires.

## Deferred API-Level End-to-End Encryption Boundary

The protocol work for end-to-end encryption is scheduled in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 5. This
entry defers only the HTTP wire-contract design for that phase, not the protocol work itself. Every phase before
Phase 5 is plaintext, so the base API currently carries no encryption fields: the outbound message and presence APIs
accept no encryption input, and inbound events expose no encryption metadata.

Interim behavior follows from the existing rules and requires no crypto-specific mechanism. Inbound encrypted stanzas
are ordinary observations: their complete raw XML is retained and exposed through the event's raw extension data, and
`bodies` is empty because no decodable `body` child exists. Retention, admission, and event-ordering rules treat
encrypted stanzas exactly like any other stanza.

Before implementing Phase 5, first define and document the complete wire contract, including:

- the inbound `EncryptionInfo` object: the `PLAINTEXT`, `DECRYPTED`, and `UNDECRYPTABLE` status states, the detected
  mechanism namespace, stable failure codes (such as UNSUPPORTED_ENCRYPTION, UNTRUSTED_DEVICE, SESSION_NOT_FOUND,
  INVALID_ENCRYPTED_PAYLOAD, and DECRYPTION_FAILED), and sender device, fingerprint, and trust metadata;
- the outbound `EncryptionIntent` field: the exact requested mechanism with no fallback list and no silent downgrade to
  plaintext, fail-closed trust and unsupported-mechanism handling, rejection of a mechanism that cannot faithfully
  encode every requested body and language variant, and the accompanying error response;
- inbound emission rules: an accepted observation MUST still be committed and emitted when decryption is unsupported,
  refused by trust policy, or unsuccessful, labeled `UNDECRYPTABLE` with empty typed `bodies`; ciphertext and outer
  fallback text remain only in raw protocol data and MUST NOT be emitted as decoded plaintext;
- ordering: decrypted content is committed to the event log before long-poll consumers are woken, because Double
  Ratchet advancement can make the original ciphertext impossible to fetch and decrypt again later, and asynchronous
  decryption MUST NOT reorder emitted events;
- reserved-element ownership: the elements that a selected encryption pipeline creates or replaces on typed sends,
  which the typed endpoints must reject in `extensions` while the raw-stanza endpoint keeps passing through.
