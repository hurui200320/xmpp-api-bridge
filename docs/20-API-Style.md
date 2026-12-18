# HTTP API Style

This document defines the architectural style and data-modeling conventions for the bridge's HTTP API, scoped to the
protocols of roadmap Phase 0 and Phase 1 in [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md). API design decisions that belong
to later phases are deferred and recorded in [99-TODO.md](99-TODO.md) instead of being specified here. For exact
endpoint paths, HTTP status codes, parameters, and wire schemas, refer to the OpenAPI schema yaml.

## Design Paradigm: XMPP-Native Primitives

The HTTP API models XMPP's native primitives (`message`, `presence`, and `iq`, plus bridge `connection` lifecycle)
rather than imposing a flattened, opinionated chat-bot abstraction.

## Communication Mapping

The three XMPP stanza primitives have distinct communication patterns and MUST NOT be mapped identically onto HTTP:

- **Events**: Inbound `<message>`, `<presence>`, and bridge lifecycle. A single cursor-based event log exposed through
  short/long HTTP polling. Message and presence share one sequence so clients observe the bridge's ingestion order
  without coordinating independent cursors. Connection lifecycle events are included because stream continuity
  determines the validity of presence state.
- **Current `<presence>` state**: Clients fetching events with `start=stream` supplies the current stream's complete
  presence history. The bridge DOES NOT maintain a duplicate HTTP-facing snapshot in the base API. The state is rebuilt
  by each client from replaying the whole presence history.
- **Protocol-level `<iq>`**: Ping, service discovery, roster pushes, and responses to bridge-initiated IQ requests are
  answered or correlated according to their respective XEP/RFC. Unsupported inbound IQ `get`/`set` requests receive an
  immediate XMPP error rather than waiting for an HTTP consumer. This is handled internally by the bridge and won't
  leak to downstream clients.
- **Business-level outbound `<iq>`**: Synchronous HTTP request/response: IQ `get`/`set` -> `result`/`error` maps
  directly to a synchronous HTTP call. Specialized APIs and the controlled generic IQ endpoint both use this mapping.
- Outbound `<message>` and `<presence>`: Synchronous HTTP submission calling the XMPP client directly. A 202 response
  acknowledges irreversible admission to the identified active stream's ordered outbound path; it is not a remote
  delivery acknowledgement. Event-log endpoints only serve retained data, while write, roster, and IQ operations invoke
  the XMPP client directly. A roster get is read-only for roster contents but still participates in XMPP session
  synchronization.

Asynchronous handling of arbitrary inbound IQ requests by downstream HTTP consumers is deferred (see
[99-TODO.md](99-TODO.md)).

## Runtime Status and Container Probes

The bridge exposes unauthenticated `GET /health` and `GET /ready` endpoints for deployment systems. These endpoints are
operational probes rather than versioned business API operations. They return only a minimal status value and never expose
connection epochs, account identifiers, configuration, or internal error details. The authenticated `/v1/status` endpoint
remains the detailed diagnostic interface and is not a substitute for either probe.

`/health` is a liveness probe for the local HTTP process. It returns HTTP 200 with `status=UP` while the process can serve
requests normally and has not entered a terminal failed state. If the runtime detects an unrecoverable process failure while
the listener can still respond, it returns HTTP 503 with `status=DOWN`. The probe does not test the remote XMPP server, the
current XMPP transport, storage availability, or replay completeness; ordinary failures in those dependencies are readiness
or diagnostic concerns and MUST NOT cause a liveness failure.

`/ready` reports whether the bridge can serve its event API with the documented guarantees. It returns HTTP 200 with
`status=READY` only when all of the following conditions hold:

1. The listener-start conditions in [Client-Built Presence State](#client-built-presence-state) are satisfied.
2. The current database instance has committed its first stream boundary.
3. The loss-free ingestion guarantee in [Ingestion Durability and Presence Replay](#ingestion-durability-and-presence-replay)
   remains valid.

It returns HTTP 503 with `status=NOT_READY` otherwise. Before the first stream boundary, this agrees with the event endpoint's
`NOT_READY` response. A later XMPP disconnection or reconnection attempt does not by itself change readiness: historical event
reads remain available, while operations requiring an active stream fail according to their own API contracts. Readiness MUST
NOT be restored merely because an XMPP transport reconnects if persistence or ingestion integrity is still compromised.

`BridgeStatus.state` exposes the same readiness decision through `/v1/status`: `READY` corresponds to `/ready` returning HTTP
200, and `DEGRADED` corresponds to `/ready` returning HTTP 503. This includes the initial pre-stream state and any later loss
of the ingestion guarantee. `BridgeStatus.degradedReason` is
null in the `READY` state and identifies the primary machine-readable cause in the `DEGRADED` state; its values are defined
in [openapi-schema.yaml](openapi-schema.yaml). Where
the status can still be assembled, `/v1/status` returns HTTP 200 in either state so that authenticated clients can inspect the
detailed connection and replay fields during an outage.

Docker and compatible container configurations SHOULD use `/ready` for `HEALTHCHECK`, because their single health result is
more useful when it includes readiness. Their `HEALTHCHECK` start period must accommodate storage recovery before the listener
starts. Orchestrators with separate liveness and readiness probes SHOULD use `/health` for liveness and `/ready` for readiness.
When listener startup waits for storage recovery, these orchestrators MUST gate liveness and readiness with a startup probe;
`/ready` is a suitable startup-probe endpoint when its failure threshold allows the full expected recovery duration. Otherwise,
connection failures during normal initialization could be misinterpreted as liveness failures and cause a restart loop. A
failing readiness probe alone MUST NOT be interpreted as evidence that restarting the process will repair the underlying
condition.

## Unified Event Log and Epochs

All emitted message, presence, and connection events occupy one append-only log keyed by a monotonically increasing
sequence. The log follows the bridge's committed ingestion order for a single XMPP stream, not timestamps supplied by
remote entities. MAM catch-up and live events therefore retain their actual ingestion order rather than claiming an
unavailable federated global order. Asynchronous processing MUST NOT cause independently completing jobs to reorder
emitted events.

Two epochs have deliberately different scopes:

- **`instanceEpoch`**: Identifies the persistent bridge database/log instance. It changes only when the database is
  rebuilt. Cursors contain this epoch so malformed/stale instances cannot silently alias unrelated event positions.
- **`streamEpoch`**: Identifies one logical XMPP XML stream for presence replay purposes. XEP-0198 resumption retains the
  same epoch. A fresh, non-resumed stream creates a new epoch and invalidates presence state derived from the previous
  stream.

Every event has a stable bridge-generated `eventId`. A client may use it to protect business side effects from duplicate
processing, but it MUST NOT substitute an XMPP stanza `id`, `origin-id`, or `stanza-id`, whose scope and uniqueness do
not provide a universal event identity.

Cursor behavior is defined as follows:

1. `cursor` and `start=earliest|latest|stream` are mutually exclusive and exactly one is required. A cursor is an exclusive
   lower bound. A `start` value selects the instance's initial position for `earliest`, a position immediately before the
   current stream boundary for `stream`, or the current high-water sequence for `latest`. Consequently, `start=stream`
   includes the boundary event itself. Older message records inside the selected stream range may have expired
   independently, and `start=latest` deliberately forfeits both message history and presence reconstruction.
2. Every successful HTTP 200 batch returns an opaque `nextCursor`, including empty, truncated, and epoch-reset batches.
   Rejected requests use `ErrorResponse` instead and do not include a cursor. A cursor immediately before an existing event
   remains valid even when surrounding sequence numbers are sparse.
3. An ordinary `OK` batch examines the range from its effective lower bound through either the event at which `limit` is
   reached or the current persisted high-water sequence, whichever comes first. `nextCursor` identifies the end of that
   examined range, and `coverage` is evaluated for exactly that range using the conservative gap watermark below. The
   cursor never skips retained events that have not been returned. The server advances past deleted records, but the
   response can also be `TRUNCATED` when the available metadata cannot prove the examined range complete. In particular,
   an empty truncated response MUST advance to the end of its examined range rather than return the unchanged
   lower-bound cursor. An empty response without a reset or newly reportable gap may retain its position at the
   high-water sequence.
4. Each response derives its range scan, retention-gap watermark, `nextCursor`, and `hasMore` from one consistent
   snapshot. `hasMore` reports whether retained events or an immediately reportable retention gap remain after `nextCursor`
   at that response high-water sequence. Arrival of later events after the snapshot does not retroactively change this
   value; those events remain available to the next poll.
5. When the supplied cursor belongs to another `instanceEpoch`, the old position is discarded. The server returns
   `cursorStatus=EPOCH_RESET` and, in that same HTTP 200 response, reads from the new instance's `earliest` position under
   the requested `limit`. The response's epoch fields, events, coverage, `nextCursor`, and `hasMore` all describe the new
   instance. `nextCursor` advances only over new-instance events returned or gaps reported by that response. Before
   applying the returned events, the client MUST discard state and deduplication metadata derived from the old instance.
   The reset is never silently treated as an ordinary continuation.
6. A malformed cursor or a current-epoch cursor beyond the persisted high watermark is rejected with HTTP 400.
7. Until the current database instance has committed its first stream boundary, every authenticated `/v1/events` request
   returns HTTP 503 with error code `NOT_READY`, regardless of the supplied cursor/start parameters and without long
   polling. This rule precedes cursor validation because no valid `EventsResponse.currentStreamEpoch` exists yet. The
   status endpoint remains available with `streamEpoch=null`. Once an instance has a stream boundary, a later transport
   disconnection does not by itself disable historical event reads.
8. Long polling is used only when no immediately reportable event, retention gap, or epoch reset exists. The high-water
   mark is persisted independently of retained rows so deletion of every row cannot reset event numbering.

`currentStreamEpoch` identifies the stream current at the response snapshot. It does not assert that every returned
event, or every position in the examined range, belongs to that stream. A response can therefore expose a new current
stream while returning events retained from an older stream. Each event's own `streamEpoch` and the ordered connection
lifecycle events govern event replay, as specified in [Client-Built Presence State](#client-built-presence-state).

### Retention and Event-Log Gaps

Presence and connection-lifecycle records belonging to the **current** `streamEpoch` do not use a time-to-live and are
retained in full, including raw presence XML, so clients can replay presence from the stream boundary without requiring
the bridge to understand every extension. Lifecycle records use the same stream-scoped policy because presence replay
would otherwise lose the stream continuity information needed to interpret it.

Message records and presence/lifecycle records belonging to older streams use the same configured TTL duration, but their
retention clocks have different anchors. Messages expire relative to the bridge's record-ingestion time, never a MAM delay
or another original-message timestamp. When a fresh, non-resumed stream boundary is committed, the bridge atomically marks
the preceding stream as superseded and recalculates the expiry of all presence/lifecycle records that belonged to that
stream as `supersededAt + oldStreamTtl`, where `supersededAt` is the boundary's local commit time. This recalculation occurs
exactly once for each superseded stream; it does not refresh records from streams that were already old. A temporary
disconnect followed by successful XEP-0198 resumption retains the same `streamEpoch` and does not start or recalculate an
old-stream TTL.

A fresh stream does not itself delete the preceding stream's records. The recalculated retention clock guarantees the
configured old-stream TTL as a grace period in which a lagging client can consume the preceding stream's complete
presence/lifecycle history before encountering the fresh-stream boundary. Old-stream presence remains historical data,
however; it never remains authoritative current state after the epoch changes. Clients must still reset their derived state
at `RECONNECTED_FRESH` or explicitly bootstrap at the new stream boundary.

Sequence numbers and the persisted high-water mark are never reused or rewound by cleanup. Although retention policies
differ by event class and stream ownership, deletion of any event class advances the same durable retention-gap
watermark. The event log does not retain separate message and presence/lifecycle gap-detection state.

#### Conservative Gap Watermark

The bridge does not retain per-event deletion tombstones. Instead, the durable event state contains one monotonically
increasing retention-gap watermark covering every event class. The watermark is the greatest sequence number of any
event deleted by retention cleanup. It starts before the first sequence number, advances whenever cleanup deletes an
event with a higher sequence number, and never rewinds when older records are deleted later. Each cleanup transaction
MUST delete event payloads and commit the resulting watermark update atomically; a crash MUST NOT leave deleted payloads
whose required watermark advance was not also committed. Only this constant-size watermark is required, not an unbounded
history of deleted sequence numbers or per-class watermarks.

Let `H` be the persisted high-water sequence, `L` the request cursor's exclusive sequence lower bound, and `W` the
retention-gap watermark, all from one response snapshot. If `L >= H`, no sequence interval is examined: coverage is
`COMPLETE`, `nextCursor` is the high-water position, and `hasMore` is false. If `L < H`, the batch examines `(L, E]`,
where `E` is either the sequence of the retained event at which `limit` is reached or `H` when that limit is not reached.
This is an examined sequence interval even when no retained rows are returned. Coverage for every such interval is
determined independently of the returned `events` array length:

- If `L >= W`, coverage is `COMPLETE`. Every event ever deleted by retention has a sequence no greater than `W`, so no
  such deleted event can occur after `L`. Sparse sequence values that never contained an event do not create a gap.
- If `L < W`, coverage is `TRUNCATED`, even when no deleted event actually falls within `(L, E]`. In this case the
  bounded metadata cannot prove the range complete or identify the affected event class. `TRUNCATED` therefore means
  either observed loss or conservative uncertainty; clients MUST NOT interpret it as proof that a particular event was
  deleted.

This rule is deliberately conservative for old ranges. For example, if cleanup has only deleted message sequence 100,
coverage for a non-empty range starting at sequence 90 is `TRUNCATED`, even when that range ends at sequence 95. A range
starting at sequence 100 can be `COMPLETE` because sequence 100 is an exclusive lower bound. Deletion of a presence or
connection-lifecycle record follows the same rule and produces the same undifferentiated status.

A response that starts below the watermark may still return every retained event in its examined range; it simply marks
`coverage=TRUNCATED`. It MUST NOT skip retained events merely to escape the uncertain range. An empty truncated response
advances to the response's high-water end, after which a subsequent empty range can be complete. `hasMore` also accounts
for an immediately reportable uncertain range: when the next cursor is below both the snapshot high-water and the
watermark, the next poll can immediately report `TRUNCATED` even if no retained event is available.

The current design assumes effectively unbounded durable storage. Presence and connection-lifecycle records of the current
stream are retained in full without a replay-record limit, and no controlled rotation exists; the used-identifier registry in
[IQ Handling](#iq-handling) is likewise unbounded. Resource-bounding mechanisms are deferred to [99-TODO.md](99-TODO.md):
an aggregate durable-storage byte budget with a deterministic admission gate, replay-record limits, a controlled
stream-rotation lifecycle, and the accompanying error codes and readiness conditions.

Poll responses expose only this combined completeness signal. `TRUNCATED` tells the client that retained history in the
examined range is not proven complete; it does not identify which messages, presence records, or lifecycle records are
missing, and the event-log API provides no mechanism to recover deleted data. Returned events remain valid observations
and MUST NOT be discarded merely because the batch is truncated. During ordinary continuation within the same
`instanceEpoch`, the client should preserve whatever message history it has, record the gap according to its own
durability and presentation policy, and continue from `nextCursor`; this does not weaken the old-instance discard
required by `EPOCH_RESET`. A truncated result does not by itself prove that actual loss occurred in that exact range or
that the client was too slow, because the watermark comparison is deliberately conservative and cold starts may
deliberately select old ranges.

A client that has already bootstrapped the current stream and whose cursor advances monotonically within that stream can
infer from the current-stream retention guarantee that only message expiry can produce a retention gap there during
normal operation. This is not a general class-specific guarantee for arbitrary `start=earliest` replay or for a response
that still examines older-stream events. Clients MUST NOT use `coverage` to relabel or discard events based on their
class. The status endpoint's `presenceReplay` field remains a separate whole-current-stream indicator: it describes
whether every presence and connection-lifecycle record required for full replay from the current stream boundary remains
available, whereas per-request `coverage` describes only the examined cursor range.

## Ingestion Durability and Presence Replay

For every accepted inbound presence, the bridge commits an immutable raw event before waking pollers. The current stream
boundary precedes all presence from that stream. No sampling, bridge-side coalescing, or field-limited decoding may silently
remove current-stream presence from the replay log. Persistence failures must invalidate the completeness/readiness
guarantee rather than being hidden behind a partially healthy event stream. Internal XEP handlers may retain protocol
state they require, but no HTTP-facing presence snapshot participates in this commit path in the base API.

Complete replay is scoped to what the bridge observed and accepted within a named stream. It is not a claim that the
XMPP network replays presence missed by the bridge during a non-resumed disconnect. For an accepted message or presence
observation, XEP-0198 acknowledgement is considered handled only after the bridge has accepted durable responsibility
for the corresponding event.

### Inbound XML Admission

The completeness guarantees apply to stanzas accepted at this admission step. Every inbound XML stanza is untrusted input,
including ordinary messages, presence, IQ stanzas, and MAM results reconstructed as stanzas. The
DTD, entity-resolution, local-file, auxiliary-network, and inclusion prohibitions in
[Raw XML Validation and Security](#raw-xml-validation-and-security) apply to all inbound XML as well as HTTP-supplied
raw XML.

The configured inbound XML resource policy limits individual raw stanza bytes, nesting depth, attribute counts, and
extension counts. The bridge MUST enforce these limits while reading or parsing, before full materialization, durable
persistence, or protocol side effects. A violating stanza is rejected without producing a partial event. Where XMPP
permits a stanza error response, the bridge returns an appropriate condition such as `resource-constraint` or
`bad-request`; it MUST NOT generate an error response to an incoming stanza of type `error`. If the violation prevents
safe framing or stream continuation, the bridge closes the stream with an appropriate stream error and does not attempt
resumption. A rejected stanza MUST NOT be acknowledged as a durably accepted event. It may count as stream-management
handled only after the required rejection response is issued; if the stream is closed, no further acknowledgement is sent.

The bridge MUST commit the complete raw stanza XML together with every accepted inbound message and presence event and
retain it for as long as that event is retained. No separate configuration disables raw storage or allows a lower raw
retention period. `includeRaw=true` controls whether the retained raw XML is included in the response; it does not affect
storage or retention. Typed core fields coexist with extension payloads. Unrecognized extension elements remain available
as raw element XML; the bridge MUST NOT discard data merely because no codec exists for its namespace.

The bridge MUST NOT advertise or negotiate an extension's incremental synchronization behavior without implementing
its associated state machine. Forwarding an unknown XML element does not imply support for the extension's semantics.
XEP-0311 and XEP-0436, for example, use presence deltas with version/session state but provide full-state reset
fallbacks; such negotiation is not enabled by transparent raw passthrough alone.

## Initial Presence Bootstrap

The configured `initialPresenceMode` determines who sends the first available broadcast presence on the initial stream
and after every fresh, non-resumed reconnection. The default is `BRIDGE`; `/v1/status.initialPresenceMode` exposes the
effective value so downstream clients do not need to duplicate deployment configuration.

Stream send acceptance is separate from event-service readiness. After a stream boundary is committed but before the send gate
defined below opens, HTTP-initiated message, presence, raw-stanza, IQ, and roster-read operations MUST fail with HTTP 503 and
`XMPP_STREAM_BOOTSTRAPPING`; they MUST NOT queue an XMPP write across the gate. This state does not close the historical event
API or independently change `/ready`.

### Outbound HTTP Admission

After the send gate opens, an HTTP send request is accepted onto one specific active stream through an irreversible
admission step serialized with stream transitions:

1. The bridge validates the current `streamEpoch`, send gate, and outbound path availability for the request's target
   stream. If the gate is still bootstrapping, the request fails with `XMPP_STREAM_BOOTSTRAPPING`; if no active stream or
   transport closed first, it fails with `XMPP_DISCONNECTED`. These failures return HTTP 503 before admission.
2. Admission transfers the stanza to that stream's ordered outbound path with responsibility for attempting the wire
   handoff and, when XEP-0198 is active, retaining it in that logical stream's acknowledgement buffer. The bridge MUST NOT
   return HTTP 202 until this transfer commits.
3. Once admitted, a later `streamEpoch` change MUST NOT cancel the operation through an epoch revalidation check. The
   operation remains attached to its original stream and is never copied into a fresh stream.
4. If the original stream loses connectivity after admission, normal XEP-0198 resumption or transport-failure semantics
   apply. A later failure to obtain remote delivery remains ordinary delivery uncertainty observable through connection
   lifecycle events, not silent bridge-side cancellation of an accepted task.

Internal bootstrap tasks, including preparation of initial presence before the gate opens, are not HTTP-admitted operations.
They carry their originating `streamEpoch` and MUST revalidate it immediately before transmission; a stale internal task is
cancelled or failed without writing into a fresh stream. The 202 response schema identifies the admitting `streamEpoch`, so
a caller can distinguish a late response for an old logical stream from acceptance on its replacement.

### Roster Bootstrap

During required protocol-state preparation on every fresh, non-resumed stream and before opening the send gate, the bridge
performs a roster get and establishes its in-memory current roster view. Roster pushes received after that authorization are
authenticated, applied, and acknowledged internally. The roster get occurs before any `BRIDGE` initial presence. If roster
retrieval fails, the send gate remains closed and the connection follows the ordinary connection-failure policy. When
`CLIENT` mode opens the gate, the roster bootstrap is already complete even though the bridge has not sent initial presence.

A successful XEP-0198 resumption retains the existing interested-resource session and roster view, so the bridge does not
repeat the roster get; the server delivers roster changes after resumption as defined by XEP-0198. The gate opens only after
resumption processing has restored the ordered outbound path.

An explicit `GET /v1/roster` performs a separate authoritative roster get through the same outbound IQ correlation rules.
It is read-only with respect to roster contents, but it is still an XMPP IQ exchange and a roster-get resource
is an interested resource under RFC 6121 §2.2. Because the base API already performs roster bootstrap before its send gate
opens, this HTTP read does not create a new push-interest transition in normal operation.

- **`BRIDGE`**: After committing the `CONNECTED` or `RECONNECTED_FRESH` stream boundary and preparing service-discovery,
  XEP-0115 capability state, and roster bootstrap, the bridge submits initial available presence with no `to` address to the
  stream's ordered XMPP outbound path. Only after that path accepts the initial-presence handoff does the bridge open the
  HTTP send gate. Every subsequently admitted HTTP operation is therefore serialized after initial presence. If the handoff
  fails, the gate remains closed and the connection follows the ordinary connection-failure policy.
- **`CLIENT`**: The bridge does not send initial presence as part of connection establishment. It opens the send gate after
  preparing the stream's required protocol state, including roster bootstrap, and continues to emit connection lifecycle
  events. A downstream client that wants the account to become available MUST observe the applicable boundary event and call
  `/v1/presence` with `type=AVAILABLE` and no `to` after the gate opens. Until it does so, `start=stream` replay remains a
  complete record of actual bridge observations, but it does not imply that the server has broadcast presence or sent
  contact probes.

A successful XEP-0198 resumption retains the existing `streamEpoch` and server-side presence state, so neither mode sends
initial presence for that transition. Automatic behavior is confined to the selected fresh-stream bootstrap policy.

## Client-Built Presence State

The base API does not provide a presence snapshot endpoint. A client requiring current presence instead paginates the
unified event stream from `start=stream`, applies events in order, persists its resulting state and cursor, and then
continues with ordinary incremental polling. Because raw presence is complete for the current stream, this replay also
lets the client apply extensions unknown to the bridge rather than relying on the bridge's supported projection fields.

Normal availability presence replaces the complete resource state keyed by Full JID; repeated application of the same
event therefore has the same reduction result. Subscriptions remain events rather than being conflated with contact
availability; current subscription relations belong to roster state.

A fresh stream invalidates presence state derived from the previous stream regardless of whether coverage is
`COMPLETE` or `TRUNCATED`. Within the same `instanceEpoch`, this transition does not itself invalidate message history.
Upon observing a fresh-stream boundary, the client MUST preserve the message history it chooses to retain, discard the
old stream's derived presence state, and rebuild from the new boundary. A changed response `currentStreamEpoch` may
be used as an early indication to invalidate that derived state, but it does not authorize skipping retained events or
relabeling every event in the batch as belonging to the new stream. The client continues in event order, treats old-stream
presence only as historical data, and applies presence to the rebuilt current state only from the new stream boundary
and later events whose own `streamEpoch` matches the new stream.

Ordinary IM presence has no equivalent global completion marker, so replay completion means the client has caught up
with the bridge's retained observation log, not that every federated server has answered every probe. Choosing
`start=latest` is an explicit decision to forgo both message history and presence reconstruction, not a shortcut for
obtaining current presence.

A bridge-maintained snapshot would reduce startup replay work but would add a second state representation, an atomic
snapshot/cursor contract, and fresh-stream invalidation semantics. It is deferred as an optional QoL feature (see
[99-TODO.md](99-TODO.md)). The bridge's HTTP listener still starts only after storage recovery and required XMPP protocol
handlers are ready to ingest events without loss; it does not
wait for a client-facing presence projection or a remote-probe warm-up period. Event polling before the first stream
boundary follows the `NOT_READY` rule in [Unified Event Log and Epochs](#unified-event-log-and-epochs).

## IQ Handling

Protocol infrastructure is owned by the XMPP layer:

- Incoming IQ `result` and `error` stanzas are correlated with bridge-initiated requests using the protocol identifiers.
- Roster pushes are authenticated, applied, and acknowledged internally.
- XEP-0199 ping and XEP-0030 discovery receive direct replies.
- Unsupported inbound IQ `get`/`set` requests receive `feature-not-implemented` or another appropriate XMPP error. They
  are not silently ignored and are not persisted as indefinitely pending HTTP work.

The generic outbound IQ endpoint accepts exactly one request payload child, creates an XMPP identifier when absent,
and waits synchronously for the matching result/error or the configured timeout. A timeout does not prove that a remote
`set` was not applied. Arbitrary retry and idempotency semantics belong to the invoked XEP and its downstream caller.
A timeout response carries the effective request identifier and `streamEpoch` so the caller can reconcile the uncertain
operation and distinguish it from requests on another logical stream.

All internal and HTTP-initiated outbound IQ requests share one atomic correlation and used-identifier registry scoped to
the current logical XMPP stream. An identifier is reserved before transmission and MUST NOT be reused within that stream,
including after a result, error, or timeout. A caller-supplied identifier used by any earlier request in the current
stream is therefore rejected before transmission with HTTP 400 and `DUPLICATE_IQ_ID`; it MUST NOT replace or join an
active or tombstoned entry. Bridge-generated identifiers follow the same no-reuse rule.

The registry has no configured capacity in the current design; resource bounding is deferred to [99-TODO.md](99-TODO.md).
The bridge MUST NOT evict completed or timed-out tombstones, or skip the
no-reuse rule, to admit another request within the same stream. The old registry is discarded only when its stream is
abandoned after all pending HTTP waiters have been resolved.

A successful result/error match atomically resolves exactly one active correlation into a completed tombstone. Timeout
handling atomically resolves the active correlation into a timed-out tombstone when it wins the race with a response, after
which it returns HTTP 504, error code `IQ_TIMEOUT`, the effective identifier, and the `streamEpoch`. Completed and
timed-out tombstones retain only correlation-safety metadata and keep late or duplicate responses from completing a
later request that supplies the same identifier.

Correlation MUST validate the identifier, the `result` or `error` type, and the responder address against the expected
reply rules for the request target. Address validation includes the legal cases where `to` or `from` is omitted and
where a request addressed to a bare JID is answered by a full JID resource. Matching only the identifier is forbidden.
An unmatched, misaddressed, late, or duplicate response MUST NOT complete another request and MUST NOT trigger another IQ
response.

A temporary disconnect does not migrate correlations to another stream. Pending HTTP requests may continue waiting until
their configured timeout while resumption is attempted. Successful XEP-0198 resumption retains the same registry because
it is the same logical stream and restores any still-active requests through the stream-management outbound path. A fresh,
non-resumed stream fails all requests still pending from the old
stream with HTTP 503 and `XMPP_DISCONNECTED`, including each request's effective identifier and old `streamEpoch` in the
typed response before discarding only that old stream's correlation state. A request rejected before identifier
reservation has no such identity and returns a null identifier/epoch context. The fresh stream starts with an empty
used-identifier registry, and no response from an old stream can be correlated into it.

## Raw XML Validation and Security

The secure parsing requirements in this section apply to all untrusted XML handled by the bridge. That includes inbound
wire XML and recovered MAM payloads, and every HTTP-supplied raw XML field: outbound message and presence extensions,
generic IQ `payloadXml`, and the complete raw-stanza endpoint.
The HTTP fields remain untrusted even though the HTTP caller is authenticated.

For all such XML, the bridge MUST reject DTDs and non-predefined entity declarations. It MUST NOT resolve internal or
external entities, read local files, make auxiliary network requests, or process XML inclusion mechanisms such as
XInclude. Standard XML entities defined without a declaration, such as `&amp;`, remain available.

For HTTP-supplied XML, the configured outbound XML security policy limits aggregate request bytes, individual XML size,
nesting depth, attribute counts, and extension counts. Multiple extensions in one request share the same aggregate
budget rather than receiving independent full allowances. Violations return HTTP 400 before any XMPP stanza is sent.
The separate inbound stanza limits are defined in [Ingestion Durability and Presence
Replay](#ingestion-durability-and-presence-replay). Raw XML verbosity controls on responses do not relax these outbound
validation requirements.

### Typed-Stanza Reserved Elements

The `extensions` items accepted by the typed `/v1/messages` and `/v1/presence` endpoints contain only elements that are not
owned by the typed request or its bridge-controlled send pipeline. After secure XML parsing, the bridge determines every
element's expanded namespace/local-name pair in the exact namespace context in which it will be serialized. Omitting a namespace
declaration or relying on default-namespace inheritance MUST NOT bypass these checks. A reserved element causes HTTP 400 before
any XMPP stanza is sent.

The reserved elements are:

- **Typed messages**: `body` in the stanza content namespace (normally `jabber:client`) and `origin-id` in `urn:xmpp:sid:0`.
- **Typed presence**: `show`, `status`, and `priority` in the stanza content namespace, plus `x` in
  `http://jabber.org/protocol/muc`. The typed presence API exposes no MUC join field, so this element has no accepted
  typed channel and is always rejected; the raw-stanza endpoint remains the passthrough path.

Unreserved protocol elements, including message `subject` and `thread`, remain representable as raw extensions. A caller that
needs complete control over reserved elements uses the complete raw-stanza endpoint instead. That endpoint does not provide the
typed endpoints' field-combination validation; the caller is responsible for the exact wire-level payloads.

## Pass-Through and Client Responsibilities

- **Verbatim message identifiers**: Expose `id`, `originId`, and `stanzaIds` rather than inventing a single synthetic
  chat-scoped ID. Downstream selects the correct identifier scope per reference context (see
  [10-XMPP-Roadmap.md](10-XMPP-Roadmap.md)).
- **Polymorphic messages**: A message stanza may carry a body together with non-body extensions (for example delayed
  delivery stamps and processing hints), or none of them. Keep all observations in one MessageEvent and dispatch by
  present payloads rather than assuming every message represents standalone text.
- **Subscription workflows**: Presence history establishes what was observed at a past point. A historical `subscribed`
  event is not proof that the relation still holds; roster state answers current subscription questions.
- **Replay and exactly-once effects**: Cursor replay provides duplicate-prone, at-least-once consumption within retained
  coverage; it does not by itself make downstream business effects exactly once. Clients should commit effects and
  checkpoints atomically where possible and use stable `eventId` values or application identifiers to guard side
  effects. A remote IQ retry with a new stanza ID is likewise a new protocol request.
