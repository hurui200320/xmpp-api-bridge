# NATS Request/Response Operations

This document defines the synchronous operations for which the bridge consumes a Core NATS request and returns a response.
These operations include outbound messages and presence, raw stanzas, business-level IQ, authoritative roster reads, and
runtime inspection. Inbound event production and JetStream ownership are defined in
[20-NATS-Producer.md](20-NATS-Producer.md). Exact payload structures are defined in [nats-schema.yaml](nats-schema.yaml).

## Online RPC Boundary

The RPC API models XMPP-native operations for the same single logical downstream described in
[00-Intro.md](00-Intro.md). It uses [Core NATS request/reply](https://docs.nats.io/concepts/request-reply), not
JetStream-backed command queues.

Every request is handled only while the bridge process and its NATS connection are available. Requests are not queued
until bridge restart. If no responder is available, the NATS client receives its normal no-responder or connection
failure. A client-side request timeout also fails only that wait; it does not cancel an operation that the bridge already
admitted and does not prove that a remote XMPP `set` was not applied.

Callers MUST NOT implement automatic replay of a timed-out operation unless the invoked XEP supplies safe retry or
idempotency semantics. Persistent offline commands, durable result correlation, and application-level command
idempotency are deliberately outside the base contract.

Multiple physical processes belonging to the one logical downstream MAY invoke the same RPC subjects. Their requests
share the bridge's one XMPP account and ordered outbound path. Multiple bridge responders for one account remain invalid;
adding a NATS queue group would distribute requests between competing XMPP clients rather than enforce the required
single-account ownership.

## Subject and Payload Model

The configured `bridgeId` follows the same token rule as [20-NATS-Producer.md](20-NATS-Producer.md). The bridge subscribes
to the following subjects under `xmpp.v1.rpc.<bridgeId>.`:

| Subject suffix | Request payload | Successful `result` payload |
| --- | --- | --- |
| `message.send` | `SendMessageRequest` | `SendAccepted` |
| `presence.send` | `SendPresenceRequest` | `SendAccepted` |
| `stanza.send` | `RawStanzaRequest` | `SendAccepted` |
| `iq.send` | `SendIqRequest` | `IqResponse` |
| `roster.get` | `RosterRequest` | `Roster` |
| `status.get` | `EmptyObject` | `BridgeStatus` |

Request and reply bodies are UTF-8 JSON. NATS headers and the request inbox provide transport correlation; callers do
not choose a reply subject in the JSON payload. `nats-py request()` creates this reply inbox automatically. The bridge
MUST verify that an inbound command has a non-empty NATS reply subject before payload validation or any XMPP side
effect. A plain fire-and-forget publication without that inbox is not an RPC call and is rejected without executing the
requested operation.

Payload validation follows `nats-schema.yaml`, including rejection of unknown request object fields where the schema
sets `additionalProperties=false`.

Authentication, transport encryption, publish permission, subscribe permission, and stream-management permission are
NATS deployment concerns. The bridge does not add a second bearer-token protocol inside JSON. Authorization MUST allow
the logical downstream to call only its bridge's RPC subjects and consume only its event stream. It MUST prevent a
downstream from publishing forged events into the bridge's event subjects. The bridge's own credentials permit event
publication, RPC subscription, and read-only `STREAM.INFO` access to its expected stream; they do not grant stream
mutation or unrelated stream/account administration.

## Reply Envelope and API Errors

Every operation that the bridge answers uses the `RpcReply` envelope:

- `status=OK` carries the operation-specific `result` listed above.
- `status=ERROR` carries an `ApiError` in `error`, with stable `code`, human-readable `message`, and nullable structured
  `details`.

A remote XMPP stanza error is not necessarily an RPC error. In particular, a completed IQ exchange whose remote peer
returned `<iq type="error">` produces `status=OK` and an `IqResponse` with `type=ERROR`. By contrast, validation failure,
local admission failure, an IQ timeout, and internal bridge failure produce `status=ERROR`.

Common machine-readable error codes include:

| Code | Meaning |
| --- | --- |
| `BAD_REQUEST` | JSON/schema validation, field-combination validation, or raw XML validation failed before XMPP transmission |
| `NOT_READY` | The bridge has not completed the startup conditions required by the requested operation |
| `XMPP_STREAM_BOOTSTRAPPING` | The current stream exists but its outbound send gate is still closed |
| `XMPP_DISCONNECTED` | No active outbound stream is available, or a fresh stream invalidated the identified pending operation |
| `EMPTY_MESSAGE` | A typed message has neither an acceptable body nor an extension |
| `DUPLICATE_IQ_ID` | A caller-supplied XMPP IQ identifier was already used in the current logical stream |
| `IQ_ERROR` | A specialized operation could not complete its own required IQ exchange |
| `IQ_TIMEOUT` | No matching IQ result or error arrived before the requested deadline |
| `INTERNAL_ERROR` | An unexpected bridge failure prevented a typed successful result |

Error `details` carries the operation-specific context. For `IQ_TIMEOUT`, it includes non-null `id` and `streamEpoch`.
For `XMPP_DISCONNECTED` while failing an already reserved IQ, those fields are also non-null; failure before identifier
reservation represents both as null. Clients MUST use this context for reconciliation instead of inferring remote
non-execution from an error code.

Core NATS transport errors are not wrapped as synthetic bridge replies. A no-responder error, connection loss, or local
NATS client timeout therefore remains distinguishable from a bridge-generated `IQ_TIMEOUT`. The caller-side timeout for
`iq.send` and `roster.get` MUST exceed the requested XMPP `timeoutSeconds` plus enough transport margin to receive the
bridge's typed timeout result.

## Message, Presence, and Raw-Stanza Submission

A successful `message.send`, `presence.send`, or `stanza.send` returns `SendAccepted`. It confirms irreversible admission
to the identified active stream's ordered outbound path. It is not a remote delivery receipt, MAM archive confirmation,
or proof that presence was accepted by every contact server.

### Outbound Admission

After startup opens the send gate, every request passes through one admission step serialized with XMPP stream
transitions:

1. Validate that the request targets the current active `streamEpoch`, that the send gate is open, and that the ordered
   outbound path is available. Bootstrap or disconnection failures occur before admission and return `status=ERROR`.
2. Transfer the stanza to that stream's ordered outbound path. The transfer includes responsibility for attempting the
   wire handoff and, when XEP-0198 is active, retaining it in that logical stream's acknowledgement buffer.
3. Return `status=OK` only after the transfer is complete. `SendAccepted` records `acceptedAt`, the admitting
   `streamEpoch`, `rootStanzaId`, and `originId`.
4. A later stream transition MUST NOT cancel an already admitted operation merely by discovering a newer epoch. The
   operation remains attached to its original logical stream and is never copied into a fresh stream.
5. Later loss of remote-delivery certainty follows XEP-0198 resumption or transport-failure behavior and is observable
   through connection lifecycle events. It is not silently rewritten as a pre-admission failure.

Internal bootstrap tasks carry their originating `streamEpoch` but are not downstream-admitted. They revalidate that
epoch immediately before transmission. A stale internal task is cancelled or failed without writing into a replacement
stream.

### Typed Message Rules

The typed message path requires an explicit destination. A `to`-less message, which RFC 6121 section 8.5.1 would let
the server handle on behalf of the sender's bare JID, is a schema violation that returns `BAD_REQUEST`; callers that
need that behavior use `stanza.send`.

`SendMessageRequest` preserves every requested body and language variant in array order. Multiple bodies MUST have
non-null language tags that are distinct under case-insensitive BCP 47 comparison; a violation returns `BAD_REQUEST`
before transmission. A single body MAY have `lang=null`.

An empty `bodies` array represents an extension-only stanza. A request with no extension MUST contain at least one
non-empty body; otherwise the bridge returns `EMPTY_MESSAGE`. Empty body text is allowed when at least one unreserved
extension is present.

The bridge emits exactly one XEP-0359 `origin-id` for every typed message, using the caller's non-null `originId` or a
bridge-generated identifier. The raw-stanza operation is the only message submission path that permits omitting it.

### Typed Presence Rules

`show` and `priority` are valid only for `AVAILABLE` presence. A destination is required for directed presence and for
`SUBSCRIBE`, `SUBSCRIBED`, `UNSUBSCRIBE`, and `UNSUBSCRIBED`. Multiple statuses MUST have non-null language tags that
are distinct under case-insensitive BCP 47 comparison; a violation returns `BAD_REQUEST` before transmission. A single
status MAY have `lang=null`.

Subscription operations request or change presence-subscription state; they do not directly delete a roster item. Roster
removal uses the appropriate roster-set IQ through `iq.send`. A successful admission response does not assert the final
subscription relation. Clients use factual presence events and an authoritative roster read to observe subsequent state.

### Raw-Stanza Escape Hatch

`RawStanzaRequest.xml` contains exactly one complete outbound `message` or `presence` root. The bridge validates and
normalizes it, applies account-origin routing, and rejects IQ roots so generic IQ correlation cannot be bypassed.

The raw operation does not apply the typed requests' field-combination rules and does not reserve their projection-owned
children. The caller controls the exact wire payload. Sending raw extension XML does not opt the bridge into an
extension's incremental synchronization state machine.

## Initial Presence Bootstrap

The configured `initialPresenceMode` determines who submits the first available broadcast presence after each fresh,
non-resumed XMPP stream. `BridgeStatus.initialPresenceMode` exposes the effective deployment value so the downstream does
not duplicate configuration.

Stream creation and event-service readiness precede opening the outbound send gate. After the stream boundary receives
its `PubAck` but before the gate opens, all downstream message, presence, raw-stanza, IQ, and roster-read operations fail
with `XMPP_STREAM_BOOTSTRAPPING`. They are not queued across this gate. Readiness and send-admission state are therefore
related but distinct.

The `BRIDGE` and `CLIENT` modes are:

- **`BRIDGE`**: the bridge prepares service discovery, entity capabilities, and the roster, then submits initial
  available presence to the ordered outbound path. Only after that handoff succeeds does it open the downstream send
  gate. Every admitted operation is serialized after initial presence.
- **`CLIENT`**: the bridge performs the same required protocol preparation without sending initial available presence.
  Once the send gate opens, the downstream observes the boundary and calls `presence.send` with `AVAILABLE` and no `to`.
  Until then, event observations do not imply that the account server has broadcast availability or sent contact probes.

Successful XEP-0198 resumption retains the logical stream and existing server-side presence state, so neither mode sends
initial presence for that transition.

### Roster Bootstrap

Before opening the send gate on a fresh stream, the bridge performs a roster get, creates its in-memory current roster
view, and installs authenticated roster-push handling. Roster retrieval failure keeps the gate closed and follows the
ordinary connection-failure policy. Bridge-generated initial presence, when enabled, occurs only after roster bootstrap.

Successful resumption retains the interested-resource session and roster view. The send gate opens after resumption
restores the ordered outbound path without another roster get.

`roster.get` performs a separate authoritative roster IQ exchange. It is read-only for roster contents but still creates
no new interested-resource transition during ordinary operation because bootstrap already made the bridge interested.
Its response reflects current roster state rather than historical presence observations. If server-supported roster
versioning is available, `Roster.version` remains opaque.

## IQ Handling

The XMPP layer owns protocol IQ exchanges:

- incoming `result` and `error` stanzas are correlated with bridge-initiated requests;
- roster pushes are authenticated, applied, and acknowledged internally;
- XEP-0199 ping and XEP-0030 discovery are answered directly;
- unsupported inbound IQ `get` and `set` receive an appropriate XMPP error rather than being routed to the logical
  downstream or the ordinary event stream.

`iq.send` accepts one payload child for an outbound IQ `get` or `set`, creates an XMPP identifier when absent, reserves
it, transmits the request, and waits for the matching result, error, or requested deadline.

All internal and downstream-initiated IQ requests share one atomic correlation and used-identifier registry scoped to the
current logical XMPP stream. An identifier is reserved before transmission and is never reused within that stream,
including after a result, error, or timeout. Reusing a caller-supplied identifier fails before transmission with
`DUPLICATE_IQ_ID`; it cannot replace or join an active or completed entry.

A successful result/error match atomically resolves exactly one active correlation into a completed tombstone. Timeout
handling atomically moves the active correlation into a timed-out tombstone if it wins the race with response matching.
Completed and timed-out tombstones retain correlation-safety metadata so a late or duplicate response cannot complete a
later request. The tombstones are not evicted during the stream's lifetime.

Correlation validates the identifier, the `result` or `error` type, and the responder address against the target's legal
reply rules. Address validation includes omitted `to` or `from` attributes and a full-JID response to a request addressed
to a bare JID. Matching only the identifier is forbidden. An unmatched, misaddressed, late, or duplicate response neither
resolves another request nor triggers another IQ response.

On a C2S stream, an omitted reply `to` denotes the bound resource; an explicit `to` must name the requesting full or
bare JID. A reply to a full-JID target must come from that exact resource. A bare-JID target can reply from the bare JID
or a resource of that JID. A domain target replies from that domain. For the connected server, allow an omitted `from`
or a reply on behalf of the requesting account (its bare JID) when the request targets that server, the client's own
bare JID, or omits `to`. Omission from a peer reply is not evidence that the peer answered. The wrapper applies the
same registry to the library's ping, discovery and binding requests; before binding, requests addressed implicitly to
the server use the requested account for the same address checks. The binding result itself supplies the bound JID.

A temporary disconnect does not migrate correlations to another XMPP stream. Pending RPC waiters can remain pending
while resumption is attempted, subject to their existing XMPP deadline. Successful resumption keeps the same registry
and restores active requests through the stream-management outbound path. A fresh stream fails every pending old-stream
request with `XMPP_DISCONNECTED`, including `id` and old `streamEpoch` in error details, before discarding that old
correlation state. The fresh stream starts with an empty used-identifier registry.

While the wrapper only supports fresh connections, closing a stream settles its pending IQs immediately. Caller
cancellation also removes the active correlation and deadline, while keeping the identifier reserved. Keepalive loss
detection belongs to
[10-XMPP-Roadmap.md, Phase 0](10-XMPP-Roadmap.md#phase-0-connection-capability-discovery-and-stream-reliability).

A timeout does not prove that an addressed entity did not apply an IQ `set`. Generic retry and idempotency behavior belongs
to the invoked XEP and downstream application.

## Runtime Status and Diagnostics

`status.get` returns one `BridgeStatus` snapshot through the authenticated Core NATS interface. It complements the
unauthenticated HTTP probes; it does not duplicate their transport or replace their orchestrator role.

`BridgeStatus.state` exposes exactly the readiness decision defined in [40-Health-Probe.md](40-Health-Probe.md): `READY`
corresponds to HTTP 200 from `/ready`, and `DEGRADED` corresponds to HTTP 503 with `NOT_READY`. `degradedReason` is null
while ready and otherwise identifies the primary stable cause. Base values are `AWAITING_FIRST_STREAM`,
`NATS_UNAVAILABLE`, `INGESTION_DELIVERY_FAILURE`, `STARTUP_FAILURE`, and `SHUTTING_DOWN`. State precedence and recovery
are owned by [40-Health-Probe.md, State Transitions](40-Health-Probe.md#state-transitions). `streamEpoch` is null until
the first stream boundary receives `PubAck`.

A broker or NATS transport failure can make `status.get` unavailable even while the local HTTP `/health` endpoint remains
responsive and reports `UP`. Callers must not turn that RPC unavailability into a synthetic BridgeStatus payload.

`BridgeStatus.xmppState` describes transport activity independently of readiness:

- `DISCONNECTED` applies when no stream is established and no connection attempt is in flight, including after
  transport loss, before the first connection attempt, and whenever no automatic attempt is currently scheduled;
- `RECONNECTING` applies while a connection or reconnection attempt is in flight, up to successful stream
  establishment or another terminal disconnect;
- `CONNECTED` applies while the XMPP stream is established. Whether establishment resumed the previous logical stream
  or created a fresh one is observable only through `ConnectionEvent`; the status enum does not collapse those cases
  into a synthetic persistent `RESUMED` value.

Container and orchestrator probe behavior, including the reason liveness does not depend on NATS or XMPP, is defined only
in [40-Health-Probe.md](40-Health-Probe.md).

## Shared Raw XML Validation and Security

These requirements apply to inbound wire XML, recovered MAM payloads, and every outbound XML field accepted through RPC.
The NATS caller is untrusted even when the NATS account is authenticated.

The bridge MUST reject DTDs and non-predefined entity declarations. It MUST NOT resolve internal or external entities,
read local files, make auxiliary network requests, or process inclusion mechanisms such as XInclude. Standard predefined
XML entities such as `&amp;` remain valid without a declaration.

The configured outbound policy limits aggregate RPC request bytes, individual XML size, nesting depth, attribute counts,
and extension counts. Multiple extensions in one send request share the same aggregate budget. The bridge rejects a
violation with `BAD_REQUEST` before transmitting any XMPP stanza. The NATS maximum payload and JSON body budget MUST be
configured consistently with these limits.

Inbound stanza limits and the corresponding XMPP rejection behavior are owned by
[20-NATS-Producer.md, Inbound XML Admission](20-NATS-Producer.md#inbound-xml-admission).

### Typed-Stanza Reserved Elements

Typed message and presence extensions contain only children not owned by the typed request or its bridge-controlled send
pipeline. After secure parsing, the bridge compares expanded namespace/local-name pairs in the exact namespace context
in which they will be serialized. Omitted declarations or inherited default namespaces MUST NOT bypass the checks.

Reserved elements are:

- **Typed messages**: `body` in the stanza content namespace, normally `jabber:client`, and `origin-id` in
  `urn:xmpp:sid:0`.
- **Typed presence**: `show`, `status`, and `priority` in the stanza content namespace, plus `x` in
  `http://jabber.org/protocol/muc` until the MUC API explicitly owns that projection.

A reserved child causes `BAD_REQUEST`. Callers needing complete control over such children use `stanza.send` where the
stanza type permits it. Unreserved elements such as message `subject` and `thread` remain representable as raw
extensions.

## Client Responsibilities

- Select NATS request timeouts that accommodate the bridge's XMPP deadline, and do not interpret transport timeout as
  remote non-execution.
- Preserve every decoded body or status language variant and use raw XML when exact unknown-extension behavior matters.
- Treat IQ `result` and remote IQ `error` as completed protocol exchanges, not as transport failures.
- Observe `streamEpoch` in accepted responses and connection events when reconciling late or uncertain operations.
- Implement application idempotency for any side effect that cannot tolerate duplicate request submission.
