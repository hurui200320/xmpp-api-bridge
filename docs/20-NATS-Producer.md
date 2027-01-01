# NATS Event Producer

This document defines how the bridge publishes inbound XMPP observations and connection lifecycle changes to NATS
JetStream. It owns event ordering, publication acknowledgement, event identity, and the boundary between bridge and
downstream durability responsibilities. Outbound operations initiated by the downstream are defined in
[30-NATS-RPC.md](30-NATS-RPC.md). Exact payload structures are defined in [nats-schema.yaml](nats-schema.yaml).

## Scope and Responsibility Boundary

The bridge replaces an XMPP client library running inside the downstream process. It owns one XMPP account and serves one
logical downstream, as defined in [00-Intro.md](00-Intro.md). It does not provide an independently queryable multi-client
message archive.

The bridge's inbound durability responsibility ends only after JetStream confirms persistent storage of the complete
event. After that confirmation, retention, consumer progress, replay, acknowledgement, archival, and further fan-out
belong to NATS and the downstream. The bridge MUST NOT maintain a second local event log, polling cursor, retention-gap
watermark, or long-poll waiter.

The bridge and the downstream have different acknowledgement roles:

- A JetStream `PubAck` tells the bridge that NATS accepted durable responsibility for an event. It does not mean that the
  downstream received or processed that event.
- A downstream consumer acknowledgement tells JetStream that the logical downstream finished handling a delivery. It does
  not acknowledge the original XMPP stanza and does not prove that business side effects are exactly once.
- XEP-0198 acknowledgement is bridge-to-XMPP-server protocol state. The bridge marks an inbound stanza handled only after
  accepting durable responsibility under the publication rules below.

## Subject and Stream Model

Each bridge has a configured `bridgeId`. It is an opaque deployment identifier, not a raw JID, and MUST match
`[A-Za-z0-9_-]+` so it occupies exactly one NATS subject token.

The bridge publishes JSON payloads encoded as UTF-8 to these subjects:

| Subject suffix after `xmpp.v1.event.<bridgeId>.` | Payload schema |
| --- | --- |
| `message` | `MessageEvent` |
| `presence` | `PresenceEvent` |
| `connection` | `ConnectionEvent` |

`BridgeId` in `nats-schema.yaml` defines the subject-token constraint. A consumer that handles all three subjects MAY
validate every payload against the combined `Event` schema before dispatching its `kind`, or use the kind-specific schema
listed above.

The expected JetStream stream captures `xmpp.v1.event.<bridgeId>.>` and uses `File` storage. RPC subjects are outside
this hierarchy and MUST NOT be captured by the event stream.

A deployment provisions the stream before the bridge starts. The bridge configuration identifies the expected stream and
the bridge validates that stream at startup. Every publish names the expected stream so a matching event cannot
accidentally be stored by a different stream. A missing stream, subject mismatch, non-file storage, or unsupported
retention policy is a startup or readiness failure; the bridge MUST NOT repair it by silently creating a different
stream.

### Configuration Ownership

The bridge owns:

- event subjects and payload schemas;
- `bridgeId`, `eventId`, and `streamEpoch` assignment;
- committed event order and raw-stanza preservation;
- publication retry using a stable message identity;
- readiness and XMPP acknowledgement behavior before `PubAck`.

The NATS administrator and logical downstream own:

- JetStream stream creation, retention policy, age/count/byte limits, replica count, backup, and monitoring;
- consumer creation, binding, acknowledgement, redelivery policy, and any downstream deduplication store;
- durable derived application state, archival, and further fan-out within the logical downstream;
- NATS account credentials, authorization rules, and TLS policy.

The bridge MUST NOT mutate retention or consumer configuration during normal operation.

## Retention Policy Selection

Only `Limits` and `WorkQueue` retention are supported for the bridge event stream. The administrator selects the policy
from the application's durability and replay requirements when creating the stream, using the upstream
[JetStream retention semantics](https://docs.nats.io/learn/jetstream/retention-policies) as the configuration reference.

| Policy | Effect of downstream acknowledgement | Intended use |
| --- | --- | --- |
| `Limits` | Advances that consumer's position; the stored event remains until an age, count, or byte limit removes it | Historical replay, downstream rebuilds, or an independently managed archive |
| `WorkQueue` | Removes the event after the first acknowledgement | One logical downstream that durably handles each event and then releases it |

`WorkQueue` is the recommended one-to-one deployment default. Unacknowledged events wait while every physical downstream
instance is offline. The logical downstream consists of every worker bound to the same durable consumer, not of separate
consumers with independent business behavior.

`Limits` is appropriate when the downstream needs retained history after acknowledgement. It does not provide automatic
ack-then-delete behavior. Any age, count, or byte limit can remove an event before a consumer handles it. Selecting such
a limit is an explicit administrative decision to permit truncation after `PubAck`; the bridge cannot restore removed
history or report the loss through a cursor that it no longer owns.

`Interest` retention is forbidden. A message on a subject with no matching consumer can be removed immediately, which
violates the bridge's publication-durability requirement before the sole logical downstream has created or rebound its
consumer.

NATS Server 2.15 permits retention policies to be exchanged on an existing stream, including into or out of
`WorkQueue`, but the exchange does not switch atomically: the stream acts under `Limits` retention until the change
converges, and entering `Interest` or `WorkQueue` additionally requires the server's consumer-parity preconditions. A
`Limits`/`Interest` exchange can remove already stored and acknowledged history, and the same transition window can
truncate events under its temporary `Limits` behavior. A transition into or out of `WorkQueue` therefore requires a new
stream and an explicit downstream migration instead of an in-place exchange whose intermediate state does not preserve
the selected retention semantics. Retention MUST be treated as a deployment-time decision rather than a runtime
convenience toggle.

The reference deployment and integration tests use NATS Server 2.15 with JetStream enabled. The contract does not claim
compatibility with an earlier server version merely because a field happens to exist there.

## One Logical Consumer

The logical downstream uses one durable, unfiltered pull consumer covering all three event classes. Its base consumer
configuration is:

- `DeliverPolicy.ALL`, so its initial position includes every event still retained for it;
- explicit acknowledgement;
- `max_ack_pending=1`, so at most one delivery is outstanding and a redelivery cannot be overtaken by later events.

A worker acknowledges only after it has durably committed the business effects and derived state needed after restart.
`ack_sync()` MAY be used when the worker needs the server to confirm that the acknowledgement itself was recorded. This
reduces acknowledgement-loss ambiguity; it does not make non-idempotent business effects exactly once.

Several physical processes MAY bind to the same durable consumer for availability and failover. `max_ack_pending=1`
keeps at most one delivery outstanding, so processing is deliberately serial and additional processes do not increase
delivery throughput. JetStream divides deliveries between those processes. Each process therefore observes only a
subset while others remain active. They form one logical downstream only when their implementation shares the resulting
state or provides its own active/standby coordination. Independent per-process presence projections built from these
subsets are invalid.

A downstream MAY create additional archival or integration pipelines inside its own trust boundary. Those pipelines must
not turn the bridge into a service for multiple independent bots. A second independent bot requires its own XMPP account,
bridge, stream, and logical downstream.

## Event Envelope and Identity

Every event contains:

- `eventId`: a stable, bridge-generated identity for this emitted observation. It is independent of XMPP stanza `id`,
  `origin-id`, and `stanza-id`, whose uniqueness scopes differ.
- `streamEpoch`: the logical XMPP stream in which the observation occurred. Successful XEP-0198 resumption retains this
  value; a fresh, non-resumed stream allocates a new one.
- `receivedAt`: the bridge's local observation time. It does not replace remote or XEP-0203 timestamps.
- `rawXml`: the complete accepted stanza for message and presence events. A connection event has `rawXml=null` because no
  synthetic XMPP stanza is invented.
- `kind` and the corresponding typed projection. Unknown child elements remain represented in the typed extension list
  and in complete raw XML.

The bridge sets the JetStream `Nats-Msg-Id` header to `eventId` on its initial publish and every retry of that same
observation. JetStream deduplicates that identity only within the stream's configured duplicate window. This is publish
retry protection, not permanent exactly-once delivery. Administrators must select a duplicate window compatible with
the bridge's retry horizon.

`ConnectionEvent` describes only the XMPP logical stream. NATS connection and reconnection events affect RPC
availability and publication readiness, but they MUST NOT synthesize XMPP `RESUMED` or `RECONNECTED_FRESH` events or
change `streamEpoch`.

There is no bridge-issued HTTP cursor or local `instanceEpoch`. JetStream sequence and consumer state address retained
events. If an administrator recreates the stream, the administrator also coordinates the downstream consumer and any
state that depended on the old stream identity.

## Unified Ingestion and Publication Order

Message, presence, and connection events share one stream so their JetStream sequence represents the bridge's committed
ingestion order. The sequence does not claim a federated timestamp order across remote XMPP servers. MAM catch-up and
live stanzas retain their actual local admission order.

The bridge MUST use one ordered ingestion path:

1. Apply inbound XML admission and protocol validation before materialization or side effects, as described in
   [Inbound XML Admission](#inbound-xml-admission).
2. Run required synchronous protocol handling and decryption on the single asyncio event loop.
3. Build the complete immutable event, allocate its `eventId`, and append it to the single publication path.
4. Publish serially: at most one event publication is unconfirmed at any time. The bridge MUST NOT begin transmitting
   the next event until the previous event's `PubAck` arrives or the previous publication definitively fails, so
   concurrent publication completions can never reorder committed events.
5. Only after `PubAck`, allow later ingestion to proceed. For a stanza-backed event, also mark its source XMPP stanza
   handled for XEP-0198.

The ordered path does not use unbounded in-memory buffering to hide an unavailable NATS server. It applies backpressure
while any publish is unconfirmed, including ordinary successful publications. That transient condition does not by
itself alter readiness. Connection boundary events use exactly the same path; a new stream boundary always precedes
observations assigned to its `streamEpoch`.

A re-establishment attempt that fails before its session was established is a stream end of its own
([10-XMPP-Roadmap.md](10-XMPP-Roadmap.md), Phase 0), so a permanently failing recovery reports `DISCONNECTED` once per
attempt. Consecutive `DISCONNECTED` observations with no intervening establishment describe one loss period: the
composition publishes the period's first observation and coalesces the repeated stream ends behind it, so the retry loop
can neither flood the event stream with duplicate loss events nor buffer them without bound while publication is
suspended. The published event carries the period's first reason and observation time; the coalesced attempts stay
visible in the bridge's logs. All other transitions are published as observed.

During graceful shutdown the composition root closes the ordered publication path (the event publisher) before it
closes the NATS connection wrapper. Callers suspended on the publication gate are released only by the publisher's
close; the connection wrapper's close clears the gate without waking waiters, so closing the connection first would
leave an in-flight publication suspended for the remaining process lifetime.

The stop request also ends the transition drain before it drains the inbox, so observations that were observed but
never published — still queued, or handed to the drain and abandoned unconsumed by the stop racing the handoff — are
abandoned with the process, and the replacement process's own boundary event supersedes them. The abandonment is not
silent: every drain exit — the stop wake-up, the publisher-closed shutdown failure, the terminal publication failure, a
cancellation, or a bug escape — reports the abandoned observation count and any event it left without a confirmation in
the bridge's logs, together with the coalesced stream-end counts of the loss periods it leaves unresolved.

### Publication Failure, Readiness, and Recovery

A `PubAck` is the only positive proof that an event was stored. A timeout or disconnected publish has an indeterminate
result: the stream may already contain the event even though the confirmation was lost. Within the configured bounded
retry budget, the bridge retries only with the same `eventId` in `Nats-Msg-Id`; it MUST NOT allocate a fresh identity
for each transport attempt. During this bounded retry while NATS remains transport-connected, backpressure remains
active and an already `READY` bridge does not flap to `NOT_READY` merely because confirmation is still pending. A
successful late `PubAck` within the retry policy confirms the event and releases the ordered path normally. A separately
reported NATS transport loss enters the recoverable `NATS_UNAVAILABLE` state defined in
[40-Health-Probe.md](40-Health-Probe.md), rather than being hidden as an ordinary pending timeout.

The bridge MUST report every observed NATS transport loss and restoration individually, not only the corresponding
restoration. An unreported loss preserves the previously validated state, so the bridge would remain READY across the
actual outage and skip the fresh stream validation that recovery requires. A stream validation result belongs to the
connection it was performed on: a validation that outlives its own connection, for example a validation task still in
flight when the connection drops, MUST NOT be reported after the replacement connection's availability transition. The
runtime status owner cannot distinguish connections and would otherwise accept the stale result as the fresh validation
that recovery requires.

The NATS client can also reach states from which its own reconnection loop never recovers, for example an unexpectedly
closed connection despite unlimited reconnection attempts, or a reconnection task that dies on a handshake permission
error without reporting any callback. These are client-internal failures rather than broker outages, so the bridge
rebuilds a fresh client within the live process instead of latching a terminal failure. Rebuilding reports the transport
loss and restoration like any other transition, revalidates the expected stream on the new connection, and retries the
still-unconfirmed event under its original `eventId` once the new connection can carry publications again. Because a
killed reconnection task reports no callback at all, its detection is a bounded watchdog over the client's sustained
reconnecting state: the window is sized well beyond the client's normal retry cadence and additionally requires the
absence of any client callback activity, so a live but failing reconnection loop cannot trigger it. A rebuild is
single-flight, and an unexpected close that races a running rebuild is never lost: if the client a rebuild has just
adopted is already closed, the completed rebuild starts the replacement rebuild itself.

The stream validation that follows a reconnection or a client rebuild is retried by the wrapper itself on a bounded fixed
cadence for as long as that connection lives: a failed or crashed validation leaves readiness withdrawn and keeps
retrying, so an operator-fixed cause, for example a since-provisioned stream or a restored permission, recovers readiness
without another transport transition. Every failed attempt is reported and logged, and a retry that outlives its own
connection is discarded like any other stale validation. The startup validation stays caller-driven: the wrapper performs
it once and returns the outcome, and the composition decides what it means. A definitive stream deviation
([40-Health-Probe.md](40-Health-Probe.md), `STARTUP_FAILURE`) terminates the startup, while a non-definitive outcome
(inspection unauthorized or failed, or no live connection; see the validation failure reasons) is not a verdict about the
stream, so the composition retries it on a fixed cadence until a conclusive outcome arrives, preempted by a stop request.

Until a definitive `PubAck` arrives, the bridge MUST NOT acknowledge the source stanza as handled, skip the event, or
claim that a particular delivery attempt was stored. Raw memory buffers are never presented as durable storage.

A non-retryable JetStream rejection or exhaustion of the configured retry budget is a definitive publication failure. It
atomically latches `INGESTION_DELIVERY_FAILURE` for the process:

- readiness becomes and remains `NOT_READY` for the remaining process lifetime;
- the ordered path does not admit another event, and the source stanza remains unacknowledged;
- a late `PubAck` after the latch does not automatically clear the failure or prove that all intervening recovery actions
  are safe;
- the bridge enters its terminal failure path instead of silently continuing, reconnecting XMPP as though nothing
  happened, reopening readiness, or reporting ordinary process liveness.

Recovery requires a new process to perform normal storage/stream validation and startup reconciliation. Startup may use
XMPP redelivery for stanzas that were never acknowledged, but it MUST NOT assume an unconfirmed or partially observed
publication was stored merely because the process restarted. Phase 5 additionally applies its decryption recovery
contract before readiness can return. The external liveness/readiness responses and every non-latching readiness state
are defined by [40-Health-Probe.md, State Transitions](40-Health-Probe.md#state-transitions).

A process crash can still create a second observation after XMPP redelivers a stanza whose first `PubAck` or XEP-0198
handoff was lost. Consumers therefore use `eventId` for publish-retry deduplication and their own stable application
identities for side-effect idempotency. The system provides at-least-once processing rather than exactly-once effects.

Decryption introduces an additional recovery boundary because Double Ratchet state advances before the decrypted event
can be published. The Phase 5 contract in [99-TODO.md](99-TODO.md) requires explicit crash detection and recovery rules
for that boundary; ordinary JetStream deduplication does not solve it.

## Client-Built Presence State

The bridge publishes factual presence observations rather than a second client-facing presence snapshot. The logical
downstream applies those observations in committed event order:

1. On `CONNECTED` or `RECONNECTED_FRESH`, discard presence state derived from the previous XMPP stream while preserving
   whatever message history the application independently retains.
2. On `RESUMED`, retain the current stream and its derived presence state.
3. Apply normal availability presence as a complete resource-state replacement keyed by Full JID. Preserve raw XML for
   unsupported extension semantics rather than reducing presence to only decoded fields.
4. Keep subscription observations distinct from current roster relations. Authoritative roster reads use the RPC contract.
5. Commit the resulting application state before acknowledging the corresponding delivery.

`DISCONNECTED` records a loss of transport continuity; it does not itself select a new stream epoch. Only the next
`RESUMED` or `RECONNECTED_FRESH` event determines whether the prior derived state remains valid.

The bridge no longer guarantees that a late-starting downstream can replay every presence since the current stream
boundary. That capability depends on the selected retention policy and on events not yet acknowledged or removed. A
`Limits` deployment must configure retention accordingly. A `WorkQueue` deployment reconstructs state from its retained
unacknowledged deliveries and its own durable derived state. If neither is available, the downstream must mark its
projection incomplete; it MUST NOT claim that the bridge supplied a complete snapshot.

There is no ordinary IM equivalent of a global completion marker for all federated presence probes. Catching up with the
JetStream consumer records only what the bridge observed, not that every remote server has answered.

## Inbound XML Admission

Every inbound stanza and recovered MAM payload is untrusted input. The shared XML prohibitions are defined in
[30-NATS-RPC.md, Shared Raw XML Validation and Security](30-NATS-RPC.md#shared-raw-xml-validation-and-security).

The configured inbound policy limits individual raw stanza bytes, nesting depth, attribute counts, and extension counts.
The bridge enforces those limits while reading or parsing, before full materialization, protocol side effects, or
publication. The configured JetStream maximum message size and NATS maximum payload MUST accommodate the largest
accepted serialized event, including raw XML and decoded projections.

A violating stanza produces no partial event. Where XMPP permits a stanza error, the bridge responds with an appropriate
condition such as `resource-constraint` or `bad-request`. It never generates an error response to a stanza already of
type `error`. If safe framing cannot continue, the bridge closes the stream with an appropriate stream error and does
not attempt resumption.

A rejected stanza is not published and is not acknowledged as a durably accepted event. It counts as stream-management
handled only after any required rejection response has been issued. When the stream is closed, no further acknowledgement
is sent.

Forwarding unknown XML does not advertise support for that extension's negotiated state machine. In particular, the
bridge MUST NOT enable presence-delta synchronization extensions merely because raw XML passthrough can carry their
payloads.

## Pass-Through and Consumer Responsibilities

- Preserve message `id`, `origin-id`, and every scoped `stanza-id`; do not invent one universal chat identifier.
- Dispatch polymorphic messages by their present bodies and extensions, not by assuming that a body is required.
- Preserve complete raw XML alongside decoded values so an unrecognized extension never disappears merely because the
  bridge lacks a codec.
- Expect duplicate-prone, at-least-once delivery. Stable `eventId` values protect against repeated publication of one
  observation; business idempotency still belongs to the downstream.
- Treat retention and replay according to the actual JetStream stream and consumer configuration rather than assuming a
  permanent archive exists.
