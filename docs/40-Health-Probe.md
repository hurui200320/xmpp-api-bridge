# HTTP Health Probes

This document defines the bridge's minimal, unauthenticated HTTP liveness and readiness probes. These probes are an
operational interface for container runtimes and orchestrators, not a downstream business API. XMPP events and commands
continue to use only NATS, as defined in [20-NATS-Producer.md](20-NATS-Producer.md) and
[30-NATS-RPC.md](30-NATS-RPC.md).

## Why the Probes Are Independent of NATS

A readiness request through NATS can test the broker and bridge together, but a liveness failure must not become a reason
to restart the bridge whenever the broker or its network path fails. The probe listener therefore runs locally and does
not proxy a health check through another service.

`/health` never checks XMPP, NATS, JetStream retention, or downstream consumer progress. `/ready` evaluates the bridge's
local readiness snapshot, including dependencies required to preserve the event-ingestion guarantee. Neither endpoint
changes that snapshot or triggers a recovery action.

## Listener and Lifecycle

The probe listener MUST use `asyncio.start_server` on the same event loop as slixmpp and the NATS client. It MUST NOT use
another thread, a second event loop, FastAPI, Uvicorn, or a general-purpose business HTTP framework.

Startup order is:

1. start the event loop and the probe listener with state `AWAITING_FIRST_STREAM`;
2. initialize and lock local persistent OMEMO storage;
3. connect NATS and validate the expected event stream;
4. connect slixmpp and publish the first XMPP stream boundary under the normal event rules;
5. mark the ready state once all conditions below hold, then continue the long-lived client tasks.

Starting the listener before potentially slow storage and network initialization gives orchestrators a genuine
`UP / NOT_READY` response throughout normal startup. A listener bind failure is a fatal startup error because the promised
operational interface cannot be provided; the bridge MUST log the failure and terminate rather than run without probes.

The listener address and port are operator configuration. A loopback listener is suitable for probes executed inside the
container or network namespace. An orchestrator that probes the container or pod IP needs an explicitly reachable
interface and port. The listener MUST NOT be exposed to an untrusted network merely to make a probe reachable: it is
unauthenticated and has no TLS or application-level authorization layer.

## Minimal HTTP Contract

The server implements only enough HTTP/1.1 to handle bounded orchestrator GET requests. It accepts exactly these routes:

| Request | Success response | Other normal response |
| --- | --- | --- |
| `GET /health` | HTTP 200 with `{"status":"UP"}` | HTTP 503 with `{"status":"DOWN"}` |
| `GET /ready` | HTTP 200 with `{"status":"READY"}` | HTTP 503 with `{"status":"NOT_READY"}` |

The 200 and 503 responses have `Content-Type: application/json`, `Cache-Control: no-store`, and `Connection: close`. The
400, 404, and 405 responses have an empty body with `Content-Length: 0` and no `Content-Type`; the 405 response adds
`Allow: GET`. Status lines always say HTTP/1.1, which both accepted request versions understand. The response bodies
above are complete and expose no degraded reason, account identifier, stream name, timestamps, configuration, or internal
exception.

The transport rules are deliberately narrower than a general HTTP server:

- Each connection handles one request and closes afterwards; keep-alive and request pipelining are not implemented.
- Requests are evaluated in a fixed order: request-line shape (exactly three space-separated tokens), HTTP version,
  method, literal route, then header rules. `HTTP/1.0` and `HTTP/1.1` are the only accepted versions; anything else,
  including the HTTP/2 preface, is malformed and receives HTTP 400.
- Any other method receives HTTP 405 with `Allow: GET`. Any other path receives HTTP 404. Neither response exposes state.
- Query strings are not part of either supported route. Request bodies, `Transfer-Encoding`, and nonzero `Content-Length`
  are rejected without invoking application behavior.
- Header names must be valid RFC 9110 tokens, and a header line containing a bare CR, LF, or NUL byte is malformed.
  Duplicate and invalid `Content-Length` headers are rejected; `Content-Length: 0` is the only accepted framing. Values
  are otherwise never interpreted: no header influences a probe decision, and no response echoes request content.
- Request-line and header reads have configured byte, header-count, and time limits. Malformed or oversized input receives
  HTTP 400 when a response can be sent safely; a read timeout or incomplete request MAY instead close the connection.
- After a response, the server half-closes its write side and discards remaining unread request bytes (declared bodies,
  pipelined requests) until the peer closes or the connection deadline expires, so the final close never resets a client
  that has not yet read its response. A connection that is closed without a response (read timeout, incomplete request,
  admission rejection, handler failure) closes directly, because the client has nothing to lose.
- The implementation bounds pending probe connections and applies backpressure rather than creating unbounded tasks:
  excess connections above the configured bound are closed immediately without a response, and the kernel backlog uses
  the same bound.
- HTTP/2, WebSocket upgrades, content negotiation, compression, request JSON, and business routes are outside this server.

Probe handling takes one consistent local state snapshot and writes its small response in the event loop. Response codes
contain no request-derived content and no exception details. A dead process, closed listener, or fully stalled event loop
produces a connection failure or timeout rather than a synthetic response.

## Liveness Semantics

`UP` means that the local event loop and probe handler can respond while the process has not entered a terminal failure or
completed a graceful stop. It does not assert that XMPP is connected, NATS is connected, an event was stored, or a
consumer is keeping up.

The following conditions leave `/health=UP` even when `/ready=NOT_READY`:

- normal startup and storage recovery before the first confirmed stream boundary;
- an unavailable NATS connection that has not coincided with a definitive ingestion failure;
- ordinary XMPP disconnection or reconnection;
- an outstanding or budget-retrying event publication;
- downstream consumer lag, acknowledgement delay, or configured stream retention removal;
- graceful draining after readiness has closed but before the event loop and listener stop.

`DOWN` means that the bridge has detected a terminal failure but the event loop remains able to answer. Terminal examples
include an unrecoverable storage or startup failure and the latched `INGESTION_DELIVERY_FAILURE` defined in
[20-NATS-Producer.md](20-NATS-Producer.md). If the process has already exited or the event loop cannot run, the probe
observes no response instead of `DOWN`.

A readiness failure alone MUST NOT be treated as evidence that restarting the process repairs the cause. Orchestrators
MUST NOT configure liveness to depend on NATS, XMPP, consumer progress, or `/ready`.

## Readiness Conditions

`READY` requires one local snapshot to establish all of the following:

1. local OMEMO storage has recovered and the process holds its exclusive lock;
2. NATS is connected, required RPC subscriptions are installed, and the expected event stream has passed validation;
3. this process has received `PubAck` for its first XMPP stream boundary;
4. no definitive ingestion or other terminal failure is latched;
5. the process is not gracefully draining or stopping.

Before the first boundary, `/ready=NOT_READY`. After a ready bridge loses reconnectable dependency availability, the state
can become `NOT_READY` without becoming a terminal failure. Latching and recovery after a definitive publication failure
follow [20-NATS-Producer.md, Publication Failure, Readiness, and
Recovery](20-NATS-Producer.md#publication-failure-readiness-and-recovery).

Readiness is not a promise that every XMPP operation will succeed at the same instant. Outbound submission still observes
its own stream/bootstrap gate, and remote peer behavior remains asynchronous.

## State Transitions

| Condition | `/health` | `/ready` | `BridgeStatus.degradedReason` | Recovery behavior |
| --- | --- | --- | --- | --- |
| Listener is up; storage/NATS/XMPP startup still in progress | `UP` | `NOT_READY` | `AWAITING_FIRST_STREAM` | Automatic progress through startup; no restart merely for slow recovery |
| Startup is complete and every readiness condition holds | `UP` | `READY` | null | Steady state |
| Event publication is outstanding or a timeout is being retried while NATS remains available | Unchanged, normally `UP` | Unchanged, normally `READY` | Unchanged | Backpressure continues until `PubAck` or definitive failure; no probe flapping |
| NATS transport is unavailable before definitive failure is declared | `UP` | `NOT_READY` | `NATS_UNAVAILABLE` | Non-latching: reconnect and validate the expected stream; return to `READY` only if the other conditions still hold |
| Ordinary XMPP transport loss, reconnection, resumption, or fresh reconnection without a definitive ingestion failure | Unchanged | Unchanged | Unchanged | Follow XMPP state and `ConnectionEvent`; do not restart solely for this transition |
| Stream boundary has `PubAck`, but fresh-stream bootstrap has not opened the outbound send gate | `UP` | `READY` | null when other conditions hold | Send operations independently fail `XMPP_STREAM_BOOTSTRAPPING` |
| Downstream is offline or slow, or retained history reaches configured limits | Unchanged | Unchanged | Unchanged | NATS/downstream responsibility; no bridge readiness transition after `PubAck` |
| Non-retryable publication rejection or retry-budget exhaustion | `DOWN` while the listener can still answer | `NOT_READY` | `INGESTION_DELIVERY_FAILURE` | Process-lifetime latch; no same-process clearing by late `PubAck`, NATS reconnect, or XMPP reconnect |
| Other terminal storage or startup failure after listener startup | `DOWN` while the listener can still answer | `NOT_READY` | `STARTUP_FAILURE` | Correct the cause and perform new-process startup recovery |
| Graceful shutdown begins | `UP` until the event loop stops | `NOT_READY` | `SHUTTING_DOWN` | Stop admission and drain according to process policy, then close the listener |
| Process exited or event loop cannot respond | No response | No response | `status.get` is also unavailable | Orchestrator uses its ordinary restart policy |

When more than one non-ready condition exists, a latched terminal reason takes precedence over transient reasons. Before
the first confirmed boundary, `AWAITING_FIRST_STREAM` takes precedence over `NATS_UNAVAILABLE`; after that boundary,
`NATS_UNAVAILABLE` identifies the transient dependency loss. Required RPC subscription installation belongs to the same
readiness condition as NATS transport and stream validation, so an installation gap reports `NATS_UNAVAILABLE` even while
the transport stays connected. `SHUTTING_DOWN` takes precedence over the transient reasons but not over a latched terminal
reason, and among simultaneous terminal latches `INGESTION_DELIVERY_FAILURE` is reported before `STARTUP_FAILURE`.
`degradedReason` is null only in the ready state.

A bounded number of publication timeouts does not itself define terminal failure. If the NATS client also reports its
transport unavailable, the `NATS_UNAVAILABLE` row applies until reconnection. Exhausting the configured publication retry
budget subsequently transitions to the terminal ingestion-failure row rather than back to transient unavailability.

Client-internal unrecoverable states, such as an unexpectedly closed NATS client or a reconnection loop that died
without reporting a callback, follow the same `NATS_UNAVAILABLE` row: recovery additionally includes rebuilding a fresh
client in-process, and a killed reconnection loop is detected by a bounded watchdog because the client reports no
callback for it (20-NATS-Producer.md, Publication Failure, Readiness, and Recovery). The same row also covers a failed
expected-stream validation on a connected transport: the wrapper retries that validation on a bounded cadence, so fixing
the underlying cause restores readiness without waiting for another transport transition
(20-NATS-Producer.md, Publication Failure, Readiness, and Recovery).

## Detailed Diagnostics Versus Probes

`status.get` remains a Core NATS operation defined in [30-NATS-RPC.md](30-NATS-RPC.md). Its `BridgeStatus.state` is
`READY` exactly when `/ready` responds HTTP 200, and `DEGRADED` exactly when `/ready` responds HTTP 503 with `NOT_READY`.
The `degradedReason` column above provides the detailed machine-readable cause at the same local snapshot when that RPC
can respond. The unauthenticated HTTP payloads deliberately omit it.

NATS transport failure can make `status.get` unavailable while `/health` continues to report the correct local liveness.
This is expected and is the reason the probes are not delegated to the NATS business interface.

## Container and Orchestrator Use

Docker and similar single-health-result systems SHOULD use `/ready` for their `HEALTHCHECK`, because it includes local
storage, NATS, and ingestion-readiness conditions while liveness-alone would miss them. Their health-check start period
MUST accommodate storage recovery and first-stream setup.

Orchestrators with separate probes SHOULD use `/health` for liveness and `/ready` for readiness. When initialization can
exceed ordinary readiness timings, configure a startup probe so a slow database, key-directory, NATS, or XMPP recovery is
not mistaken for a dead process. `/ready` is a suitable startup-probe endpoint when its configured failure threshold
allows the expected recovery duration.

A failed readiness probe controls traffic or placement according to the orchestrator; it is not an instruction to delete
and recreate the only bridge process. A failing liveness probe can trigger restart under the orchestrator's policy, but
startup recovery MUST still obey single-account exclusivity and OMEMO storage backup rules.
