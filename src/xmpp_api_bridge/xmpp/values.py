"""Value objects returned by the XMPP client wrapper.

The wrapper returns these named records instead of slixmpp stanza objects so callers never decode
implementation objects a second time (AGENTS.md, "Value objects over transport payloads").

Public API: ``SessionInfo``, ``StreamTransition``, ``InboundStanzaToken``.
"""

from dataclasses import dataclass
from datetime import datetime

from xmpp_api_bridge.events import ConnectionState


@dataclass(frozen=True)
class SessionInfo:
  """The session established by a successful connect: the server-confirmed identity and transport facts.

  ``resource`` is the resourcepart as bound by the server and is authoritative: it can differ from
  the configured one when no resource was configured (the server assigns one) or when the server
  overrides a configured one (RFC 6120 section 7.7.1). ``tls_version`` is ``None`` exactly when
  transport TLS is disabled by configuration. ``stream_epoch`` identifies the logical XMPP stream
  the session runs on (docs/20-NATS-Producer.md, Event Envelope and Identity): successful XEP-0198
  resumption retains it, and every fresh, non-resumed stream allocates a new one (issue #16).
  ``received_at`` is the moment the wrapper observed the session established (``session_info``
  stamps it at the ``session_start``/``session_resumed`` dispatch that built these facts). The
  composition's startup boundary event carries it as the event's ``receivedAt``
  (docs/20-NATS-Producer.md, Event Envelope and Identity): the coordinator resumes after the
  wrapper's return, and a transition reported in that ready-queue window is enqueued later, so
  stamping the boundary at establishment keeps the published sequence's observation times in
  report order (application.py, stage 5).
  """

  bound_jid: str
  resource: str
  tls_version: str | None
  stream_epoch: str
  received_at: datetime


@dataclass(frozen=True)
class StreamTransition:
  """One observed change of the live XMPP stream, reported through ``XmppClient``'s transition callback.

  ``state`` reuses the ``ConnectionState`` vocabulary of the NATS ``ConnectionEvent`` (docs/nats-schema.yaml):
  the wrapper reports ``DISCONNECTED`` when an established stream ends outside a wrapper-initiated
  teardown — or when a recovery attempt dies before its session was established, which is the same
  condition the session owner must know about — and ``RECONNECTED_FRESH`` (or ``RESUMED`` once XEP-0198
  is active) when the same client re-establishes it; the first establishment of a connect is reported by
  ``connect``'s return value, never by this callback. ``reason`` is the stream-end reason text when one
  is known (for example the keepalive timeout message supplied by the probe loop or the transport's
  exception text). ``session`` carries the re-established session's facts — including its
  ``stream_epoch`` — for the establishment states, so a receiver can tell a resumed stream (epoch
  retained) from a fresh one (epoch re-allocated) without comparing JIDs (issue #16).
  ``recovery_scheduled`` is ``True`` exactly when the wrapper has scheduled or is keeping an automatic
  re-establishment, which lets the composition map ``XmppState.RECONNECTING`` versus ``DISCONNECTED``
  (runtime_status.py) without inferring from context.
  ``DISCONNECTED`` and ``RESUMED`` fire synchronously inside slixmpp's event dispatch on the bridge's
  single event loop; ``RECONNECTED_FRESH`` fires from the supervisor's re-preparation task, after the
  re-established stream's discovery advertisement is fully prepared, so a receiver may send the
  fresh-stream bootstrap's initial presence immediately. A preparation that outlives its stream reports
  nothing (the supervisor drops the stale report, ``keepalive.py``), so a receiver never sees a
  fresh-stream transition for a stream that was already replaced. A receiver must not block, re-enter
  wrapper APIs, or hand the object to another thread.
  """

  state: ConnectionState
  reason: str | None = None
  session: SessionInfo | None = None
  recovery_scheduled: bool = False


@dataclass(frozen=True)
class InboundStanzaToken:
  """Opaque reference to one inbound stanza's handled-gate entry (issue #16).

  While XEP-0198 is negotiated, the gate (``stream_management.py``) mints one token per
  publication-backed inbound stanza; Phase 1's event-production delivery seam hands each token to
  its caller, and ``XmppClient.mark_stanza_handled`` resolves it once the stanza's required outcome
  is durable — a JetStream ``PubAck`` for a stanza-backed event (docs/20-NATS-Producer.md, Unified
  Ingestion), or nothing at all for handling the XMPP layer completed itself (the gate
  auto-completes those at their drain). ``gate_id`` names the gate instance that issued the token:
  every wrapper connect builds a fresh slixmpp client and gate whose sequences restart at zero, so
  the identity is what keeps a token of a dead client from ever being confused with a replacement
  client's entries — committing one is a typed ``False`` no-op that never advances the replacement's
  counter (docs/10-XMPP-Roadmap.md, Phase 0).
  """

  gate_id: str
  sequence: int
