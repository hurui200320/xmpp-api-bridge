"""The thin slixmpp C2S client: factory, bounded connect/disconnect lifecycle, TLS enforcement, XEP-0199
ping and keepalive with same-client recovery, discovery and entity-capabilities advertisement.

The behavioral contract lives in the package docstring (verified library behavior) and in
docs/00-Intro.md and docs/10-XMPP-Roadmap.md (Phase 0); this module implements it. One ``XmppClient``
drives one account through successive fresh slixmpp clients: every ``connect`` builds a new
``ClientXMPP``, and a finished, failed, or cancelled attempt tears it down completely before the state
returns to disconnected, so no retry loop, transport, or filter task survives a connect/disconnect cycle.
Once a session is established, the wrapper keeps the stream alive: a keepalive task probes the server on
the configured cadence (``ping.py``), and a deadline miss or an observed stream end the wrapper did not
cause is recovered by re-establishing the stream on the same slixmpp client — the wrapper ends a
half-open stream itself (``disconnect(0.0)``) and its ``disconnected`` handler starts the fresh
connection, so XEP-0198 resumption (issue #16) stays possible and every connection attempt remains in
slixmpp's cancellable attempt slot. Every such transition is reported through the optional
typed ``on_stream_transition`` callback; process-level escalation (giving up, readiness, restarts)
remains the session owner's business (docs/99-TODO.md, exhaustion policy). The registered
xep_0030/xep_0115/xep_0199 plugins answer protocol IQ inside the stream (30-NATS-RPC.md, IQ Handling);
the wrapper only writes the configured disco identity and derives the caps verification string at session
establishment (issue #14).

All methods must be called on the bridge's single asyncio event loop (AGENTS.md, "Single event loop");
slixmpp invokes its event handlers on that same loop, synchronously for plain-function handlers, which
is what the single-shot settlement below relies on.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.xmpp``.

Public API: ``XmppClient``.
"""

import asyncio
import contextlib
import logging
import ssl
from collections.abc import Callable
from enum import StrEnum
from typing import cast

from slixmpp import ClientXMPP
from slixmpp.jid import InvalidJID
from slixmpp.plugins.xep_0030 import XEP_0030
from slixmpp.plugins.xep_0115 import XEP_0115

from xmpp_api_bridge.config import InboundXmlBudgets, TlsMode, XmppConfig
from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.xmpp.admission import AdmissionClientXMPP
from xmpp_api_bridge.xmpp.errors import (
  XmppAuthenticationError,
  XmppClientError,
  XmppConnectionError,
  XmppPingError,
  XmppTimeoutError,
  XmppTlsError,
)
from xmpp_api_bridge.xmpp.ping import ping_once
from xmpp_api_bridge.xmpp.values import SessionInfo, StreamTransition

_LOGGER = logging.getLogger(__name__)

# Explicit bounded waits for startup and teardown outcomes (issue #12). The connect window must cover
# TCP, TLS, SASL, and binding against a reachable server; the close window bounds the server's
# stream-footer acknowledgement before the fallback closes the transport.
_CONNECT_TIMEOUT_SECONDS = 30.0
_DISCONNECT_TIMEOUT_SECONDS = 5.0
_PING_TIMEOUT_SECONDS = 10.0


class _ClientState(StrEnum):
  """Lifecycle states of the wrapper; every transition happens inside connect/disconnect."""

  DISCONNECTED = "disconnected"
  CONNECTING = "connecting"
  CONNECTED = "connected"


class _ConnectOutcome:
  """Single-shot settlement channel between slixmpp's synchronous event handlers and ``connect``.

  Exactly one of ``set_result``/``set_exception`` settles the future; after settlement (including the
  cancellation ``asyncio.wait_for`` performs on timeout) every setter becomes a no-op, so late events
  from a torn-down attempt can never crash inside slixmpp's event dispatch. ``fail`` reports whether
  the call performed the settlement so ``disconnect`` can mark the aborts it actually caused (see
  ``aborted_by_disconnect``).
  """

  def __init__(self) -> None:
    self.future: asyncio.Future[SessionInfo] = asyncio.Future()
    self.last_transport_failure: str | None = None
    # True exactly when disconnect() settled this outcome with its abort error; the attempt's teardown
    # (_abandon) uses it to report a deterministic owner-initiated abort instead of a failure.
    self.aborted_by_disconnect = False
    # Set by the disconnected handler for every stream end of this attempt's client, including one that
    # arrives after the outcome already settled as success: connect() must then refuse the session (see
    # _require_connect_owner) instead of reporting a stream that is already gone.
    self.stream_ended = False

  def succeed(self, session: SessionInfo) -> None:
    if self.future.done():
      return
    self.future.set_result(session)

  def fail(self, error: XmppClientError) -> bool:
    if self.future.done():
      return False
    self.future.set_exception(error)
    return True

  def record_transport_failure(self, data: object) -> None:
    # Retryable transport failures stay non-terminal: slixmpp's retry loop keeps working the bounded
    # connect window, and the recorded detail explains a timeout if one arrives (see connect()).
    if self.future.done():
      return
    # Some connection_failed events carry no payload or an empty message (e.g. a bare exception
    # instance); render that plainly instead of "None" or a blank detail in the timeout error.
    if data is None or data == "":
      self.last_transport_failure = "transport failure without a reason"
    else:
      self.last_transport_failure = str(data) or type(data).__name__


class XmppClient:
  """One XMPP account connection: typed connect/disconnect/ping over a privately owned slixmpp client.

  The slixmpp client never leaves this class; it enforces the secure inbound XML admission (admission.py)
  with the ``inbound_budgets`` passed to the constructor. ``connect`` waits a bounded time for session
  establishment and returns a ``SessionInfo``; every failure mode maps to a typed error from
  ``xmpp_api_bridge.xmpp.errors``. ``connect`` and ``ping`` are driven sequentially by the owner;
  ``disconnect`` may additionally be called from another task to abort a ``connect`` in progress,
  in which case the pending ``connect`` fails with ``XmppConnectionError``. The abort is
  deterministic: ``disconnect`` settles the pending attempt's outcome before tearing the client
  down, so the pending ``connect`` fails with ``XmppConnectionError`` even when the session was
  established in the instant before ``disconnect`` ran or slixmpp's teardown emits no failure
  event. A cancelled ``connect`` tears the attempt down completely before the cancellation
  propagates; a cancellation arriving while that teardown runs propagates immediately after the
  lifecycle state is restored, and the slixmpp-side close still completes through slixmpp's own
  abort fallback. The same holds for a cancelled ``disconnect``: the lifecycle state is restored
  synchronously while slixmpp's abort fallback finishes the stream teardown.
  """

  def __init__(
    self,
    xmpp_config: XmppConfig,
    *,
    inbound_budgets: InboundXmlBudgets,
    on_stream_transition: Callable[[StreamTransition], None] | None = None,
  ) -> None:
    self._config = xmpp_config
    # The inbound XML admission budgets are their own config section (``[xml.inbound]``), so the
    # composition root passes them next to the XMPP section (admission.py owns their enforcement).
    self._inbound_budgets = inbound_budgets
    # The owner's transition receiver; see StreamTransition (values.py) for the calling contract. None
    # simply disables reporting (unit tests of earlier slices run without one).
    self._on_stream_transition = on_stream_transition
    self._client: ClientXMPP | None = None
    self._state = _ClientState.DISCONNECTED
    # The keepalive probe task of the established session (None while disconnected, connecting, or when
    # keepalive is disabled by configuration).
    self._keepalive_task: asyncio.Task[None] | None = None
    # Incremented on every same-client re-establishment: a probe records the epoch it was issued on so
    # a deadline miss that outlives the stream it probed (the recovery already re-established the
    # session before the stale deadline fired) is not mistaken for a dead current stream.
    self._session_epoch = 0
    # True from the moment a same-client re-establishment is requested until the session comes back;
    # guards the recovery path against double requests (the keepalive timeout, the resulting stream end,
    # and a transport loss can race, and the recovery's own stream end re-fires ``disconnected``).
    self._recovery_armed = False
    # True from the first post-establishment ``disconnected`` report until the session re-establishes;
    # collapses the re-fired event of the recovery's own disconnect step into the one real transition.
    self._stream_reported = False
    # The in-flight connect's settlement channel; non-None exactly while an attempt owns the wrapper,
    # so a concurrent disconnect() can settle it deterministically (see disconnect).
    self._outcome: _ConnectOutcome | None = None
    # True while a disconnect() teardown is in progress; lets a pending connect() recognize an abort
    # that arrived after its session had already been established (see connect).
    self._disconnecting = False

  @property
  def is_connected(self) -> bool:
    """Wrapper lifecycle state: ``connect()`` has succeeded and ``disconnect()`` has not yet run.

    This does not track live stream health: a stream lost mid-life is recovered on the same client
    (module docstring) and reported through the transition callback, while ``is_connected`` keeps
    describing the wrapper's own lifecycle (liveness supervision belongs to the runtime-status slice).
    """
    return self._state is _ClientState.CONNECTED

  async def connect(self, timeout_seconds: float = _CONNECT_TIMEOUT_SECONDS) -> SessionInfo:
    """Connect, authenticate, and bind, waiting at most ``timeout_seconds`` for the session.

    With ``host``/``port`` configured, the explicit endpoint is used and discovery is bypassed;
    otherwise address selection delegates to slixmpp's SRV resolution (package docstring). With
    transport TLS configured, a session that completed without encryption is torn down and reported as
    ``XmppTlsError`` instead of being accepted; in every TLS mode, a session that completed without
    authentication is reported as ``XmppAuthenticationError`` (package docstring). A session that was
    established but concurrently aborted by a ``disconnect()`` is reported as ``XmppConnectionError``
    instead of success (class docstring). Before returning, ``connect`` writes the configured disco
    identity and derives the caps verification string (``_prepare_discovery``, issue #14): a failure
    there fails the connect with a typed error, and the returned session is immediately ready to answer
    discovery queries. Stream liveness afterwards is the wrapper's own: the keepalive probe loop and the
    same-client recovery own it (module docstring), and every resulting transition is reported through
    the ``on_stream_transition`` callback.
    """
    if self._state is not _ClientState.DISCONNECTED:
      raise XmppClientError(f"connect() is invalid while the client is {self._state.value}")
    if timeout_seconds <= 0:
      raise ValueError("timeout_seconds must be positive")
    try:
      client = self._build_client()
    except OSError as exc:
      # A missing, unreadable, or unparsable tls_ca_file fails inside ssl.create_default_context
      # (FileNotFoundError, ssl.SSLError) before any network I/O; the class docstring requires
      # typed errors, so the trust-configuration failure maps onto the TLS failure type.
      raise XmppTlsError(f"TLS trust configuration is unusable: {exc}") from exc
    except InvalidJID as exc:
      # slixmpp's JID parser rejects characters the config's conservative charset still admits;
      # PRECIS validation happens here, at connect time. Mapping InvalidJID specifically keeps
      # any other construction ValueError from being mislabeled as a JID problem.
      raise XmppClientError(f"the configured JID is not usable: {exc}") from exc
    self._client = client
    self._state = _ClientState.CONNECTING
    outcome = self._register_handlers(client)
    # Published before the attempt starts so a concurrent disconnect() can settle it from the moment
    # the attempt owns the wrapper (disconnect).
    self._outcome = outcome
    _LOGGER.debug("connecting %s (tls_mode=%s)", self._config.jid, self._config.tls_mode.value)
    try:
      self._start_connect(client)
    except BaseException:  # pragma: no cover
      # A synchronous start failure must tear the attempt down exactly like a failure during the
      # bounded wait (module docstring: nothing survives a connect/disconnect cycle); without it
      # the wrapper would stay wedged in connecting. Unreachable with slixmpp 1.18, whose
      # connect() only schedules the attempt task; kept for teardown symmetry with that guarantee.
      # The pragma marks the unreachability the comment above establishes.
      await self._abandon(client, outcome)
      raise
    try:
      session = await asyncio.wait_for(outcome.future, timeout_seconds)
    except TimeoutError as exc:
      await self._abandon(client, outcome)
      # Name the configured endpoint explicitly: slixmpp's DNS-failure events report the JID domain rather
      # than the connect host (xmlstream._attempt_connection), so without this clause a typo in the host
      # setting would point the operator at the wrong knob. Configuration does not validate the endpoint
      # grammar (config.py, "Validation layering"); the resolver's verdict arrives here as the timeout.
      endpoint = (
        f" (endpoint {self._config.host}:{self._config.port})"
        if self._config.host is not None and self._config.port is not None
        else ""
      )
      detail = (
        f"; last transport failure: {outcome.last_transport_failure}"
        if outcome.last_transport_failure is not None
        else ""
      )
      raise XmppTimeoutError(f"no XMPP session within {timeout_seconds:.1f}s{endpoint}{detail}") from exc
    except BaseException:
      # Cancellation (and any unexpected error) must tear the attempt down exactly like a typed
      # failure: a cancelled connect must not leave slixmpp's retry loop running behind the
      # caller's back, or it could later establish a session nobody owns (module docstring:
      # nothing survives a connect/disconnect cycle).
      await self._abandon(client, outcome)
      raise
    try:
      # A concurrent disconnect() aborts an in-flight attempt: it settles the outcome (disconnect)
      # and tears the client down. When that settles or completes before this coroutine resumes, this
      # attempt no longer owns the wrapper, and reporting the session as success would leave the
      # wrapper wedged in connected with no client; fail the pending connect instead (class
      # docstring). The concurrent teardown has already restored the disconnected state.
      self._require_connect_owner(client, outcome)
      # Discovery and capabilities are prepared while this attempt still owns the wrapper, so a
      # failure (or a cancellation, or a concurrent disconnect inside preparation's await points)
      # tears the attempt down through the same cleanup path as any other failure (module docstring:
      # nothing survives a connect/disconnect cycle).
      await self._prepare_discovery(client)
      # Preparation awaits the event loop, so a concurrent disconnect may complete its teardown
      # inside that window; the same ownership rule as the check above applies before the wrapper
      # reports success (class docstring).
      self._require_connect_owner(client, outcome)
    except BaseException:
      # The cleanup is idempotent and ownership-guarded: when a concurrent disconnect already tore the
      # attempt down, _abandon restores nothing and only refines the log (see _abandon).
      await self._abandon(client, outcome)
      raise
    self._outcome = None
    self._state = _ClientState.CONNECTED
    # A fresh session starts with clean transition bookkeeping (a previous session's end latched them).
    self._stream_reported = False
    self._recovery_armed = False
    self._session_epoch = 0
    if self._config.keepalive.enabled:
      self._keepalive_task = asyncio.create_task(self._watch_keepalive(client), name="xmpp-keepalive")
    _LOGGER.info("XMPP session established for %s (tls=%s)", session.bound_jid, session.tls_version)
    return session

  async def disconnect(self, timeout_seconds: float = _DISCONNECT_TIMEOUT_SECONDS) -> None:
    """Close the session gracefully, or tear down a still-connecting attempt; idempotent afterwards.

    May be called from another task while ``connect`` is in progress (class docstring): the pending
    ``connect`` then fails with ``XmppConnectionError``, deterministically and regardless of which
    events slixmpp's teardown emits. ``timeout_seconds`` bounds the wait for the server's
    stream-footer acknowledgement; if it elapses, teardown continues through slixmpp's own abort
    fallback instead of blocking the caller. A cancellation arriving during the teardown propagates
    after the lifecycle state is restored; the slixmpp-side close still completes through slixmpp's
    own abort fallback.
    """
    if timeout_seconds <= 0:
      raise ValueError("timeout_seconds must be positive")
    client = self._client
    if client is None:
      return
    # Stop the keepalive probe before anything else: a cancelled loop cannot race this teardown with a
    # recovery request (the loop is the only other recovery requester, and the disconnected handler
    # skips wrapper-initiated teardowns). Joining the cancelled task keeps the wrapper's teardown
    # free of abandoned tasks when it returns.
    task = self._keepalive_task
    self._keepalive_task = None
    if task is not None:
      task.cancel()
      with contextlib.suppress(asyncio.CancelledError):
        await task
    self._disconnecting = True
    # Abort an in-flight connect deterministically: settle its outcome (single-shot, so an already
    # settled session or failure is untouched) so the pending connect fails with XmppConnectionError
    # even when slixmpp's teardown emits no failure event, and cancel the attempt so it stops
    # retrying behind the caller's back (class docstring).
    outcome = self._outcome
    if outcome is not None and outcome.fail(XmppConnectionError("disconnect aborted the in-flight connect")):
      # Mark only a settlement this call performed: an already settled outcome (a session or an earlier
      # failure) keeps its own cause for the teardown log (see _abandon).
      outcome.aborted_by_disconnect = True
    client.cancel_connection_attempt()
    try:
      await self._close_client(client, timeout_seconds)
    finally:
      # A cancellation (or any unexpected close failure) must still restore the lifecycle state, so
      # the wrapper is never left wedged while slixmpp's abort fallback finishes the stream teardown.
      # _disconnecting belongs to this call; the owned triple is reset only while this disconnect
      # still owns the wrapper (the same ownership rule as connect() and _abandon), so a stale
      # teardown never clobbers a newer attempt's registration.
      self._disconnecting = False
      if self._client is client:
        self._state = _ClientState.DISCONNECTED
        self._client = None
        self._outcome = None
        self._recovery_armed = False
        self._stream_reported = False
      _LOGGER.debug("XMPP client for %s disconnected", self._config.jid)

  async def ping(self, timeout_seconds: float = _PING_TIMEOUT_SECONDS, *, target: str | None = None) -> float:
    """Send one XEP-0199 ping to the server's domain (or an explicit full JID) and return the round-trip
    seconds; the typed outcome mapping lives in ``ping_once`` (ping.py)."""
    client = self._client
    if client is None or self._state is not _ClientState.CONNECTED:
      # The lifecycle error precedes the timeout argument, mirroring connect(): an invalid-state call
      # names the specific problem instead of a generic ValueError.
      raise XmppClientError("ping() requires a connected client")
    return await ping_once(client, timeout_seconds, target)

  def _require_connect_owner(self, client: ClientXMPP, outcome: _ConnectOutcome) -> None:
    """Raise unless this attempt still owns the wrapper and its stream has not died mid-setup.

    The stream-ended check turns a loss between ``session_start`` and ``connect`` resuming into a typed
    failure instead of a success reporting a stream that is already gone (``_ConnectOutcome.stream_ended``).
    """
    if self._disconnecting or self._outcome is not outcome or self._client is not client:
      raise XmppConnectionError("the established session was aborted by a concurrent disconnect")
    if outcome.stream_ended:
      raise XmppConnectionError("the XMPP stream ended during session setup")

  async def _watch_keepalive(self, client: ClientXMPP) -> None:
    """Probe the server on the configured cadence until cancelled (docs/10-XMPP-Roadmap.md, Phase 0).

    The loop survives recovery: while the stream is down the probes fail fast (``ping_once`` refuses a
    dead transport), and once the session re-establishes the next probe runs against it. A deadline
    miss only counts against the session it was issued on (``_session_epoch``): the recovery may
    already have replaced the stream before a stale deadline fires, and killing that healthy session
    would be a self-inflicted reconnect loop. An unexpected probe failure must never silently kill
    keepalive, so it is logged loudly and requested as a recovery under the same epoch rule.
    """
    keepalive = self._config.keepalive
    while True:
      await asyncio.sleep(keepalive.interval_seconds)
      epoch = self._session_epoch
      try:
        await ping_once(client, keepalive.timeout_seconds)
      except XmppPingError as exc:
        # A correlated error answer still demonstrates that the stream is responsive.
        _LOGGER.debug("XMPP keepalive for %s was answered with %s", self._config.jid, exc.condition)
      except XmppTimeoutError as exc:
        if self._session_epoch != epoch:
          _LOGGER.debug("XMPP keepalive for %s missed a deadline on a replaced session: %s", self._config.jid, exc)
          continue
        _LOGGER.warning("XMPP keepalive for %s expired: %s", self._config.jid, exc)
        self._request_recovery(client, str(exc))
      except XmppConnectionError as exc:
        # The stream is down: a recovery is in flight, or the disconnected handler owns the request.
        _LOGGER.debug("XMPP keepalive for %s found no stream: %s", self._config.jid, exc)
      except Exception as exc:
        if self._session_epoch != epoch:
          _LOGGER.debug("XMPP keepalive for %s failed on a replaced session: %s", self._config.jid, exc)
          continue
        _LOGGER.exception("XMPP keepalive probe for %s failed unexpectedly", self._config.jid)
        self._request_recovery(client, "keepalive probe failed unexpectedly")

  def _request_recovery(self, client: ClientXMPP, reason: str) -> None:
    """End a half-open stream so the ``disconnected`` handler starts the same-client re-establishment.

    Idempotent per stream end: ``_recovery_armed`` is set here and cleared when the session comes back
    (``_on_stream_reestablished``) or the wrapper disconnects, so the keepalive timeout, the resulting
    stream end, and a racing transport loss produce exactly one recovery. The zero close wait aborts a
    half-open stream immediately after attempting the stream footer (docs/10-XMPP-Roadmap.md, Phase 0);
    with no transport left the library fires ``disconnected`` directly and the handler takes over.
    slixmpp's own ``XMLStream.reconnect`` is deliberately not used: it registers a disposable event
    handler the wrapper neither owns nor can cancel, so a teardown racing the recovery could let a
    fresh, unowned connection attempt start after ``disconnect()`` returned (module docstring).
    """
    if self._recovery_armed:
      return
    self._recovery_armed = True
    _LOGGER.warning("requesting XMPP reconnection for %s: %s", self._config.jid, reason)
    client.disconnect(0.0, reason)  # pyright: ignore[reportUnknownMemberType]

  def _on_stream_lost(self, client: ClientXMPP, reason: object) -> None:
    """Post-establishment stream end: report one transition and start the same-client recovery.

    Runs inside slixmpp's ``disconnected`` dispatch. Wrapper-initiated teardowns report nothing (the owner
    called ``disconnect`` and knows), and the recovery's own disconnect step re-fires this event
    synchronously when the transport is already gone, which ``_stream_reported`` collapses into the one
    real report. The connect window is excluded: a stream dying there belongs to the pending ``connect``
    (``_require_connect_owner`` fails it via ``stream_ended``) and its teardown discards the client. The
    fresh connection is started here, on the same client object, through the same ``connect`` seam the
    wrapper's own lifecycle uses: during a teardown the guards above make a late attempt impossible,
    and every attempt stays registered in slixmpp's cancellable connection-attempt slot
    (``_request_recovery``).
    """
    if self._state is not _ClientState.CONNECTED or self._disconnecting or self._client is not client:
      return
    if self._stream_reported:
      return
    self._stream_reported = True
    self._recovery_armed = True
    reason_text = _reason_text(reason)
    self._report_transition(client, ConnectionState.DISCONNECTED, reason=reason_text)
    self._start_connect(client)

  def _on_stream_reestablished(self, client: ClientXMPP, *, resumed: bool) -> None:
    """Post-establishment re-establishment: refresh the session facts and report the transition.

    Runs inside slixmpp's ``session_start`` (fresh stream after recovery) or ``session_resumed`` (XEP-0198,
    issue #16) dispatch. The recovery bookkeeping clears before the report so a subsequent stream end
    reports ``recovery_scheduled`` accurately.
    """
    if self._state is not _ClientState.CONNECTED or self._disconnecting or self._client is not client:
      # A settled-but-failed connect outcome means the attempt's teardown owns this client.
      return
    self._stream_reported = False
    self._recovery_armed = False
    # The session the probes were issued on is gone: stale deadline misses from the previous stream
    # must not trigger a recovery against this one (see _watch_keepalive).
    self._session_epoch += 1
    state = ConnectionState.RESUMED if resumed else ConnectionState.RECONNECTED_FRESH
    self._report_transition(client, state, session=self._session_info(client))

  def _report_transition(
    self,
    client: ClientXMPP,
    state: ConnectionState,
    *,
    reason: str | None = None,
    session: SessionInfo | None = None,
  ) -> None:
    """Hand one ``StreamTransition`` to the owner's receiver; see ``StreamTransition`` (values.py)."""
    if self._on_stream_transition is None:
      return
    transition = StreamTransition(
      state=state,
      reason=reason,
      session=session,
      # Every reported stream end has recovery scheduled (wrapper-initiated teardowns report nothing);
      # the explicit flag keeps that contract visible to receivers instead of implying it.
      recovery_scheduled=state is ConnectionState.DISCONNECTED,
    )
    try:
      self._on_stream_transition(transition)
    except Exception:
      # A faulty receiver must not break slixmpp's event dispatch (its remaining handlers still run);
      # the log keeps the failure loud for the operator.
      _LOGGER.exception("stream transition receiver failed for %s", self._config.jid)

  def _session_info(self, client: ClientXMPP) -> SessionInfo:
    return SessionInfo(
      bound_jid=str(client.boundjid),
      resource=client.boundjid.resource,
      tls_version=_tls_version(client),
    )

  async def _prepare_discovery(self, client: ClientXMPP) -> None:
    """Write the configured disco identity and derive the caps verification string (issue #14).

    Runs after session establishment while the attempt owns the wrapper, so the bound JID is final:
    the static disco store keys its nodes by it, and the prepared ``caps_node#ver`` node answers peer
    queries for the lifetime of the stream. Every await here resolves against local state — the
    static disco store and the caps cache — with no network I/O, so the preparation needs no share of
    ``connect``'s bounded wait; that window covers session establishment alone. ``update_caps``
    derives the verification string from the advertised disco#info and swallows ``XMPPError``
    internally, so the verstring re-check below is the fail-loud gate (docs/00-Intro.md): a bridge
    whose caps derivation failed is unusable, not degradable, and its ``connect`` fails with a typed
    error.
    """
    disco = _disco_plugin(client)
    caps = _caps_plugin(client)
    _add_disco_identity(
      disco,
      self._config.disco.identity_category,
      self._config.disco.identity_type,
      self._config.disco.identity_name,
    )
    # broadcast=False: initial presence is the bootstrap's decision (30-NATS-RPC.md), and the caps
    # out-filter stamps any future available presence once the verstring exists.
    await _caps_update(caps)
    _require_verstring(await _caps_verstring(caps))

  def _build_client(self) -> AdmissionClientXMPP:
    """Build a fresh slixmpp client from XmppConfig (the factory seam of this wrapper).

    The client is an ``AdmissionClientXMPP``: slixmpp's inbound parser is replaced by the secure
    admission layer (see ``admission.py`` for its contract), with the budgets this wrapper received.
    """
    config = self._config
    jid = f"{config.jid}/{config.resource}" if config.resource is not None else config.jid
    # A custom context changes only the trust roots: slixmpp's default context and this one both keep
    # check_hostname and CERT_REQUIRED, and no code path may weaken that (issue #12 non-goals).
    ssl_context = ssl.create_default_context(cafile=config.tls_ca_file) if config.tls_ca_file is not None else None
    # slixmpp's SASL security policy refuses every mechanism on a plaintext stream by default
    # (unencrypted_plain: False), which would leave the documented DISABLED opt-out unable to
    # authenticate at all (docs/00-Intro.md). Permit PLAIN there — the only mechanism allowed off
    # TLS, per the SaslMechanism allowlist; SCRAM stays TLS-only in every mode.
    plugin_config = {"feature_mechanisms": {"unencrypted_plain": True}} if config.tls_mode is TlsMode.DISABLED else None
    client = AdmissionClientXMPP(
      jid,
      config.password.get_secret_value(),
      self._inbound_budgets,
      plugin_config=plugin_config,
      ssl_context=ssl_context,
      sasl_mech=config.sasl_mechanism.value if config.sasl_mechanism is not None else None,
    )
    client.enable_starttls = config.tls_mode is TlsMode.STARTTLS
    client.enable_direct_tls = config.tls_mode is TlsMode.DIRECT_TLS
    client.enable_plaintext = config.tls_mode is TlsMode.DISABLED
    # The protocol plugins answer their IQ exchanges inside the stream (package docstring); this wrapper
    # only writes the configured identity and derives the caps verification string at session
    # establishment (_prepare_discovery). XEP-0115 pulls its declared dependencies (xep_0030, xep_0128,
    # xep_0004) automatically; registering xep_0030 first keeps that ordering deterministic.
    _register_plugin(client, "xep_0030")
    # sha-1 is the library's only ecosystem-baseline generation algorithm (docs/99-TODO.md); the
    # verification string itself is always derived from the advertised disco#info (docs/00-Intro.md).
    _register_plugin(client, "xep_0115", {"hash": "sha-1", "caps_node": config.disco.caps_node})
    # XEP-0199 answers inbound pings (30-NATS-RPC.md, IQ Handling); the plugin's own keepalive stays
    # pinned off because the wrapper owns the probe loop and the recovery (module docstring), and the
    # library's keepalive would reconnect outside the wrapper's lifecycle and bookkeeping.
    _register_plugin(client, "xep_0199", {"keepalive": False})
    return client

  def _start_connect(self, client: ClientXMPP) -> None:
    # The returned attempt future is owned by slixmpp (it tracks it internally); dropping it here is
    # deliberate. The bare-Future return type is unknown to strict pyright (slixmpp 1.18).
    if self._config.host is not None and self._config.port is not None:
      client.connect(self._config.host, self._config.port)  # pyright: ignore[reportUnknownMemberType]
    else:
      client.connect()  # pyright: ignore[reportUnknownMemberType]

  def _register_handlers(self, client: AdmissionClientXMPP) -> _ConnectOutcome:
    """Register the connect-window and session-lifetime event handlers; return the settlement channel.

    Connect-window handlers only record outcomes: cleanup runs in ``connect``/``_abandon`` after the
    wait returns. Once a session is established the same handlers drive the wrapper's recovery and
    refusal paths (``_request_recovery``, ``client.abort``) directly from the dispatch; the recovery's
    fresh connection is started through ``connect`` itself, which only schedules the attempt task, so
    no handler blocks inside the machinery it triggers.
    """
    outcome = _ConnectOutcome()

    def refuse_session_setup(error: XmppClientError) -> None:
      # During the connect window the typed error settles the pending connect; after establishment the
      # outcome is already settled and the same violation aborts the transport instead (fail loud: the
      # re-established stream is refused, and the disconnected handler schedules recovery for it).
      if not outcome.fail(error):
        _LOGGER.error("refusing re-established XMPP session for %s: %s", self._config.jid, error)
        # The refused stream is a fresh stream end of a re-established session: the abort's
        # ``disconnected`` must report its own transition and schedule a new recovery instead of
        # being collapsed into the previous stream's bookkeeping (which would wedge the wrapper on
        # a dead client, because the previous recovery's reconnect machinery is already consumed).
        self._stream_reported = False
        self._recovery_armed = False
        client.abort()

    def on_session_start(event: object) -> None:
      # Transport-TLS enforcement (package docstring): slixmpp would happily authenticate on a stream
      # whose server never offered STARTTLS, so the wrapper refuses the session itself.
      if self._config.tls_mode is not TlsMode.DISABLED and not _stream_is_encrypted(client):
        refuse_session_setup(XmppTlsError("server completed stream negotiation without transport TLS"))
        return
      # Authentication enforcement (package docstring): slixmpp skips SASL and binds directly when a
      # server advertises no mechanisms, so the wrapper refuses an unauthenticated session in every
      # mode; SASL negotiation is mandatory before resource binding (RFC 6120).
      if not client.authenticated:
        refuse_session_setup(XmppAuthenticationError("server completed the session without authentication"))
        return
      if outcome.future.done():
        # A re-establishment of this client (keepalive timeout or transport-loss recovery): the
        # connect-window outcome settled long ago. A settled-but-failed outcome means the attempt is
        # being abandoned and its teardown owns this client; _on_stream_reestablished's ownership
        # guard skips the report and the teardown closes the stream.
        self._on_stream_reestablished(client, resumed=False)
        return
      outcome.succeed(self._session_info(client))

    def on_session_resumed(event: object) -> None:
      # XEP-0198 resumption keeps the logical stream alive across the reconnect (30-NATS-RPC.md); the
      # wrapper only refreshes its facts and reports. session_start does not fire for a resumed stream,
      # so this is the sole re-establishment signal for that case (verified when issue #16 lands).
      self._on_stream_reestablished(client, resumed=True)

    def on_auth_failed(event: object) -> None:
      # slixmpp fires this event per rejected mechanism and would then fall through to the server's
      # remaining mechanisms (feature_mechanisms/mechanisms.py, _handle_fail). The wrapper fails
      # fast on the first rejection so a credential rejection is never softened into a weaker
      # mechanism's retry; pin sasl_mechanism to restrict negotiation to exactly one mechanism.
      outcome.fail(XmppAuthenticationError("server rejected authentication (credentials or pinned SASL mechanism)"))

    def on_failed_all_auth(event: object) -> None:
      # Fires when slixmpp cannot attempt any mechanism at all: credentials unusable, the pinned
      # mechanism missing, or every mechanism refusing the stream's security state (an unencrypted
      # stream cancels PLAIN/SCRAM inside slixmpp). slixmpp disconnects on its own afterwards.
      # With transport TLS required, the plaintext-stream refusal IS the missing-TLS signal: no
      # mechanism is ever attempted on an unencrypted stream (only tls_mode DISABLED permits one,
      # and then this branch is skipped), so classify it as XmppTlsError instead of an
      # authentication error that would send the operator credential-hunting (package docstring).
      # The same reasoning makes a server-side mechanism rejection (failed_auth) unreachable on a
      # required-TLS plaintext stream, so on_auth_failed needs no such branch.
      if self._config.tls_mode is not TlsMode.DISABLED and not _stream_is_encrypted(client):
        outcome.fail(XmppTlsError("the server offered no transport TLS for the configured tls_mode"))
        return
      outcome.fail(XmppAuthenticationError("no usable SASL mechanism or the server rejected authentication"))

    def on_connection_failed(data: object) -> None:
      if isinstance(data, ssl.SSLError):
        # Certificate and handshake failures are deterministic; slixmpp's retry loop would keep
        # re-failing them forever, so they terminate the attempt immediately.
        outcome.fail(XmppTlsError(f"TLS connection failed: {data}"))
      else:
        outcome.record_transport_failure(data)

    def on_disconnected(reason: object) -> None:
      # Fires for every stream end, including our own cleanup and later operational drops. Mark the
      # attempt's stream ended first: a loss after the outcome already settled as success must fail the
      # pending connect (see _require_connect_owner) instead of reporting a dead stream.
      outcome.stream_ended = True
      if not outcome.future.done():
        # Only a pre-session loss during the connect window is a connect failure. A failed TLS upgrade
        # surfaces here first: the event loop aborts the transport (connection_lost carries the
        # SSLError into this event) before XMLStream.start_tls's own handler runs, so classify the
        # reason instead of relying on the later ssl_invalid_chain event. This is also the fallback
        # for failures slixmpp reports without any event: a credential value that fails SASLprep makes
        # slixmpp disconnect silently (feature_mechanisms/mechanisms.py, _send_auth), so a credential
        # problem can classify here as a connection failure (docs/99-TODO.md).
        if isinstance(reason, ssl.SSLError):
          outcome.fail(XmppTlsError(f"TLS connection failed: {reason}"))
          return
        outcome.fail(XmppConnectionError("stream closed before a session was established"))
        return
      self._on_stream_lost(client, reason)

    client.add_event_handler("session_start", on_session_start)
    client.add_event_handler("session_resumed", on_session_resumed)
    client.add_event_handler("failed_auth", on_auth_failed)
    client.add_event_handler("failed_all_auth", on_failed_all_auth)
    client.add_event_handler("connection_failed", on_connection_failed)
    client.add_event_handler("disconnected", on_disconnected)
    return outcome

  async def _abandon(self, client: ClientXMPP, outcome: _ConnectOutcome | None = None) -> None:
    """Tear down a failed connect attempt and return the wrapper to the disconnected state.

    ``outcome`` is the attempt's settlement channel when the caller holds it; it only refines the
    teardown log (a disconnect-caused abort is reported as such instead of a failure).
    """
    # The first cancel stops the in-flight attempt (and its rescheduled retry sleeps); the second is a
    # safety net for an attempt rescheduled between the failure event and this cleanup.
    try:
      client.cancel_connection_attempt()
      await self._close_client(client)
      client.cancel_connection_attempt()
    finally:
      # A cancellation arriving during the close await interrupts the slixmpp-side teardown (its own
      # abort fallback still completes independently); the lifecycle state must be restored
      # synchronously so the wrapper is never left wedged in connecting (class docstring). The
      # ownership check mirrors connect(): a concurrent disconnect() may already have completed the
      # reset, and a stale teardown must never clobber a newer attempt's registration.
      if self._client is client:
        self._state = _ClientState.DISCONNECTED
        self._client = None
        self._outcome = None
      if outcome is not None and outcome.aborted_by_disconnect:
        _LOGGER.info("XMPP connect for %s was aborted by a concurrent disconnect and torn down", self._config.jid)
      else:
        _LOGGER.warning("XMPP connect for %s failed and was torn down", self._config.jid)

  async def _close_client(self, client: ClientXMPP, close_wait_seconds: float = _DISCONNECT_TIMEOUT_SECONDS) -> None:
    # Mirrors the proven disconnect sequence of tests/integration/xmpp_server.py: slixmpp 1.18 only
    # cancels a pending connection attempt when a transport exists, and only cancels its outbound
    # filter loop in XMLStream.__del__, so both are handled explicitly here.
    if client.transport is None:
      client.cancel_connection_attempt()
    # slixmpp 1.18 leaves `disconnected` as a bare (unparameterized) Future; strict pyright cannot
    # infer its result type. Capture it before disconnect(): the no-transport branch resolves it and
    # replaces the attribute immediately.
    disconnected = client.disconnected  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
    client.disconnect()  # pyright: ignore[reportUnknownMemberType]
    try:
      # The shield isolates this window's timeout from the shared future: an aborting disconnect()
      # and the aborted connect's own _abandon() may wait on the same `disconnected` future, and a
      # plain wait_for's timeout cancellation would cancel the future out from under the sibling,
      # surfacing as a spurious CancelledError in the sibling's caller instead of the documented
      # typed outcome. A genuine cancellation of this task still propagates through the shield.
      await asyncio.wait_for(
        asyncio.shield(disconnected),  # pyright: ignore[reportUnknownArgumentType]
        timeout=close_wait_seconds,
      )
    except TimeoutError:
      # The close fallback: a stalled server must not block teardown; abort() runs inside slixmpp.
      pass
    # slixmpp only cancels its outbound filter loop in XMLStream.__del__, which leaves a pending task
    # when the loop closes; cancel it explicitly so a cycle leaks no task.
    out_filters = cast("asyncio.Future[object] | None", client._run_out_filters)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]
    if out_filters is not None and not out_filters.done():
      out_filters.cancel()
      with contextlib.suppress(asyncio.CancelledError):
        await out_filters


def _reason_text(reason: object) -> str:
  """Render a ``disconnected`` event reason for transition reports and recovery requests; slixmpp
  delivers either the disconnect reason string or the transport exception (xmlstream.py)."""
  if reason is None:
    return "stream lost without a reason"
  if isinstance(reason, str):
    return reason
  return f"{type(reason).__name__}: {reason}"


def _stream_is_encrypted(client: ClientXMPP) -> bool:
  # Same signal slixmpp's own SASL security callback uses (feature_mechanisms): a completed STARTTLS
  # upgrade is recorded in the negotiated feature set, and Direct TLS exposes an SSL socket object from
  # the first transport byte. asyncio's TLS transport exposes an SSLObject (not an SSLSocket), so both
  # types must be accepted.
  return "starttls" in client.features or isinstance(client.socket, (ssl.SSLSocket, ssl.SSLObject))


def _tls_version(client: ClientXMPP) -> str | None:
  # Only SSL sockets carry a negotiated version: asyncio exposes the TLS peer as an SSLObject (not an
  # SSLSocket, despite slixmpp's declared attribute type), and a plaintext stream's socket is neither
  # (SessionInfo: tls_version is None exactly when transport TLS is disabled by configuration).
  if isinstance(client.socket, (ssl.SSLSocket, ssl.SSLObject)):
    return client.socket.version()
  return None


def _require_verstring(verstring: str | None) -> None:
  """The fail-loud gate of ``_prepare_discovery``: an empty derivation is a typed failure.

  ``update_caps`` swallows ``XMPPError`` internally, so the derived verification string is the only
  signal the preparation left behind (docs/00-Intro.md): a bridge without it is unusable, not
  degradable, and its ``connect`` fails instead of advertising a caps-less session.
  """
  if not verstring:
    raise XmppClientError("entity capabilities derivation produced no verification string")


def _register_plugin(client: ClientXMPP, name: str, pconfig: dict[str, str | bool] | None = None) -> None:
  """Enable one slixmpp protocol plugin on the client (the wrapper's only plugin seam).

  slixmpp 1.18 declares ``register_plugin`` partially untyped, so the call is confined here like the
  other library-boundary helpers; a KeyError from an unknown plugin name is a programming error, not
  an operator-facing failure.
  """
  client.register_plugin(name, pconfig)  # pyright: ignore[reportUnknownMemberType]


def _disco_plugin(client: ClientXMPP) -> XEP_0030:
  """Return the client's XEP-0030 plugin (issue #14 discovery advertisement).

  slixmpp's plugin manager is a string-keyed registry with untyped ``__getitem__`` (slixmpp 1.18);
  reaching into it is confined to this thin accessor inside the wrapper (AGENTS.md, "XMPP access
  through the wrapper").
  """
  plugin: XEP_0030 = client.plugin["xep_0030"]  # pyright: ignore[reportUnknownVariableType]
  return plugin


def _caps_plugin(client: ClientXMPP) -> XEP_0115:
  """Return the client's XEP-0115 plugin; see ``_disco_plugin`` for the registry boundary."""
  plugin: XEP_0115 = client.plugin["xep_0115"]  # pyright: ignore[reportUnknownVariableType]
  return plugin


def _add_disco_identity(disco: XEP_0030, category: str, itype: str, name: str) -> None:
  """Register one disco identity on the client's base node; only the side effect is needed.

  slixmpp 1.18 leaves ``add_identity``'s Future unparameterized, so the call is confined here like the
  other library-boundary helpers.
  """
  disco.add_identity(category, itype, name)  # pyright: ignore[reportUnknownMemberType]


async def _caps_update(caps: XEP_0115) -> None:
  """Derive the caps verification string and register the ``caps_node#ver`` node (issue #14).

  ``broadcast=False`` always: initial presence is the bootstrap's decision (30-NATS-RPC.md), and the
  caps out-filter stamps any future available presence once the verstring exists.
  """
  await caps.update_caps(broadcast=False)


async def _caps_verstring(caps: XEP_0115) -> str | None:
  """Return the caps verification string assigned to the bridge's own JID, or None.

  slixmpp 1.18 leaves ``get_verstring``'s parameter and Future unparameterized; the value is a
  base64 string (XEP-0115).
  """
  return cast("str | None", await caps.get_verstring())  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
