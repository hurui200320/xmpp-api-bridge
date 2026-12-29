"""Keepalive probing and same-client stream recovery for the wrapper (issue #15,
docs/10-XMPP-Roadmap.md, Phase 0).

``StreamSupervisor`` owns the wrapper's stream-liveness state machine: the periodic XEP-0199
probe loop, the same-client recovery of a lost or half-open stream, the logical-stream epoch
(issue #16), and the typed ``StreamTransition`` reports to the session owner. It is constructed
and driven by ``XmppClient`` (``client.py``), which supplies every collaborator at construction
time and keeps ownership of the connect lifecycle itself; the supervisor never reaches into the
client's state. The recovery re-establishes the stream on the same slixmpp client object so
plugin state and — from issue #16 — XEP-0198 resumption state survive, and it deliberately
avoids slixmpp's ``XMLStream.reconnect`` (its disposable event handler is neither owned nor
cancellable, so a teardown racing the recovery could start an unowned attempt). A recovery
attempt that dies before its session was established is a stream end of its own: its
``disconnected`` event re-enters the same path, so the retry continues instead of wedging the
wrapper on a dead client. A synchronous failure of the recovery machinery itself (the connect
start or the half-open teardown) is guarded the same way: it is logged loudly and the probe loop
re-requests, so a bug escape degrades to a retrying loop instead of a silent wedge.

Package-internal module: other packages import the public names from
``xmpp_api_bridge.xmpp``.

Package-internal API: ``StreamSupervisor``.
"""

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable

from slixmpp import ClientXMPP

from xmpp_api_bridge.config import KeepaliveConfig
from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.xmpp.errors import XmppConnectionError, XmppPingError, XmppTimeoutError
from xmpp_api_bridge.xmpp.ping import ping_once
from xmpp_api_bridge.xmpp.stream_facts import reason_text, session_info
from xmpp_api_bridge.xmpp.values import SessionInfo, StreamTransition

_LOGGER = logging.getLogger(__name__)


class StreamSupervisor:
  """Keeps one established XMPP session alive and reports its transitions.

  The supervisor is created once per ``XmppClient`` and persists across the wrapper's
  connect/disconnect cycles: ``start_session`` resets the per-session bookkeeping and arms
  the probe loop, ``stop`` cancels the loop (and joins it, so the wrapper's teardown never
  abandons tasks), and the event handlers of the wrapper forward observed stream events after
  their ownership guard passes. Every forwarded stream end — a transport loss, the half-open
  teardown a keepalive deadline miss requests, or the death of a recovery attempt before its
  session was established — reports one ``DISCONNECTED`` transition and starts the same-client
  recovery; ``_recovery_armed`` makes that recovery request idempotent for the racing triggers
  (the keepalive timeout, the teardown it requests, and a concurrent transport loss produce
  exactly one request).

  Reported states: ``DISCONNECTED`` (with ``recovery_scheduled=True``) when an established
  stream ends outside a wrapper-initiated teardown or when a recovery attempt dies before its
  session was established, ``RECONNECTED_FRESH`` when the same client re-establishes it, and
  ``RESUMED`` once XEP-0198 resumption (issue #16) is active. The first establishment of a
  connect is reported by ``connect``'s return value, never by the supervisor; wrapper-initiated
  teardowns report nothing.
  """

  def __init__(
    self,
    *,
    keepalive: KeepaliveConfig,
    owner_jid: str,
    on_transition: Callable[[StreamTransition], None] | None,
    start_connect: Callable[[ClientXMPP], None],
    reprepare_discovery: Callable[[ClientXMPP], Awaitable[None]],
  ) -> None:
    self._keepalive = keepalive
    # Log identity of the account; the supervisor logs in its own voice and never touches the
    # owner's config beyond what construction passed in.
    self._owner_jid = owner_jid
    self._on_transition = on_transition
    # The connect seam of the wrapper: the recovery starts the fresh connection through the
    # same entry point the wrapper's own lifecycle uses, so every attempt stays registered in
    # slixmpp's cancellable connection-attempt slot (``_request_recovery``).
    self._start_connect = start_connect
    # The wrapper's discovery preparation (all-local awaits, no network I/O): re-run after every
    # fresh re-establishment, see ``on_stream_reestablished``.
    self._reprepare_discovery = reprepare_discovery
    # The keepalive probe task of the established session (None while disconnected, connecting,
    # or when keepalive is disabled by configuration).
    self._probe_task: asyncio.Task[None] | None = None
    # In-flight discovery re-preparations of recent recoveries; tracked so the wrapper's teardown
    # joins them instead of abandoning tasks, and self-cleaning through the done callback.
    self._reprepare_tasks: set[asyncio.Task[None]] = set()
    # Incremented on every same-client re-establishment: a probe records the epoch it was
    # issued on so a deadline miss that outlives the stream it probed (the recovery already
    # re-established the session before the stale deadline fired) is not mistaken for a dead
    # current stream.
    self._session_epoch = 0
    # True from the moment a same-client re-establishment is requested until the session comes
    # back; guards the recovery path against double requests (the keepalive timeout, the
    # resulting stream end, and a transport loss can race, and a probe deadline miss must not
    # stack a second request onto the recovery the disconnected handler already started).
    self._recovery_armed = False
    # The logical XMPP stream's identity (docs/20-NATS-Producer.md, Event Envelope and Identity;
    # issue #16). A placeholder until the first attempt begins — never reported, because every
    # establishment path allocates or retains a real value before any session facts are built:
    # ``begin_attempt`` allocates for a connect, a fresh re-establishment re-allocates, and a
    # resumed re-establishment retains the attempt's allocation.
    self._stream_epoch = str(uuid.uuid4())

  def begin_attempt(self) -> str:
    """Allocate the logical-stream epoch of a fresh connect attempt (module docstring).

    Called by ``connect`` before the client is built: a new slixmpp client is a new logical
    stream, so every connect cycle gets a fresh epoch regardless of what the previous one held.
    The supervisor keeps the value for the session's lifetime — a resumed re-establishment
    retains it, only a fresh one replaces it (``on_stream_reestablished``).
    """
    self._stream_epoch = str(uuid.uuid4())
    return self._stream_epoch

  def start_session(self, client: ClientXMPP) -> None:
    """Begin supervising a newly established session: reset the bookkeeping and arm the probe
    loop (the caller has just set its lifecycle state to connected)."""
    # The supervisor persists across the wrapper's connect cycles, so a recovery armed by the
    # previous session (its teardown raced the recovery) must not survive into this one.
    self._recovery_armed = False
    self._session_epoch = 0
    if self._keepalive.enabled:
      self._probe_task = asyncio.create_task(self._watch_keepalive(client), name=f"xmpp-keepalive-{self._owner_jid}")

  async def stop(self) -> None:
    """Cancel the probe loop and every in-flight discovery re-preparation, joining each task so a
    wrapper teardown returns without abandoned tasks. Idempotent. A cancellation of the caller
    itself (a cancelled ``disconnect``, client.py's teardown contract) propagates only after every
    task has completed: a cancellation landing inside a join interrupts that await, and the join is
    retried, so the no-abandoned-tasks guarantee survives the propagation. The caller's own
    cancellation is identified by growth of the current task's ``cancelling()`` count against the
    baseline captured at entry (see the comment below), which neither misfires on a cancellation
    the caller had already captured nor misses one that coincides with a child's own cancellation."""
    tasks = list(self._reprepare_tasks)
    if self._probe_task is not None:
      tasks.append(self._probe_task)
    self._probe_task = None
    self._reprepare_tasks.clear()
    for task in tasks:
      task.cancel()
    # The caller's own cancellation is detected by growth of this task's cancelling() count
    # against the entry baseline, not by attributing a join's CancelledError: a caller
    # cancellation delivered in the same iteration in which a joined child completes its own
    # cancellation raises one CancelledError at the join whose source no exception attribute
    # distinguishes (the child's cancelled() flag is already true in that race), while the count
    # grows for every caller cancel() no matter which await it lands on. The baseline also keeps
    # a cancellation the caller had already captured before calling stop() from raising one that
    # never happened.
    caller = asyncio.current_task()
    caller_baseline = caller.cancelling() if caller is not None else 0
    for task in tasks:
      try:
        while not task.done():
          try:
            await asyncio.shield(task)
          except asyncio.CancelledError:
            # The joined child's own cancellation or the caller's own: the join is retried either
            # way, so every task completes before stop() returns or propagates the caller's
            # cancellation (identified against the entry baseline after the loop).
            pass
        # Retrieve the completed task's outcome: a task that finished before its join started (a
        # cancelled probe dying instantly) would otherwise keep its exception unretrieved.
        task.result()
      except asyncio.CancelledError:
        # The child's own cancellation; the expected outcome of every task this call cancelled.
        pass
      except Exception:
        # Both task bodies catch Exception by contract, so this is a bug escape, not an operational
        # outcome; it must never abort the wrapper's teardown (a raise here would skip the
        # slixmpp-side close and wedge the wrapper on a live stream), so it is logged loudly and
        # the join continues.
        _LOGGER.exception("supervision task failed while stopping for %s", self._owner_jid)
    if caller is not None and caller.cancelling() > caller_baseline:
      raise asyncio.CancelledError

  def on_stream_lost(self, client: ClientXMPP, reason: object) -> None:
    """Post-establishment stream end: report one transition and start the same-client recovery.

    Runs inside slixmpp's ``disconnected`` dispatch, after the caller's ownership guard.
    Wrapper-initiated teardowns never reach this point (the owner called ``disconnect`` and
    knows). Every forwarded event is a real stream end — slixmpp delivers ``disconnected``
    exactly once per transport (``connection_lost``, or the no-transport ``disconnect``
    branch) — so each one reports its own transition, and a recovery attempt that dies before
    its ``session_start`` re-enters here to re-request the recovery instead of wedging the
    wrapper on a dead client. The fresh connection is started here, on the same client object,
    through the wrapper's connect seam: every attempt stays registered in slixmpp's
    cancellable connection-attempt slot (``_request_recovery``).
    """
    self._recovery_armed = True
    self._report_transition(ConnectionState.DISCONNECTED, reason=reason_text(reason))
    try:
      self._start_connect(client)
    except Exception:
      # A synchronous start failure is a bug escape (slixmpp 1.18's connect only schedules the
      # attempt task, client.py): it must neither escape into slixmpp's event dispatch nor wedge
      # the wrapper silently. The flag goes back down so the probe loop's no-stream branch
      # re-requests the recovery (see _watch_keepalive), and the log keeps the escape loud. With
      # keepalive disabled there is no probe loop to re-request; that fallback relies on the
      # recorded unreachability of this path (docs/99-TODO.md, "Recovery-Machinery Bug-Escape
      # Guards Have No Retry Fallback Without the Probe Loop").
      self._recovery_armed = False
      _LOGGER.exception("starting the recovery connection failed for %s", self._owner_jid)

  def on_stream_reestablished(self, client: ClientXMPP, *, resumed: bool) -> None:
    """Post-establishment re-establishment: refresh the session facts and schedule the report.

    Runs inside slixmpp's ``session_start`` (fresh stream after recovery) or
    ``session_resumed`` (XEP-0198, issue #16) dispatch, after the caller's ownership guard.
    The recovery bookkeeping clears first so a subsequent stream end reports
    ``recovery_scheduled`` accurately, and the session epoch advances immediately: a probe
    deadline that outlives the stream it probed must not count against this one (see
    ``_watch_keepalive``). A successful resumption retains the logical stream's epoch (docs/20,
    Event Envelope and Identity); a fresh re-establishment allocates a new one, because the old
    logical stream is dead. A resumed stream keeps its bound JID, so its facts are reported
    directly; a fresh stream is reported only after the discovery re-preparation completes
    (``_reprepare_and_report``), so the owner's fresh-stream bootstrap sees a fully prepared
    session. The preparation task captures this session's epoch and reports only while the
    stream is still the live one (``_reprepare_and_report``).
    """
    self._recovery_armed = False
    # The session the probes were issued on is gone: stale deadline misses from the previous
    # stream must not trigger a recovery against this one (see _watch_keepalive).
    self._session_epoch += 1
    if not resumed:
      self._stream_epoch = str(uuid.uuid4())
    session = session_info(client, self._stream_epoch)
    if resumed:
      self._report_transition(ConnectionState.RESUMED, session=session)
      return
    epoch = self._session_epoch
    task = asyncio.create_task(
      self._reprepare_and_report(client, session, epoch), name=f"xmpp-discovery-reprepare-{self._owner_jid}"
    )
    self._reprepare_tasks.add(task)
    task.add_done_callback(self._reprepare_tasks.discard)

  async def _reprepare_and_report(self, client: ClientXMPP, session: SessionInfo, epoch: int) -> None:
    """Re-run the wrapper's discovery preparation for a freshly re-established stream, then
    report the fresh-stream transition.

    A fresh stream usually carries a server-assigned resource, and the first connect keyed the
    static disco store entries and the caps verification string on the previous bound JID:
    without a re-run, the caps out-filter finds no verification string for the new JID and
    presences lose their caps stamp, and disco#info queries against the new bound JID answer
    without the configured identity. The preparation awaits only local state (client.py's
    ``_prepare_discovery``), so reporting after it lets the owner's fresh-stream bootstrap send
    the initial presence immediately (30-NATS-RPC.md) without missing the capabilities stamp.
    The report and the failure's recovery request are bounded by the captured session epoch
    (``on_stream_reestablished``): a preparation that outlives its stream — the stream died while
    the preparation was pending, or a newer session replaced it — belongs to a session the owner
    can no longer use, so the stale report is dropped and a stale failure never requests a
    recovery against the healthy replacement (the same rule as the probe deadline,
    ``_watch_keepalive``). While a recovery is still armed the current session is dead or being
    torn down, so the fresh-stream report is dropped there too and the recovery's own path
    delivers the next transition. A preparation failure on the live session makes the stream
    unusable rather than degradable (client.py, fail-loud gate), so it requests a recovery like
    any other dead stream and reports nothing: the recovery's own stream end delivers the next
    ``DISCONNECTED``.
    """
    try:
      await self._reprepare_discovery(client)
    except Exception:
      if self._session_epoch != epoch:
        # The prepared session is already gone (a recovery is armed or in flight): the failure
        # belongs to that dead session, and a recovery request here could kill the healthy
        # replacement (the stale-deadline rule, _watch_keepalive).
        _LOGGER.warning("discovery re-preparation failed for a replaced session of %s", self._owner_jid)
        return
      # The recovery bookkeeping is usually clear (on_stream_reestablished ran); if the stream
      # ended again before this failure surfaced, the armed request below is an idempotent no-op
      # and its own path delivers the next transition. Either way this requests a fresh recovery
      # instead of wedging on a stream the wrapper cannot advertise for.
      _LOGGER.exception("discovery re-preparation failed for %s after recovery", self._owner_jid)
      self._request_recovery(client, "discovery re-preparation failed")
      return
    if self._session_epoch != epoch or self._recovery_armed:
      # The prepared stream died or is being torn down while the preparation was pending (its
      # stream end reported the loss and the recovery owns the next transition): a fresh-stream
      # report here would describe a session the owner can no longer bootstrap on.
      _LOGGER.debug("dropped the fresh-stream report for a replaced session of %s", self._owner_jid)
      return
    self._report_transition(ConnectionState.RECONNECTED_FRESH, session=session)

  def on_refused_stream(self, client: ClientXMPP, error: Exception) -> None:
    """A re-established stream failed the TLS/authentication guard: abort it loudly.

    The refusal ends the recovery's bookkeeping before the abort: the abort's stream end is a
    forwarded event of its own and re-enters ``on_stream_lost``, and an armed flag cleared here
    lets a later deadline miss re-request the recovery even if the abort delivered no event.
    Without a fresh request the wrapper would wedge on a dead client, because the previous
    recovery's connect attempt is already consumed. A synchronous abort failure is guarded like
    the other recovery machinery (the guard below), since the call runs inside
    slixmpp's event dispatch.
    """
    _LOGGER.error("refusing re-established XMPP session for %s: %s", self._owner_jid, error)
    self._recovery_armed = False
    try:
      client.abort()
    except Exception:
      # A synchronous abort failure is a bug escape like the connect-start failure in
      # on_stream_lost: a raise here would escape into slixmpp's event dispatch and wedge the
      # wrapper on a dead client. The armed flag is already down, so the probe loop's
      # deadline-miss and no-stream branches re-request the recovery (with keepalive disabled
      # that fallback relies on the recorded unreachability of this path, docs/99-TODO.md), and
      # the log keeps the escape loud.
      _LOGGER.exception("aborting the refused stream failed for %s", self._owner_jid)

  async def _watch_keepalive(self, client: ClientXMPP) -> None:
    """Probe the server on the configured cadence until cancelled (docs/10-XMPP-Roadmap.md, Phase 0).

    The loop survives recovery: while the stream is down the probes fail fast (``ping_once``
    refuses a dead transport), and once the session re-establishes the next probe runs
    against it. A no-stream probe whose armed flag is clear means the previous request's
    machinery failed (the guarded paths in ``on_stream_lost`` and ``_request_recovery``), so the
    probe re-requests the recovery instead of wedging the wrapper on a dead client. A deadline
    miss only counts against the session it was issued on
    (``_session_epoch``): the recovery may already have replaced the stream before a stale
    deadline fires, and killing that healthy session would be a self-inflicted reconnect
    loop. An unexpected probe failure must never silently kill keepalive, so it is logged
    loudly and requested as a recovery under the same epoch rule.
    """
    keepalive = self._keepalive
    while True:
      await asyncio.sleep(keepalive.interval_seconds)
      epoch = self._session_epoch
      try:
        await ping_once(client, keepalive.timeout_seconds)
      except XmppPingError as exc:
        # A correlated error answer still demonstrates that the stream is responsive.
        _LOGGER.debug("XMPP keepalive for %s was answered with %s", self._owner_jid, exc.condition)
      except XmppTimeoutError as exc:
        if self._session_epoch != epoch:
          _LOGGER.debug("XMPP keepalive for %s missed a deadline on a replaced session: %s", self._owner_jid, exc)
          continue
        _LOGGER.warning(
          "XMPP keepalive for %s expired%s: %s",
          self._owner_jid,
          " while a recovery was already in flight" if self._recovery_armed else "",
          exc,
        )
        self._request_recovery(client, str(exc))
      except XmppConnectionError as exc:
        # The stream is down: normally a recovery is in flight (the request below is then a no-op)
        # or the disconnected handler owns the request. A clear armed flag means the previous
        # request's machinery failed (the guarded paths in on_stream_lost and _request_recovery):
        # this re-requests instead of wedging the wrapper on a dead client.
        _LOGGER.debug(
          "XMPP keepalive for %s found no stream%s: %s",
          self._owner_jid,
          " with no recovery in flight" if not self._recovery_armed else "",
          exc,
        )
        self._request_recovery(client, f"the stream is gone: {exc}")
      except Exception as exc:
        if self._session_epoch != epoch:
          _LOGGER.debug("XMPP keepalive for %s failed on a replaced session: %s", self._owner_jid, exc)
          continue
        _LOGGER.exception("XMPP keepalive probe for %s failed unexpectedly", self._owner_jid)
        self._request_recovery(client, "keepalive probe failed unexpectedly")

  def _request_recovery(self, client: ClientXMPP, reason: str) -> None:
    """End a half-open stream so the ``disconnected`` handler starts the same-client
    re-establishment.

    Idempotent per stream end: ``_recovery_armed`` is set here and cleared when the session
    comes back (``on_stream_reestablished``), when a refusal or a machinery failure makes the
    current request void (``on_refused_stream`` and the guard below), and when the next session
    starts (``start_session``), so the keepalive timeout, the resulting stream end, and a racing
    transport loss produce exactly one recovery. The half-open stream is aborted without the
    closing stream tag (docs/10-XMPP-Roadmap.md, Phase 0): a graceful close revokes the server's
    XEP-0198 resumption token (XEP-0198; the server treats the closing tag as a clean end and
    destroys the hibernated session), so writing one would turn every keepalive-detected loss
    into a fresh stream and forfeit the redelivery the resumption exists to provide; ``abort``
    ends the transport directly and the server keeps the session resumable for the recovery's
    ``<resume/>``. The reason rides on the client's ``disconnect_reason``: ``abort`` bypasses
    ``disconnect``'s reason parameter, and ``connection_lost`` reports
    ``disconnect_reason or exception``. With no transport left the library fires ``disconnected``
    directly and the handler takes over.
    slixmpp's own ``XMLStream.reconnect`` is deliberately not used: it registers a disposable
    event handler the wrapper neither owns nor can cancel, so a teardown racing the recovery
    could let a fresh, unowned connection attempt start after ``disconnect()`` returned
    (module docstring).
    """
    if self._recovery_armed:
      return
    self._recovery_armed = True
    _LOGGER.warning("requesting XMPP reconnection for %s: %s", self._owner_jid, reason)
    try:
      if client.transport is None:
        # No transport left: disconnect() takes its no-transport branch, which fires `disconnected`
        # directly and writes nothing — exactly the handover the handler below needs.
        client.disconnect(0.0, reason)  # pyright: ignore[reportUnknownMemberType]
      else:
        # A live half-open transport: end it without the closing stream tag (docstring above), and
        # carry the reason on the attribute `connection_lost` reports. slixmpp 1.18's abort() only
        # schedules teardown work; the call is fire-and-forget here.
        client.disconnect_reason = reason
        client.abort()  # pyright: ignore[reportUnknownMemberType]
    except Exception:
      # A synchronous teardown failure is a bug escape like the connect-start failure in
      # on_stream_lost: it must not wedge the wrapper silently. The flag goes back down so the
      # probe loop's deadline-miss and no-stream branches re-request, and the log keeps the escape
      # loud (see stop() for the codebase's bug-escape rule).
      self._recovery_armed = False
      _LOGGER.exception("ending the half-open stream failed for %s", self._owner_jid)

  def _report_transition(
    self,
    state: ConnectionState,
    *,
    reason: str | None = None,
    session: SessionInfo | None = None,
  ) -> None:
    """Hand one ``StreamTransition`` to the owner's receiver; see ``StreamTransition`` (values.py)."""
    if self._on_transition is None:
      return
    transition = StreamTransition(
      state=state,
      reason=reason,
      session=session,
      # Every reported stream end has recovery scheduled (wrapper-initiated teardowns report
      # nothing); the explicit flag keeps that contract visible to receivers instead of
      # implying it.
      recovery_scheduled=state is ConnectionState.DISCONNECTED,
    )
    try:
      self._on_transition(transition)
    except Exception:
      # A faulty receiver must not break slixmpp's event dispatch (its remaining handlers
      # still run); the log keeps the failure loud for the operator.
      _LOGGER.exception("stream transition receiver failed for %s", self._owner_jid)
