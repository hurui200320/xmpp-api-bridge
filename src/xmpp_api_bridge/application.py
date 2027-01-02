"""The application coordinator: one owner of the composed process's lifecycle.

The composition root (``main.py``) parses the configuration, constructs the probe listener,
the runtime-status owner, the NATS wrappers, and the XMPP client wrapper, and injects every
collaborator into one ``ApplicationCoordinator`` (AGENTS.md, "Constructor wiring"); this module
owns what happens around those collaborators:

- the staged startup of docs/40-Health-Probe.md (Listener and Lifecycle): the probe listener
  first, then storage recovery and lock, NATS connect and expected-stream validation, the XMPP
  session, and the first stream boundary on the ordered path;
- the supervision of the event-production drain (transition_drain.py owns the mapping of the
  XMPP wrapper's typed stream transitions onto ordered ``ConnectionEvent`` publications with the
  correct logical epochs, docs/20-NATS-Producer.md, Unified Ingestion and Publication Order,
  Event Envelope and Identity); XMPP events are never derived from NATS callbacks;
- the runtime-status conditions the composition owns: the storage-ready mark, the XMPP activity
  state (the composition root's transition callback reports it at observation time, and the
  coordinator's own lifecycle transitions report theirs), and the terminal startup latch
  (runtime_status.py assigns every other condition to its owning layer);
- the shutdown and failure handling of issue #17.

Behavioral contract:

- A listener bind failure is fatal: the promised operational interface cannot be provided, the
  process logs and terminates (docs/40-Health-Probe.md, Listener and Lifecycle).
- A typed failure after the listener is up — storage that cannot be opened or locked, a NATS
  connection that cannot be established (the wrapper's typed ``NatsConnectError``; under the pinned
  reconnection policy the common refused-connection and rejected-handshake failures are retried
  inside nats-py's connect through the error callback and keep the documented startup state, so
  only a non-retried escape latches), a definitive expected-stream deviation, an XMPP session that
  cannot be established, or a first boundary that failed definitively — latches its documented
  terminal reason (``STARTUP_FAILURE``, or the publisher's own ``INGESTION_DELIVERY_FAILURE``) and
  keeps the process alive: the probes answer ``DOWN``/``NOT_READY`` until a stop request, and
  recovery is a new process (docs/40-Health-Probe.md, State Transitions). On the publication latch
  the coordinator also disconnects the XMPP client: the bridge must not keep reconnecting as though
  nothing happened (docs/20-NATS-Producer.md, Publication Failure, Readiness, and Recovery).
- A non-definitive startup stream validation is not a verdict about the deployed stream: an
  unanswered or failed inspection and a missing connection are transport or JetStream-API conditions
  (validation.py, ValidationFailureReason), so the startup retries them on a fixed cadence instead of
  latching, keeping the documented startup probe answers (``AWAITING_FIRST_STREAM``, ``UP``) while the
  condition persists (docs/40-Health-Probe.md, State Transitions, NATS_UNAVAILABLE row). The wait is
  preempted by the stop request through the startup task's cancellation.
- An unexpected failure of a supervised task is a bug escape: the full shutdown sequence runs,
  and the typed ``ApplicationFatalError`` makes the process exit non-zero so the orchestrator's
  restart policy takes over (issue #17, fatal-task-failure handling). A supervised drain that
  ended cancelled without any cancel request is the same bug escape: the shutdown sequence's
  final check classifies it from the task's cancellation-count provenance
  (``_drain_self_cancelled``), so no cancellation window can swallow a classification the count
  supports (issue #41; the predicate's docstring records the racing-request boundary a count
  cannot see through).
- Readiness is never satisfied in Phase 0: the required RPC subscriptions are absent, so the
  snapshot reads ``AWAITING_FIRST_STREAM`` before the first confirmed boundary and
  ``NATS_UNAVAILABLE`` afterwards; nothing fabricates a replacement readiness contract
  (issue #17).
- A stop request (SIGINT/SIGTERM through the composition root, or ``request_stop``) withdraws
  readiness first, then disconnects the XMPP client, closes the ordered publication path before
  the NATS connection (docs/20-NATS-Producer.md, Unified Ingestion and Publication Order),
  drains the supervised tasks, stops the listener, and releases the storage lock. A stop request
  that arrives during startup preempts it: the startup task is cancelled and the same uniform
  sequence tears down every stage that had started.

The transition callback that the composition root registers on the XMPP wrapper reports the XMPP
activity state at observation time and enqueues the observation through the transition intake; the
intake's own contract — the non-blocking callback rules, the observation time, and the loss-period
coalescing — lives in transitions.py, and the coordinator's single drain task (the
``TransitionDrain`` of transition_drain.py) consumes the inbox in arrival order, so the epoch
bookkeeping and the ordered publication are serialized by construction.

All methods must be called on the bridge's single asyncio event loop (AGENTS.md, "Single event
loop"); the wrapper callbacks already run there.

Public API: ``ApplicationFatalError`` and ``ApplicationCoordinator``; the transition intake
(``ObservedTransition``, ``TransitionInbox``, ``xmpp_activity_state``) lives in transitions.py,
and the event-production drain (``TransitionDrain``) lives in transition_drain.py.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable

from xmpp_api_bridge.config import PublicationRetryConfig, StorageConfig
from xmpp_api_bridge.events import ConnectionEvent, ConnectionState
from xmpp_api_bridge.nats_io import (
  REVALIDATION_RETRY_DELAY_SECONDS,
  EventPublisher,
  NatsConnectError,
  NatsConnection,
  PublicationFailure,
  ValidationFailureReason,
)
from xmpp_api_bridge.omemo_storage import OmemoStorage, OmemoStorageError
from xmpp_api_bridge.probe import ProbeListener, ProbeListenerError
from xmpp_api_bridge.runtime_status import DegradedReason, RuntimeStatus, XmppState
from xmpp_api_bridge.transition_drain import TransitionDrain
from xmpp_api_bridge.transitions import TransitionInbox
from xmpp_api_bridge.xmpp import XmppClient, XmppClientError

_LOGGER = logging.getLogger(__name__)

# Upper bound for joining the drain task during shutdown (``_join_drain``). ``EventPublisher.close``
# releases the drain's publication-gate suspension, so the only long pole left is the one in-flight
# JetStream attempt, which is bounded by the configured per-attempt timeout
# (``PublicationRetryConfig.timeout_seconds``): the bound below covers that attempt with a fixed
# margin, and the floor keeps the wait above scheduling noise when a small timeout is configured. A
# stall beyond the bound (a wedged broker) falls back to cancelling the drain so shutdown completes
# either way; the abandoned event's result was already uncertain during the attempt, and its stable
# Nats-Msg-Id protects a re-publication in the replacement process (docs/20-NATS-Producer.md, Event
# Envelope and Identity).
_MIN_SHUTDOWN_DRAIN_JOIN_SECONDS = 10.0
_SHUTDOWN_DRAIN_JOIN_MARGIN_SECONDS = 5.0


def _drain_join_bound(timeout_seconds: float) -> float:
  """Derive the shutdown join bound from one attempt's configured timeout (constants above)."""
  return max(_MIN_SHUTDOWN_DRAIN_JOIN_SECONDS, timeout_seconds + _SHUTDOWN_DRAIN_JOIN_MARGIN_SECONDS)


def _drain_self_cancelled(drain: asyncio.Task[None]) -> bool:
  """Whether the drain ended cancelled without any cancel request ever applied to it.

  The provenance test of issue #41 and the single home of its rule: ``Task.cancelling()`` counts
  the cancellation requests a task received, every bridge-side cancellation of the drain — the
  supervision join handlers, ``run``'s cleanup, and the shutdown's bounded join fallback —
  applies one, and a ``cancel()`` on an already-finished task requests nothing. A drain that
  ended cancelled with a zero count therefore raised ``CancelledError`` on its own: the bug
  escape the completed-task classification owns, which no cancellation window may reclassify as
  the caller's own teardown. A self-cancellation that races an applied request is
  indistinguishable from that request's outcome and classifies as it — the count is the only
  provenance the event loop exposes.
  """
  return drain.cancelled() and drain.cancelling() == 0


# The stream-validation reasons that prove the deployed stream deviates from the documented event
# stream (validation.py, validate_stream_facts): they latch the terminal startup failure. Every other
# reason — an unanswered or failed inspection, or no live connection — is a transport or JetStream-API
# condition rather than a verdict (validation.py, ValidationFailureReason), so it is retried instead of
# latched; an unknown future reason defaults to the non-latching side for the same reason.
_DEFINITIVE_STREAM_FAILURES = frozenset(
  {
    ValidationFailureReason.MISSING,
    ValidationFailureReason.SUBJECT_MISMATCH,
    ValidationFailureReason.UNSUPPORTED_RETENTION,
    ValidationFailureReason.UNSUPPORTED_STORAGE,
  }
)

# Cadence for retrying a non-definitive startup stream validation (module docstring, non-definitive
# validations). The wrapper's revalidation cadence is the value's single home
# (nats_io, ``REVALIDATION_RETRY_DELAY_SECONDS``), because it is the same condition — the same
# cadence and the same log profile — and each failed attempt already costs up to the JetStream
# request timeout, so the retry stays off the JetStream API's hot path.
_STARTUP_VALIDATION_RETRY_SECONDS = REVALIDATION_RETRY_DELAY_SECONDS


class ApplicationFatalError(RuntimeError):
  """An unexpected application failure; the process must exit so its orchestrator restarts it.

  Raised only after the full shutdown sequence completed (module docstring, bug escapes), so a
  caller observing it never inherits a running dependency or an abandoned task.
  """


class ApplicationCoordinator:
  """The composed process's lifecycle owner; the module docstring defines the contract.

  Every collaborator arrives through the constructor (AGENTS.md, "Constructor wiring"). The one
  non-object collaborator is ``open_storage``: the composition root passes ``OmemoStorage.open``
  so the startup drives the real storage lifecycle, and tests can substitute deterministic
  failures at the same seam without touching the storage package.
  """

  def __init__(
    self,
    *,
    status: RuntimeStatus,
    listener: ProbeListener,
    xmpp: XmppClient,
    connection: NatsConnection,
    publisher: EventPublisher,
    storage_config: StorageConfig,
    publication: PublicationRetryConfig,
    open_storage: Callable[[StorageConfig], Awaitable[OmemoStorage]],
    transitions: TransitionInbox,
  ) -> None:
    self._status = status
    self._listener = listener
    self._xmpp = xmpp
    self._connection = connection
    self._publisher = publisher
    self._storage_config = storage_config
    # The drain's shutdown join bound (``_join_drain``): derived from the publication retry config the
    # publisher itself runs on, so the one in-flight attempt can always finish within the bound.
    self._shutdown_drain_join_seconds = _drain_join_bound(publication.timeout_seconds)
    self._open_storage = open_storage
    self._transitions = transitions
    self._stop_event = asyncio.Event()
    self._stopped = False
    # The storage instance once stage 2 opened it; None before that and after stop() released it.
    self._storage: OmemoStorage | None = None
    # The supervised drain task; None until stage 5 started it and after a completed drain.
    self._drain_task: asyncio.Task[None] | None = None
    # The event-production drain (transition_drain.py): the coordinator owns its task (started at
    # stage 5) and seeds its establishment bookkeeping (stage 4). The provider resolves the stop
    # event at each use, so the drain always observes the coordinator's current stop event, and
    # the terminal reaction is this coordinator's own isolated disconnect
    # (``_disconnect_for_terminal_ingestion_failure``).
    self._drain = TransitionDrain(
      publisher=publisher,
      transitions=transitions,
      stop_event_provider=lambda: self._stop_event,
      on_terminal_ingestion_failure=self._disconnect_for_terminal_ingestion_failure,
    )

  async def run(self) -> None:
    """Start the application, supervise it, and stop it after a stop request or a fatal failure.

    Returns normally once the stop request was honored (including the terminal-failure modes,
    which serve probes until that request). Raises ``ApplicationFatalError`` — after the full
    shutdown — for an unexpected failure, and lets the documented fatal ``ProbeListenerError``
    propagate the same way; the caller maps either onto a non-zero process exit.
    """
    try:
      await self._start_supervised()
      await self._supervise()
    except asyncio.CancelledError:
      # The caller's cancellation can land between the supervised stages — for example in
      # ``_start_supervised``'s join of the cancelled stop-wait helper, after the startup had
      # already created the drain but before ``_supervise`` took over its supervision. The
      # no-abandoned-tasks rule owns the drain here: cancel and join it before the cancellation
      # propagates; the started stages stay the caller's cleanup (the composition root's
      # ``run_bridge`` is the caller that runs the uniform shutdown before propagating; the
      # cancellation contracts of the two stages). Cancelling a finished or already-cancelling
      # drain is a no-op, and the gather on done tasks completes without yielding. The drain's
      # own outcome keeps its classification through this join: the final check (driven by the
      # caller's release) reads the cancellation-count provenance (``_drain_self_cancelled``),
      # which a no-op request on a finished drain cannot erase (issue #41).
      drain = self._drain_task
      if drain is not None:
        drain.cancel()
        await asyncio.gather(drain, return_exceptions=True)
      raise
    await self.stop()

  def request_stop(self) -> None:
    """Request the graceful shutdown; idempotent and safe from signal handlers."""
    self._stop_event.set()

  def terminal_failure_latched(self) -> bool:
    """Whether a process-lifetime terminal latch (docs/40-Health-Probe.md, State Transitions) is set.

    The composition root maps this onto the exit code (``main.run_bridge``): a run that latched
    ``STARTUP_FAILURE`` or ``INGESTION_DELIVERY_FAILURE`` did not end successfully even when a stop
    request ended it, because either latch means recovery requires a new process. The predicate
    reads the snapshot's liveness decision (runtime_status.py, ``RuntimeStatusSnapshot.is_up``),
    whose single home owns the reason set.
    """
    return not self._status.snapshot().is_up

  async def stop(self) -> None:
    """Run the ordered graceful shutdown; idempotent, and driven by ``run``'s own lifecycle.

    The sequence serves the stop request, the fatal-task-failure path, and the preempted startup
    alike, so it tolerates every never-started stage: an XMPP client that never connected, a
    publisher with no drain, a connection that never handshook, a listener that never bound, and
    storage that never opened (module docstring, shutdown contract). The idempotence flag goes up
    before any await, so concurrent callers produce exactly one sequence.

    The same flag bounds the method's safety: a concurrent or repeated ``stop()`` returns
    immediately while the first sequence is still running, and a ``stop()`` that arrives during
    startup runs its closes before the stages it should have torn down have started. External
    callers must therefore use ``request_stop`` — which preempts a running startup through the
    supervised wait — instead of calling ``stop()`` directly; ``run`` is the only production
    driver, and the suites call ``stop()`` directly only at settled lifecycle points.

    A cancellation landing inside the sequence (for example a caller cancelling during the drain
    join) puts the flag back down as the cancellation propagates: every stage of the sequence is
    idempotent, so a later ``stop()`` re-runs it and finishes whatever the cancelled one left
    unreleased.
    """
    if self._stopped:
      return
    self._stopped = True
    try:
      await self._stop_sequence()
    except asyncio.CancelledError:
      # A cancelled sequence must not block a retry: the flag comes back down so a later stop() can
      # finish the release (every stage of the sequence is idempotent).
      self._stopped = False
      raise

  # Startup.

  async def _start_supervised(self) -> None:
    """Run the staged startup as a supervised task so a stop request can preempt it.

    The stages await potentially long operations — the NATS handshake retries an unreachable
    server under the pinned reconnection policy — so a stop request that arrives during startup
    cancels the startup task; the uniform ``stop`` sequence tears down every stage that had
    started. An unexpected startup failure is a bug escape: the uniform shutdown runs first, then
    the failure propagates — the documented fatal bind failure as its typed self, everything else
    wrapped in ``ApplicationFatalError`` for the caller's exit-code mapping.
    """
    start_task = asyncio.create_task(self._start(), name="app-startup")
    stop_wait = asyncio.create_task(self._stop_event.wait(), name="app-stop-wait")
    try:
      await asyncio.wait({start_task, stop_wait}, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
      # The caller's cancellation must not abandon the startup or the wait helper: the shared join
      # below cancels both and delivers any outcome the startup completed with before the
      # cancellation landed (issue #38), and the caller's cancellation still propagates.
      await self._join_cancelled_startup(start_task, stop_wait)
      raise
    stop_wait.cancel()
    try:
      await asyncio.gather(stop_wait, return_exceptions=True)
    except asyncio.CancelledError:
      # Same join contract as the pre-wait window above (see ``_join_cancelled_startup``): the
      # join retrieves and reports the startup's completed outcome instead of letting it surface
      # as an unretrieved-exception report at garbage collection, and the caller's cancellation
      # propagates.
      await self._join_cancelled_startup(start_task, stop_wait)
      raise
    if not start_task.done():
      # A stop request preempted startup: cancel it (the cancellation lands in the stage's await,
      # whose own teardown contracts apply — the XMPP wrapper's cancelled connect, the NATS wire
      # seam's cancelled handshake) and let the uniform stop below tear the stages down.
      joiner = asyncio.current_task()
      caller_cancellations = joiner.cancelling() if joiner is not None else 0
      start_task.cancel()
      try:
        await start_task
      except asyncio.CancelledError:
        # The preemption's own cancellation of the startup, or the caller's cancellation landing
        # in this join window: join the startup to completion either way, then re-raise only the
        # caller's — the count baseline distinguishes the two sources the same way the
        # supervisor's stop() does (keepalive.py), so an absorbed caller cancellation can never
        # turn a cancelled run() into a normal return.
        await asyncio.gather(start_task, return_exceptions=True)
        joiner = asyncio.current_task()
        if joiner is not None and joiner.cancelling() > caller_cancellations:
          raise
      except Exception as exc:
        # A bug escape during the cancellation cleanup must not skip the uniform shutdown: run it,
        # then propagate the typed fatal error (module docstring, bug escapes). The documented
        # fatal bind failure never reaches this path: it completes the startup task before the
        # wait returns, and the completed-task branch below re-raises it as its typed self.
        await self.stop()
        raise ApplicationFatalError("application startup failed unexpectedly") from exc
      return
    if start_task.cancelled():
      # A startup that ended cancelled without the preemption's own cancellation above is a bug
      # escape (a stage raised CancelledError on its own): ``Task.exception()`` would raise
      # CancelledError over it and surface as the caller's cancellation, so classify it here the
      # way ``_supervise`` classifies a cancelled drain — the full shutdown runs first, then the
      # typed fatal error makes the process exit non-zero (module docstring, bug escapes).
      await self.stop()
      raise ApplicationFatalError("the application startup was cancelled unexpectedly")
    error = start_task.exception()
    if error is None:
      # The startup returned normally, in the running state or in a terminal-failure state; the
      # supervision below handles both.
      return
    await self.stop()
    if isinstance(error, ProbeListenerError):
      raise error
    raise ApplicationFatalError("application startup failed unexpectedly") from error

  async def _join_cancelled_startup(self, start_task: asyncio.Task[None], stop_wait: asyncio.Task[bool]) -> None:
    """Join the startup inside a caller's cancellation window and deliver its completed outcome.

    Both cancellation windows of ``_start_supervised`` share this helper (issue #38): the pre-wait
    window (the interrupted ``asyncio.wait``) and the post-wait join of the stop-wait sibling.
    ``start_task.done()`` is read before the cancellation request, and no await runs in between,
    so the event loop cannot complete the startup in between and the completed-before distinction
    is race-free: a still-running startup is preempted by this cancellation (the stages' own
    teardown contracts apply, and the started stages stay the caller's cleanup), while an
    already-completed startup's outcome is not ours to discard — it is reported loudly here
    because no other path reports it (the fail-loud rule), and the caller's cancellation owns the
    flow from there:

    - a startup that completed with its fatal exception keeps the documented report (the loud log
      with its traceback, since the pre-helper pre-wait handler silently gathered it away);
    - a startup that ended cancelled on its own keeps the bug-escape classification the
      completed-task branch owns (``_start_supervised``): the classification is reported here
      instead of being silently swallowed, because the caller's cancellation forbids both the
      uniform shutdown and the typed fatal raise that branch would run.

    A still-running startup is preempted by this cancellation instead, and its cancellation
    outcome stays silent (the preemption contract) — except for an exception a stage raised while
    responding to the cancellation, which is the teardown bug escape the preempted branch
    classifies as fatal (``_start_supervised``) and which the join's report keeps loud
    (``_report_completed_startup_outcome``).

    A second cancellation landing inside the join still runs the report before propagating (see
    ``_report_completed_startup_outcome``): the gather ends only after both children finished — a
    cancelled gather completes when its last child does and raises the cancellation then — so the
    already-completed outcome is retrievable when the cancellation surfaces from the join, and the
    caller's cancellation still propagates either way.
    """
    completed_before = start_task.done()
    start_task.cancel()
    stop_wait.cancel()
    try:
      await asyncio.gather(start_task, stop_wait, return_exceptions=True)
    except asyncio.CancelledError:
      # A second cancellation landing inside the join must not skip the report below: the gather
      # raises only after both children finished (a cancelled _GatheringFuture completes with its
      # last child, ``_cancel_requested``), so the completed-before outcome is already retrievable
      # here. The caller's cancellation propagates after the report.
      self._report_completed_startup_outcome(start_task, completed_before)
      raise
    self._report_completed_startup_outcome(start_task, completed_before)

  def _report_completed_startup_outcome(self, start_task: asyncio.Task[None], completed_before: bool) -> None:
    """Report the outcomes the join retrieved, on its normal exit and its second-cancellation exit.

    The shared report of ``_join_cancelled_startup``: a not-yet-finished task owns no outcome, and
    ``Task.exception()`` would raise over one, so the report guards on ``done()`` instead of
    depending on the join's own completion timing. A still-running startup was preempted by the
    cancellation (the preemption contract): its cancellation outcome stays silent, but an exception
    it raised while responding to the cancellation is a bug escape in a stage's teardown — the
    shape the stop-request preemption classifies as fatal (``_start_supervised``) — and no other
    path reports it here, so the fail-loud rule keeps it in the logs. A startup that had already
    completed when the cancellation landed owns the completed-outcome reports: a completed fatal
    exception keeps the loud log with its traceback, and a completed self-cancellation keeps the
    bug-escape classification (the join's docstring).
    """
    if not start_task.done():  # pragma: no cover - a cancelled gather completes with its last child on
      # this asyncio (``_GatheringFuture._cancel_requested``), so the join never reports a pending
      # task; the guard keeps the report version-safe if that completion timing ever changes.
      return
    if not completed_before:
      # The preempted startup's own teardown bug escape (the report's docstring).
      teardown_error = None if start_task.cancelled() else start_task.exception()
      if teardown_error is not None:
        _LOGGER.error(
          "the application startup failed during its cancellation teardown; a bug escaped the startup stages",
          exc_info=teardown_error,
        )
      return
    if start_task.cancelled():
      _LOGGER.error(
        "the application startup was cancelled unexpectedly before the caller's cancellation; "
        "a bug escaped the startup stages"
      )
      return
    startup_error = start_task.exception()
    if startup_error is not None:
      _LOGGER.error("the application startup failed before the caller's cancellation", exc_info=startup_error)

  async def _start(self) -> None:
    """The staged startup in the documented order (docs/40-Health-Probe.md, Listener and Lifecycle)."""
    # Stage 1: the probe listener. A bind failure is fatal (docs/40): the promised operational
    # interface cannot be provided, nothing else has started, and the error propagates to the
    # caller for process termination.
    await self._listener.start()
    await self._start_after_listener()

  async def _start_after_listener(self) -> None:
    """Stages 2 through 5 of the startup (module docstring); every typed failure is terminal.

    A terminal failure latches its documented reason and returns: the process keeps serving
    probes DOWN until the stop request, and the uniform stop sequence releases whatever had
    started. A non-definitive stream validation is not terminal: it retries on a fixed cadence
    until a conclusive outcome arrives (``_validate_expected_stream``). Exceptions outside the
    typed failure classes are bug escapes and propagate to the fatal path instead of being
    mislabeled as operator-facing outcomes.
    """
    # Stage 2: local OMEMO storage recovery and the mandatory exclusive lock. The open runs on a
    # worker thread (omemo_storage's concurrency contract); a cancellation landing inside it is
    # the storage's own open contract — the worker is joined and the lock it acquired is released
    # (omemo_storage/storage.py) — so the preemption leaves a lockable directory and no leaked
    # descriptor behind.
    try:
      self._storage = await self._open_storage(self._storage_config)
    except OmemoStorageError as exc:
      self._enter_terminal_startup_failure(f"the OMEMO storage could not be opened and locked: {exc}")
      return
    self._status.mark_storage_ready()
    # Stage 3: NATS connect and expected-stream validation (docs/20-NATS-Producer.md, Publication
    # Failure, Readiness, and Recovery; the outcome classification lives in
    # ``_validate_expected_stream``). The connect retries an unreachable server or
    # a rejected handshake under the pinned policy, so a raise means a connection that can never
    # be established; the wire seam classifies those transport verdicts into the typed
    # ``NatsConnectError``, and every other exception propagates as a bug escape instead of being
    # mislabeled as an operator-facing outcome.
    try:
      await self._connection.connect()
    except NatsConnectError as exc:
      self._enter_terminal_startup_failure(str(exc))
      return
    if not await self._validate_expected_stream():
      return
    # Stage 4: the XMPP session. The wrapper maps every establishment failure onto its typed
    # errors (the xmpp package docstring); other exception types are bug escapes and propagate.
    # The connection attempt is in flight from here until connect returns (docs/30-NATS-RPC.md,
    # BridgeStatus.xmppState): the composition reports RECONNECTING for the wait and
    # DISCONNECTED after a typed failure. No transition can be observed during the wait itself —
    # the wrapper forwards stream events only for a session it owns (client.py) — so the
    # coordinator's own lifecycle reports are the only activity-state source in that window.
    observations_before_connect = self._transitions.observation_count()
    self._status.set_xmpp_state(XmppState.RECONNECTING)
    try:
      session = await self._xmpp.connect()
    except XmppClientError as exc:
      self._status.set_xmpp_state(XmppState.DISCONNECTED)
      self._enter_terminal_startup_failure(f"the XMPP session could not be established: {exc}")
      return
    # The wrapper reports the first establishment through connect's return value, never through
    # the transition callback (values.py). A transition of the just-established session can
    # however be observed before this line runs: the callback and this resumption are ready-queue
    # neighbors after the wrapper's return, and that report is the newer observation. The
    # establishment report below therefore only fills a state no newer observation has already
    # set (the count snapshot above tells the two cases apart).
    if self._transitions.observation_count() == observations_before_connect:
      self._status.set_xmpp_state(XmppState.CONNECTED)
    self._drain.current_epoch = session.stream_epoch
    # Stage 5: the first stream boundary on the ordered path. Its PubAck ends the startup phase:
    # the publisher marks the confirmed boundary on the status owner (publish.py), which moves the
    # snapshot from AWAITING_FIRST_STREAM to the unsatisfied-RPC NATS_UNAVAILABLE (module
    # docstring, readiness). The drain task starts only after this publication, so the startup
    # session's boundary is strictly the first event on the ordered path.
    event = ConnectionEvent.create(
      stream_epoch=session.stream_epoch,
      state=ConnectionState.CONNECTED,
      # The boundary's observation time is the establishment moment the wrapper stamped on the
      # session (values.py, SessionInfo), not this resumption: a transition reported in the
      # ready-queue window after connect returned is enqueued later, so the published sequence's
      # receivedAt stays in report order (docs/20-NATS-Producer.md, Event Envelope and Identity).
      received_at=session.received_at,
    )
    try:
      await self._publisher.publish(event)
    except PublicationFailure as failure:
      if not failure.terminal:
        # Only a closed publisher produces this, and nothing closes it during startup; a bug
        # escape propagates to the fatal path instead of a silent early return.
        raise
      _LOGGER.error("the first stream boundary could not be published: %s", failure)
      # The definitive failure is latched for the process lifetime: the isolated disconnect stops
      # the bridge from reconnecting XMPP as though nothing happened, and the process serves
      # probes DOWN until the stop request (the reaction the drain's terminal path shares,
      # ``_disconnect_for_terminal_ingestion_failure``).
      await self._disconnect_for_terminal_ingestion_failure()
      return
    self._drain_task = asyncio.create_task(self._drain.run(), name="connection-event-drain")

  async def _validate_expected_stream(self) -> bool:
    """Drive the startup stream validation to a conclusive outcome (module docstring, stage 3).

    Returns ``True`` when the expected stream validated and the startup may advance. Returns
    ``False`` after a definitive deviation latched its terminal reason: the deployed stream is not
    the documented event stream, and recovery requires correcting the cause and a new process
    (docs/40-Health-Probe.md, State Transitions). A non-definitive outcome — an unanswered or failed
    inspection, or no live connection — is a transport or JetStream-API condition rather than a
    verdict about the stream (validation.py, ValidationFailureReason), so it is retried on a fixed
    cadence until a conclusive outcome arrives; the probes keep answering the documented startup
    state (``AWAITING_FIRST_STREAM``, ``UP``) while the retry runs, and the stop request preempts
    the wait through the startup task's cancellation.
    """
    while True:
      outcome = await self._connection.validate_expected_stream()
      if outcome.ok:
        return True
      if outcome.reason in _DEFINITIVE_STREAM_FAILURES:
        self._enter_terminal_startup_failure(f"the expected event stream failed validation: {outcome.detail}")
        return False
      _LOGGER.warning(
        "the expected event stream is not validated yet (%s); retrying in %.0fs",
        outcome.detail,
        _STARTUP_VALIDATION_RETRY_SECONDS,
      )
      await asyncio.sleep(_STARTUP_VALIDATION_RETRY_SECONDS)

  def _enter_terminal_startup_failure(self, detail: str) -> None:
    """Latch ``STARTUP_FAILURE`` for the process lifetime and keep serving probes DOWN.

    Recovery requires correcting the cause and a new process (docs/40-Health-Probe.md, State
    Transitions); the liveness failure is what triggers the orchestrator's restart. Stages that
    had started stay as they are: the NATS connection (when reached) is released by the uniform
    stop sequence at the stop request, and nothing else runs in between.
    """
    _LOGGER.error("Terminal startup failure: %s", detail)
    self._status.latch_startup_failure()

  async def _disconnect_for_terminal_ingestion_failure(self) -> None:
    """Disconnect the XMPP session for a latched terminal ingestion failure, isolating the teardown.

    Shared by the startup's first-boundary path and the drain's terminal path (the drain receives
    this method as ``on_terminal_ingestion_failure``, transition_drain.py): the definitive
    publication failure is latched for the process lifetime, so the bridge must stop reconnecting
    XMPP as though nothing happened (docs/20-NATS-Producer.md, Publication Failure, Readiness, and
    Recovery) while it serves probes DOWN until the stop request. The disconnect is isolated like
    the shutdown's own stages (``_close_quietly``): a teardown failure must not turn the latched
    terminal mode into a fatal bug escape.
    """
    await self._close_quietly("XMPP disconnect", self._xmpp.disconnect)
    self._status.set_xmpp_state(XmppState.DISCONNECTED)

  # Supervision.

  async def _supervise(self) -> None:
    """Wait for the stop request, or for the death of the supervised drain task.

    A drain that ended normally while the ingestion latch is set is the terminal publication
    failure: the process keeps serving probes DOWN until the stop request (module docstring).
    Every other drain end without a stop request is a bug escape: the uniform shutdown runs, and
    the shutdown sequence's final check classifies the drain after the full shutdown — an
    unexpected exception, or a self-cancellation whose provenance rule lives in
    ``_drain_self_cancelled`` (issue #17, fatal-task-failure handling; issue #41). A drain that
    ends unexpectedly together with a stop request — an exception, or a self-cancellation — is
    classified by the same final check.
    """
    drain = self._drain_task
    if drain is None:
      # No supervised task exists: startup ended in a terminal-failure state or was preempted by
      # the stop request; only that request can end the wait.
      await self._stop_event.wait()
      return
    stop_wait = asyncio.create_task(self._stop_event.wait(), name="app-stop-wait")
    try:
      await asyncio.wait({drain, stop_wait}, return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
      # The caller's cancellation must not abandon the drain or the wait helper; the drain's own
      # cancellation cleanup applies, and the classification stays the shutdown sequence's final
      # check (``_drain_self_cancelled`` tells this join's request from a drain that ended
      # cancelled on its own, issue #41).
      drain.cancel()
      stop_wait.cancel()
      await asyncio.gather(drain, stop_wait, return_exceptions=True)
      raise
    stop_wait.cancel()
    try:
      await asyncio.gather(stop_wait, return_exceptions=True)
    except asyncio.CancelledError:
      # Same join contract as _start_supervised's post-wait join above (see there): retrieve the
      # drain's outcome; its classification stays the shutdown sequence's final check, whose
      # cancellation-count provenance (``_drain_self_cancelled``) tells this join's no-op request
      # on an already-finished drain from a drain that ended cancelled on its own (issue #41).
      drain.cancel()
      await asyncio.gather(drain, stop_wait, return_exceptions=True)
      raise
    if self._stop_event.is_set():
      # A stop request (with or without a concurrent drain end): the graceful shutdown owns it. A
      # concurrent drain death with an unexpected exception is re-classified by the shutdown
      # sequence's final check instead of being swallowed here.
      return
    if drain.cancelled():
      # Nothing cancels the drain except the shutdown itself, which runs after this method, and
      # the caller-cancellation joins, which propagate instead of returning here: a cancelled
      # drain at this point ended cancelled on its own. The stop below classifies it through the
      # final check's cancellation-count provenance (``_drain_self_cancelled``), which raises the
      # typed fatal error after the full sequence; the raise below stays as the defensive net for
      # a count-covered cancellation, a shape no path reaches this branch with.
      await self.stop()
      raise ApplicationFatalError("the connection-event drain was cancelled unexpectedly")
    error = drain.exception()
    if error is None:
      if self._status.snapshot().degraded_reason is DegradedReason.INGESTION_DELIVERY_FAILURE:
        # Terminal publication failure: the XMPP client is already disconnected and the latch is
        # for the process lifetime; keep serving probes DOWN until the stop request.
        await self._stop_event.wait()
        return
      # A quiet end with no latch and no shutdown is unreachable through the drain's contract;
      # treating it as a bug escape keeps the classification total.
      await self.stop()
      raise ApplicationFatalError("the connection-event drain ended without a failure or a shutdown")
    # A drain that died with an unexpected exception is a bug escape: the uniform stop sequence
    # releases every stage, and its final check raises the typed fatal error from this exception
    # (``_stop_sequence``), so this method adds no second classification of the same drain.
    await self.stop()

  # Shutdown.

  async def _stop_sequence(self) -> None:
    """The ordered graceful shutdown; also the fatal and the preempted-startup teardown.

    Readiness is withdrawn first (docs/40-Health-Probe.md, State Transitions). The XMPP client
    goes first among the resources: a wrapper-initiated teardown reports no transition
    (values.py), so no further observation is enqueued after it. The ordered publication path
    closes before the NATS connection (docs/20 ..., Unified Ingestion and Publication Order):
    the publisher's close is what releases callers suspended on the publication gate, so the
    drain joined next finishes its in-flight attempt or converts to the typed shutdown failure.
    Every stage runs even when an earlier one failed (``_close_quietly``), and a drain that died
    with an unexpected exception (before the shutdown began or while it was being joined), or
    ended cancelled on its own (the provenance rule's single home is ``_drain_self_cancelled``),
    raises the typed fatal error after the full sequence (module docstring, bug escapes).
    """
    self._status.mark_shutting_down()
    # The stop event doubles as the drain's wake-up: a drain suspended on an empty inbox returns
    # instead of waiting for the bounded join fallback below (the drain loop documents the
    # abandoned-observation rule).
    self._stop_event.set()
    await self._close_quietly("XMPP disconnect", self._xmpp.disconnect)
    # The wrapper's teardown restores its lifecycle state even when the close failed, so the
    # reported activity state is accurate for the future status.get RPC (runtime_status.py).
    self._status.set_xmpp_state(XmppState.DISCONNECTED)
    self._publisher.close()
    await self._join_drain()
    await self._close_quietly("NATS connection close", self._connection.close)
    await self._close_quietly("probe listener stop", self._listener.stop)
    if self._storage is not None:
      await self._close_quietly("OMEMO storage close", self._storage.close)
    # A drain that ended with an unexpected exception is a bug escape, whether it died before the
    # shutdown began (classified here on the caller's behalf, ``_supervise``) or while the
    # shutdown was joining it: the full sequence above completed, and the typed fatal error makes
    # the process exit non-zero so the orchestrator's restart policy takes over (module docstring).
    # A cancelled drain keeps its classification through the provenance rule whose single home is
    # ``_drain_self_cancelled`` (issue #41); a clean end (the stop wake-up or the publisher's
    # typed shutdown failure) carries neither to inspect.
    drain = self._drain_task
    if drain is None or not drain.done():
      return
    if drain.cancelled():
      if _drain_self_cancelled(drain):
        raise ApplicationFatalError("the connection-event drain was cancelled unexpectedly")
      return
    error = drain.exception()
    if error is not None:
      raise ApplicationFatalError("the connection-event drain failed unexpectedly") from error

  async def _close_quietly(self, description: str, close: Callable[[], Awaitable[None]]) -> None:
    """Run one shutdown stage, isolating its failure so the remaining stages always run.

    A failing stage must not wedge the shutdown (``_stop_sequence``): the collaborators' own
    teardown guarantees still complete independently of this call, and the log keeps the failure
    loud for the operator. A cancellation is not a stage failure and propagates, so a cancelled
    shutdown keeps its outcome (``XmppClient.disconnect``, ``NatsConnection.close``).
    """
    try:
      await close()
    except Exception:
      _LOGGER.exception("%s failed during shutdown; continuing the shutdown sequence", description)

  async def _join_drain(self) -> None:
    """Join the drain task after the publisher closed; bounded by the derived join bound (``__init__``).

    The join waits with ``asyncio.wait``, which neither cancels a waited task nor propagates its
    cancellation: the drain's own end — clean, self-cancelled, or exceptional — completes the wait
    without raising, so the join cannot mistake the drain's own cancellation for the caller's
    (issue #41; the provenance rule's single home is ``_drain_self_cancelled``), and only the
    caller's own cancellation raises here.
    """
    drain = self._drain_task
    if drain is None or drain.done():
      return
    try:
      await asyncio.wait({drain}, timeout=self._shutdown_drain_join_seconds)
    except asyncio.CancelledError:
      # The caller's own cancellation must not abandon the drain: cancel and join it first, then
      # propagate (the no-abandoned-tasks rule of AGENTS.md, coverage rules).
      drain.cancel()
      await asyncio.gather(drain, return_exceptions=True)
      raise
    if not drain.done():
      # The in-flight attempt exceeded the bound: abandon it (its result was already uncertain
      # during the attempt) and cancel the drain so shutdown completes.
      _LOGGER.warning(
        "the connection-event drain did not finish within %.1fs; cancelling it",
        self._shutdown_drain_join_seconds,
      )
      drain.cancel()
      await asyncio.gather(drain, return_exceptions=True)
      return
    if drain.cancelled():
      # A self-cancelled drain owns no exception to retrieve; the sequence's final check classifies
      # it from the cancellation-count provenance (``_drain_self_cancelled``).
      return
    error = drain.exception()
    if error is not None:
      # The drain died unexpectedly while the shutdown was joining it: a bug escape. Log it loudly
      # and keep closing; the sequence's final check raises the typed fatal error after the full
      # shutdown (module docstring, bug escapes).
      _LOGGER.error("the connection-event drain failed during shutdown", exc_info=error)
