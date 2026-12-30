"""The application coordinator: one owner of the composed process's lifecycle.

The composition root (``main.py``) parses the configuration, constructs the probe listener,
the runtime-status owner, the NATS wrappers, and the XMPP client wrapper, and injects every
collaborator into one ``ApplicationCoordinator`` (AGENTS.md, "Constructor wiring"); this module
owns what happens around those collaborators:

- the staged startup of docs/40-Health-Probe.md (Listener and Lifecycle): the probe listener
  first, then storage recovery and lock, NATS connect and expected-stream validation, the XMPP
  session, and the first stream boundary on the ordered path;
- the mapping of the XMPP wrapper's typed stream transitions onto ordered ``ConnectionEvent``
  publications with the correct logical epochs (docs/20-NATS-Producer.md, Unified Ingestion and
  Publication Order, Event Envelope and Identity); XMPP events are never derived from NATS
  callbacks;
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
  restart policy takes over (issue #17, fatal-task-failure handling).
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
activity state (a synchronous, non-blocking status setter, ``xmpp_activity_state`` below) and
enqueues the observation: the callback contract (``StreamTransition``, values.py) forbids blocking
and re-entering wrapper APIs. The inbox owns the observation time and the loss-period coalescing
(``TransitionInbox`` below; docs/20-NATS-Producer.md, Unified Ingestion and Publication Order), and
one drain task consumes it in arrival order, so the epoch bookkeeping and the ordered publication
are serialized by construction; the drain reports each loss period's folded stream ends in its
summary log (``_drain_transitions``).

All methods must be called on the bridge's single asyncio event loop (AGENTS.md, "Single event
loop"); the wrapper callbacks already run there.

Public API: ``ObservedTransition``, ``TransitionInbox``, ``ApplicationFatalError``,
``xmpp_activity_state``, and ``ApplicationCoordinator``.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from xmpp_api_bridge.config import PublicationRetryConfig, StorageConfig
from xmpp_api_bridge.events import ConnectionEvent, ConnectionState
from xmpp_api_bridge.nats_io import (
  EventPublisher,
  NatsConnectError,
  NatsConnection,
  PublicationFailure,
  ValidationFailureReason,
)
from xmpp_api_bridge.omemo_storage import OmemoStorage, OmemoStorageError
from xmpp_api_bridge.probe import ProbeListener, ProbeListenerError
from xmpp_api_bridge.runtime_status import DegradedReason, RuntimeStatus, XmppState
from xmpp_api_bridge.xmpp import StreamTransition, XmppClient, XmppClientError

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
# validations). It matches the wrapper's own post-reconnection revalidation cadence
# (nats_io/connection.py, ``_REVALIDATION_RETRY_DELAY_SECONDS``): the same condition gets the same
# cadence and therefore the same log profile, and each failed attempt already costs up to the
# JetStream request timeout, so the retry stays off the JetStream API's hot path.
_STARTUP_VALIDATION_RETRY_SECONDS = 30.0


def xmpp_activity_state(transition: StreamTransition) -> XmppState:
  """Map one reported stream transition onto the XMPP transport activity condition (runtime_status.py).

  The composition root's transition callback reports the activity state at observation time
  (``main.compose``): ``BridgeStatus.xmppState`` describes the transport as it is
  (docs/30-NATS-RPC.md), so a publication-ordered report would go stale for as long as the ordered
  path is suspended. The mapping exists for diagnostics and the future ``status.get`` RPC and never
  affects readiness (docs/40-Health-Probe.md, State Transitions). Every stream end the wrapper
  reports today carries a scheduled recovery (``StreamTransition``, values.py), so
  ``RECONNECTING`` is the observed mapping; the plain-DISCONNECTED branch is the defensive mapping
  for a report without one.
  """
  if transition.state is ConnectionState.DISCONNECTED:
    return XmppState.RECONNECTING if transition.recovery_scheduled else XmppState.DISCONNECTED
  return XmppState.CONNECTED


@dataclass(frozen=True, slots=True)
class ObservedTransition:
  """One XMPP stream transition with the moment it was observed.

  The composition root's callback enqueues these through the inbox; the callback contract of
  ``StreamTransition`` (values.py) forbids blocking, so recording the time and putting the value
  on the queue is the whole enqueue path. ``received_at`` is taken at enqueue time, so an event
  published after a suspension on the ordered path still carries the observation moment instead
  of the publication moment (docs/20-NATS-Producer.md, Event Envelope and Identity).
  ``coalesced`` carries the stream ends the inbox folded into this observation's loss period: it
  is nonzero exactly on an establishment that ended a period with coalesced attempts, so the
  drain's summary line attributes the folded attempts to their own period (``TransitionInbox``).
  """

  received_at: datetime
  transition: StreamTransition
  coalesced: int = 0


class TransitionInbox:
  """The rendezvous between the XMPP wrapper's transition callback and the coordinator's drain.

  The callback contract (``StreamTransition``, values.py) forbids blocking, so ``enqueue``
  records the observation time and never waits; ``get`` is the drain's single consumption point,
  so the epoch bookkeeping and the ordered publication stay serialized by construction (module
  docstring). The queue holds every observation without dropping it, with one documented
  exception (docs/20-NATS-Producer.md, Unified Ingestion and Publication Order): while the most
  recent enqueued observation is a ``DISCONNECTED`` and no establishment transition has been
  enqueued since, the observations describe one loss period, and a further ``DISCONNECTED`` is
  coalesced into the pending one instead of being queued. The marker follows the observation order
  alone and is not touched by ``get``, so handing an establishment to the drain while a
  ``DISCONNECTED`` is still queued keeps the period open. The wrapper's
  recovery re-enters the transition path for every re-establishment attempt that dies before its
  session was established (keepalive.py), so without the coalescing a permanently failing
  recovery would queue and publish one loss event per attempt and grow the ordered path's buffer
  without bound while publication is suspended; with it, the ordered path carries one
  ``DISCONNECTED`` per loss period — the period's first observation, with its reason and
  observation time — and the folded stream ends stay visible in the bridge's logs: the count of
  one period rides on the establishment observation that ends it (``ObservedTransition.coalesced``),
  because the pending count is snapshotted and reset when an observation is enqueued, so the
  drain's summary attributes the attempts to their own period even when a later period has
  already started coalescing while the drain was suspended. A period that never reaches an
  establishment has no such carrier, so the drain reports the still-pending count at its own
  exits (``_drain_transitions``, ``take_coalesced_count``). A stream that keeps flapping between
  an established and a lost state still queues every real establishment transition; the
  retry-loop escalation policy for that shape remains deferred (docs/99-TODO.md, XMPP Recovery
  Exhaustion Escalation Policy).

  Public API: ``enqueue``, ``observation_count``, ``get``, and ``take_coalesced_count``.
  """

  def __init__(self) -> None:
    self._queue: asyncio.Queue[ObservedTransition] = asyncio.Queue()
    # True while the observations describe one loss period: a DISCONNECTED was enqueued or handed
    # to the drain and no establishment transition followed it yet.
    self._loss_pending = False
    # Stream ends coalesced into the still-open loss period; snapshotted onto the next enqueued
    # observation and reset there (``enqueue``).
    self._coalesced = 0
    # Every transition the callback reported, enqueued or coalesced; the startup's establishment
    # report compares it against a snapshot taken around ``connect`` (``_start_after_listener``).
    self._observations = 0

  def enqueue(self, transition: StreamTransition, *, received_at: datetime | None = None) -> None:
    """Record one observed transition at its observation time, coalescing a redundant stream end.

    Never blocks (the callback contract of ``StreamTransition``, values.py). ``received_at``
    defaults to the current bridge-local time and lets a test pin the observation moment. The
    coalesced count accumulated for the closed loss period rides on the enqueued observation and
    resets here, so the drain's summary attributes the folded attempts to their own period.
    """
    self._observations += 1
    if transition.state is ConnectionState.DISCONNECTED:
      if self._loss_pending:
        # One loss period: the pending observation already carries the loss fact, the epoch of
        # the stream that ended, and the period's first reason; this attempt's stream end adds
        # nothing the published projection needs (docs/20 ..., Unified Ingestion and Publication
        # Order, coalescing rule).
        self._coalesced += 1
        return
      self._loss_pending = True
    else:
      self._loss_pending = False
    coalesced = self._coalesced
    self._coalesced = 0
    self._queue.put_nowait(
      ObservedTransition(
        received_at=received_at if received_at is not None else datetime.now(UTC),
        transition=transition,
        coalesced=coalesced,
      )
    )

  def observation_count(self) -> int:
    """Return how many transitions were reported through ``enqueue`` since construction.

    Counts every reported observation, including the coalesced stream ends. The startup's
    establishment report snapshots it around ``connect`` so a transition observed in the
    ready-queue window after the wrapper's return is recognized as the newer observation
    (``_start_after_listener``).
    """
    return self._observations

  async def get(self) -> ObservedTransition:
    """Hand the oldest observation to the drain.

    ``_loss_pending`` is owned by ``enqueue`` and follows the observation order, not the drain's
    progress: handing an establishment that was queued ahead of a pending ``DISCONNECTED`` must
    keep the loss period open, or the period's next stream end would be queued as a duplicate
    ``DISCONNECTED`` instead of being coalesced.
    """
    return await self._queue.get()

  def take_coalesced_count(self) -> int:
    """Return and reset how many redundant stream ends were coalesced since the previous call."""
    count = self._coalesced
    self._coalesced = 0
    return count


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
    # The logical XMPP stream's epoch of the currently established session (docs/20-NATS-Producer.md,
    # Event Envelope and Identity). A DISCONNECTED observation carries it unchanged — losing the
    # transport selects no new epoch — and every establishment transition replaces it.
    self._current_epoch: str | None = None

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
      # propagates; the started stages stay the caller's cleanup (the cancellation contracts of
      # the two stages). Cancelling a finished or already-cancelling drain is a no-op, and the
      # gather on done tasks completes without yielding.
      drain = self._drain_task
      if drain is not None:
        drain.cancel()
        await asyncio.gather(drain, return_exceptions=True)
      raise
    await self.stop()

  def request_stop(self) -> None:
    """Request the graceful shutdown; idempotent and safe from signal handlers."""
    self._stop_event.set()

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
    """
    if self._stopped:
      return
    self._stopped = True
    await self._stop_sequence()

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
      # The caller's cancellation must not abandon the startup or the wait helper: cancel both
      # (the startup's own stage teardown contracts apply) and propagate.
      start_task.cancel()
      stop_wait.cancel()
      await asyncio.gather(start_task, stop_wait, return_exceptions=True)
      raise
    stop_wait.cancel()
    await asyncio.gather(stop_wait, return_exceptions=True)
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
    error = start_task.exception()
    if error is None:
      # The startup returned normally, in the running state or in a terminal-failure state; the
      # supervision below handles both.
      return
    await self.stop()
    if isinstance(error, ProbeListenerError):
      raise error
    raise ApplicationFatalError("application startup failed unexpectedly") from error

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
    # Stage 3: NATS connect and expected-stream validation, fail fast at startup (docs/20 ...,
    # Publication Failure, Readiness, and Recovery). The connect retries an unreachable server or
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
    self._current_epoch = session.stream_epoch
    # Stage 5: the first stream boundary on the ordered path. Its PubAck ends the startup phase:
    # the publisher marks the confirmed boundary on the status owner (publish.py), which moves the
    # snapshot from AWAITING_FIRST_STREAM to the unsatisfied-RPC NATS_UNAVAILABLE (module
    # docstring, readiness). The drain task starts only after this publication, so the startup
    # session's boundary is strictly the first event on the ordered path.
    event = ConnectionEvent.create(
      stream_epoch=session.stream_epoch,
      state=ConnectionState.CONNECTED,
      received_at=datetime.now(UTC),
    )
    try:
      await self._publisher.publish(event)
    except PublicationFailure as failure:
      if not failure.terminal:
        # Only a closed publisher produces this, and nothing closes it during startup; a bug
        # escape propagates to the fatal path instead of a silent early return.
        raise
      _LOGGER.error("the first stream boundary could not be published: %s", failure)
      # The definitive failure is latched for the process lifetime: disconnect the
      # just-established session so the bridge stops reconnecting XMPP as though nothing
      # happened (docs/20 ...), and serve probes DOWN until the stop request. The disconnect is
      # isolated like the shutdown's own stage (``_close_quietly``): a teardown failure must not
      # turn the latched terminal mode into a fatal exit.
      await self._close_quietly("XMPP disconnect", self._xmpp.disconnect)
      self._status.set_xmpp_state(XmppState.DISCONNECTED)
      return
    self._drain_task = asyncio.create_task(self._drain_transitions(), name="connection-event-drain")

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

  # Supervision.

  async def _supervise(self) -> None:
    """Wait for the stop request, or for the death of the supervised drain task.

    A drain that ended normally while the ingestion latch is set is the terminal publication
    failure: the process keeps serving probes DOWN until the stop request (module docstring).
    Every other drain end without a stop request is a bug escape: the uniform shutdown runs, and
    the shutdown sequence's final check raises the typed fatal error from the drain's exception
    (issue #17, fatal-task-failure handling). A drain that dies unexpectedly together with a stop
    request is classified by the same final check after the full shutdown.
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
      # cancellation cleanup applies, and the typed fatal classification stays the caller's.
      drain.cancel()
      stop_wait.cancel()
      await asyncio.gather(drain, stop_wait, return_exceptions=True)
      raise
    stop_wait.cancel()
    await asyncio.gather(stop_wait, return_exceptions=True)
    if self._stop_event.is_set():
      # A stop request (with or without a concurrent drain end): the graceful shutdown owns it. A
      # concurrent drain death with an unexpected exception is re-classified by the shutdown
      # sequence's final check instead of being swallowed here.
      return
    if drain.cancelled():
      # Nothing cancels the drain except the shutdown itself, which runs after this method: a
      # cancelled drain here is a bug escape like any other unexpected end.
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

  # The transition drain: the composition's event-production path.

  async def _drain_transitions(self) -> None:
    """Consume observed transitions in arrival order and publish their connection events.

    Single consumer: the epoch bookkeeping and the publication are serialized by this loop, so
    the JetStream sequence is the bridge's committed observation order (docs/20 ...,
    Unified Ingestion and Publication Order). The publication returns only after the event's
    PubAck — the ordered path's backpressure — so observations queue in the inbox while an event
    is unconfirmed. The inbox's loss-period coalescing (``TransitionInbox``; docs/20 ...) keeps a
    permanently failing recovery from queueing and publishing one loss event per attempt; every
    other transition queues without dropping, because it is a fact that must be published in
    order. Each period's folded stream ends are reported in the summary log: the count rides on
    the establishment observation that ends the period, and an unresolved period's still-pending
    count is reported at the drain's own exits (``_report_pending_coalesced``).

    The wait for the next observation also listens for the stop event: a shutdown must wake a
    drain suspended on an empty queue instead of joining it only after the bounded fallback
    below, and an observation that races the stop request is abandoned unpublished — the process
    is shutting down, and the replacement process's own boundary event supersedes it.
    """
    while True:
      get_task = asyncio.create_task(self._transitions.get(), name="transition-inbox-get")
      stop_wait = asyncio.create_task(self._stop_event.wait(), name="drain-stop-wait")
      try:
        await asyncio.wait({get_task, stop_wait}, return_when=asyncio.FIRST_COMPLETED)
      except asyncio.CancelledError:
        # The drain's own cancellation (a bug-escape classification, or the shutdown's join
        # fallback) must not abandon the iteration's child tasks (AGENTS.md, coverage rules).
        for task in (get_task, stop_wait):
          task.cancel()
        await asyncio.gather(get_task, stop_wait, return_exceptions=True)
        self._report_pending_coalesced()
        raise
      stop_wait.cancel()
      await asyncio.gather(stop_wait, return_exceptions=True)
      if self._stop_event.is_set():
        get_task.cancel()
        await asyncio.gather(get_task, return_exceptions=True)
        self._report_pending_coalesced()
        return
      observed = get_task.result()
      if observed.transition.state is not ConnectionState.DISCONNECTED:
        # The establishment ends the loss period: one summary line reports the stream ends the
        # inbox folded into THIS period — the count rides on the observation (``TransitionInbox``),
        # so a later period's coalescing is never attributed here (docs/20 ..., coalescing rule).
        if observed.coalesced:
          _LOGGER.warning(
            "coalesced %d redundant DISCONNECTED stream-end observations behind the published loss event",
            observed.coalesced,
          )
      event = self._build_connection_event(observed)
      try:
        await self._publisher.publish(event)
      except PublicationFailure as failure:
        if not failure.terminal:
          # The publisher was closed by shutdown: the event stays unconfirmed by design
          # (PublicationFailure docstring), and the drain ends so the shutdown join completes.
          self._report_pending_coalesced()
          return
        _LOGGER.error("connection event %s failed definitively; entering the terminal failure path", event.event_id)
        # The latch is for the process lifetime (docs/20 ...): disconnect the XMPP client so no
        # further observation queues, and end the drain; supervision keeps the process alive to
        # answer probes DOWN until the stop request. The disconnect is isolated like the
        # shutdown's own stage (``_close_quietly``): a teardown failure must not turn the latched
        # terminal mode into a fatal bug escape.
        await self._close_quietly("XMPP disconnect", self._xmpp.disconnect)
        self._status.set_xmpp_state(XmppState.DISCONNECTED)
        self._report_pending_coalesced()
        return

  def _report_pending_coalesced(self) -> None:
    """Report the folded stream ends of an unresolved loss period at one of the drain's exits.

    A loss period that never reaches an establishment — a permanently failing recovery, or the
    shutdown racing the retry loop — has no establishment observation to carry its summary
    (docs/20-NATS-Producer.md, Unified Ingestion and Publication Order, coalescing rule), so
    every drain exit reports the still-pending count here and the folded attempts stay visible
    in the bridge's logs.
    """
    count = self._transitions.take_coalesced_count()
    if count:
      _LOGGER.warning(
        "coalesced %d redundant DISCONNECTED stream-end observations of a loss period without an establishment",
        count,
      )

  def _build_connection_event(self, observed: ObservedTransition) -> ConnectionEvent:
    """Map one observed transition onto the event envelope with the correct logical epoch.

    An establishment transition carries its session's epoch — retained by a resumption, freshly
    allocated by a fresh stream (``StreamTransition``, values.py) — and it becomes the current
    epoch. ``DISCONNECTED`` selects no new epoch (docs/20 ..., Client-Built Presence State): the
    event carries the epoch of the stream that just ended. Both guards are unreachable through
    the wrapper's reporting contract — an establishment always precedes a reported end, and
    establishment transitions always carry their session — and they raise so a bug escape dies
    loudly instead of publishing an event with a wrong or missing epoch.
    """
    transition = observed.transition
    if transition.state is ConnectionState.DISCONNECTED:
      if self._current_epoch is None:
        raise RuntimeError("a DISCONNECTED transition arrived before any established session")
      return ConnectionEvent.create(
        stream_epoch=self._current_epoch,
        state=transition.state,
        reason=transition.reason,
        received_at=observed.received_at,
      )
    session = transition.session
    if session is None:
      raise RuntimeError(f"a {transition.state.value} transition arrived without its session facts")
    self._current_epoch = session.stream_epoch
    return ConnectionEvent.create(
      stream_epoch=session.stream_epoch,
      state=transition.state,
      reason=transition.reason,
      received_at=observed.received_at,
    )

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
    with an unexpected exception (before the shutdown began or while it was being joined) raises
    the typed fatal error after the full sequence (module docstring, bug escapes).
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
    # A cancelled drain is the shutdown's own join fallback, not a bug, and a clean end (the stop
    # wake-up or the publisher's typed shutdown failure) carries no exception to inspect.
    drain = self._drain_task
    if drain is not None and drain.done() and not drain.cancelled():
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
    """Join the drain task after the publisher closed; bounded by the derived join bound (``__init__``)."""
    drain = self._drain_task
    if drain is None or drain.done():
      return
    try:
      await asyncio.wait_for(asyncio.shield(drain), self._shutdown_drain_join_seconds)
    except TimeoutError:
      # The in-flight attempt exceeded the bound: abandon it (its result was already uncertain
      # during the attempt) and cancel the drain so shutdown completes.
      _LOGGER.warning(
        "the connection-event drain did not finish within %.1fs; cancelling it",
        self._shutdown_drain_join_seconds,
      )
      drain.cancel()
      await asyncio.gather(drain, return_exceptions=True)
    except asyncio.CancelledError:
      # The caller's own cancellation must not abandon the drain: cancel and join it first, then
      # propagate (the no-abandoned-tasks rule of AGENTS.md, coverage rules).
      drain.cancel()
      await asyncio.gather(drain, return_exceptions=True)
      raise
    except Exception:
      # The drain died unexpectedly while the shutdown was joining it: a bug escape. Log it loudly
      # and keep closing; the sequence's final check raises the typed fatal error after the full
      # shutdown (module docstring, bug escapes).
      _LOGGER.exception("the connection-event drain failed during shutdown")
