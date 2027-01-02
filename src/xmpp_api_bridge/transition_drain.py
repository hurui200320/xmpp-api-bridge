"""The transition drain: the composed process's event-production path.

The application coordinator (``application.py``) constructs the drain over the ordered publication
path's collaborators and owns its single task: one drain task consumes the transition intake
(transitions.py) in arrival order, so the epoch bookkeeping and the ordered publication are
serialized by construction (docs/20-NATS-Producer.md, Unified Ingestion and Publication Order).
The drain maps each observed transition onto a ``ConnectionEvent`` with the correct logical epoch
and publishes it; the publication returns only after the event's PubAck — the ordered path's
backpressure — so observations queue in the inbox while an event is unconfirmed. The intake's own
contract — the non-blocking callback rules, the observation time, and the loss-period coalescing —
lives in transitions.py.

The drain is a collaborator object, not a lifecycle owner: the coordinator supervises the task,
injects the terminal-ingestion-failure reaction (the isolated XMPP disconnect and activity-state
report that the startup's first-boundary path shares), and resolves the stop event through the
provider so the drain always observes the coordinator's current stop event. All methods must be
called on the bridge's single asyncio event loop (AGENTS.md, "Single event loop"); the
coordinator's task and the wrapper callbacks already run there.

Public API: ``TransitionDrain``; the ``current_epoch`` attribute is the establishment bookkeeping
the startup seeds and the drain keeps (it stays public without an underscore as a declared
package-internal name, AGENTS.md, "Module boundaries").
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable

from xmpp_api_bridge.events import ConnectionEvent, ConnectionState
from xmpp_api_bridge.nats_io import EventPublisher, PublicationFailure
from xmpp_api_bridge.transitions import ObservedTransition, TransitionInbox

_LOGGER = logging.getLogger(__name__)


class TransitionDrain:
  """The transition intake's single consumer; the module docstring defines the contract.

  Every collaborator arrives through the constructor (AGENTS.md, "Constructor wiring"). The two
  callable seams keep the drain free of lifecycle ownership: the provider resolves the
  coordinator's current stop event at each loop iteration, and the terminal reaction is the
  coordinator's own isolated XMPP disconnect (application.py), so the drain never reaches into
  the XMPP client or the runtime status.
  """

  def __init__(
    self,
    *,
    publisher: EventPublisher,
    transitions: TransitionInbox,
    stop_event_provider: Callable[[], asyncio.Event],
    on_terminal_ingestion_failure: Callable[[], Awaitable[None]],
  ) -> None:
    self._publisher = publisher
    self._transitions = transitions
    self._stop_event_provider = stop_event_provider
    self._on_terminal_ingestion_failure = on_terminal_ingestion_failure
    # The logical XMPP stream's epoch of the currently established session (docs/20-NATS-Producer.md,
    # Event Envelope and Identity). The startup seeds it with the established session's epoch before
    # the drain task starts; a DISCONNECTED observation carries it unchanged — losing the transport
    # selects no new epoch — and every establishment transition replaces it.
    self.current_epoch: str | None = None

  async def run(self) -> None:
    """Consume observed transitions in arrival order and publish their connection events.

    Single consumer: the epoch bookkeeping and the publication are serialized by this loop, so
    the JetStream sequence is the bridge's committed observation order (docs/20 ...,
    Unified Ingestion and Publication Order). The publication returns only after the event's
    PubAck — the ordered path's backpressure — so observations queue in the inbox while an event
    is unconfirmed. The inbox's loss-period coalescing (transitions.py, ``TransitionInbox``;
    docs/20 ...) keeps a permanently failing recovery from queueing and publishing one loss event
    per attempt; every
    other transition queues without dropping, because it is a fact that must be published in
    order. Each period's folded stream ends are reported in the summary log: the count rides on
    the establishment observation that ends the period, and a period without a published summary
    is reported by the drain's single exit report (the ``finally`` below,
    ``_report_pending_coalesced``).

    The wait for the next observation also listens for the stop event: a shutdown must wake a
    drain suspended on an empty queue instead of joining it only after the shutdown's bounded
    fallback (application.py, ``_join_drain``), and an observation that races the stop request is
    abandoned unpublished — the process is shutting down, and the replacement process's own
    boundary event supersedes it; the abandonment is logged, not silent
    (``_report_abandoned_observations``, docs/20 ..., Unified Ingestion and Publication Order).
    Every exit — the stop wake-up, the shutdown's typed failure, a cancellation, or a bug escape —
    reports the observed transitions it abandons unpublished and the loss periods it leaves
    unresolved through the single ``finally`` below.
    """
    # The exit report's cause (``_report_abandoned_observations``): the branches whose exit is
    # known set it before returning; a cancellation or a bug escape leaves the neutral default.
    exit_cause = "the drain exit"
    try:
      while True:
        # The provider resolves the coordinator's current stop event once per iteration, so the
        # wait and the flag test below observe the same event (``TransitionDrain``).
        stop_event = self._stop_event_provider()
        get_task = asyncio.create_task(self._transitions.get(), name="transition-inbox-get")
        stop_wait = asyncio.create_task(stop_event.wait(), name="drain-stop-wait")
        try:
          await asyncio.wait({get_task, stop_wait}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
          # The drain's own cancellation (a bug-escape classification, or the shutdown's join
          # fallback) must not abandon the iteration's child tasks (AGENTS.md, coverage rules).
          for task in (get_task, stop_wait):
            task.cancel()
          await asyncio.gather(get_task, stop_wait, return_exceptions=True)
          raise
        stop_wait.cancel()
        await asyncio.gather(stop_wait, return_exceptions=True)
        if stop_event.is_set():
          get_task.cancel()
          await asyncio.gather(get_task, return_exceptions=True)
          exit_cause = "graceful shutdown"
          return
        observed = get_task.result()
        # The drain took the observation over (transitions.py, ``release``): its folded count
        # leaves the exit report's reach, and a drain exit from here on cannot report it again.
        self._transitions.release(observed)
        if observed.transition.state is not ConnectionState.DISCONNECTED:
          # The establishment ends the loss period: one summary line reports the stream ends the
          # inbox folded into THIS period — the count rides on the observation
          # (``TransitionInbox``), so a later period's coalescing is never attributed here
          # (docs/20 ..., coalescing rule).
          if observed.coalesced:
            _LOGGER.warning(
              "coalesced %d redundant DISCONNECTED stream-end observations behind the published loss event",
              observed.coalesced,
            )
        event = self._build_connection_event(observed)
        try:
          await self._publisher.publish(event)
        except asyncio.CancelledError:
          # The drain's cancellation (the shutdown join's bounded fallback, or the caller's
          # cancellation) landed inside the in-flight attempt: the event stays unconfirmed by
          # design (PublicationFailure docstring), and the fail-loud rule names it in the logs
          # (docs/20-NATS-Producer.md, shutdown).
          _LOGGER.warning("cancelled connection event %s without a confirmation", event.event_id)
          raise
        except PublicationFailure as failure:
          if not failure.terminal:
            # The publisher was closed by shutdown: the event stays unconfirmed by design
            # (PublicationFailure docstring), and the drain ends so the shutdown join completes.
            # The abandonment is a loss the bridge's logs must name (AGENTS.md, the fail-loud
            # rule): the replacement process's boundary event supersedes the event, and the log
            # is what proves this process left it unconfirmed. The observations still queued
            # behind it are reported by the drain's single exit report (the ``finally`` below,
            # docs/20-NATS-Producer.md, shutdown).
            _LOGGER.warning(
              "graceful shutdown abandoned connection event %s without a confirmation: %s", event.event_id, failure
            )
            exit_cause = "graceful shutdown"
            return
          _LOGGER.error("connection event %s failed definitively; entering the terminal failure path", event.event_id)
          # The latch is for the process lifetime (docs/20 ...): the injected reaction disconnects
          # the XMPP client so no further observation queues, and the drain ends; supervision
          # keeps the process alive to answer probes DOWN until the stop request. The reaction is
          # the coordinator's own isolated stage: a teardown failure must not turn the latched
          # terminal mode into a fatal bug escape.
          await self._on_terminal_ingestion_failure()
          exit_cause = "terminal ingestion delivery failure"
          return
    finally:
      # The drain's single exit report: every exit above — the stop wake-up, the shutdown's typed
      # failure, the terminal publication failure, a cancellation, or a bug escape — reports the
      # observed transitions it abandons unpublished (``_report_abandoned_observations``) and the
      # loss periods it leaves unresolved (``_report_pending_coalesced``), so no exit can skip
      # either summary (docs/20-NATS-Producer.md, shutdown).
      self._report_abandoned_observations(exit_cause)
      self._report_pending_coalesced()

  def _report_pending_coalesced(self) -> None:
    """Report folded stream ends without a published summary in the drain's single exit report.

    A loss period's summary rides on the establishment observation that ends it (docs/20 ...,
    Unified Ingestion and Publication Order, coalescing rule); a period that never reaches an
    establishment, or whose establishment observation the exit abandons unconsumed, has no
    published carrier, so the drain's ``finally`` reports the open period's pending count plus the
    counts riding observations the drain has not consumed — queued, or handed out by ``get`` and
    not yet released (transitions.py, ``TransitionInbox``) — and the folded attempts stay visible
    in the bridge's logs on every exit, a bug escape included.
    """
    count = self._transitions.take_coalesced_count()
    if count:
      _LOGGER.warning(
        "coalesced %d redundant DISCONNECTED stream-end observations without a published loss-period summary",
        count,
      )

  def _report_abandoned_observations(self, cause: str) -> None:
    """Log the observed transitions a drain exit abandons unpublished (docs/20 ..., shutdown).

    Every drain exit — the stop wake-up, the publisher-closed failure, the terminal publication
    failure, a cancellation, or a bug escape — leaves observations pending: the queued ones, and
    the one a racing handoff left unconsumed (transitions.py, ``TransitionInbox.pending_count``).
    The replacement process's own boundary event supersedes them, but the abandonment is a loss
    the bridge's logs must name (AGENTS.md, the fail-loud rule), so the operator can correlate the
    process's last observed facts with what the event stream actually carries. The ``cause``
    prefixes the report with the exit that produced it: the branches with a known exit pass their
    name, and a cancellation or a bug escape keeps the neutral default (``run``).
    """
    abandoned = self._transitions.pending_count()
    if abandoned:
      _LOGGER.warning(
        "%s abandoned %d observed connection transitions unpublished; the replacement "
        "process's own boundary event supersedes them",
        cause,
        abandoned,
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
      if self.current_epoch is None:
        raise RuntimeError("a DISCONNECTED transition arrived before any established session")
      return ConnectionEvent.create(
        stream_epoch=self.current_epoch,
        state=transition.state,
        reason=transition.reason,
        received_at=observed.received_at,
      )
    session = transition.session
    if session is None:
      raise RuntimeError(f"a {transition.state.value} transition arrived without its session facts")
    self.current_epoch = session.stream_epoch
    return ConnectionEvent.create(
      stream_epoch=session.stream_epoch,
      state=transition.state,
      reason=transition.reason,
      received_at=observed.received_at,
    )
