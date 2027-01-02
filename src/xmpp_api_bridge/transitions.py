"""The transition intake between the XMPP wrapper's callback and the coordinator's drain.

The composition root (``main.py``) registers the transition callback on the XMPP wrapper: the
callback reports the XMPP activity state at observation time (``xmpp_activity_state`` below) and
enqueues the observation through ``TransitionInbox``. The callback contract (``StreamTransition``,
values.py) forbids blocking and re-entering wrapper APIs, so recording the time and putting the
value on the queue is the whole enqueue path. The inbox owns the observation time and the
loss-period coalescing (docs/20-NATS-Producer.md, Unified Ingestion and Publication Order), and the
coordinator's single drain task (transition_drain.py, ``TransitionDrain.run``) consumes it in
arrival order, so the epoch bookkeeping and the ordered publication stay serialized by
construction.

All methods must be called on the bridge's single asyncio event loop (AGENTS.md, "Single event
loop"); the wrapper callbacks already run there.

Public API: ``ObservedTransition``, ``TransitionInbox``, and ``xmpp_activity_state``.
"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime

from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.runtime_status import XmppState
from xmpp_api_bridge.xmpp import StreamTransition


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
  already started coalescing while the drain was suspended. A period whose summary never gets
  published — it never reaches an establishment, or the drain exits with the establishment still
  unconsumed — has no published carrier, so the drain reports the open period's pending count plus
  the counts riding observations it has not consumed (queued, or handed out by ``get`` and not yet
  released) at its own exits (transition_drain.py, ``TransitionDrain.run``; ``take_coalesced_count``). A
  stream that keeps flapping between
  an established and a lost state still queues every real establishment transition; the
  retry-loop escalation policy for that shape remains deferred (docs/99-TODO.md, XMPP Recovery
  Exhaustion Escalation Policy).

  Public API: ``enqueue``, ``observation_count``, ``get``, ``release``, ``pending_count``, and
  ``take_coalesced_count``.
  """

  def __init__(self) -> None:
    self._queue: asyncio.Queue[ObservedTransition] = asyncio.Queue()
    # True while the observations describe one loss period: a DISCONNECTED was enqueued or handed
    # to the drain and no establishment transition followed it yet.
    self._loss_pending = False
    # Stream ends coalesced into the still-open loss period; snapshotted onto the next enqueued
    # observation and reset there (``enqueue``).
    self._coalesced = 0
    # Folded stream ends riding observations the drain has not consumed yet: queued ones, and ones
    # ``get`` handed out that the drain has not taken over (``release``). The exit report adds them
    # to the open period's count, so an unconsumed observation's summary never disappears from the
    # bridge's logs (``enqueue`` charges them, ``release`` frees them, ``take_coalesced_count``).
    self._queued_coalesced = 0
    # Observations the drain holds — handed out by ``get`` but not yet consumed (``release``): the
    # queue no longer counts them, so ``pending_count`` adds this number to its queue length.
    self._handed_out = 0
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
    # The observation carries its period's folded count until the drain consumes it (``release``);
    # queued or handed out but unconsumed, the count stays reachable for the drain's exit report.
    self._queued_coalesced += coalesced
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
    ``DISCONNECTED`` instead of being coalesced. Handing an observation out does not yet release
    its summary count (``take_coalesced_count``): an observation the drain dequeues but never
    consumes — a stop request racing the handoff — must keep its period's folded count within the
    exit report's reach, so the drain calls ``release`` only once it took the observation over.
    """
    observed = await self._queue.get()
    # Charged before returning: an observation the drain dequeues but never consumes (a stop request
    # racing the handoff) stays pending for ``pending_count`` until ``release`` frees it. The
    # increment runs synchronously after the await, so no cancellation can land in between and
    # leave a popped observation uncounted.
    self._handed_out += 1
    return observed

  def release(self, observed: ObservedTransition) -> None:
    """Release a handed-out observation's folded count from the exit report's reach.

    The drain calls this once it consumed the observation ``get`` handed out: from here the count
    is the establishment summary log's to publish, and a later drain exit must not report it a
    second time (``take_coalesced_count``). An observation that was dequeued but never consumed
    keeps its count charged (``enqueue``), so an exit that abandons it unpublished still reports
    the summary (module docstring, coalescing rule). The observation also leaves the handoff count
    (``pending_count``) here, because consumption is what turns it from pending into published or
    deliberately abandoned.
    """
    self._queued_coalesced -= observed.coalesced
    self._handed_out -= 1

  def pending_count(self) -> int:
    """Return the observations enqueued or handed out but not yet consumed (``release``).

    A drain exit that abandons observations unpublished — the stop request's exit above all —
    reports this count, so the abandoned facts stay visible in the bridge's logs instead of
    disappearing silently with the process (docs/20-NATS-Producer.md, Unified Ingestion and
    Publication Order, shutdown).
    """
    return self._queue.qsize() + self._handed_out

  def take_coalesced_count(self) -> int:
    """Return and reset every folded stream end without a published summary.

    The open loss period's pending count plus the counts riding observations the drain has not
    consumed yet — queued, or handed out by ``get`` and not yet released (``enqueue`` charges
    them, ``release`` frees them): a drain exit reports both, so an observation the exit abandons
    unconsumed cannot take its period's summary out of the bridge's logs.
    """
    count = self._coalesced + self._queued_coalesced
    self._coalesced = 0
    self._queued_coalesced = 0
    return count
