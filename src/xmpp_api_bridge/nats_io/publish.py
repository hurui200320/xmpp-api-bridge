"""The ordered JetStream publication path for bridge events.

The behavioral contract lives in docs/20-NATS-Producer.md (Unified Ingestion and Publication Order,
Publication Failure, Readiness, and Recovery) and docs/40-Health-Probe.md (State Transitions); this
module implements it on top of the wrapper's publication primitives (``NatsConnection.publish_once``
and ``wait_publishable``, see connection.py). One ``EventPublisher`` owns that single ordered path for
every event kind, so the JetStream sequence is the bridge's committed ingestion order; this slice
publishes only the connection subject, and the message and presence subjects join the same path with
their own slices.

Path rules:

- Serial: at most one publication is unconfirmed at any time. Concurrent callers queue on the path
  lock and the next event is only transmitted after the previous one's PubAck or definitive failure;
  that waiting is the bridge's backpressure, with no in-memory buffering of later events.
- Stable identity: the event is serialized once, and every attempt reuses those exact bytes with the
  event's ``eventId`` as ``Nats-Msg-Id`` (docs/20-NATS-Producer.md, Event Envelope and Identity).
- Budget: ``TRANSIENT_UNCONFIRMED`` attempts consume the configured budget
  (``PublicationRetryConfig``) and exhaust it into the terminal failure; ``TRANSPORT_UNAVAILABLE``
  suspends on the publication gate without consuming budget, because an outage is a recoverable state,
  not a publication verdict (docs/40-Health-Probe.md, State Transitions).
- Terminal: a definitive rejection or budget exhaustion latches ``INGESTION_DELIVERY_FAILURE`` for the
  process (RuntimeStatus owns the latch semantics); later events are refused unadmitted and a late
  PubAck cannot clear the latch.
- First boundary: the first confirmed stream-boundary event ends the startup phase
  (``mark_first_boundary_confirmed``, docs/40-Health-Probe.md, Readiness Conditions).

All methods must be called on the bridge's single asyncio event loop (AGENTS.md, "Single event loop").

Public API: ``EventPublisher`` and ``PublicationFailure``.
"""

import asyncio
import logging
from typing import NoReturn

from xmpp_api_bridge.config import PublicationRetryConfig
from xmpp_api_bridge.events import ConnectionEvent
from xmpp_api_bridge.nats_io import wire
from xmpp_api_bridge.nats_io.connection import NatsConnection
from xmpp_api_bridge.nats_io.validation import event_subject
from xmpp_api_bridge.runtime_status import RuntimeStatus

_LOGGER = logging.getLogger(__name__)


class PublicationFailure(RuntimeError):
  """The ordered path refused or abandoned one event.

  ``terminal`` distinguishes the process-lifetime latch (definitive publication failure; later events
  are refused) from a publisher shutdown that abandons still-unconfirmed events. In both cases the
  source XMPP stanza stays unacknowledged (docs/20-NATS-Producer.md, Publication Failure, Readiness,
  and Recovery).
  """

  def __init__(self, message: str, *, terminal: bool) -> None:
    super().__init__(message)
    self.terminal = terminal


class EventPublisher:
  """The single ordered publication path; the message and presence subjects join it with their own
  slices, so this instance publishes only the connection subject for now (module docstring)."""

  def __init__(
    self,
    connection: NatsConnection,
    bridge_id: str,
    retry: PublicationRetryConfig,
    status: RuntimeStatus,
  ) -> None:
    self._connection = connection
    # The connection subject; the subject shape's single home is the builder in validation.py
    # (docs/20-NATS-Producer.md, Subject and Stream Model).
    self._subject = event_subject(bridge_id, "connection")
    self._retry = retry
    self._status = status
    self._lock = asyncio.Lock()
    self._terminal = False
    self._closed_event = asyncio.Event()

  async def publish(self, event: ConnectionEvent) -> None:
    """Publish one event on the ordered path; return only after its PubAck.

    The current event stays unconfirmed (attempts, suspensions, retries) until PubAck or definitive
    failure, and the lock keeps later events waiting meanwhile (module docstring). Raises
    ``PublicationFailure`` with ``terminal=True`` on a definitive failure — which also latches
    ``INGESTION_DELIVERY_FAILURE`` and refuses every later event — or with ``terminal=False`` when the
    publisher was closed before the event was confirmed.
    """
    if self._closed_event.is_set():
      raise PublicationFailure("the publisher is closed; the event was not published", terminal=False)
    if self._terminal:
      raise PublicationFailure("ingestion delivery failure is latched; later events are refused", terminal=True)
    async with self._lock:
      # Re-check after acquiring: a queued caller observes the latch or shutdown that happened while
      # it waited (module docstring).
      if self._closed_event.is_set():
        raise PublicationFailure("the publisher is closed; the event was not published", terminal=False)
      if self._terminal:
        raise PublicationFailure("ingestion delivery failure is latched; later events are refused", terminal=True)
      await self._publish_locked(event)

  async def _publish_locked(self, event: ConnectionEvent) -> None:
    """Drive one event to PubAck or definitive failure while holding the path lock (module docstring)."""
    # The event is serialized once: every attempt reuses those exact bytes with the same Nats-Msg-Id,
    # so the server sees one identity for the whole retry campaign (module docstring).
    payload = event.to_json_bytes()
    attempts = 0
    while True:
      if self._closed_event.is_set():
        raise PublicationFailure(
          f"the publisher was closed before event {event.event_id} was confirmed", terminal=False
        )
      # Every attempt, including a retry after a transient unconfirmed outcome, waits for the
      # publication gate (connection.py, Publication gate): the wait returns immediately while the
      # gate is set, so the bounded retry cadence is unchanged, and a transport transition suspends
      # the retry until the fresh validation reopens it instead of transmitting on the unvalidated
      # replacement connection.
      await self._wait_publishable()
      attempt = await self._connection.publish_once(
        subject=self._subject,
        payload=payload,
        message_id=event.event_id,
        timeout=self._retry.timeout_seconds,
      )
      if attempt.outcome is wire.PublishAttemptOutcome.CONFIRMED:
        confirmation = attempt.confirmation
        if confirmation is None:
          # The wire seam guarantees a confirmation on CONFIRMED; defensive to keep the type total.
          self._fail_terminal(event.event_id, "confirmed attempt came back without a confirmation")
        _LOGGER.info(
          "Event %s confirmed on stream %s (sequence %d%s)",
          event.event_id,
          confirmation.stream,
          confirmation.sequence,
          ", duplicate" if confirmation.duplicate else "",
        )
        if event.is_stream_boundary:
          # The first confirmed stream boundary ends the startup phase (docs/40-Health-Probe.md,
          # Readiness Conditions); the status owner deduplicates the sticky mark.
          self._status.mark_first_boundary_confirmed()
        return
      if attempt.outcome is wire.PublishAttemptOutcome.TRANSPORT_UNAVAILABLE:
        _LOGGER.warning(
          "Publication of event %s suspended, NATS transport unavailable (%s); backpressure held",
          event.event_id,
          attempt.detail,
        )
        # The loop top waits for the publication gate before the next attempt.
        continue
      if attempt.outcome is wire.PublishAttemptOutcome.REJECTED:
        self._fail_terminal(event.event_id, attempt.detail)
      attempts += 1
      if attempts >= self._retry.max_attempts:
        self._fail_terminal(
          event.event_id,
          f"retry budget exhausted after {attempts} attempts, event never confirmed",
        )
      _LOGGER.warning(
        "Publication attempt %d/%d for event %s went unconfirmed; retrying with the same Nats-Msg-Id",
        attempts,
        self._retry.max_attempts,
        event.event_id,
      )

  def _fail_terminal(self, event_id: str, detail: str) -> NoReturn:
    """Latch the definitive publication failure and raise; the path lock is still held (module docstring)."""
    _LOGGER.error("Definitive publication failure for event %s: %s", event_id, detail)
    self._status.latch_ingestion_delivery_failure()
    self._terminal = True
    raise PublicationFailure(f"publication of event {event_id} failed definitively: {detail}", terminal=True)

  async def _wait_publishable(self) -> None:
    """Suspend on the connection's publication gate until it can carry publications again.

    Unblocked by the gate (fresh validation on a live connection) or by ``close()``; the caller's loop
    re-checks the closed state and turns a shutdown into the typed failure. Both waiters are cancelled
    and joined here so no task outlives the call (AGENTS.md, coverage rules).
    """
    gate_task = asyncio.create_task(self._connection.wait_publishable(), name="publisher-gate-wait")
    closed_task = asyncio.create_task(self._closed_event.wait(), name="publisher-closed-wait")
    try:
      await asyncio.wait({gate_task, closed_task}, return_when=asyncio.FIRST_COMPLETED)
    finally:
      for task in (gate_task, closed_task):
        if not task.done():
          task.cancel()
      await asyncio.gather(gate_task, closed_task, return_exceptions=True)

  def close(self) -> None:
    """Stop admitting events and unblock every caller suspended on the publication gate.

    A call still inside an attempt finishes it, then the next loop iteration converts the shutdown
    into the typed non-terminal failure; the source stanza stays unacknowledged either way
    (PublicationFailure docstring). The composition root calls this during graceful shutdown, before
    ``NatsConnection.close`` (docs/20-NATS-Producer.md, Unified Ingestion and Publication Order);
    this close is what releases callers suspended on the publication gate.
    """
    self._closed_event.set()
