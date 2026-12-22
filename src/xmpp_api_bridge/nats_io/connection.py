"""The bridge's NATS connection lifecycle: connect, reconnect, validate the expected stream, report, shut down.

The behavioral contract lives in docs/20-NATS-Producer.md (Subject and Stream Model, Publication Failure,
Readiness, and Recovery) and docs/40-Health-Probe.md (State Transitions); this module implements it. The
nats-py client is owned through the ``wire`` seam (its module docstring records the reconnection policy),
and runtime-status reporting follows the single-home contract in runtime_status.py: this wrapper reports
exactly the two conditions it owns, ``set_nats_transport_available`` from its connection observations and
``set_stream_validated`` from its validator, and never touches the others.

Connection generations: every connection transition (initial connect, disconnect, reconnect, close)
increments a generation counter. A stream validation captures the generation it was started on and is
reported to the runtime status only while that generation is still current, because a validation result
belongs to the connection it was performed on: one that outlives its own connection must not be reported
after the replacement connection's availability transition (docs/20-NATS-Producer.md, Publication Failure,
Readiness, and Recovery). The runtime-status owner cannot distinguish connections, so this gating lives here.

Initial validation versus reconnection: the caller drives ``connect`` and then ``validate_expected_stream``
so startup can fail fast on an unusable stream; after a reconnect nobody is there to ask, so the wrapper
revalidates itself in a task and only reports the result to the runtime status.

All methods must be called on the bridge's single asyncio event loop (AGENTS.md, "Single event loop");
nats-py invokes the connection callbacks on that same loop.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.nats_io``.

Public API: ``NatsConnection``.
"""

import asyncio
import logging

from xmpp_api_bridge.config import NatsConfig
from xmpp_api_bridge.nats_io import wire
from xmpp_api_bridge.nats_io.validation import (
  StreamValidationOutcome,
  ValidationFailureReason,
  expected_event_subject_pattern,
  validate_stream_facts,
)
from xmpp_api_bridge.runtime_status import RuntimeStatus

_LOGGER = logging.getLogger(__name__)

# Upper bound for the graceful drain inside close(). nats-py's own drain timeout only bounds subscription
# draining, while the final flush can block on a stalled broker, and shutdown must complete either way;
# the fallback closes the client immediately.
_DRAIN_TIMEOUT_SECONDS = 5.0


class NatsConnection:
  """One bridge connection to NATS with expected-stream validation and runtime-status reporting.

  The wrapper never exposes the client or JetStream context beyond this package, never publishes events
  or registers RPC subscriptions (later slices own those), and never creates or mutates streams or
  consumers: validation is read-only by construction (wire.inspect_stream).
  """

  def __init__(self, nats_config: NatsConfig, bridge_id: str, status: RuntimeStatus) -> None:
    self._nats_config = nats_config
    self._expected_stream = nats_config.expected_stream
    self._subject_pattern = expected_event_subject_pattern(bridge_id)
    self._status = status
    self._client: wire.Client | None = None
    self._generation = 0
    self._closing = False
    self._connecting = False
    self._revalidations: set[asyncio.Task[None]] = set()

  async def connect(self) -> None:
    """Connect to the configured servers; the caller then validates the expected stream (module docstring).

    Under the pinned reconnection policy the wire seam's connect keeps retrying an unreachable server or a
    rejected handshake (the errors are reported through the error callback), so this call returns only once
    a server has accepted the connection; startup waits in its documented startup state meanwhile
    (docs/40-Health-Probe.md, State Transitions). The runtime status is touched only after the connection is
    established, and the connection-state callbacks are inert until then, so retry noise from a handshake
    that has not completed cannot report a connection that was never made.

    The wrapper is single-use and one connect at a time: a concurrent, repeated, or post-close call raises
    RuntimeError, and a close that runs while the handshake is still in flight wins — the completed
    handshake's client is closed instead of being adopted, so nothing reports or leaks after close began.
    """
    if self._closing or self._connecting or self._client is not None:
      raise RuntimeError("NatsConnection is single-use: a concurrent, repeated, or post-close connect is invalid")
    self._connecting = True
    try:
      client = await wire.connect(
        self._nats_config,
        error_cb=self._on_error,
        disconnected_cb=self._on_disconnected,
        reconnected_cb=self._on_reconnected,
        closed_cb=self._on_closed,
      )
    finally:
      self._connecting = False
    if self._closing:
      # A close that ran during the handshake owns the shutdown; the client is closed here so no nats-py
      # task survives it, and the transport is never reported for a closing wrapper.
      await wire.close(client)
      return
    self._client = client
    self._generation += 1
    self._status.set_nats_transport_available(True)

  async def validate_expected_stream(self) -> StreamValidationOutcome:
    """Validate the expected stream on the current connection and report the result for it.

    Returns the typed outcome; the caller decides what a failed validation means for the process, while
    readiness follows from the reported conditions alone. When called without a live connection the outcome
    is NOT_CONNECTED and nothing is reported, because nothing was inspected or validated.

    The error-level failure log for a reported outcome lives here, so a failed validation is logged exactly
    once: the post-reconnect revalidation adds no failure log of its own, only its success and discard lines
    (see ``_revalidate``).
    """
    generation = self._generation
    client = self._client
    if client is None:
      return StreamValidationOutcome.invalid(
        ValidationFailureReason.NOT_CONNECTED, "the wrapper is not connected; nothing was inspected or validated"
      )
    try:
      facts = await wire.inspect_stream(client, self._expected_stream)
    except wire.InspectionError as exc:
      outcome = StreamValidationOutcome.invalid(exc.reason, exc.detail)
    else:
      if facts is None:
        outcome = StreamValidationOutcome.invalid(
          ValidationFailureReason.MISSING,
          f"no stream named {self._expected_stream!r} exists; the deployment must provision it before the "
          "bridge starts (docs/20-NATS-Producer.md, Subject and Stream Model)",
        )
      else:
        outcome = validate_stream_facts(
          facts, expected_stream=self._expected_stream, subject_pattern=self._subject_pattern
        )
    if generation == self._generation:
      self._status.set_stream_validated(outcome.ok)
      if not outcome.ok:
        _LOGGER.error("Expected stream validation failed: %s", outcome.detail)
    else:
      _LOGGER.debug(
        "Discarded a stream validation from connection generation %d (current is %d)", generation, self._generation
      )
    return outcome

  async def close(self) -> None:
    """Close the connection and join every task this wrapper created; idempotent and shutdown-safe.

    Readiness is withdrawn by the caller's shutdown sequence (runtime_status.mark_shutting_down), so this
    wrapper stops reporting transport transitions once closing begins and a close-time disconnect cannot
    race the shutdown state. A drain that cannot complete (closed, mid-outage, stalled flush, cancelled
    close) falls back to closing the client immediately so no nats-py task survives the call in any case;
    a cancellation is re-raised after the fallback so the caller's shutdown keeps its outcome.
    """
    if self._closing:
      return
    self._closing = True
    # Supersede every in-flight validation before cancelling it: nothing may report after close
    # (module docstring).
    self._generation += 1
    tasks = list(self._revalidations)
    for task in tasks:
      task.cancel()
    if tasks:
      await asyncio.gather(*tasks, return_exceptions=True)
    client = self._client
    if client is None:
      return
    try:
      await asyncio.wait_for(wire.drain(client), timeout=_DRAIN_TIMEOUT_SECONDS)
    except asyncio.CancelledError:
      # A cancelled close() must not skip the fallback either: the client is closed so no nats-py task
      # survives the call, then the cancellation propagates to the caller.
      _LOGGER.warning("Graceful NATS drain was cancelled; closing the connection immediately")
      await wire.close(client)
      raise
    except Exception as exc:
      # Any drain failure (already closed, reconnecting mid-outage, flush timeout, my wait_for timeout)
      # must not leave nats-py's tasks alive, so the fallback closes unconditionally.
      _LOGGER.warning("Graceful NATS drain did not complete (%s); closing the connection immediately", exc)
      await wire.close(client)
    finally:
      self._client = None

  # Connection observations: nats-py calls these on the bridge's event loop. A redundant report of an
  # unchanged value is not a transition (runtime_status.py), so every observed event is reported.

  async def _on_error(self, error: Exception) -> None:
    if self._closing:
      return
    # nats-py reports per-operation and protocol errors here and keeps the connection open; transport loss
    # and restoration are reported by the disconnect/reconnect callbacks, so errors stay log-only. During
    # startup the wire seam's connect retries a refused connection or rejected handshake through this
    # callback, so errors are logged before the client is assigned as well: the warning is how an operator
    # sees why startup is still waiting, and the runtime status is untouched either way.
    _LOGGER.warning("NATS connection error: %s", error)

  async def _on_disconnected(self) -> None:
    if self._closing or self._client is None:
      return
    # Every observed loss is reported individually (docs/20-NATS-Producer.md): an unreported loss would
    # preserve the previously validated state and let readiness stay READY across the outage.
    self._generation += 1
    self._status.set_nats_transport_available(False)
    _LOGGER.warning("NATS transport lost; readiness requires reconnection and fresh stream validation")

  async def _on_reconnected(self) -> None:
    if self._closing or self._client is None:
      return
    self._generation += 1
    self._status.set_nats_transport_available(True)
    # Reconnection only restores transport; publication readiness needs fresh validation for THIS
    # connection, which nobody external can drive here, so the wrapper revalidates itself (module docstring).
    task = asyncio.create_task(self._revalidate(), name="nats-stream-revalidation")
    self._revalidations.add(task)
    task.add_done_callback(self._revalidations.discard)

  async def _on_closed(self) -> None:
    if self._closing or self._client is None:
      return
    # With infinite reconnection attempts the client reaches CLOSED only unexpectedly (close() is guarded
    # above); report the loss so readiness cannot stay validated on a dead connection.
    self._generation += 1
    self._status.set_nats_transport_available(False)
    _LOGGER.error("NATS connection closed unexpectedly; this client will not reconnect again")

  async def _revalidate(self) -> None:
    """Revalidate after a reconnect and log the outcome for the still-current connection.

    validate_expected_stream reports the outcome and owns the failure log for the reported generation (its
    docstring); this method adds only the success line and the superseded-discard marker.
    """
    # The same generation the validation below captures (no await separates the two reads): comparing it
    # afterwards tells whether the reporting gate applied this outcome or discarded it as superseded, so
    # the log never claims a result for a connection that was already replaced (module docstring).
    generation = self._generation
    try:
      outcome = await self.validate_expected_stream()
    except Exception:
      # A crashing validation must not kill the revalidation task noisily; readiness stays not-ready
      # because nothing validated this connection, and the failure is logged loudly for operators.
      _LOGGER.exception("Expected stream revalidation crashed after reconnection")
      return
    if generation != self._generation:
      _LOGGER.debug(
        "Discarded a post-reconnect stream validation from connection generation %d (current is %d)",
        generation,
        self._generation,
      )
      return
    if outcome.ok:
      _LOGGER.info("Expected stream %r revalidated after reconnection", self._expected_stream)
    # else: the failure was already logged by validate_expected_stream when reported for this connection.
