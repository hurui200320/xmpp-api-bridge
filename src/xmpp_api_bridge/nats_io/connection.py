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

Initial validation versus reconnection: the caller drives ``connect`` and then ``validate_expected_stream``, and
the composition decides what the outcome means — a definitive stream deviation terminates the startup, while a
non-definitive outcome is retried by the composition on a fixed cadence (docs/20-NATS-Producer.md, Publication
Failure, Readiness, and Recovery). After a reconnect or a client rebuild nobody is there to ask,
so the wrapper revalidates itself in a task. That task retries a failed or crashed validation on a bounded
fixed cadence (``REVALIDATION_RETRY_DELAY_SECONDS``) for as long as its connection is still the current one,
so an operator-fixed cause recovers readiness without another transport transition; every failed attempt is
reported and logged, and a retry that outlives its own connection ends without reporting
(docs/20-NATS-Producer.md, Publication Failure, Readiness, and Recovery).

Publication gate: an asyncio event that is set exactly when the current connection's expected stream is
validated, and cleared on every transport transition (disconnect, reconnect, unexpected close, rebuild,
close). The publisher awaits it before every attempt, including every retry of an unconfirmed event, so a
publication never runs on a connection whose stream has not been validated (docs/20-NATS-Producer.md,
Publication Failure, Readiness, and Recovery).

Client rebuild: an unexpectedly closed client, or a reconnection task killed without any callback (a
handshake PermissionError in nats-py 2.17 raises out of the task silently), is handled by replacing the
client with a fresh one in-process instead of latching a terminal failure (docs/20-NATS-Producer.md,
Publication Failure, Readiness, and Recovery). ``_on_closed`` triggers it directly; a single watchdog task
detects the killed-reconnection signature (sustained reconnecting state with no callback activity). The
rebuild retires the old client before adopting the fresh one: a nats-py client that is not already CLOSED
fires its disconnect/closed callbacks when close() runs on it, so the old client is detached first, which
makes those close-time callbacks inert (see ``_on_disconnected`` and ``_on_closed``). The rebuild hands the
fresh connection's validation to the shared revalidation task instead of awaiting it inline, so an
unexpectedly closed adopted client stays observable through ``_on_closed``; a client that is already closed
at adoption time (its close-time callbacks were inert on the detached wrapper) is reported by the rebuild
itself, which starts the replacement rebuild when it completes, so a racing unexpected close is never lost.
The rebuild retries connect failures for the process lifetime, mirroring the pinned reconnection policy,
and a close that cancels the rebuild inside the retirement still has the fresh client closed before the
cancellation propagates (see ``_rebuild``).

All methods must be called on the bridge's single asyncio event loop (AGENTS.md, "Single event loop");
nats-py invokes the connection callbacks on that same loop.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.nats_io``.

Public API: ``NatsConnection`` and ``REVALIDATION_RETRY_DELAY_SECONDS`` (the revalidation cadence's
single home, re-exported by the package for the composition's startup validation retry, application.py).
"""

import asyncio
import contextlib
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
# A live nats-py reconnection loop retries on a fixed cadence (2s by default) and reports every failed
# attempt through the error callback, so it produces continuous callback activity. A reconnection task
# killed by a handshake PermissionError (nats-py 2.17: the error raises out of the task, no callback, no
# client shutdown) leaves the client silently RECONNECTING. The window below must cover many cadence
# periods of total silence before the watchdog declares the reconnection dead.
_RECONNECT_DEAD_WINDOW_SECONDS = 60.0
# How often the watchdog samples the client state.
_WATCHDOG_INTERVAL_SECONDS = 5.0
# Pause between two rebuild attempts when wire.connect itself fails (non-retried handshake error).
_REBUILD_RETRY_DELAY_SECONDS = 5.0
# Cadence at which the post-reconnect/post-rebuild stream validation retries a failed or crashed
# attempt while its connection is still the current one (module docstring, "Initial validation
# versus reconnection"; docs/20-NATS-Producer.md, Publication Failure, Readiness, and Recovery).
# The delay is far above the broker's answer latency and far below operator timescales, so fixing
# the underlying cause recovers readiness without waiting for the next transport transition. This
# constant is the single home of that cadence: the composition's startup validation retry shares
# it (application.py), because a non-definitive startup validation is the same condition.
REVALIDATION_RETRY_DELAY_SECONDS = 30.0


class NatsConnection:
  """One bridge connection to NATS: expected-stream validation, publication gate, runtime-status reporting.

  The wrapper never exposes the client or JetStream context beyond this package, and never creates or
  mutates streams or consumers: validation is read-only by construction (wire.inspect_stream). It exposes
  two package-public publication primitives for the publisher (``publish.py``): ``publish_once``, a single
  raw attempt on the current client, and ``wait_publishable``, blocking on the publication gate. Ordering,
  retries, and the terminal latch live in the publisher.

  Publication gate: ``wait_publishable`` blocks while the current connection's expected stream is not
  validated; every transport transition (disconnect, reconnect, unexpected close, rebuild, close) and
  every failed validation clears it. A killed reconnection task (no callback at all, e.g. a handshake
  PermissionError in nats-py 2.17) is detected by a single watchdog task and triggers ``_rebuild``,
  which connects a fresh client and hands its validation to the shared retrying revalidation task;
  ``_on_closed`` triggers the same rebuild directly, and a rebuild that adopted an already closed client
  starts the replacement rebuild itself (module docstring, "Client rebuild"; docs/20-NATS-Producer.md,
  Publication Failure, Readiness, and Recovery).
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
    self._rebuilding = False
    self._revalidations: set[asyncio.Task[None]] = set()
    self._publishable = asyncio.Event()
    self._watchdog: asyncio.Task[None] | None = None
    self._rebuild_task: asyncio.Task[None] | None = None
    self._last_activity = 0.0

  async def connect(self) -> None:
    """Connect to the configured servers; the caller then validates the expected stream (module docstring).

    Under the pinned reconnection policy the wire seam's connect keeps retrying an unreachable server or a
    rejected handshake (the errors are reported through the error callback), so this call returns only once
    a server has accepted the connection; startup waits in its documented startup state meanwhile
    (docs/40-Health-Probe.md, State Transitions). A transport verdict that does escape surfaces as the
    typed ``NatsConnectError`` (wire.connect; under the pinned policy only a non-retried escape such as
    ``PermissionError`` leaves the connect, so a raise means a verdict the library would not retry); every
    other exception is a bug escape and propagates unchanged, so callers can distinguish operator-facing
    failures from defects. The runtime status is touched only after the connection is established, and the
    connection-state callbacks are inert until then, so retry noise from a handshake that has not completed
    cannot report a connection that was never made.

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
    self._last_activity = asyncio.get_running_loop().time()
    self._status.set_nats_transport_available(True)
    if self._watchdog is None or self._watchdog.done():
      self._watchdog = asyncio.create_task(self._watch_reconnection_death(), name="nats-reconnect-watchdog")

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
      if outcome.ok:
        # The current connection's stream is validated: publications may start (module docstring).
        self._publishable.set()
      else:
        self._publishable.clear()
        _LOGGER.error("Expected stream validation failed: %s", outcome.detail)
    else:
      _LOGGER.debug(
        "Discarded a stream validation from connection generation %d (current is %d)", generation, self._generation
      )
    return outcome

  async def close(self) -> None:
    """Close the connection and join every task this wrapper created; idempotent and shutdown-safe.

    Shutdown ordering: the composition root must close the ``EventPublisher`` before this wrapper
    (docs/20-NATS-Producer.md, Unified Ingestion and Publication Order). This close clears the publication gate
    but never wakes a waiter; the publisher's close is what releases suspended callers (publish.py,
    ``EventPublisher.close``).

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
    # (module docstring). The publication gate is cleared with the rest of the transport state.
    self._generation += 1
    self._publishable.clear()
    tasks: list[asyncio.Task[None]] = list(self._revalidations)
    if self._watchdog is not None:
      tasks.append(self._watchdog)
      self._watchdog = None
    if self._rebuild_task is not None:
      tasks.append(self._rebuild_task)
      self._rebuild_task = None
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

  # Publication primitives for the publisher (publish.py): a single raw attempt on the current client,
  # and blocking on the publication gate. Ordering, retries, and the terminal latch live in the
  # publisher (module docstring).

  async def publish_once(self, *, subject: str, payload: bytes, message_id: str, timeout: float) -> wire.PublishAttempt:
    """One raw publish attempt on the current client; the publisher owns ordering and retries.

    The attempt always names the wrapper's expected stream and carries ``message_id`` as
    ``Nats-Msg-Id`` (wire.publish). Without a live client (never connected, or close() already
    dismantled it) the attempt is reported TRANSPORT_UNAVAILABLE instead of raising, so the
    publisher suspends on the publication gate rather than crashing on a race with close().
    """
    client = self._client
    if client is None:
      return wire.PublishAttempt(
        outcome=wire.PublishAttemptOutcome.TRANSPORT_UNAVAILABLE,
        detail="no live NATS client on this wrapper",
      )
    return await wire.publish(
      client,
      subject=subject,
      payload=payload,
      stream=self._expected_stream,
      message_id=message_id,
      timeout=timeout,
    )

  async def wait_publishable(self) -> None:
    """Block until the current connection's expected stream is validated (module docstring).

    Returns when a validation reported for the current generation succeeded; every transport
    transition and every failed validation clears the gate, so a waiter blocked here is woken only
    by a fresh validation on a live connection. Never returns while the wrapper is closing.
    """
    await self._publishable.wait()

  # Connection observations: nats-py calls these on the bridge's event loop. A redundant report of an
  # unchanged value is not a transition (runtime_status.py), so every observed event is reported. Each
  # one refreshes ``_last_activity`` (the watchdog's liveness signal) and clears the publication gate,
  # since every transport transition invalidates the current validation (module docstring).

  async def _on_error(self, error: Exception) -> None:
    if self._closing:
      return
    # nats-py reports per-operation and protocol errors here and keeps the connection open; transport loss
    # and restoration are reported by the disconnect/reconnect callbacks, so errors stay log-only. During
    # startup the wire seam's connect retries a refused connection or rejected handshake through this
    # callback, so errors are logged before the client is assigned as well: the warning is how an operator
    # sees why startup is still waiting, and the runtime status is untouched either way. During a
    # reconnection loop the same errors are the liveness signal the watchdog relies on.
    self._last_activity = asyncio.get_running_loop().time()
    _LOGGER.warning("NATS connection error: %s", error)

  async def _on_disconnected(self) -> None:
    if self._closing or self._client is None:
      return
    # Every observed loss is reported individually (docs/20-NATS-Producer.md): an unreported loss would
    # preserve the previously validated state and let readiness stay READY across the outage.
    self._generation += 1
    self._publishable.clear()
    self._last_activity = asyncio.get_running_loop().time()
    self._status.set_nats_transport_available(False)
    _LOGGER.warning("NATS transport lost; readiness requires reconnection and fresh stream validation")

  async def _on_reconnected(self) -> None:
    if self._closing or self._client is None:
      return
    self._generation += 1
    self._publishable.clear()
    self._last_activity = asyncio.get_running_loop().time()
    self._status.set_nats_transport_available(True)
    # Reconnection only restores transport; publication readiness needs fresh validation for THIS
    # connection, which nobody external can drive here, so the wrapper revalidates itself (module docstring).
    self._spawn_revalidation()

  def _spawn_revalidation(self) -> None:
    """Launch the retrying revalidation task for the current connection (module docstring)."""
    task = asyncio.create_task(self._revalidate(), name="nats-stream-revalidation")
    self._revalidations.add(task)
    task.add_done_callback(self._revalidations.discard)

  async def _on_closed(self) -> None:
    if self._closing or self._client is None:
      return
    # With infinite reconnection attempts the client reaches CLOSED only unexpectedly (close() is guarded
    # above): report the loss so readiness cannot stay validated on a dead connection, then replace the
    # client with a fresh one instead of letting the wrapper die on it (docs/20-NATS-Producer.md,
    # Publication Failure, Readiness, and Recovery).
    self._generation += 1
    self._publishable.clear()
    self._last_activity = asyncio.get_running_loop().time()
    self._status.set_nats_transport_available(False)
    _LOGGER.error("NATS connection closed unexpectedly; rebuilding a fresh client")
    self._start_rebuild()

  async def _watch_reconnection_death(self) -> None:
    """Detect a reconnection task killed without any callback, and trigger a client rebuild.

    Signature watched (docs/20-NATS-Producer.md, Publication Failure, Readiness, and Recovery): the
    client sits in RECONNECTING while ``_last_activity`` has not moved for the whole death window.
    nats-py's live reconnection loop reports every failed attempt through the error callback on a fixed
    cadence, so this combination can only mean the task is dead. Runs for the wrapper's lifetime and
    triggers at most one rebuild at a time.
    """
    loop = asyncio.get_running_loop()
    while not self._closing:
      await asyncio.sleep(_WATCHDOG_INTERVAL_SECONDS)
      if self._closing or self._rebuilding:
        continue
      client = self._client
      if client is None or not wire.is_reconnecting(client):
        continue
      if loop.time() - self._last_activity <= _RECONNECT_DEAD_WINDOW_SECONDS:
        continue
      _LOGGER.error(
        "NATS client stuck reconnecting for %.0fs with no callback activity; rebuilding a fresh client",
        loop.time() - self._last_activity,
      )
      self._start_rebuild()

  def _start_rebuild(self) -> None:
    """Launch the client rebuild, one at a time; inert while closing (module docstring)."""
    if self._closing or self._rebuilding:
      return
    if self._rebuild_task is not None and not self._rebuild_task.done():
      return
    self._rebuild_task = asyncio.create_task(self._rebuild(), name="nats-client-rebuild")

  async def _rebuild(self) -> None:
    """Replace a dead or stuck client with a fresh one; the fresh connection's validation is delegated.

    Single flight: one rebuild task at a time, inert while closing. The old client is retired before the
    fresh one is adopted (detached, then closed best-effort): a nats-py client that is not already CLOSED
    fires its disconnect/closed callbacks when close() runs on it (the watchdog path's client sits in
    RECONNECTING, not CLOSED), and detaching first makes those callbacks inert (see ``_on_disconnected``
    and ``_on_closed``), so the retirement cannot report a transport loss against the new connection. No
    nats-py task survives either way. The rebuild does not await the validation inline: the shared
    revalidation task owns it (module docstring, "Initial validation versus reconnection"), so after the
    adoption there is no suspension point and an unexpected close of the adopted client stays observable
    through ``_on_closed``. A client that is already closed at adoption time (its close-time callbacks
    were inert on the detached wrapper, so nothing else reports or triggers) is reported by the rebuild
    itself, and the finally below starts the replacement rebuild. A failing rebuild keeps retrying
    connect for the process lifetime, mirroring the pinned reconnection policy; cancellation (close)
    propagates to the caller after cleanup, which closes the fresh client even when the cancellation
    lands inside the abandonment or retirement close (see the handler there).
    """
    adopted_closed = False
    self._rebuilding = True
    try:
      # Supersede every validation of the broken connection before replacing it: nothing may report
      # for a connection generation that is about to end (module docstring).
      self._generation += 1
      self._publishable.clear()
      old_client = self._client
      while not self._closing:
        try:
          client = await wire.connect(
            self._nats_config,
            error_cb=self._on_error,
            disconnected_cb=self._on_disconnected,
            reconnected_cb=self._on_reconnected,
            closed_cb=self._on_closed,
          )
        except Exception as exc:
          # wire.connect only raises on a non-retried handshake error; cancellation (a BaseException)
          # propagates to the caller. Keep trying to rebuild for the process lifetime, mirroring the
          # pinned reconnection policy.
          _LOGGER.error("NATS client rebuild failed (%s); retrying", exc)
          await asyncio.sleep(_REBUILD_RETRY_DELAY_SECONDS)
          continue
        try:
          if self._closing:
            # A close that ran during the rebuild owns the shutdown; the fresh client is closed so no
            # nats-py task survives it, and nothing reports for a closing wrapper.
            await wire.close(client)
            return
          # Retire the old client before adopting the fresh one (see the docstring): a nats-py client
          # that is not already CLOSED fires its disconnect/closed callbacks on close, and those
          # callbacks must not report against the new connection. Detaching first makes both inert
          # (_on_disconnected / _on_closed). The same guard keeps any transport callback of the fresh
          # client itself inert while the retirement close runs, because the callbacks carry no client
          # identity. That window is benign: the fresh connection has no validation yet, so the
          # publication gate is closed and nothing publishes on it, and its own later callbacks and
          # its revalidation task carry the reporting from here.
          self._client = None
          if old_client is not None:
            with contextlib.suppress(Exception):
              await wire.close(old_client)
        except BaseException:
          # close()'s cancellation can land inside either close above. The fresh client is closed
          # best-effort before propagating: when the cancellation landed in the retirement close, the
          # fresh client's close never started and it would leak its live connection otherwise. An
          # interrupted close itself cannot be resumed through the seam (nats-py's _close latches the
          # CLOSED status and cancels its internal tasks before its first await, so a re-close
          # early-returns), and in the reconnecting state nats-py has already closed the transport
          # itself (_attempt_reconnect), so such a client keeps no live task and the loop teardown
          # reclaims its socket.
          with contextlib.suppress(Exception):
            await wire.close(client)
          raise
        self._client = client
        self._generation += 1
        self._last_activity = asyncio.get_running_loop().time()
        if wire.is_closed(client):
          # The fresh client reached CLOSED between connect and adoption (its close-time callbacks
          # were inert on the detached wrapper). Nothing needs reporting: the transport was already
          # reported unavailable by the loss that started this rebuild, so a second report would be a
          # no-op transition. The availability report and the revalidation are skipped for a client
          # that can never carry publications, and the finally below starts the replacement rebuild
          # (docs/20-NATS-Producer.md, Publication Failure, Readiness, and Recovery).
          _LOGGER.error("The rebuilt NATS client was closed before it could be adopted; rebuilding again")
          adopted_closed = True
          return
        self._status.set_nats_transport_available(True)
        self._spawn_revalidation()
        return
    finally:
      self._rebuilding = False
      # Clear this task's own reference so the replacement rebuild below (and any later trigger) can
      # launch; close() has usually already taken and cancelled the reference when a cancelled rebuild
      # lands here.
      self._rebuild_task = None
      # An unexpected close that raced this rebuild must not be lost (module docstring): the guards
      # are exact because only the adopted client can be current here and close() owns shutdown.
      if not self._closing and adopted_closed:
        self._start_rebuild()

  async def _revalidate(self) -> None:
    """Revalidate after a connection transition, retrying a failed or crashed attempt on a fixed cadence.

    The first attempt and every retry go through validate_expected_stream, which reports each outcome for
    the still-current connection and owns both the failure log and the superseded-discard log (its
    docstring). A failed or crashed attempt is retried after ``REVALIDATION_RETRY_DELAY_SECONDS`` for as
    long as this connection is still the current one, so an operator-fixed cause recovers readiness
    without another transport transition (docs/20-NATS-Producer.md, Publication Failure, Readiness, and
    Recovery); the loop ends on the first success, as soon as another transition supersedes this one
    without reporting, or on close.
    """
    # The same generation the validations below capture (no await separates this read from the task
    # start): once another transition supersedes it, this loop stops without reporting, because the
    # replacement connection runs its own revalidation (module docstring).
    generation = self._generation
    while not self._closing and generation == self._generation:
      try:
        outcome = await self.validate_expected_stream()
      except Exception:
        # A crashing validation must not kill the revalidation task noisily; readiness stays not-ready
        # because nothing validated this connection, and the retry below re-attempts it. The crash
        # itself is logged loudly for operators.
        _LOGGER.exception("Expected stream revalidation crashed")
        outcome = None
      if generation != self._generation:
        # This connection was replaced while the attempt ran: validate_expected_stream discarded the
        # result, and the replacement connection's own revalidation task carries recovery from here.
        return
      if outcome is not None and outcome.ok:
        _LOGGER.info("Expected stream %r revalidated on connection generation %d", self._expected_stream, generation)
        return
      await asyncio.sleep(REVALIDATION_RETRY_DELAY_SECONDS)
