"""In-process lifecycle tests for the composed application (application.py, main.py).

The real components drive every scenario: the real probe listener answers real TCP probes, the
real OMEMO storage opens and locks a per-test temporary directory, the real ordered publication
path (``EventPublisher``) publishes over the declared NATS wrapper seam, and the real coordinator
runs the composed lifecycle. The substitutes are exactly the two wrapper seams the coordinator
sits above (AGENTS.md, "Mock hygiene"): the XMPP client wrapper and the NATS connection wrapper,
spec'd instance mocks whose async methods preserve the awaited-call semantics.

Contract references: docs/40-Health-Probe.md (startup order, terminal failure rows, graceful
shutdown), docs/20-NATS-Producer.md (Unified Ingestion and Publication Order, Event Envelope and
Identity), the acceptance criteria of issue #17, and the drain-classification acceptance criteria
of issue #41.
"""

import asyncio
import contextlib
import gc
import json
import os
import shutil
import signal
import socket
import tempfile
import threading
import time
import unittest
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn, cast
from unittest import mock
from unittest.mock import MagicMock, create_autospec

from support.quiescence import assert_quiescent
from xmpp_api_bridge.application import (
  ApplicationCoordinator,
  ApplicationFatalError,
  _drain_join_bound,  # pyright: ignore[reportPrivateUsage] - white-box test
)
from xmpp_api_bridge.config import BridgeConfig, ProbeConfig, PublicationRetryConfig, StorageConfig, load_config
from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.main import (  # pyright: ignore[reportPrivateUsage] - white-box test
  _signal_handlers,  # pyright: ignore[reportPrivateUsage] - white-box test
  main,
  run_bridge,
)
from xmpp_api_bridge.main import compose as default_compose
from xmpp_api_bridge.nats_io import EventPublisher, NatsConnectError, NatsConnection, wire
from xmpp_api_bridge.nats_io.validation import StreamValidationOutcome, ValidationFailureReason
from xmpp_api_bridge.omemo_storage import OmemoStorage, OmemoStorageUnavailableError
from xmpp_api_bridge.probe import ProbeListener, ProbeListenerError
from xmpp_api_bridge.runtime_status import DegradedReason, RuntimeStatus, XmppState
from xmpp_api_bridge.transitions import ObservedTransition, TransitionInbox, xmpp_activity_state
from xmpp_api_bridge.xmpp import SessionInfo, StreamTransition, XmppAuthenticationError, XmppClient

_PROBE_READ_SECONDS = 2.0
_HEALTH = b"/health"
_READY = b"/ready"
_UP_BODY = b'{"status":"UP"}'
_DOWN_BODY = b'{"status":"DOWN"}'
_NOT_READY_BODY = b'{"status":"NOT_READY"}'
_BRIDGE_ID = "bridge-id"
_EXPECTED_SUBJECT = f"xmpp.v1.event.{_BRIDGE_ID}.connection"


def _free_port() -> int:
  """Reserve an ephemeral TCP port and release it for the listener to bind immediately afterwards."""
  with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
    sock.bind(("127.0.0.1", 0))
    return int(sock.getsockname()[1])


async def _probe(port: int, route: bytes) -> tuple[int, bytes]:
  """Send one GET over real loopback TCP and return the response's status code and body."""
  reader, writer = await asyncio.open_connection("127.0.0.1", port)
  try:
    writer.write(b"GET " + route + b" HTTP/1.1\r\nHost: probe\r\n\r\n")
    await writer.drain()
    try:
      raw = await asyncio.wait_for(reader.read(), _PROBE_READ_SECONDS)
    except ConnectionResetError:
      raw = b""
  finally:
    writer.close()
    try:
      await writer.wait_closed()
    except OSError:
      pass
  head, separator, body = raw.partition(b"\r\n\r\n")
  if not separator:
    raise AssertionError(f"no response arrived on {route!r}: {raw!r}")
  return int(head.split(b"\r\n")[0].split()[1]), body


async def _refused(port: int) -> bool:
  """True when a fresh TCP connect to the port fails, i.e. nothing is listening anymore."""
  try:
    _, writer = await asyncio.open_connection("127.0.0.1", port)
  except OSError:
    return True
  writer.close()
  try:
    await writer.wait_closed()
  except OSError:
    pass
  return False


def _epoch() -> str:
  return str(uuid.uuid4())


def _session(epoch: str) -> SessionInfo:
  return SessionInfo(
    bound_jid=f"bridge@xmpp.test/{epoch[:8]}",
    resource=epoch[:8],
    tls_version="TLSv1.3",
    stream_epoch=epoch,
    received_at=datetime.now(UTC),
  )


def _confirmed_attempt(sequence: int = 1) -> wire.PublishAttempt:
  return wire.PublishAttempt(
    outcome=wire.PublishAttemptOutcome.CONFIRMED,
    detail="",
    confirmation=wire.PublishConfirmation(stream="evt-stream", sequence=sequence, duplicate=False),
  )


def _rejected_attempt() -> wire.PublishAttempt:
  return wire.PublishAttempt(outcome=wire.PublishAttemptOutcome.REJECTED, detail="maximum size violation")


async def _hang_forever() -> NoReturn:
  """Never return: cancellation is the only exit (the model of a stuck in-flight attempt)."""
  await asyncio.Event().wait()
  raise AssertionError("unreachable: the hang event is never set")


def _slow_to_cancel_stop_event(on_cancel: asyncio.Event) -> asyncio.Event:
  """A stop-event stand-in whose cancellation teardown stretches before completing (Event-typed).

  The supervisors' and the drain's post-wait joins cancel the stop-wait sibling; the stretch parks
  the caller inside that join, so a test can land its own cancellation in the window
  deterministically. ``on_cancel`` is set when the stretch starts.
  """

  class _SlowToCancelStopEvent:
    async def wait(self) -> None:
      try:
        await asyncio.sleep(3600.0)
      except asyncio.CancelledError:
        on_cancel.set()
        await asyncio.sleep(0.5)
        raise

    def is_set(self) -> bool:
      return False

    def set(self) -> None:
      pass

  return cast("asyncio.Event", _SlowToCancelStopEvent())


async def _self_cancelled_drain_stand_in() -> asyncio.Task[None]:
  """A drain-task stand-in that ended cancelled on its own (issue #41's bug-escape shape).

  The body raises ``CancelledError`` without any cancel request, so the finished task reads
  ``cancelled()`` with a zero ``cancelling()`` count: the provenance the shutdown sequence's
  final check classifies (``_drain_self_cancelled``).
  """

  async def self_cancelling() -> None:
    raise asyncio.CancelledError from None

  stand_in = asyncio.create_task(self_cancelling(), name="self-cancelled-drain-stand-in")
  await asyncio.wait({stand_in})  # the stand-in dies cancelled on the first turn
  return stand_in


async def _owner_cancelled_drain_stand_in() -> asyncio.Task[None]:
  """A drain-task stand-in that ended cancelled under an applied cancel request (count >= 1).

  The expected owner-cancellation shape of issue #41's tests: the shutdown's join fallback and a
  caller-cancellation join cancel the drain with a request, and the final check must keep
  classifying the outcome as the teardown's own rather than a bug escape.
  """

  async def park_until_cancelled() -> None:
    await asyncio.Event().wait()  # never set: cancellation is the only exit

  stand_in = asyncio.create_task(park_until_cancelled(), name="owner-cancelled-drain-stand-in")
  stand_in.cancel()
  await asyncio.wait({stand_in})  # the request completes the cancellation on the next turn
  return stand_in


@dataclass(slots=True)
class _Harness:
  """Everything one lifecycle test drives: the coordinator and every collaborator it received."""

  coordinator: ApplicationCoordinator
  status: RuntimeStatus
  xmpp: MagicMock
  connection: MagicMock
  publisher: EventPublisher
  listener: ProbeListener
  transitions: TransitionInbox
  storage_dir: Path
  port: int
  # Parent mock carrying the two wrapper mocks, so cross-wrapper call order is assertable.
  stage_order: MagicMock

  def published_payloads(self) -> list[dict[str, Any]]:
    """The JSON payloads of every publication attempt, in call order."""
    payloads: list[dict[str, Any]] = []
    for call in self.connection.publish_once.await_args_list:
      payloads.append(cast("dict[str, Any]", json.loads(cast("bytes", call.kwargs["payload"]))))
    return payloads

  def degraded(self) -> DegradedReason | None:
    return self.status.snapshot().degraded_reason

  def report_transition(self, transition: StreamTransition, *, received_at: datetime | None = None) -> None:
    """Receive one wrapper transition the way production does (``main.compose``'s callback).

    The activity state is reported at observation time (``xmpp_activity_state``) and the
    observation is enqueued for the drain; the entry-point test drives the real callback, so this
    helper only mirrors its two-line wiring for the harness-driven suites.
    """
    self.status.set_xmpp_state(xmpp_activity_state(transition))
    self.transitions.enqueue(transition, received_at=received_at)


def _build_harness(
  storage_dir: Path,
  *,
  port: int | None = None,
  epoch: str | None = None,
  open_storage: Callable[[StorageConfig], Awaitable[OmemoStorage]] | None = None,
) -> _Harness:
  """Assemble one coordinator over the real probe listener, storage config, and publication path.

  The wrapper seams arrive as spec'd instance mocks (module docstring); the storage opener is the
  real ``OmemoStorage.open`` unless a test substitutes a failing one at the same seam, and both the
  storage open and the wrapper calls are recorded on ``stage_order`` so the startup-order assertion
  covers the real stage 2 as well.
  """
  resolved_epoch = epoch if epoch is not None else _epoch()
  resolved_port = port if port is not None else _free_port()
  status = RuntimeStatus()
  listener = ProbeListener(ProbeConfig(listen_address="127.0.0.1", listen_port=resolved_port), status)
  connection = cast("MagicMock", create_autospec(NatsConnection, instance=True))
  connection.connect.return_value = None
  connection.validate_expected_stream.return_value = StreamValidationOutcome.valid()
  connection.publish_once.return_value = _confirmed_attempt()
  connection.wait_publishable.return_value = None
  publication = PublicationRetryConfig()
  publisher = EventPublisher(connection, _BRIDGE_ID, publication, status)
  xmpp = cast("MagicMock", create_autospec(XmppClient, instance=True))
  xmpp.connect.return_value = _session(resolved_epoch)
  transitions: TransitionInbox = TransitionInbox()
  # The parent mock records cross-wrapper call order; object is the widest spec the recorder
  # needs, and the hygiene gate requires every construction to pin one.
  stage_order = MagicMock(spec=object)
  stage_order.attach_mock(connection, "connection")
  stage_order.attach_mock(xmpp, "xmpp")
  # The storage open is a real collaborator, so its order entry rides on a spec'd async recorder
  # whose side effect drives the real opener the coordinator received.
  resolved_open_storage = open_storage if open_storage is not None else OmemoStorage.open

  async def recorded_open_storage(config: StorageConfig) -> OmemoStorage:
    return await resolved_open_storage(config)

  storage_open = cast("MagicMock", create_autospec(recorded_open_storage))
  storage_open.side_effect = recorded_open_storage
  stage_order.attach_mock(storage_open, "storage_open")
  coordinator = ApplicationCoordinator(
    status=status,
    listener=listener,
    xmpp=xmpp,
    connection=connection,
    publisher=publisher,
    storage_config=StorageConfig(state_dir=str(storage_dir)),
    publication=publication,
    open_storage=storage_open,
    transitions=transitions,
  )
  return _Harness(
    coordinator=coordinator,
    status=status,
    xmpp=xmpp,
    connection=connection,
    publisher=publisher,
    listener=listener,
    transitions=transitions,
    storage_dir=storage_dir,
    port=resolved_port,
    stage_order=stage_order,
  )


class ApplicationCoordinatorLifecycleTest(unittest.IsolatedAsyncioTestCase):
  """The composed lifecycle: staged startup, probe answers, terminal modes, and clean shutdown."""

  async def asyncSetUp(self) -> None:
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self._storage_dir = Path(self._tmp.name) / "omemo"

  async def _wait_until(self, predicate: Callable[[], bool], description: str, within_seconds: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + within_seconds
    while asyncio.get_running_loop().time() < deadline:
      if predicate():
        return
      await asyncio.sleep(0.01)
    self.fail(f"{description} not reached within {within_seconds}s")

  async def _assert_stopped_cleanly(self, harness: _Harness) -> None:
    """Every dependency released: clients disconnected and closed, probe gone, storage lock free.

    The degraded reason after the stop is the caller's scenario's own (a latched terminal reason
    takes precedence over SHUTTING_DOWN, docs/40-Health-Probe.md), so this asserts only the
    invariant every stop shares: readiness is withdrawn. The XMPP activity state is the
    composition's own diagnostic bookkeeping: the wrapper reports no transition for its own
    teardown, so the stop sequence must have recorded the disconnection.
    """
    harness.xmpp.disconnect.assert_awaited()
    harness.connection.close.assert_awaited()
    self.assertTrue(await _refused(harness.port), "the probe listener is still serving after shutdown")
    self.assertFalse(harness.status.snapshot().is_ready)
    self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.DISCONNECTED)
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_startup_orders_stages_publishes_the_first_boundary_and_answers_probes(self) -> None:
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    try:
      # The first confirmed boundary moves the snapshot from AWAITING_FIRST_STREAM to the
      # unsatisfied-RPC NATS_UNAVAILABLE; readiness never reaches READY in Phase 0.
      await self._wait_until(
        lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE,
        "the first stream boundary was never confirmed",
      )
      self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.CONNECTED)
      self.assertEqual(await _probe(harness.port, _HEALTH), (200, _UP_BODY))
      self.assertEqual(await _probe(harness.port, _READY), (503, _NOT_READY_BODY))
      names = [str(call) for call in harness.stage_order.mock_calls]
      # The recorder carries the real storage open next to the two wrapper mocks, so the documented
      # storage-NATS-XMPP order (docs/40-Health-Probe.md, Listener and Lifecycle) is asserted here;
      # the listener's stage-1 position is covered by the bind-failure test below.
      self.assertEqual(
        [name.split("(")[0] for name in names[:4]],
        [
          "call.storage_open",
          "call.connection.connect",
          "call.connection.validate_expected_stream",
          "call.xmpp.connect",
        ],
        "the startup stages must run in the documented order",
      )
      payloads = harness.published_payloads()
      self.assertEqual(len(payloads), 1)
      self.assertEqual(payloads[0]["connection"], {"state": "CONNECTED", "reason": None})
      self.assertEqual(payloads[0]["streamEpoch"], harness.xmpp.connect.return_value.stream_epoch)
      # The boundary's receivedAt is the establishment moment the wrapper stamped on the session,
      # not the coordinator's publish-time resumption (values.py, SessionInfo).
      boundary_at = datetime.fromisoformat(cast("str", payloads[0]["receivedAt"]).replace("Z", "+00:00"))
      self.assertEqual(boundary_at, harness.xmpp.connect.return_value.received_at)
      first_call = harness.connection.publish_once.await_args_list[0]
      self.assertEqual(first_call.kwargs["subject"], _EXPECTED_SUBJECT)
      self.assertEqual(first_call.kwargs["message_id"], payloads[0]["eventId"])
    finally:
      harness.coordinator.request_stop()
      await run_task
    # The graceful stop withdrew readiness through SHUTTING_DOWN (no terminal latch in this run).
    self.assertEqual(harness.degraded(), DegradedReason.SHUTTING_DOWN)
    await self._assert_stopped_cleanly(harness)

  async def test_a_transition_observed_before_the_startup_report_wins(self) -> None:
    """The startup's CONNECTED report only fills the still-initial activity state.

    A transition can be observed before the coordinator reports the established session (the
    callback reports at observation time, ``main.compose``), and that report is the newer
    observation: the stage-4 write must not overwrite it with a stale CONNECTED.
    """
    harness = _build_harness(self._storage_dir)

    def connect_side_effect(timeout_seconds: float = 30.0) -> SessionInfo:
      # Models an observation racing the startup's own report. In production the window sits
      # between the wrapper's return and the coordinator's resumption; the effect on the stage-4
      # write is the same. The session is stamped at its establishment first (the wrapper stamps
      # it inside the session_start dispatch), so the loss below is observed after it.
      session = _session(_epoch())
      harness.report_transition(
        StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True),
        received_at=datetime.now(UTC),
      )
      return session

    harness.xmpp.connect.side_effect = connect_side_effect
    run_task = asyncio.create_task(harness.coordinator.run())
    try:
      await self._wait_until(
        lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
      )
      self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.RECONNECTING)
      # The boundary carries the establishment moment, so the loss observed in the ready-queue
      # window after the wrapper's return can never carry an earlier observation time than the
      # boundary that precedes it in the published sequence (values.py, SessionInfo).
      payloads = harness.published_payloads()
      self.assertEqual([payload["connection"]["state"] for payload in payloads], ["CONNECTED", "DISCONNECTED"])
      established_at = datetime.fromisoformat(cast("str", payloads[0]["receivedAt"]).replace("Z", "+00:00"))
      lost_at = datetime.fromisoformat(cast("str", payloads[1]["receivedAt"]).replace("Z", "+00:00"))
      self.assertLessEqual(established_at, lost_at, "the boundary's observation time must not follow the loss")
    finally:
      harness.coordinator.request_stop()
      await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_graceful_stop_releases_the_drain_without_the_bounded_fallback(self) -> None:
    """A drain suspended on an empty inbox must wake on the stop request, not on the join bound."""
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the startup never completed")
    harness.coordinator.request_stop()
    # 2s stays far below the 10s join fallback: a regression to the timeout would fail here.
    await asyncio.wait_for(run_task, 2.0)
    await self._assert_stopped_cleanly(harness)

  async def test_stop_is_idempotent(self) -> None:
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the startup never completed")
    await harness.coordinator.stop()
    await harness.coordinator.stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_bind_failure_is_fatal_and_starts_nothing(self) -> None:
    port = _free_port()
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
      blocker.bind(("127.0.0.1", port))
      blocker.listen(1)
      harness = _build_harness(self._storage_dir, port=port)
      with self.assertRaises(ProbeListenerError):
        await harness.coordinator.run()
    finally:
      blocker.close()
    harness.connection.connect.assert_not_awaited()
    harness.xmpp.connect.assert_not_awaited()
    self.assertFalse(self._storage_dir.exists(), "the storage was opened despite the fatal bind failure")
    await assert_quiescent(self)

  async def test_storage_failure_latches_startup_failure_and_serves_down(self) -> None:
    async def failing_open(_config: StorageConfig) -> OmemoStorage:
      raise OmemoStorageUnavailableError("the state directory is already locked")

    harness = _build_harness(self._storage_dir, open_storage=failing_open)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.STARTUP_FAILURE, "the latch never landed")
    self.assertEqual(await _probe(harness.port, _HEALTH), (503, _DOWN_BODY))
    self.assertEqual(await _probe(harness.port, _READY), (503, _NOT_READY_BODY))
    harness.connection.connect.assert_not_awaited()
    harness.xmpp.connect.assert_not_awaited()
    harness.coordinator.request_stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_nats_connect_failure_latches_startup_failure(self) -> None:
    harness = _build_harness(self._storage_dir)
    # The wire seam classifies a transport verdict that escapes the pinned-policy connect retry into
    # its typed error, and such an escape latches the terminal startup failure. The common
    # refused-connection and rejected-handshake failures retry inside nats-py's connect and keep the
    # documented startup state instead (NatsConnectError docstring).
    harness.connection.connect.side_effect = NatsConnectError(
      "the NATS connection could not be established: handshake aborted"
    )
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.STARTUP_FAILURE, "the latch never landed")
    self.assertEqual(await _probe(harness.port, _HEALTH), (503, _DOWN_BODY))
    harness.xmpp.connect.assert_not_awaited()
    harness.coordinator.request_stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_an_unexpected_nats_connect_failure_is_a_fatal_bug_escape(self) -> None:
    """An exception outside the seam's transport-verdict classes propagates as a bug escape.

    The wire seam classifies only nats-py transport verdicts into ``NatsConnectError``; a
    programming defect (a library API change, a bug in the wrapper) must reach the fatal path —
    the full shutdown, then a non-zero exit — instead of being mislabeled as an operator-facing
    ``STARTUP_FAILURE`` latch (application.py, module docstring).
    """
    harness = _build_harness(self._storage_dir)
    harness.connection.connect.side_effect = RuntimeError("nats-py API changed")
    with self.assertRaises(ApplicationFatalError):
      await harness.coordinator.run()
    # The full shutdown ran before the error propagated, and nothing latched a terminal reason.
    harness.connection.close.assert_awaited()
    self.assertEqual(harness.degraded(), DegradedReason.SHUTTING_DOWN)
    self.assertTrue(await _refused(harness.port), "the probe listener survived a fatal application failure")
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_a_spontaneous_startup_cancellation_is_a_fatal_bug_escape(self) -> None:
    """A startup that ends cancelled on its own is classified, not surfaced as the caller's cancel.

    A task whose coroutine raises ``CancelledError`` without a cancel request ends cancelled, and
    ``Task.exception()`` raises CancelledError over it — an unclassified cancelled startup would
    therefore surface as the caller's cancellation instead of the typed fatal error. The
    classification mirrors ``_supervise``'s cancelled-drain branch: the full shutdown runs, then
    ``ApplicationFatalError`` propagates for the non-zero exit.
    """
    harness = _build_harness(self._storage_dir)

    async def spontaneously_cancelling_connect() -> SessionInfo:
      raise asyncio.CancelledError

    harness.xmpp.connect.side_effect = spontaneously_cancelling_connect
    with self.assertRaises(ApplicationFatalError):
      await harness.coordinator.run()
    # The full shutdown ran before the error propagated, and nothing latched a terminal reason.
    harness.xmpp.disconnect.assert_awaited()
    harness.connection.close.assert_awaited()
    self.assertEqual(harness.degraded(), DegradedReason.SHUTTING_DOWN)
    self.assertTrue(await _refused(harness.port), "the probe listener survived a fatal application failure")
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_stream_validation_failure_latches_startup_failure(self) -> None:
    harness = _build_harness(self._storage_dir)
    harness.connection.validate_expected_stream.return_value = StreamValidationOutcome.invalid(
      ValidationFailureReason.MISSING, "no stream named 'evt-stream' exists"
    )
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.STARTUP_FAILURE, "the latch never landed")
    self.assertEqual(await _probe(harness.port, _READY), (503, _NOT_READY_BODY))
    harness.xmpp.connect.assert_not_awaited()
    harness.coordinator.request_stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_a_non_definitive_stream_validation_failure_retries_without_latching(self) -> None:
    """An unanswered inspection is a transport condition, not a stream verdict (C1; validation.py).

    The startup retries a non-definitive validation on its cadence instead of latching, keeps the
    documented startup probe answers while waiting, and proceeds once a validation succeeds.
    """
    harness = _build_harness(self._storage_dir)
    outcomes = iter(
      [
        StreamValidationOutcome.invalid(
          ValidationFailureReason.INSPECTION_UNAUTHORIZED,
          "the stream-info request for stream 'evt-stream' went unanswered",
        ),
        StreamValidationOutcome.invalid(
          ValidationFailureReason.INSPECTION_UNAUTHORIZED,
          "the stream-info request for stream 'evt-stream' went unanswered",
        ),
        StreamValidationOutcome.valid(),
      ]
    )
    harness.connection.validate_expected_stream.side_effect = lambda: next(outcomes)
    with mock.patch("xmpp_api_bridge.application._STARTUP_VALIDATION_RETRY_SECONDS", 0.05):
      run_task = asyncio.create_task(harness.coordinator.run())
      try:
        await self._wait_until(
          lambda: harness.connection.validate_expected_stream.await_count >= 1, "the first validation never ran"
        )
        # While the non-definitive outcome is retried, the startup state stays UP / NOT_READY and
        # the terminal reason is never latched (the answer is identical once the retry succeeds,
        # because readiness stays unsatisfied without the Phase 0 RPC subscriptions).
        self.assertEqual(await _probe(harness.port, _HEALTH), (200, _UP_BODY))
        self.assertEqual(await _probe(harness.port, _READY), (503, _NOT_READY_BODY))
        self.assertIsNot(harness.degraded(), DegradedReason.STARTUP_FAILURE)
        await self._wait_until(
          lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the successful validation never completed"
        )
        self.assertGreaterEqual(harness.connection.validate_expected_stream.await_count, 3)
      finally:
        harness.coordinator.request_stop()
        await run_task
      await self._assert_stopped_cleanly(harness)

  async def test_a_definitive_stream_validation_failure_after_a_retry_latches(self) -> None:
    """A definitive deviation is terminal even when it follows non-definitive retries (C1)."""
    harness = _build_harness(self._storage_dir)
    outcomes = iter(
      [
        StreamValidationOutcome.invalid(
          ValidationFailureReason.NOT_CONNECTED, "the wrapper is not connected; nothing was inspected or validated"
        ),
        StreamValidationOutcome.invalid(ValidationFailureReason.MISSING, "no stream named 'evt-stream' exists"),
      ]
    )
    harness.connection.validate_expected_stream.side_effect = lambda: next(outcomes)
    with mock.patch("xmpp_api_bridge.application._STARTUP_VALIDATION_RETRY_SECONDS", 0.05):
      run_task = asyncio.create_task(harness.coordinator.run())
      await self._wait_until(lambda: harness.degraded() is DegradedReason.STARTUP_FAILURE, "the latch never landed")
      self.assertEqual(await _probe(harness.port, _HEALTH), (503, _DOWN_BODY))
      harness.xmpp.connect.assert_not_awaited()
      harness.coordinator.request_stop()
      await run_task
      await self._assert_stopped_cleanly(harness)

  async def test_xmpp_authentication_failure_latches_startup_failure(self) -> None:
    harness = _build_harness(self._storage_dir)
    harness.xmpp.connect.side_effect = XmppAuthenticationError("server rejected authentication")
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.STARTUP_FAILURE, "the latch never landed")
    self.assertEqual(await _probe(harness.port, _HEALTH), (503, _DOWN_BODY))
    self.assertEqual(await _probe(harness.port, _READY), (503, _NOT_READY_BODY))
    # The typed connect failure ends the in-flight attempt: the activity state is back to
    # DISCONNECTED (docs/30-NATS-RPC.md, BridgeStatus.xmppState).
    self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.DISCONNECTED)
    harness.coordinator.request_stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_the_first_connect_attempt_reports_reconnecting_while_it_is_in_flight(self) -> None:
    """The connection attempt is in flight while ``connect`` waits (docs/30, BridgeStatus.xmppState).

    The composition reports RECONNECTING for the first connect's wait and DISCONNECTED after its
    typed outcome; no transition can be observed during the wait itself (client.py's ownership
    guard forwards stream events only for a session the wrapper owns), so the coordinator's own
    lifecycle reports are the only activity-state source in that window.
    """
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()

    async def blocking_connect() -> SessionInfo:
      entered.set()
      await asyncio.Event().wait()  # never set: models the connect window
      raise AssertionError("unreachable: the connect window is never ended by the test")

    harness.xmpp.connect.side_effect = blocking_connect
    run_task = asyncio.create_task(harness.coordinator.run())
    try:
      await self._wait_until(lambda: entered.is_set(), "the XMPP connect stage was never reached")
      self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.RECONNECTING)
    finally:
      harness.coordinator.request_stop()
      await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_first_boundary_publication_failure_enters_the_terminal_ingestion_path(self) -> None:
    harness = _build_harness(self._storage_dir)
    harness.connection.publish_once.return_value = _rejected_attempt()
    # A teardown failure must not escalate the latched terminal mode into a fatal exit: the
    # disconnect is isolated like the shutdown's own stage (``_close_quietly``).
    harness.xmpp.disconnect.side_effect = RuntimeError("disconnect machinery bug")
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(
      lambda: harness.degraded() is DegradedReason.INGESTION_DELIVERY_FAILURE,
      "the definitive publication failure never latched",
    )
    # The just-established session is disconnected so the bridge stops reconnecting XMPP as
    # though nothing happened (docs/20-NATS-Producer.md, terminal publication failure).
    harness.xmpp.disconnect.assert_awaited()
    self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.DISCONNECTED)
    self.assertEqual(await _probe(harness.port, _HEALTH), (503, _DOWN_BODY))
    self.assertEqual(await _probe(harness.port, _READY), (503, _NOT_READY_BODY))
    self.assertIsNone(harness.coordinator._drain_task)  # pyright: ignore[reportPrivateUsage] - white-box test
    harness.coordinator.request_stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_runtime_publication_failure_serves_down_until_the_stop_request(self) -> None:
    """A definitive failure after startup latches INGESTION and keeps serving probes DOWN."""
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(
      lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
    )
    harness.connection.publish_once.return_value = _rejected_attempt()
    # A teardown failure must not escalate the latched terminal mode into a fatal exit (the
    # disconnect is isolated like the shutdown's own stage), and the loss period the failing
    # event belongs to never reaches an establishment, so its folded stream ends are reported at
    # the drain's exit (docs/20-NATS-Producer.md, coalescing rule).
    harness.xmpp.disconnect.side_effect = RuntimeError("disconnect machinery bug")
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: the first observation is queued, the second is folded into
      # its loss period, and no establishment ever follows before the drain ends.
      harness.report_transition(lost)
      harness.report_transition(lost)
      await self._wait_until(
        lambda: harness.degraded() is DegradedReason.INGESTION_DELIVERY_FAILURE,
        "the definitive publication failure never latched",
      )

      def drain_ended() -> bool:
        drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
        return drain is not None and drain.done()

      await self._wait_until(drain_ended, "the drain never ended on the terminal failure")
    harness.xmpp.disconnect.assert_awaited()
    self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.DISCONNECTED)
    self.assertEqual(await _probe(harness.port, _HEALTH), (503, _DOWN_BODY))
    self.assertEqual(await _probe(harness.port, _READY), (503, _NOT_READY_BODY))
    self.assertTrue(any("without a published loss-period summary" in line for line in captured.output), captured.output)
    harness.coordinator.request_stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_the_terminal_publication_failure_reports_the_observations_it_abandons(self) -> None:
    """A definitive publication failure reports the queued observations it abandons (docs/20).

    The drain ends on the terminal latch; the observations still queued behind the failed event are
    never published in this process, and the fail-loud rule requires the abandonment in the logs
    (the drain's single exit report, ``TransitionDrain.run``).
    """
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(
      lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
    )
    harness.connection.publish_once.return_value = _rejected_attempt()
    # A teardown failure must not escalate the latched terminal mode into a fatal exit (the
    # disconnect is isolated like the shutdown's own stage).
    harness.xmpp.disconnect.side_effect = RuntimeError("disconnect machinery bug")
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: the establishment queues first and the stream end queues behind
      # it (a new loss period after the establishment), so the drain's definitive failure of the
      # establishment's event abandons the queued stream end unpublished.
      harness.report_transition(resumed)
      harness.report_transition(lost)
      await self._wait_until(
        lambda: harness.degraded() is DegradedReason.INGESTION_DELIVERY_FAILURE,
        "the definitive publication failure never latched",
      )

      def drain_ended() -> bool:
        drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
        return drain is not None and drain.done()

      await self._wait_until(drain_ended, "the drain never ended on the terminal failure")
    # The exit report names the exit that produced it (``_report_abandoned_observations``): the
    # terminal latch is not a shutdown, so the misleading "graceful shutdown" must be absent.
    abandoned_line = "terminal ingestion delivery failure abandoned 1 observed connection transitions unpublished"
    self.assertTrue(any(abandoned_line in line for line in captured.output), captured.output)
    self.assertFalse(any("graceful shutdown abandoned" in line for line in captured.output), captured.output)
    harness.coordinator.request_stop()
    await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_drain_bug_escape_is_fatal_and_shuts_everything_down(self) -> None:
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(
      lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
    )
    harness.connection.publish_once.side_effect = RuntimeError("bug escape in the publication path")
    harness.report_transition(
      StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    )
    with self.assertRaises(ApplicationFatalError):
      await run_task
    # The full shutdown ran before the error propagated (issue #17, fatal-task-failure handling).
    harness.xmpp.disconnect.assert_awaited()
    harness.connection.close.assert_awaited()
    self.assertTrue(await _refused(harness.port), "the probe listener survived a fatal application failure")
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_stop_request_during_startup_preempts_and_cleans_up(self) -> None:
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()

    async def blocking_connect() -> None:
      entered.set()
      await asyncio.Event().wait()  # never set: models the pinned-policy retry wait

    harness.connection.connect.side_effect = blocking_connect
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: entered.is_set(), "the NATS connect stage was never reached")
    harness.coordinator.request_stop()
    await asyncio.wait_for(run_task, 5.0)
    # The storage stage had started (it precedes the NATS connect) and must be released again.
    harness.xmpp.disconnect.assert_awaited()
    harness.connection.close.assert_awaited()
    self.assertTrue(await _refused(harness.port))
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_landing_in_the_preempted_join_propagates(self) -> None:
    """The caller's cancellation must survive the preempted startup's join window.

    A cancellation landing while ``run()`` awaits the cancelled startup's completion is the
    caller's, not the preemption's own: the startup is joined to completion either way, and the
    caller's cancellation is re-raised instead of being absorbed into a normal, fully torn-down
    return (the count baseline distinguishes the sources, ``_start_supervised``).
    """
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()
    join_started = asyncio.Event()

    async def slow_cleanup_connect() -> None:
      entered.set()
      try:
        await asyncio.Event().wait()  # never set: models the pinned-policy retry wait
      except asyncio.CancelledError:
        # Announce the preemption's join window: run() is parked awaiting this task's
        # cancellation cleanup, which the stretch below keeps open for the caller's cancel.
        join_started.set()
        await asyncio.sleep(0.2)
        raise

    harness.connection.connect.side_effect = slow_cleanup_connect
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: entered.is_set(), "the NATS connect stage was never reached")
    harness.coordinator.request_stop()
    await join_started.wait()  # the caller's cancellation now lands inside the join window
    run_task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await run_task
    # The started stages stay the caller's cleanup (the documented cancellation contract).
    await harness.xmpp.disconnect()
    await harness.connection.close()
    await harness.listener.stop()
    storage = harness.coordinator._storage  # pyright: ignore[reportPrivateUsage] - white-box test
    assert storage is not None
    await storage.close()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_in_the_stop_wait_join_retrieves_the_startup_outcome(self) -> None:
    """A caller cancellation in the post-wait join must not drop the startup's fatal outcome.

    ``asyncio.wait`` returns on the completed startup while the stop-wait sibling is still
    pending, so the post-wait join really yields, and a caller cancellation landing there
    propagates before ``start_task.exception()`` runs. The join's cancellation handler joins the
    startup first — its exception is retrieved instead of surfacing as an unretrieved-exception
    report at garbage collection — and the retrieved fatal outcome is reported loudly, since no
    other path reports it (``_start_supervised``); the caller's cancellation still propagates.
    White-box direct drive of ``_start_supervised`` over a real bind failure: the port is
    occupied before the listener's stage starts (the documented fatal ``ProbeListenerError``).
    """
    harness = _build_harness(self._storage_dir)
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", harness.port))
    blocker.listen(1)
    try:
      stretch_started = asyncio.Event()
      harness.coordinator._stop_event = _slow_to_cancel_stop_event(stretch_started)  # pyright: ignore[reportPrivateUsage] - white-box test
      supervised = asyncio.create_task(harness.coordinator._start_supervised(), name="startup-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
      # The failed startup completes the wait; the sibling's stretched cancellation parks the
      # supervisor in the post-wait join, where the test's cancellation lands.
      await asyncio.wait_for(stretch_started.wait(), 5.0)
      supervised.cancel()
      with self.assertLogs("xmpp_api_bridge.application", level="ERROR") as fatal:
        with self.assertNoLogs("asyncio", level="ERROR"):
          with self.assertRaises(asyncio.CancelledError):
            await supervised
          gc.collect()  # an unretrieved exception's destruction would log inside this block
      self.assertTrue(supervised.cancelled())
      # The join reported the retrieved fatal outcome instead of dropping it: the bind failure is
      # named with its traceback (``_start_supervised``).
      self.assertTrue(any("cannot bind the probe listener" in line for line in fatal.output), fatal.output)
    finally:
      blocker.close()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_in_the_stop_wait_join_reports_nothing_for_a_clean_startup(self) -> None:
    """A clean startup's outcome, retrieved in the post-wait join, produces no failure report.

    The join reports only a fatal outcome (``_start_supervised``): a startup that completed
    normally before the caller's cancellation landed must stay quiet (no false alarm), and the
    caller's cancellation still propagates. The started stages and the drain the startup created
    stay the caller's cleanup (the documented cancellation contract). White-box direct drive of
    ``_start_supervised``.
    """
    harness = _build_harness(self._storage_dir)
    stretch_started = asyncio.Event()
    harness.coordinator._stop_event = _slow_to_cancel_stop_event(stretch_started)  # pyright: ignore[reportPrivateUsage] - white-box test
    supervised = asyncio.create_task(harness.coordinator._start_supervised(), name="startup-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    # The successful startup completes the wait; the sibling's stretched cancellation parks the
    # supervisor in the post-wait join, where the test's cancellation lands.
    await asyncio.wait_for(stretch_started.wait(), 5.0)
    supervised.cancel()
    with self.assertNoLogs("asyncio", level="ERROR"):
      with self.assertNoLogs("xmpp_api_bridge.application", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervised
        gc.collect()  # an unretrieved exception's destruction would log inside this block
    self.assertTrue(supervised.cancelled())
    # The drain the completed startup created is the caller's cleanup: the stretched stand-in
    # keeps the shutdown's own join from seeing it end, so cancel and join it here first.
    drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
    if drain is not None:
      drain.cancel()
      await asyncio.gather(drain, return_exceptions=True)
    await harness.coordinator.stop()
    await self._assert_stopped_cleanly(harness)

  async def test_a_caller_cancellation_in_the_wait_window_retrieves_the_startup_outcome(self) -> None:
    """A caller cancellation in the pre-wait window must not drop the startup's fatal outcome.

    The startup completes with its fatal exception in the window between that completion and the
    wait's wakeup callback; a caller cancellation requested there — from a done-callback of the
    startup task, registered after the wait's own, so it runs later in the completion broadcast
    and lands the cancellation before the supervisor resumes — interrupts the wait. The shared
    join retrieves and reports the outcome (issue #38: the pre-helper handler silently gathered
    it away), and the caller's cancellation still propagates. White-box direct drive of
    ``_start_supervised`` over a real bind failure: the port is occupied before the listener's
    stage starts (the documented fatal ``ProbeListenerError``).
    """
    harness = _build_harness(self._storage_dir)
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", harness.port))
    blocker.listen(1)
    try:
      supervised = asyncio.create_task(harness.coordinator._start_supervised(), name="startup-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
      await asyncio.sleep(0)  # the supervisor parks in the wait; the startup task exists but has not run
      start_task = next(task for task in asyncio.all_tasks() if task.get_name() == "app-startup")
      # Registered after the wait's wakeup callback: on the startup's completion it runs later in
      # the callback broadcast, so the caller's cancellation is requested while the supervisor is
      # still suspended in the interrupted wait (the pre-wait window).
      start_task.add_done_callback(lambda _task: supervised.cancel())
      with self.assertLogs("xmpp_api_bridge.application", level="ERROR") as fatal:
        with self.assertNoLogs("asyncio", level="ERROR"):
          with self.assertRaises(asyncio.CancelledError):
            await supervised
          gc.collect()  # an unretrieved exception's destruction would log inside this block
      self.assertTrue(supervised.cancelled())
      # The pre-wait window reported the fatal outcome instead of dropping it (issue #38): the
      # bind failure is named with its traceback (``_join_cancelled_startup``).
      self.assertTrue(any("cannot bind the probe listener" in line for line in fatal.output), fatal.output)
    finally:
      blocker.close()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_in_the_wait_window_reports_a_self_cancelled_startup(self) -> None:
    """A startup that self-cancelled before the pre-wait cancellation keeps its bug-escape report.

    The startup ends cancelled on its own (a stage raised CancelledError without a cancel
    request), and a caller cancellation requested from its completion broadcast lands in the
    interrupted wait. The shared join must not swallow the shape as its own preemption: the
    bug-escape classification the completed-task branch owns (``_start_supervised``) is reported
    loudly (issue #38), and the caller's cancellation still propagates. White-box direct drive of
    ``_start_supervised`` over the XMPP wrapper seam.
    """
    harness = _build_harness(self._storage_dir)

    async def spontaneously_cancelling_connect() -> SessionInfo:
      raise asyncio.CancelledError from None

    harness.xmpp.connect.side_effect = spontaneously_cancelling_connect
    supervised = asyncio.create_task(harness.coordinator._start_supervised(), name="startup-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    await asyncio.sleep(0)  # the supervisor parks in the wait; the startup task exists but has not run
    start_task = next(task for task in asyncio.all_tasks() if task.get_name() == "app-startup")
    start_task.add_done_callback(lambda _task: supervised.cancel())  # the pre-wait window, as above
    with self.assertLogs("xmpp_api_bridge.application", level="ERROR") as fatal:
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervised
        gc.collect()
    self.assertTrue(supervised.cancelled())
    self.assertTrue(
      any("the application startup was cancelled unexpectedly" in line for line in fatal.output), fatal.output
    )
    # The started stages stay the caller's cleanup (the documented cancellation contract): the
    # listener had bound and the storage had opened and locked before the stage that ended the
    # startup task.
    await harness.xmpp.disconnect()
    await harness.connection.close()
    await harness.listener.stop()
    storage = harness.coordinator._storage  # pyright: ignore[reportPrivateUsage] - white-box test
    assert storage is not None
    await storage.close()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_in_the_stop_wait_join_reports_a_self_cancelled_startup(self) -> None:
    """A startup that self-cancelled before the post-wait cancellation keeps its bug-escape report.

    The startup ends cancelled on its own, completing the wait; the sibling's stretched
    cancellation parks the supervisor in the post-wait join, where the test's cancellation lands.
    The shared join's ``cancelled()`` check is written for the cancellation the handler itself
    applies (issue #38): an already-self-cancelled startup must keep the bug-escape classification
    the completed-task branch owns, reported loudly instead of being silently swallowed, and the
    caller's cancellation still propagates. White-box direct drive of ``_start_supervised`` over
    the XMPP wrapper seam.
    """
    harness = _build_harness(self._storage_dir)

    async def spontaneously_cancelling_connect() -> SessionInfo:
      raise asyncio.CancelledError from None

    harness.xmpp.connect.side_effect = spontaneously_cancelling_connect
    stretch_started = asyncio.Event()
    harness.coordinator._stop_event = _slow_to_cancel_stop_event(stretch_started)  # pyright: ignore[reportPrivateUsage] - white-box test
    supervised = asyncio.create_task(harness.coordinator._start_supervised(), name="startup-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    # The self-cancelled startup completes the wait; the sibling's stretched cancellation parks
    # the supervisor in the post-wait join, where the test's cancellation lands.
    await asyncio.wait_for(stretch_started.wait(), 5.0)
    supervised.cancel()
    with self.assertLogs("xmpp_api_bridge.application", level="ERROR") as fatal:
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervised
        gc.collect()
    self.assertTrue(supervised.cancelled())
    self.assertTrue(
      any("the application startup was cancelled unexpectedly" in line for line in fatal.output), fatal.output
    )
    # The started stages stay the caller's cleanup (the documented cancellation contract): no
    # drain exists — the startup ended before its stage — and the listener and storage release
    # like the preempted-join test's.
    await harness.xmpp.disconnect()
    await harness.connection.close()
    await harness.listener.stop()
    storage = harness.coordinator._storage  # pyright: ignore[reportPrivateUsage] - white-box test
    assert storage is not None
    await storage.close()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_window_reports_a_teardown_bug_escape(self) -> None:
    """A startup bug escape raised while responding to the join's cancellation is reported loudly.

    A still-running startup is preempted by the shared join's cancellation request; when a stage's
    cancellation cleanup itself raises (the bug-escape shape the stop-request preemption classifies
    as fatal, ``_start_supervised``), the ``return_exceptions=True`` join retrieves that exception
    and must not drop it silently: the join reports it loudly (the fail-loud rule), and the
    caller's cancellation still propagates. White-box direct drive of ``_start_supervised`` over
    the NATS connection seam (the window tests' pattern): the caller's cancellation lands in the
    pre-wait window while the NATS connect stage is parked.
    """
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()

    async def connect_with_failing_cleanup() -> None:
      entered.set()
      try:
        await asyncio.Event().wait()  # never set: models the pinned-policy retry wait
      except asyncio.CancelledError:
        raise RuntimeError("bug escape in the NATS connect cleanup") from None

    harness.connection.connect.side_effect = connect_with_failing_cleanup
    supervised = asyncio.create_task(harness.coordinator._start_supervised(), name="startup-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    await self._wait_until(lambda: entered.is_set(), "the NATS connect stage was never reached")
    # The supervisor parks in the wait, so the cancellation interrupts it: the pre-wait window
    # preempts the still-running startup, whose cleanup then raises.
    supervised.cancel()
    with self.assertLogs("xmpp_api_bridge.application", level="ERROR") as fatal:
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervised
        gc.collect()  # an unretrieved exception's destruction would log inside this block
    self.assertTrue(supervised.cancelled())
    # The join reported the retrieved teardown bug escape instead of dropping it silently.
    self.assertTrue(any("during its cancellation teardown" in line for line in fatal.output), fatal.output)
    # The started stages stay the caller's cleanup (the documented cancellation contract): the
    # listener had bound and the storage had opened and locked before the cancelled stage.
    await harness.xmpp.disconnect()
    await harness.connection.close()
    await harness.listener.stop()
    storage = harness.coordinator._storage  # pyright: ignore[reportPrivateUsage] - white-box test
    assert storage is not None
    await storage.close()
    await assert_quiescent(self)

  async def test_a_second_cancellation_in_the_shared_join_still_reports_the_startup_outcome(self) -> None:
    """A second cancellation landing inside the shared join must not skip the outcome report.

    The join reports a completed startup's outcome before the caller's cancellation propagates
    (``_join_cancelled_startup``); a second caller cancellation requested while the join is still
    parked on the stop-wait sibling's cancellation teardown must not skip that report. The join's
    gather ends only after both children finished — a cancelled gather completes when its last
    child does and raises the cancellation then — so the completed-before outcome is already
    retrievable when the cancellation surfaces from the join. White-box direct drive of
    ``_start_supervised`` over a real bind failure: the first cancellation arrives in the pre-wait
    window (the done-callback pattern above), and the sibling's stretched cancellation parks the
    shared join for the second one.
    """
    harness = _build_harness(self._storage_dir)
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", harness.port))
    blocker.listen(1)
    try:
      stretch_started = asyncio.Event()
      harness.coordinator._stop_event = _slow_to_cancel_stop_event(stretch_started)  # pyright: ignore[reportPrivateUsage] - white-box test
      supervised = asyncio.create_task(harness.coordinator._start_supervised(), name="startup-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
      await asyncio.sleep(0)  # the supervisor parks in the wait; the startup task exists but has not run
      start_task = next(task for task in asyncio.all_tasks() if task.get_name() == "app-startup")
      start_task.add_done_callback(lambda _task: supervised.cancel())  # the first cancellation, pre-wait
      # The shared join cancels the sibling, whose stretched teardown parks the join; the second
      # cancellation lands there.
      await asyncio.wait_for(stretch_started.wait(), 5.0)
      supervised.cancel()
      with self.assertLogs("xmpp_api_bridge.application", level="ERROR") as fatal:
        with self.assertNoLogs("asyncio", level="ERROR"):
          with self.assertRaises(asyncio.CancelledError):
            await supervised
          gc.collect()  # an unretrieved exception's destruction would log inside this block
      self.assertTrue(supervised.cancelled())
      # The second cancellation did not skip the report: the bind failure is named with its
      # traceback (``_join_cancelled_startup``).
      self.assertTrue(any("cannot bind the probe listener" in line for line in fatal.output), fatal.output)
    finally:
      blocker.close()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_in_the_supervise_join_retrieves_the_drain_outcome(self) -> None:
    """A caller cancellation in the supervision's post-wait join must not drop the drain's outcome.

    ``asyncio.wait`` returns on the already-dead drain while the stop-wait sibling is pending; a
    caller cancellation landing in the post-wait join propagates before ``drain.exception()``
    runs, and the drain's bug-escape classification would surface only as an
    unretrieved-exception report at garbage collection. The join's cancellation handler joins the
    drain first, and the caller's cancellation still propagates. White-box direct drive: the
    supervised task is a stand-in that died with an unexpected exception.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator

    async def dying_drain() -> NoReturn:
      raise RuntimeError("bug escape in the publication path")

    drain = asyncio.create_task(dying_drain(), name="drain-under-test")
    await asyncio.wait({drain})  # the stand-in dies on the first turn; its exception stays unretrieved
    coordinator._drain_task = drain  # pyright: ignore[reportPrivateUsage] - white-box test
    stretch_started = asyncio.Event()
    coordinator._stop_event = _slow_to_cancel_stop_event(stretch_started)  # pyright: ignore[reportPrivateUsage] - white-box test
    supervise = asyncio.create_task(coordinator._supervise(), name="supervise-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    # The dead drain completes the wait; the sibling's stretched cancellation parks the
    # supervision in the post-wait join, where the test's cancellation lands.
    await asyncio.wait_for(stretch_started.wait(), 5.0)
    supervise.cancel()
    # The join stays quiet on the application logger: the drain outcome's report belongs to the
    # shutdown sequence's final check (``_stop_sequence``, reached through ``run_bridge``), so a
    # report here would name the same bug escape a second time.
    with self.assertNoLogs("xmpp_api_bridge.application", level="ERROR"):
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervise
        # Drop the last references: an unretrieved exception's destruction would log inside this
        # block, so the retrieval the handler performed is what keeps the assertion green.
        coordinator._drain_task = None  # pyright: ignore[reportPrivateUsage] - white-box test
        del drain
        gc.collect()
    await assert_quiescent(self)

  async def test_a_caller_cancellation_in_the_supervise_join_propagates_over_a_self_cancelled_drain(self) -> None:
    """A self-cancelled drain keeps its provenance through the supervision's post-wait join.

    The join cancels the drain before gathering it; on a drain that had already ended cancelled on
    its own the request is a no-op that counts nothing, so the cancellation-count provenance
    (``_drain_self_cancelled``, issue #41) survives the join and the caller's release still
    classifies the bug escape at the final check (the self-cancelled final-check test below). The
    join itself adds no report — the final check is the single classifier — and the caller's
    cancellation propagates. White-box direct drive, like the exceptional-drain join test above.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    stand_in = await _self_cancelled_drain_stand_in()
    coordinator._drain_task = stand_in  # pyright: ignore[reportPrivateUsage] - white-box test
    stretch_started = asyncio.Event()
    coordinator._stop_event = _slow_to_cancel_stop_event(stretch_started)  # pyright: ignore[reportPrivateUsage] - white-box test
    supervise = asyncio.create_task(coordinator._supervise(), name="supervise-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    # The done stand-in completes the wait; the sibling's stretched cancellation parks the
    # supervision in the post-wait join, where the test's cancellation lands.
    await asyncio.wait_for(stretch_started.wait(), 5.0)
    supervise.cancel()
    with self.assertNoLogs("xmpp_api_bridge.application", level="ERROR"):
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervise
    # The join's cancellation request landed on a finished task and counted nothing: the
    # provenance the final check reads is intact.
    self.assertEqual(stand_in.cancelling(), 0)
    coordinator._drain_task = None  # pyright: ignore[reportPrivateUsage] - white-box test
    await assert_quiescent(self)

  async def test_a_caller_cancellation_in_the_wait_window_propagates_over_a_self_cancelled_drain(self) -> None:
    """Same provenance survival for the pre-wait window (the interrupted ``asyncio.wait``).

    The drain ends cancelled on its own and its completion broadcast carries the caller's
    cancellation into the interrupted wait (the startup-window drive of issue #38): the pre-wait
    handler's cancellation request lands on an already-finished drain, counts nothing, and the
    provenance the final check reads is untouched. White-box direct drive of ``_supervise``.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    release = asyncio.Event()

    async def self_cancelling_when_released() -> None:
      await release.wait()
      raise asyncio.CancelledError from None

    stand_in = asyncio.create_task(self_cancelling_when_released(), name="self-cancelled-drain-stand-in")
    coordinator._drain_task = stand_in  # pyright: ignore[reportPrivateUsage] - white-box test
    supervise = asyncio.create_task(coordinator._supervise(), name="supervise-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    await asyncio.sleep(0)  # the supervision parks in the wait over the running stand-in
    stand_in.add_done_callback(lambda _task: supervise.cancel())
    release.set()
    with self.assertNoLogs("xmpp_api_bridge.application", level="ERROR"):
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervise
    self.assertEqual(stand_in.cancelling(), 0)
    coordinator._drain_task = None  # pyright: ignore[reportPrivateUsage] - white-box test
    await assert_quiescent(self)

  async def test_the_pre_wait_joins_applied_cancellation_is_not_a_drain_bug_escape(self) -> None:
    """A cancellation the supervision join applies stays the caller's, not a bug escape (issue #41).

    The pre-wait handler's request lands on a still-running drain and counts: the provenance
    classifies the outcome as the join's own cancellation, which must propagate as the caller's
    without a bug-escape report. White-box direct drive over a running stand-in.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator

    async def park_until_cancelled() -> None:
      await asyncio.Event().wait()  # never set: cancellation is the only exit

    stand_in = asyncio.create_task(park_until_cancelled(), name="running-drain-stand-in")
    coordinator._drain_task = stand_in  # pyright: ignore[reportPrivateUsage] - white-box test
    supervise = asyncio.create_task(coordinator._supervise(), name="supervise-under-test")  # pyright: ignore[reportPrivateUsage] - white-box test
    await asyncio.sleep(0)  # the supervision parks in the wait over the running stand-in
    supervise.cancel()
    with self.assertNoLogs("xmpp_api_bridge.application", level="ERROR"):
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await supervise
    self.assertTrue(stand_in.cancelled())
    self.assertEqual(stand_in.cancelling(), 1)
    coordinator._drain_task = None  # pyright: ignore[reportPrivateUsage] - white-box test
    await assert_quiescent(self)

  async def test_a_bug_escape_during_preempted_startup_cleanup_still_shuts_down(self) -> None:
    """A cleanup failure of the cancelled startup must not skip the uniform shutdown (M2).

    The stop request cancels the startup task; when the cancellation cleanup itself raises (a bug
    escape in a stage's teardown), the uniform stop sequence still runs and the typed fatal error
    propagates instead of the raw exception leaking past an unterminated process.
    """
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()

    async def connect_with_failing_cleanup() -> None:
      entered.set()
      try:
        await asyncio.Event().wait()  # never set: models the pinned-policy retry wait
      except asyncio.CancelledError:
        raise RuntimeError("bug escape in the NATS connect cleanup") from None

    harness.connection.connect.side_effect = connect_with_failing_cleanup
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: entered.is_set(), "the NATS connect stage was never reached")
    harness.coordinator.request_stop()
    with self.assertRaises(ApplicationFatalError):
      await run_task
    # The full shutdown ran despite the cleanup bug escape: the started stages are released.
    harness.xmpp.disconnect.assert_awaited()
    harness.connection.close.assert_awaited()
    self.assertTrue(await _refused(harness.port))
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_a_publisher_closed_during_startup_is_a_bug_escape(self) -> None:
    """The non-terminal publication failure is unreachable at startup; it propagates fatally."""
    harness = _build_harness(self._storage_dir)
    harness.publisher.close()
    with self.assertRaises(ApplicationFatalError):
      await harness.coordinator.run()
    # The full shutdown ran: the session had been established before the publication, so it was
    # disconnected, and the listener and the storage lock were released.
    await self._assert_stopped_cleanly(harness)

  async def test_a_cancelled_drain_is_a_bug_escape(self) -> None:
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the startup never completed")
    drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
    assert drain is not None
    drain.cancel()
    with self.assertRaises(ApplicationFatalError):
      await run_task
    await self._assert_stopped_cleanly(harness)

  async def test_a_self_cancelled_drain_is_fatal_at_the_shutdowns_final_check(self) -> None:
    """A drain that ended cancelled on its own keeps its bug-escape classification (issue #41).

    The final check skipped every cancelled drain because it could not tell the shutdown's own
    join fallback from a drain that raised CancelledError on its own. The cancellation-count
    provenance (``_drain_self_cancelled``) distinguishes them: a zero count is the bug escape, and
    the typed fatal error raises after the full sequence, so neither a concurrent stop request nor
    a caller-cancellation release can pass the run off as a clean stop. White-box direct drive:
    the supervised task is the self-cancelled stand-in.
    """
    harness = _build_harness(self._storage_dir)
    await harness.coordinator._start_supervised()  # pyright: ignore[reportPrivateUsage] - white-box test
    real_drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
    assert real_drain is not None
    stand_in = await _self_cancelled_drain_stand_in()
    harness.coordinator._drain_task = stand_in  # pyright: ignore[reportPrivateUsage] - white-box test
    try:
      with self.assertRaises(ApplicationFatalError) as raised:
        await harness.coordinator.stop()
      self.assertIn("the connection-event drain was cancelled unexpectedly", str(raised.exception))
    finally:
      # The stand-in replaced the real drain, which the stop event below wakes and releases like
      # any graceful shutdown; the explicit join keeps the no-abandoned-tasks rule either way.
      real_drain.cancel()
      await asyncio.gather(real_drain, return_exceptions=True)
    await self._assert_stopped_cleanly(harness)

  async def test_an_owner_cancelled_drain_is_not_a_bug_at_the_final_check(self) -> None:
    """A count-covered cancellation stays the teardown's own at the final check (issue #41).

    The bounded join fallback and a caller-cancellation join cancel the drain with an applied
    request; the provenance count tells those from a self-cancelled drain, so the final check must
    keep skipping them instead of reporting the shutdown's own teardown as a bug escape. White-box
    direct drive over the owner-cancelled stand-in.
    """
    harness = _build_harness(self._storage_dir)
    await harness.coordinator._start_supervised()  # pyright: ignore[reportPrivateUsage] - white-box test
    real_drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
    assert real_drain is not None
    stand_in = await _owner_cancelled_drain_stand_in()
    harness.coordinator._drain_task = stand_in  # pyright: ignore[reportPrivateUsage] - white-box test
    try:
      await harness.coordinator.stop()  # no fatal: a request-carrying cancellation is not a bug
    finally:
      real_drain.cancel()
      await asyncio.gather(real_drain, return_exceptions=True)
    await self._assert_stopped_cleanly(harness)

  async def test_a_quiet_drain_end_without_latch_is_a_bug_escape(self) -> None:
    """A drain that ends without a failure, a latch, or a shutdown keeps the classification total."""
    harness = _build_harness(self._storage_dir)
    await harness.coordinator._start_supervised()  # pyright: ignore[reportPrivateUsage] - white-box test
    real_drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage]
    assert real_drain is not None
    quiet = asyncio.create_task(asyncio.sleep(0), name="quiet-drain-stand-in")
    harness.coordinator._drain_task = quiet  # pyright: ignore[reportPrivateUsage]
    try:
      with self.assertRaises(ApplicationFatalError):
        await harness.coordinator._supervise()  # pyright: ignore[reportPrivateUsage]
    finally:
      # The supervision's shutdown released everything but the real drain, which kept consuming.
      real_drain.cancel()
      await asyncio.gather(real_drain, return_exceptions=True)
    await assert_quiescent(self)

  async def test_the_drain_exits_on_the_publishers_typed_shutdown_failure(self) -> None:
    """A closed publisher ends the drain with the typed non-terminal failure, without an attempt.

    White-box: one drain pass drives the scenario directly, with no live startup drain competing
    for the inbox. The observation's loss period never reaches an establishment either, so the
    drain's exit reports its folded stream ends (docs/20-NATS-Producer.md, coalescing rule); the
    epoch seed stands in for the startup's establishment report the real drain always follows.
    """
    harness = _build_harness(self._storage_dir)
    harness.publisher.close()
    harness.coordinator._drain.current_epoch = _epoch()  # pyright: ignore[reportPrivateUsage] - white-box test
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: the first observation is queued, the second is folded into
      # its loss period, and no establishment ever follows before the closed publisher ends the
      # drain.
      harness.report_transition(lost)
      harness.report_transition(lost)
      await asyncio.wait_for(harness.coordinator._drain.run(), 2.0)  # pyright: ignore[reportPrivateUsage]
    self.assertEqual(harness.connection.publish_once.await_count, 0, "the closed publisher admitted an attempt")
    # The abandoned event is named in the logs with its exit's cause: the shutdown leaves it
    # unconfirmed by design, and the fail-loud rule requires the loss to be visible
    # (docs/20 ..., shutdown).
    abandoned_event = "graceful shutdown abandoned connection event"
    self.assertTrue(any(abandoned_event in line for line in captured.output), captured.output)
    self.assertTrue(any("without a confirmation" in line for line in captured.output), captured.output)
    self.assertTrue(any("without a published loss-period summary" in line for line in captured.output), captured.output)
    await assert_quiescent(self)

  async def test_the_publisher_closed_exit_reports_the_observations_queued_behind_the_event(self) -> None:
    """Observations queued behind an unconfirmed event are reported by the same shutdown exit.

    The publisher's close releases a drain that is mid-attempt: the in-flight event finishes, the
    next queued observation is taken over and then refused by the closed publisher, and any
    observation still queued behind it is abandoned with the process. The exit names both losses —
    the unconfirmed event and the abandoned count (docs/20-NATS-Producer.md, shutdown). White-box
    direct drive, like the publisher-closed exit test above; an establishment heads the queued
    pair so the trailing stream end queues as a real transition instead of coalescing.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    coordinator._drain.current_epoch = _epoch()  # pyright: ignore[reportPrivateUsage] - white-box test
    entered = asyncio.Event()
    gate = asyncio.Event()

    async def in_flight_attempt(**_kwargs: object) -> wire.PublishAttempt:
      entered.set()
      await gate.wait()  # the shutdown's publisher close lands while this attempt is in flight
      return _confirmed_attempt()

    harness.connection.publish_once.side_effect = in_flight_attempt
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    harness.report_transition(lost)  # the event the drain is publishing when the close lands
    drain = asyncio.create_task(
      coordinator._drain.run(),  # pyright: ignore[reportPrivateUsage] - white-box test
      name="drain-under-test",
    )
    try:
      await self._wait_until(lambda: entered.is_set(), "the drain never entered the in-flight attempt")
      harness.publisher.close()  # the graceful shutdown closes the ordered publication path
      harness.report_transition(resumed)  # queues behind the in-flight event
      harness.report_transition(lost)  # opens the next loss period behind it
      gate.set()
      with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
        await asyncio.wait_for(drain, 2.0)
    finally:
      if not drain.done():
        drain.cancel()
        await asyncio.gather(drain, return_exceptions=True)
    self.assertEqual(harness.connection.publish_once.await_count, 1, "the closed publisher admitted another attempt")
    abandoned_event = "graceful shutdown abandoned connection event"
    self.assertTrue(any(abandoned_event in line for line in captured.output), captured.output)
    abandoned_count = "graceful shutdown abandoned 1 observed connection transitions unpublished"
    self.assertTrue(any(abandoned_count in line for line in captured.output), captured.output)
    await assert_quiescent(self)

  async def test_a_failing_xmpp_disconnect_does_not_wedge_the_shutdown(self) -> None:
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the startup never completed")
    harness.xmpp.disconnect.side_effect = RuntimeError("disconnect machinery bug")
    harness.coordinator.request_stop()
    await run_task
    # The sequence continued past the failing disconnect and released every other dependency.
    harness.connection.close.assert_awaited()
    await self._assert_stopped_cleanly(harness)

  async def test_a_failing_nats_close_does_not_wedge_the_shutdown(self) -> None:
    """A failing closing stage must not skip the remaining stages (M3)."""
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the startup never completed")
    harness.connection.close.side_effect = RuntimeError("nats-py close machinery bug")
    harness.coordinator.request_stop()
    await run_task
    # The sequence continued past the failing close and released the listener and the storage lock.
    self.assertTrue(await _refused(harness.port))
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_a_drain_failure_during_shutdown_still_completes_and_exits_fatal(self) -> None:
    """A drain bug escape racing the shutdown must not wedge or swallow the stop (M3).

    The shutdown sequence runs to completion (every stage released) even though the drain died
    with an unexpected exception while it was being joined, and the typed fatal error then makes
    the process exit non-zero instead of reporting a graceful stop.
    """
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()
    calls = {"count": 0}

    async def publish_side_effect(**_kwargs: object) -> wire.PublishAttempt:
      calls["count"] += 1
      if calls["count"] == 1:
        return _confirmed_attempt()
      entered.set()
      # The attempt outlives the stop request's start, then dies as a bug escape: the join observes
      # the exception and the sequence must continue instead of propagating it from the join.
      await asyncio.sleep(0.2)
      raise RuntimeError("bug escape in the publication path")

    harness.connection.publish_once.side_effect = publish_side_effect
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(
      lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
    )
    harness.report_transition(
      StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    )
    await self._wait_until(lambda: entered.is_set(), "the drain never entered the failing attempt")
    harness.coordinator.request_stop()
    with self.assertRaises(ApplicationFatalError):
      await run_task
    # The full shutdown completed before the fatal error propagated.
    harness.xmpp.disconnect.assert_awaited()
    harness.connection.close.assert_awaited()
    self.assertTrue(await _refused(harness.port), "the probe listener survived a fatal application failure")
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_a_self_cancelled_drain_during_the_shutdown_join_still_completes_and_exits_fatal(self) -> None:
    """The shutdown join cannot mistake the drain's own cancellation for the caller's (issue #41).

    The bounded join used to wait with ``asyncio.wait_for`` over ``asyncio.shield``, which
    propagates the drain's own cancellation into the join: the handler re-raised it as the caller's,
    the sequence's final check never ran, and the remaining shutdown stages were skipped. The join
    now waits with ``asyncio.wait``, which completes on the drain's end without raising, so the
    sequence continues and the final check classifies the bug escape (``_drain_self_cancelled``).
    White-box drive over a real drain whose in-flight publication attempt raises CancelledError
    without a cancel request.
    """
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = {"count": 0}

    async def publish_side_effect(**_kwargs: object) -> wire.PublishAttempt:
      calls["count"] += 1
      if calls["count"] == 1:
        return _confirmed_attempt()
      entered.set()
      await release.wait()
      raise asyncio.CancelledError from None  # the bug escape: no cancel request was applied

    harness.connection.publish_once.side_effect = publish_side_effect
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(
      lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
    )
    harness.report_transition(
      StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    )
    await self._wait_until(lambda: entered.is_set(), "the drain never entered the cancelling attempt")
    harness.coordinator.request_stop()
    await asyncio.sleep(0.05)  # the stop sequence reaches its bounded drain join
    release.set()
    with self.assertRaises(ApplicationFatalError) as raised:
      await run_task
    self.assertIn("the connection-event drain was cancelled unexpectedly", str(raised.exception))
    # The full shutdown completed before the fatal error propagated: the join did not abort the
    # sequence by re-raising the drain's own cancellation as the caller's.
    harness.xmpp.disconnect.assert_awaited()
    harness.connection.close.assert_awaited()
    self.assertTrue(await _refused(harness.port), "the probe listener survived a fatal application failure")
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(harness.storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def _harness_with_stuck_second_attempt(self) -> tuple[_Harness, asyncio.Event]:
    """A running harness whose second publication attempt never returns (the join-fallback setup)."""
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()
    calls = {"count": 0}

    async def publish_side_effect(**_kwargs: object) -> wire.PublishAttempt:
      calls["count"] += 1
      if calls["count"] == 1:
        return _confirmed_attempt()
      entered.set()
      await _hang_forever()

    harness.connection.publish_once.side_effect = publish_side_effect
    return harness, entered

  async def test_a_cancelled_publish_reports_the_pending_loss_period(self) -> None:
    """Cancellation landing inside a publication is still a drain exit reporting the loss period.

    The shutdown join fallback cancels the drain while it is inside ``publish`` (the bounded join's
    stuck-attempt case, ``_join_drain``); the loop docstring's cancellation exit must still report
    the coalesced stream ends of the loss period the drain leaves unresolved.
    """
    harness, entered = await self._harness_with_stuck_second_attempt()
    await harness.coordinator._start_supervised()  # pyright: ignore[reportPrivateUsage] - white-box test
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: the first observation is queued, the second is folded into its
      # loss period, and the drain is cancelled while publishing the first event.
      harness.report_transition(lost)
      harness.report_transition(lost)
      await self._wait_until(lambda: entered.is_set(), "the drain never entered the stuck attempt")
      drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
      assert drain is not None
      drain.cancel()
      with self.assertRaises(asyncio.CancelledError):
        await drain
    # The cancellation landed inside the stuck attempt: the unconfirmed event is named in the logs
    # next to the unresolved loss period (docs/20-NATS-Producer.md, shutdown). The cancellation is
    # the drain's exit here, not necessarily the shutdown's, so no shutdown is claimed.
    self.assertTrue(any("without a published loss-period summary" in line for line in captured.output), captured.output)
    self.assertTrue(
      any("cancelled connection event" in line and "without a confirmation" in line for line in captured.output),
      captured.output,
    )
    self.assertFalse(any("shutdown cancelled" in line for line in captured.output), captured.output)
    # The cancelled drain left its started stages running; the caller (a process teardown) releases
    # them, and nothing the coordinator created may remain.
    await harness.xmpp.disconnect()
    await harness.connection.close()
    await harness.listener.stop()
    storage = harness.coordinator._storage  # pyright: ignore[reportPrivateUsage] - white-box test
    assert storage is not None
    await storage.close()
    await assert_quiescent(self)

  async def test_a_cancellation_in_the_drains_cleanup_join_still_reports_the_loss_period(self) -> None:
    """Cancellation landing in the iteration's cleanup awaits is still a reporting drain exit.

    After the wait returns for a queued observation, the drain cancels its stop-wait sibling and
    joins it before the handoff; a cancellation landing in that join must report the unresolved
    loss period exactly like the wait's own handler and the publication's. White-box: the sibling's
    cancellation handler stretches its own teardown deterministically, parking the drain in the
    join while the test cancels it; the direct ``TransitionDrain.run`` drive starts no startup
    stages (the publisher-closed exit test's pattern).
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    sibling_cancelling = asyncio.Event()
    coordinator._stop_event = _slow_to_cancel_stop_event(sibling_cancelling)  # pyright: ignore[reportPrivateUsage] - white-box test
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: the first observation is queued, the second folded into its
      # loss period, and the drain parks in the sibling's join before consuming either.
      harness.report_transition(lost)
      harness.report_transition(lost)
      drain = asyncio.create_task(coordinator._drain.run(), name="drain-under-test")  # pyright: ignore[reportPrivateUsage]
      await asyncio.wait_for(sibling_cancelling.wait(), 5.0)
      drain.cancel()
      with self.assertRaises(asyncio.CancelledError):
        await drain
    self.assertTrue(drain.cancelled())
    self.assertTrue(any("coalesced 1" in line for line in captured.output), captured.output)
    # The exit report names the cancellation's neutral cause: no shutdown produced this exit
    # (``_report_abandoned_observations``), and the unconsumed handoff stays counted in it.
    self.assertTrue(
      any("the drain exit abandoned 1 observed connection transitions unpublished" in line for line in captured.output),
      captured.output,
    )
    self.assertFalse(any("graceful shutdown abandoned" in line for line in captured.output), captured.output)
    await assert_quiescent(self)

  async def test_the_drain_join_fallback_cancels_a_stuck_attempt(self) -> None:
    harness, entered = await self._harness_with_stuck_second_attempt()
    with mock.patch.object(harness.coordinator, "_shutdown_drain_join_seconds", 0.2):
      run_task = asyncio.create_task(harness.coordinator.run())
      await self._wait_until(
        lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the startup never completed"
      )
      harness.report_transition(
        StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
      )
      await self._wait_until(lambda: entered.is_set(), "the drain never entered the stuck attempt")
      harness.coordinator.request_stop()
      # The bounded fallback cancels the stuck attempt instead of stalling the shutdown.
      await asyncio.wait_for(run_task, 3.0)
    await self._assert_stopped_cleanly(harness)

  def test_the_drain_join_bound_tracks_the_configured_publication_timeout(self) -> None:
    """The drain join bound covers one in-flight attempt at the configured per-attempt timeout.

    A configured ``publication.timeout_seconds`` above the floor must never be truncated by the
    shutdown join (application.py constants): the bound is the attempt timeout plus a margin, with
    the floor keeping the wait above scheduling noise when a small timeout is configured.
    """
    self.assertEqual(_drain_join_bound(5.0), 10.0)
    self.assertEqual(_drain_join_bound(600.0), 605.0)
    self.assertEqual(_drain_join_bound(0.1), 10.0)

  async def test_a_cancelled_run_during_startup_cleans_the_wait_helpers(self) -> None:
    harness = _build_harness(self._storage_dir)
    entered = asyncio.Event()

    async def blocking_connect() -> None:
      entered.set()
      await asyncio.Event().wait()  # never set: models the pinned-policy retry wait

    harness.connection.connect.side_effect = blocking_connect
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: entered.is_set(), "the NATS connect stage was never reached")
    run_task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await run_task
    # The cancelled startup left its started stages running; the caller (a process teardown)
    # releases them, and nothing the coordinator created may remain.
    await harness.xmpp.disconnect()
    await harness.connection.close()
    await harness.listener.stop()
    storage = harness.coordinator._storage  # pyright: ignore[reportPrivateUsage] - white-box test
    assert storage is not None
    await storage.close()
    await assert_quiescent(self)

  async def test_a_cancelled_run_during_supervision_cleans_the_drain(self) -> None:
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    await self._wait_until(lambda: harness.degraded() is DegradedReason.NATS_UNAVAILABLE, "the startup never completed")
    run_task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await run_task
    await harness.xmpp.disconnect()
    await harness.connection.close()
    await harness.listener.stop()
    storage = harness.coordinator._storage  # pyright: ignore[reportPrivateUsage] - white-box test
    assert storage is not None
    await storage.close()
    await assert_quiescent(self)

  async def test_a_cancelled_run_cleanup_preserves_a_self_cancelled_drains_provenance(self) -> None:
    """``run``'s cancellation cleanup cannot erase a self-cancelled drain's provenance (issue #41).

    The cleanup joins the drain with a cancellation request of its own; on the self-cancelled
    stand-in the request is a no-op that counts nothing, so the release's final check still
    classifies the bug escape. The cleanup adds no report of its own (the classification stays the
    final check's), and the caller's cancellation propagates. White-box: the startup is parked in
    the NATS connect stage, and the supervised task is the pre-seeded self-cancelled stand-in the
    startup never replaces.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    entered = asyncio.Event()

    async def blocking_connect() -> None:
      entered.set()
      await asyncio.Event().wait()  # never set: models the pinned-policy retry wait

    harness.connection.connect.side_effect = blocking_connect
    stand_in = await _self_cancelled_drain_stand_in()
    coordinator._drain_task = stand_in  # pyright: ignore[reportPrivateUsage] - white-box test
    run_task = asyncio.create_task(coordinator.run())
    await self._wait_until(lambda: entered.is_set(), "the NATS connect stage was never reached")
    run_task.cancel()
    with self.assertNoLogs("xmpp_api_bridge.application", level="ERROR"):
      with self.assertNoLogs("asyncio", level="ERROR"):
        with self.assertRaises(asyncio.CancelledError):
          await run_task
    self.assertEqual(stand_in.cancelling(), 0)
    # The release the composition root runs classifies the bug escape at the final check.
    with self.assertRaises(ApplicationFatalError):
      await coordinator.stop()
    await self._assert_stopped_cleanly(harness)

  async def test_a_cancelled_stop_joins_the_drain_before_propagating(self) -> None:
    harness, entered = await self._harness_with_stuck_second_attempt()
    await harness.coordinator._start_supervised()  # pyright: ignore[reportPrivateUsage] - white-box test
    harness.report_transition(
      StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    )
    await self._wait_until(lambda: entered.is_set(), "the drain never entered the stuck attempt")
    stop_task = asyncio.create_task(harness.coordinator.stop())
    await asyncio.sleep(0.05)  # the stop sequence reaches its bounded drain join
    stop_task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await stop_task
    drain = harness.coordinator._drain_task  # pyright: ignore[reportPrivateUsage] - white-box test
    assert drain is not None
    self.assertTrue(drain.done(), "the cancelled stop abandoned the drain it was joining")
    # A cancelled stop put the idempotence flag back down (stop docstring), so a retry re-runs the
    # sequence and finishes what the cancelled one left unreleased; every stage is idempotent.
    await harness.coordinator.stop()
    await self._assert_stopped_cleanly(harness)


class TransitionMappingTest(unittest.IsolatedAsyncioTestCase):
  """The transition-to-event mapping: ordering, epochs, observation times, and XMPP state."""

  async def asyncSetUp(self) -> None:
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self._storage_dir = Path(self._tmp.name) / "omemo"

  async def _wait_until(self, predicate: Callable[[], bool], description: str, within_seconds: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + within_seconds
    while asyncio.get_running_loop().time() < deadline:
      if predicate():
        return
      await asyncio.sleep(0.01)
    self.fail(f"{description} not reached within {within_seconds}s")

  async def test_transitions_publish_in_order_with_correct_epochs_and_observation_times(self) -> None:
    epoch0, epoch1 = _epoch(), _epoch()
    harness = _build_harness(self._storage_dir, epoch=epoch0)
    run_task = asyncio.create_task(harness.coordinator.run())
    try:
      await self._wait_until(
        lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
      )
      # The observation time is recorded at enqueue: thirty seconds before the publication below.
      observed_at = datetime.now(UTC) - timedelta(seconds=30)
      harness.report_transition(
        StreamTransition(state=ConnectionState.DISCONNECTED, reason="keepalive expired", recovery_scheduled=True),
        received_at=observed_at,
      )
      harness.report_transition(StreamTransition(state=ConnectionState.RESUMED, session=_session(epoch0)))
      harness.report_transition(
        StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
      )
      harness.report_transition(StreamTransition(state=ConnectionState.RECONNECTED_FRESH, session=_session(epoch1)))
      await self._wait_until(
        lambda: harness.connection.publish_once.await_count >= 5, "the transitions were never published"
      )
      payloads = harness.published_payloads()
      self.assertEqual(
        [payload["connection"]["state"] for payload in payloads],
        ["CONNECTED", "DISCONNECTED", "RESUMED", "DISCONNECTED", "RECONNECTED_FRESH"],
      )
      # DISCONNECTED carries the epoch of the stream that ended and selects no new one; RESUMED
      # retains it; RECONNECTED_FRESH carries and installs the fresh epoch (docs/20 ...).
      self.assertEqual(
        [payload["streamEpoch"] for payload in payloads],
        [epoch0, epoch0, epoch0, epoch0, epoch1],
      )
      self.assertEqual(payloads[1]["connection"]["reason"], "keepalive expired")
      published_at = datetime.fromisoformat(cast("str", payloads[1]["receivedAt"]).replace("Z", "+00:00"))
      self.assertEqual(published_at, observed_at)
      for index, call in enumerate(harness.connection.publish_once.await_args_list):
        self.assertEqual(call.kwargs["subject"], _EXPECTED_SUBJECT)
        self.assertEqual(call.kwargs["message_id"], payloads[index]["eventId"])
      self.assertEqual(harness.status.snapshot().xmpp_state, XmppState.CONNECTED)
    finally:
      harness.coordinator.request_stop()
      await run_task

  async def test_the_inbox_coalesces_one_loss_period_into_its_first_observation(self) -> None:
    """Consecutive DISCONNECTED observations are one loss period (docs/20, coalescing rule).

    The period's first observation is the one queued, with its reason and observation time; the
    recovery machinery's repeated stream ends are counted for the drain's summary log. An
    establishment transition ends the period, so the next stream end is a real transition of its
    own and is queued again.
    """
    inbox = TransitionInbox()
    first_lost_at = datetime.now(UTC)
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="keepalive expired", recovery_scheduled=True)
    inbox.enqueue(lost, received_at=first_lost_at)
    inbox.enqueue(
      StreamTransition(
        state=ConnectionState.DISCONNECTED,
        reason="stream closed before a session was established",
        recovery_scheduled=True,
      ),
      received_at=datetime.now(UTC),
    )
    inbox.enqueue(
      StreamTransition(
        state=ConnectionState.DISCONNECTED, reason="transport failure without a reason", recovery_scheduled=True
      ),
      received_at=datetime.now(UTC),
    )
    self.assertEqual(inbox.take_coalesced_count(), 2)
    observed = await inbox.get()
    self.assertIs(observed.transition, lost)
    self.assertEqual(observed.received_at, first_lost_at)
    # The handoff keeps the period open: further stream ends are still coalesced.
    inbox.enqueue(lost, received_at=datetime.now(UTC))
    self.assertEqual(inbox.take_coalesced_count(), 1)
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    inbox.enqueue(resumed, received_at=datetime.now(UTC))
    self.assertEqual(inbox.take_coalesced_count(), 0)
    observed = await inbox.get()
    self.assertIs(observed.transition, resumed)
    # The establishment closed the period: the next stream end is queued as a real transition.
    inbox.enqueue(lost, received_at=datetime.now(UTC))
    self.assertEqual(inbox.take_coalesced_count(), 0)
    observed = await inbox.get()
    self.assertIs(observed.transition, lost)

  async def test_the_inbox_attributes_coalesced_counts_to_their_own_loss_period(self) -> None:
    """The folded stream ends ride on the observation that ends their period (docs/20).

    A later period's coalescing, which can accumulate while the drain is still suspended on an
    earlier observation, is never attributed to the earlier period's summary: each establishment
    carries exactly the attempts folded into the period it ends.
    """
    inbox = TransitionInbox()
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="lost", recovery_scheduled=True)
    resumed1 = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    resumed2 = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    inbox.enqueue(lost)  # period 1 opens
    inbox.enqueue(lost)  # folded into period 1
    inbox.enqueue(resumed1)  # period 1 closes; its count rides on resumed1
    inbox.enqueue(lost)  # period 2 opens
    inbox.enqueue(lost)  # folded into period 2
    inbox.enqueue(resumed2)  # period 2 closes; its count rides on resumed2
    handed = await inbox.get()
    self.assertEqual(handed.coalesced, 0)
    inbox.release(handed)
    handed = await inbox.get()
    self.assertEqual(handed.coalesced, 1)
    inbox.release(handed)
    handed = await inbox.get()
    self.assertEqual(handed.coalesced, 0)
    inbox.release(handed)
    handed = await inbox.get()
    self.assertEqual(handed.coalesced, 1)
    inbox.release(handed)
    # Every period's count was snapshotted onto its own establishment and left with the consumed
    # observation: nothing stays pending for the exit report.
    self.assertEqual(inbox.take_coalesced_count(), 0)

  async def test_getting_an_establishment_keeps_a_queued_loss_period_open(self) -> None:
    """The loss-period marker follows the observation order, not the drain's progress (docs/20).

    Handing a ``RESUMED`` to the drain while a ``DISCONNECTED`` is still queued behind it must
    not close the period: the period's next stream end is coalesced into the queued observation
    instead of being published as a duplicate ``DISCONNECTED``.
    """
    inbox = TransitionInbox()
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="keepalive expired", recovery_scheduled=True)
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    inbox.enqueue(lost, received_at=datetime.now(UTC))
    handed = await inbox.get()
    self.assertIs(handed.transition, lost)
    # The loss period is open while the drain publishes the first stream end; the recovery
    # succeeds and the re-established stream is lost again before the drain reaches either.
    inbox.enqueue(resumed, received_at=datetime.now(UTC))
    inbox.enqueue(lost, received_at=datetime.now(UTC))
    handed = await inbox.get()
    self.assertIs(handed.transition, resumed)
    # The queued stream end still owns its open loss period: the next failed attempt's stream end
    # is coalesced into it instead of being queued as a duplicate.
    inbox.enqueue(lost, received_at=datetime.now(UTC))
    self.assertEqual(inbox.take_coalesced_count(), 1)
    handed = await inbox.get()
    self.assertIs(handed.transition, lost)

  async def test_one_loss_period_publishes_one_event_and_logs_the_coalesced_count(self) -> None:
    """A stream-end retry storm collapses to the period's first published DISCONNECTED event."""
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    try:
      await self._wait_until(
        lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
      )
      epoch = harness.xmpp.connect.return_value.stream_epoch
      lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="keepalive expired", recovery_scheduled=True)
      resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(epoch))
      with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
        # Enqueued without yielding, so every stream end lands while the period's first
        # observation is still pending: the coalescing is deterministic, not a race.
        harness.report_transition(lost)
        harness.report_transition(lost)
        harness.report_transition(lost)
        harness.report_transition(resumed)
        await self._wait_until(
          lambda: harness.connection.publish_once.await_count >= 3, "the loss period was never published"
        )
      payloads = harness.published_payloads()
      self.assertEqual(
        [payload["connection"]["state"] for payload in payloads],
        ["CONNECTED", "DISCONNECTED", "RESUMED"],
      )
      self.assertTrue(any("coalesced 2" in line for line in captured.output), captured.output)
    finally:
      harness.coordinator.request_stop()
      await run_task

  async def test_the_drain_reports_a_loss_period_that_never_reaches_an_establishment(self) -> None:
    """A still-open loss period's folded stream ends are reported at the drain's exits (docs/20).

    The period's summary normally rides on the establishment that ends it; when the stop request
    ends the drain first, the pending count is reported at the exit so the folded attempts stay
    visible in the bridge's logs (docs/20-NATS-Producer.md, coalescing rule).
    """
    harness = _build_harness(self._storage_dir)
    run_task = asyncio.create_task(harness.coordinator.run())
    try:
      await self._wait_until(
        lambda: harness.connection.publish_once.await_count >= 1, "the first boundary was never published"
      )
      lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="keepalive expired", recovery_scheduled=True)
      with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
        # Enqueued without yielding: the first observation is queued, the second is folded into
        # its loss period, and no establishment ever follows before the stop.
        harness.report_transition(lost)
        harness.report_transition(lost)
        harness.coordinator.request_stop()
        await run_task
      self.assertTrue(
        any("without a published loss-period summary" in line for line in captured.output), captured.output
      )
    finally:
      harness.coordinator.request_stop()
      await run_task

  async def test_the_drain_exit_reports_counts_of_dropped_establishment_observations(self) -> None:
    """A dropped establishment observation still reports its period's folded stream ends.

    The stop exit abandons queued observations unpublished; an establishment whose summary count
    (docs/20-NATS-Producer.md, coalescing rule) was already snapshotted onto it must not lose that
    count from the bridge's logs. White-box direct drive, like the publisher-closed exit test.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    coordinator._drain.current_epoch = _epoch()  # pyright: ignore[reportPrivateUsage] - white-box test
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: one queued stream end, one folded into its period, and the
      # establishment that closes the period carries the folded count on it.
      harness.report_transition(lost)
      harness.report_transition(lost)
      harness.report_transition(resumed)
      coordinator._stop_event.set()  # pyright: ignore[reportPrivateUsage] - white-box test
      await asyncio.wait_for(coordinator._drain.run(), 2.0)  # pyright: ignore[reportPrivateUsage]
    self.assertEqual(harness.connection.publish_once.await_count, 0, "the stop exit published a dropped observation")
    self.assertTrue(any("coalesced 1" in line for line in captured.output), captured.output)
    await assert_quiescent(self)

  async def test_the_stop_exit_reports_counts_of_a_discarded_dequeued_observation(self) -> None:
    """A stop racing the handoff still reports the discarded observation's folded stream ends.

    The inbox keeps a handed-out observation's count charged until the drain consumes it
    (``TransitionInbox.release``): when the stop request wins the race between the inbox ``get``
    completing and the drain reading the result, the dequeued establishment is discarded
    unpublished and must not take its period's folded count out of the bridge's logs
    (docs/20-NATS-Producer.md, coalescing rule). White-box direct drive, like the dropped
    observation exit test above; the loss event itself was published one attempt earlier.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    epoch = _epoch()
    coordinator._drain.current_epoch = epoch  # pyright: ignore[reportPrivateUsage] - white-box test

    class _StopArmedAfterTheFirstPublish:
      """A stop event the drain's own publication arms.

      The next iteration's inbox ``get`` then completes in the same turn the stop does, so the
      establishment observation is dequeued and discarded before the drain reads it — the exact
      race the release contract covers.
      """

      def __init__(self) -> None:
        self.armed = False

      async def wait(self) -> None:
        if not self.armed:
          await asyncio.Event().wait()
        await asyncio.sleep(0)

      def is_set(self) -> bool:
        return self.armed

      def set(self) -> None:
        self.armed = True

    stop_event = _StopArmedAfterTheFirstPublish()
    coordinator._stop_event = cast("asyncio.Event", stop_event)  # pyright: ignore[reportPrivateUsage] - white-box test
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(epoch))
    calls = {"count": 0}

    async def publish_side_effect(**_kwargs: object) -> wire.PublishAttempt:
      calls["count"] += 1
      if calls["count"] == 1:
        # The loss event's publication closes the period: the establishment that carries its
        # folded count queues behind it, and the stop arms for the drain's next iteration.
        harness.report_transition(resumed)
        stop_event.armed = True
      return _confirmed_attempt()

    harness.connection.publish_once.side_effect = publish_side_effect
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: one queued stream end, one folded into its period, and the
      # establishment that closes the period carries the folded count on it.
      harness.report_transition(lost)
      harness.report_transition(lost)
      await asyncio.wait_for(coordinator._drain.run(), 2.0)  # pyright: ignore[reportPrivateUsage]
    self.assertEqual(calls["count"], 1, "the stop exit published the discarded establishment")
    self.assertTrue(any("coalesced 1" in line for line in captured.output), captured.output)
    await assert_quiescent(self)

  async def test_the_stop_exit_logs_the_observations_it_abandons(self) -> None:
    """A shutdown that abandons observed transitions unpublished names the loss in its logs.

    The stop exit drops the queued observations and a racing handoff's unconsumed one by design —
    the replacement process's boundary event supersedes them — but the fail-loud rule requires the
    loss in the bridge's logs: the exit reports the abandoned count (``TransitionInbox.pending_count``)
    next to the folded stream-end counts it already reported.
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: two queued observations (the middle stream end folds into the
      # first one's loss period) and a stop that lands before the drain consumes anything.
      harness.report_transition(lost)
      harness.report_transition(lost)
      harness.report_transition(resumed)
      coordinator._stop_event.set()  # pyright: ignore[reportPrivateUsage] - white-box test
      await asyncio.wait_for(coordinator._drain.run(), 2.0)  # pyright: ignore[reportPrivateUsage]
    self.assertEqual(harness.connection.publish_once.await_count, 0, "the stop exit published a dropped observation")
    abandoned_count = "graceful shutdown abandoned 2 observed connection transitions unpublished"
    self.assertTrue(any(abandoned_count in line for line in captured.output), captured.output)
    await assert_quiescent(self)

  async def test_a_bug_escape_exit_still_reports_the_pending_loss_period(self) -> None:
    """Every drain exit reports the loss periods and the queued observations it abandons — a bug escape included.

    The single exit report (the drain's ``finally``) must not depend on the exit's class: an
    unexpected exception from the mapping or the publication path propagates to the fatal
    classification, and the report still names the folded stream ends of the period it leaves
    open and the observation queued behind the failed event — under the neutral ``the drain
    exit`` cause, since no shutdown produced this exit (``_report_abandoned_observations``).
    """
    harness = _build_harness(self._storage_dir)
    coordinator = harness.coordinator
    coordinator._drain.current_epoch = _epoch()  # pyright: ignore[reportPrivateUsage] - white-box test
    harness.connection.publish_once.side_effect = RuntimeError("bug escape in the publication path")
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True)
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    with self.assertLogs("xmpp_api_bridge.transition_drain", level="WARNING") as captured:
      # Enqueued without yielding: the first observation is queued, the second folded into its
      # loss period, and the establishment queues behind it; the publication bug escape then ends
      # the drain from inside the attempt with both the folded count and the queued observation
      # still unreported.
      harness.report_transition(lost)
      harness.report_transition(lost)
      harness.report_transition(resumed)
      with self.assertRaises(RuntimeError):
        await asyncio.wait_for(coordinator._drain.run(), 2.0)  # pyright: ignore[reportPrivateUsage]
    self.assertTrue(any("coalesced 1" in line for line in captured.output), captured.output)
    abandoned = "the drain exit abandoned 1 observed connection transitions unpublished"
    self.assertTrue(any(abandoned in line for line in captured.output), captured.output)
    self.assertFalse(any("graceful shutdown abandoned" in line for line in captured.output), captured.output)
    await assert_quiescent(self)

  async def test_pending_count_covers_queued_and_unconsumed_observations(self) -> None:
    """The abandoned-observation count covers the queue and the unconsumed handoff.

    The stop exit reports what it abandons: observations still queued, plus the one a racing
    handoff left unconsumed (``release`` frees it). The folded stream ends ride their own counter
    and are not part of this count.
    """
    inbox = TransitionInbox()
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="lost", recovery_scheduled=True)
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    self.assertEqual(inbox.pending_count(), 0)
    inbox.enqueue(lost)
    handed = await inbox.get()
    self.assertEqual(inbox.pending_count(), 1, "the handed-out observation left the queue but stays pending")
    # A consecutive stream end folds into the open loss period instead of queueing, so the second
    # pending observation is the establishment that closes the period.
    inbox.enqueue(resumed)
    self.assertEqual(inbox.pending_count(), 2)
    inbox.release(handed)
    self.assertEqual(inbox.pending_count(), 1, "consumption frees the handoff count")
    await inbox.get()
    self.assertEqual(inbox.pending_count(), 1)

  def test_xmpp_activity_state_maps_transitions(self) -> None:
    """The activity mapping is a pure function of the transition (``xmpp_activity_state``)."""
    resumed = StreamTransition(state=ConnectionState.RESUMED, session=_session(_epoch()))
    fresh = StreamTransition(state=ConnectionState.RECONNECTED_FRESH, session=_session(_epoch()))
    lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="lost", recovery_scheduled=True)
    plain_lost = StreamTransition(state=ConnectionState.DISCONNECTED, reason="lost", recovery_scheduled=False)
    self.assertEqual(xmpp_activity_state(resumed), XmppState.CONNECTED)
    self.assertEqual(xmpp_activity_state(fresh), XmppState.CONNECTED)
    self.assertEqual(xmpp_activity_state(lost), XmppState.RECONNECTING)
    self.assertEqual(xmpp_activity_state(plain_lost), XmppState.DISCONNECTED)

  async def test_the_epoch_guards_fail_loudly_on_impossible_reports(self) -> None:
    harness = _build_harness(self._storage_dir)
    build = harness.coordinator._drain._build_connection_event  # pyright: ignore[reportPrivateUsage]
    observed = ObservedTransition(
      received_at=datetime.now(UTC),
      transition=StreamTransition(state=ConnectionState.DISCONNECTED, reason="lost", recovery_scheduled=True),
    )
    with self.assertRaises(RuntimeError):
      build(observed)
    established = ObservedTransition(
      received_at=datetime.now(UTC),
      transition=StreamTransition(state=ConnectionState.RESUMED),
    )
    with self.assertRaises(RuntimeError):
      build(established)


def _write_composition_config(storage_dir: Path, config_path: Path, port: int) -> None:
  """Write the TOML the entry-point test loads through the real configuration parser."""
  config_path.write_text(
    "\n".join(
      [
        f'bridge_id = "{_BRIDGE_ID}"',
        'initial_presence_mode = "BRIDGE"',
        "[xmpp]",
        'jid = "bridge@xmpp.test"',
        'password = "test-password"',
        "[nats]",
        'servers = ["nats://127.0.0.1:4222"]',
        'expected_stream = "evt-stream"',
        "[storage]",
        f'state_dir = "{storage_dir}"',
        "[probe]",
        'listen_address = "127.0.0.1"',
        f"listen_port = {port}",
      ]
    )
    + "\n",
    encoding="utf-8",
  )


class MainEntryPointTest(unittest.TestCase):
  """The installed command's entry point: exit codes and the composed run, driven in-process."""

  def setUp(self) -> None:
    tmp = tempfile.TemporaryDirectory()
    self.addCleanup(tmp.cleanup)
    self._dir = Path(tmp.name)
    self._storage_dir = self._dir / "omemo"
    self._port = _free_port()
    self._config_path = self._dir / "config.toml"
    _write_composition_config(self._storage_dir, self._config_path, self._port)

  def test_unusable_configuration_exits_non_zero_without_starting_anything(self) -> None:
    with mock.patch.dict(os.environ, {"XAB_CONFIG": str(self._dir / "missing.toml")}):
      with self.assertRaises(SystemExit) as caught:
        main()
    self.assertEqual(caught.exception.code, 1)

  def test_main_composes_the_bridge_and_stops_on_signals(self) -> None:
    """The real entry point runs the whole composition and exits 0 after a real signal.

    Both installed signals (SIGINT and SIGTERM) drive the same graceful stop through the
    composition root's handlers (issue #17).
    """
    for sig in (signal.SIGINT, signal.SIGTERM):
      with self.subTest(signal=sig.name):
        self._composed_stop_exits_zero_after_signal(sig)

  def _composed_stop_exits_zero_after_signal(self, sig: signal.Signals) -> None:
    """One composed signal-stop run: the wrapper classes are replaced at their seams.

    The seams are the declared ones (AGENTS.md, "Mock hygiene"): main composes strictly above the
    XMPP and NATS wrapper seams, and no broker or XMPP server can run hermetically inside this
    unit test. The real probe listener, storage, publisher, and coordinator all run.
    """
    epoch = _epoch()
    established = threading.Event()

    async def connect_side_effect(timeout_seconds: float = 30.0) -> SessionInfo:
      established.set()
      # The composition root's callback arrives through the constructor; invoking it here (on the
      # loop, inside the awaited connect) exercises the real enqueue path end to end.
      callback = xmpp_cls.call_args.kwargs["on_stream_transition"]
      callback(StreamTransition(state=ConnectionState.RESUMED, session=_session(epoch)))
      return _session(epoch)

    xmpp_cls = cast("MagicMock", create_autospec(XmppClient))
    xmpp_cls.return_value.connect.side_effect = connect_side_effect
    nats_cls = cast("MagicMock", create_autospec(NatsConnection))
    nats_cls.return_value.validate_expected_stream.return_value = StreamValidationOutcome.valid()
    nats_cls.return_value.publish_once.return_value = _confirmed_attempt()
    nats_cls.return_value.wait_publishable.return_value = None

    def interrupt_once_established() -> None:
      # The signal is sent only while the composed run is still active (main_done unset): after
      # main() returned, the loop handlers were restored and the platform default would kill the
      # test process on SIGTERM (or raise KeyboardInterrupt on SIGINT) instead of failing the
      # assertions below. The 5s deadline keeps a never-established regression failing through
      # the preemption path instead of hanging the suite on a run nobody stops; the
      # establishment fact itself is asserted on the main thread after the run returned.
      deadline = time.monotonic() + 5.0
      while not established.wait(0.1):
        if main_done.is_set() or time.monotonic() >= deadline:
          break
      if main_done.is_set():
        return
      time.sleep(0.2)
      if main_done.is_set():
        return
      os.kill(os.getpid(), sig)

    with (
      mock.patch.dict(os.environ, {"XAB_CONFIG": str(self._config_path)}),
      mock.patch("xmpp_api_bridge.main.XmppClient", xmpp_cls),
      mock.patch("xmpp_api_bridge.main.NatsConnection", nats_cls),
    ):
      main_done = threading.Event()
      interrupter = threading.Thread(target=interrupt_once_established)
      interrupter.start()
      try:
        with self.assertRaises(SystemExit) as caught:
          main()
      finally:
        main_done.set()
        interrupter.join(5.0)
    self.assertTrue(established.is_set(), "the composed bridge never established its XMPP session")
    self.assertEqual(caught.exception.code, 0)
    xmpp_cls.return_value.disconnect.assert_awaited()
    nats_cls.return_value.close.assert_awaited()
    # The composition root's callback fed the real drain: the boundary event plus the transition.
    payloads = [
      json.loads(cast("bytes", call.kwargs["payload"])) for call in nats_cls.return_value.publish_once.await_args_list
    ]
    self.assertEqual(
      [payload["connection"]["state"] for payload in payloads],
      ["CONNECTED", "RESUMED"],
    )
    # The probe listener stopped serving and the storage lock was released for the next process.
    refused = False
    try:
      with socket.create_connection(("127.0.0.1", self._port), timeout=0.5):
        pass
    except OSError:
      refused = True
    self.assertTrue(refused, "the probe listener is still serving after the process returned")

    async def reopen_storage() -> None:
      storage = await OmemoStorage.open(StorageConfig(state_dir=str(self._storage_dir)))
      await storage.close()

    asyncio.run(reopen_storage())

  def test_signal_handlers_restore_the_previous_handlers(self) -> None:
    """The context manager restores the handlers that were installed before it.

    ``loop.remove_signal_handler`` resets a signal to its platform default instead of the
    previous handler, so the helper must re-install what ``signal.getsignal`` captured; a
    regression here would leave a signal at SIG_DFL and terminate an embedding process.
    """
    previous_int = signal.getsignal(signal.SIGINT)
    previous_term = signal.getsignal(signal.SIGTERM)
    received: list[int] = []

    def custom(signum: int, frame: object) -> None:
      received.append(signum)

    signal.signal(signal.SIGTERM, custom)
    signal.signal(signal.SIGINT, custom)
    try:

      async def scenario() -> None:
        with _signal_handlers(lambda: None):
          pass

      asyncio.run(scenario())
      # The loop's handlers were removed and the caller's own handlers are back in place; asserted
      # before the signals are sent, so a broken restore fails the test instead of the process.
      # Both installed signals are asserted: a regression on either would leave it at SIG_DFL and
      # terminate an embedding process.
      self.assertIs(signal.getsignal(signal.SIGTERM), custom)
      self.assertIs(signal.getsignal(signal.SIGINT), custom)
      os.kill(os.getpid(), signal.SIGTERM)
      os.kill(os.getpid(), signal.SIGINT)
      self.assertEqual(received, [signal.SIGTERM, signal.SIGINT])
    finally:
      signal.signal(signal.SIGTERM, previous_term)
      signal.signal(signal.SIGINT, previous_int)

  def test_signal_handlers_leave_a_loop_managed_signal_to_its_owner(self) -> None:
    """A signal the running loop already manages belongs to the embedding owner (m2).

    Installing the composition's handler over a loop-level owner would drop the owner's callback
    (``add_signal_handler`` overwrites the loop's entry) and leave the signal a no-op after the
    restore (``getsignal`` only sees asyncio's internal noop). The helper must skip such a signal
    entirely: the owner's handler keeps firing during the composed run, the composition's graceful
    stop for it is the owner's responsibility (``request_stop`` from its own handler), and the
    signals the loop did not manage are still installed and restored.
    """
    owner_calls: list[int] = []
    stop_requests: list[int] = []

    async def scenario() -> None:
      loop = asyncio.get_running_loop()
      loop.add_signal_handler(signal.SIGTERM, lambda: owner_calls.append(signal.SIGTERM))
      try:
        with _signal_handlers(lambda: stop_requests.append(1)):
          # The loop-managed owner keeps receiving its signal inside the composed run, and the
          # composition installed nothing for it.
          os.kill(os.getpid(), signal.SIGTERM)
          for _ in range(500):
            await asyncio.sleep(0.01)
            if owner_calls:
              break
          self.assertEqual(owner_calls, [signal.SIGTERM])
          self.assertEqual(stop_requests, [])
          # The signal the loop did not manage is still the composition's: SIGINT requests the stop.
          os.kill(os.getpid(), signal.SIGINT)
          for _ in range(500):
            await asyncio.sleep(0.01)
            if stop_requests:
              break
          self.assertEqual(stop_requests, [1])
      finally:
        loop.remove_signal_handler(signal.SIGTERM)

    asyncio.run(scenario())
    # The restore left the platform default exactly where the owner's removal put it: nothing the
    # composition installed for the loop-managed signal survives the context.
    self.assertEqual(signal.getsignal(signal.SIGTERM), signal.SIG_DFL)

  def test_signal_handling_degrades_outside_the_main_thread(self) -> None:
    """Loop signal handling needs the main thread; the helper degrades instead of failing.

    White-box test of the composition root's own helper (AGENTS.md, module boundaries): a worker
    thread's loop refuses signal handlers, and the context manager must still yield.
    """
    yielded = threading.Event()

    def runner() -> None:
      async def scenario() -> None:
        # pyright: ignore[reportPrivateUsage] - white-box test, see the docstring
        with _signal_handlers(lambda: None):
          yielded.set()

      asyncio.run(scenario())

    thread = threading.Thread(target=runner)
    thread.start()
    thread.join(5.0)
    self.assertFalse(thread.is_alive(), "the signal-handler helper wedged outside the main thread")
    self.assertTrue(yielded.is_set())


def _cleanup_tree(path: Path) -> None:
  """Remove a temporary tree a test created; missing trees are fine for cleanup."""
  shutil.rmtree(path, ignore_errors=True)


class RunBridgeExitCodeTest(unittest.IsolatedAsyncioTestCase):
  """``run_bridge`` maps the fatal coordinator outcomes onto the non-zero process exit code."""

  async def asyncSetUp(self) -> None:
    self._config_dir = tempfile.mkdtemp()
    self.addCleanup(_cleanup_tree, Path(self._config_dir))
    self._storage_dir = Path(tempfile.mkdtemp()) / "omemo"
    self.addCleanup(_cleanup_tree, self._storage_dir.parent)
    self._port = _free_port()
    self._config_path = Path(self._config_dir) / "config.toml"
    _write_composition_config(self._storage_dir, self._config_path, self._port)
    self._xmpp_cls = cast("MagicMock", create_autospec(XmppClient))
    self._xmpp_cls.return_value.connect.return_value = _session(_epoch())
    self._nats_cls = cast("MagicMock", create_autospec(NatsConnection))
    self._nats_cls.return_value.validate_expected_stream.return_value = StreamValidationOutcome.valid()
    self._nats_cls.return_value.publish_once.return_value = _confirmed_attempt()
    self._nats_cls.return_value.wait_publishable.return_value = None

  async def _run(self) -> int:
    # Same seam justification as MainEntryPointTest: the composition root sits above both
    # wrapper seams, and no broker or XMPP server can run hermetically inside a unit test.
    with (
      mock.patch.dict(os.environ, {"XAB_CONFIG": str(self._config_path)}),
      mock.patch("xmpp_api_bridge.main.XmppClient", self._xmpp_cls),
      mock.patch("xmpp_api_bridge.main.NatsConnection", self._nats_cls),
    ):
      return await run_bridge(load_config())

  async def _run_and_stop_on_latch(self) -> int:
    """Run ``run_bridge`` with the class mocks and stop it once a terminal latch is set.

    The coordinator is captured through the ``compose`` seam (the same seam the integration tests
    use), because the latch is only observable on the composed coordinator; the white-box reach
    into its status owner reads the latch the way the probe layer reads the snapshot.
    """
    captured: list[ApplicationCoordinator] = []

    def capturing_compose(parsed: BridgeConfig) -> ApplicationCoordinator:
      coordinator = default_compose(parsed)
      captured.append(coordinator)
      return coordinator

    with (
      mock.patch.dict(os.environ, {"XAB_CONFIG": str(self._config_path)}),
      mock.patch("xmpp_api_bridge.main.XmppClient", self._xmpp_cls),
      mock.patch("xmpp_api_bridge.main.NatsConnection", self._nats_cls),
    ):
      task = asyncio.create_task(run_bridge(load_config(), compose=capturing_compose))
      deadline = asyncio.get_running_loop().time() + 5.0

      def latched() -> bool:
        coordinator = captured[0] if captured else None
        status = coordinator._status if coordinator is not None else None  # pyright: ignore[reportPrivateUsage] - white-box test
        return status is not None and status.snapshot().degraded_reason in (
          DegradedReason.INGESTION_DELIVERY_FAILURE,
          DegradedReason.STARTUP_FAILURE,
        )

      while not latched():
        self.assertLess(asyncio.get_running_loop().time(), deadline, "the run never latched a terminal failure")
        await asyncio.sleep(0.01)
      captured[0].request_stop()
      return await asyncio.wait_for(task, 10.0)

  async def test_a_stop_after_a_latched_terminal_failure_exits_non_zero(self) -> None:
    """A stop-request exit still reports a failure when the run latched a terminal reason.

    Either process-lifetime latch means recovery requires a new process (docs/40-Health-Probe.md,
    State Transitions), so the orchestrator's restart policy must see a non-zero exit even though
    the stop itself was graceful (main.py's module docstring, exit codes). The scenario latches
    ``INGESTION_DELIVERY_FAILURE`` through the first boundary's definitive rejection.
    """
    self._nats_cls.return_value.publish_once.return_value = _rejected_attempt()
    self.assertEqual(await self._run_and_stop_on_latch(), 1)
    # The terminal ingestion path disconnected the established session before the stop arrived.
    self._xmpp_cls.return_value.disconnect.assert_awaited()
    self._nats_cls.return_value.close.assert_awaited()
    self.assertTrue(await _refused(self._port))
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(self._storage_dir)))
    await storage.close()

  async def test_a_stop_after_a_latched_startup_failure_exits_non_zero(self) -> None:
    """The ``STARTUP_FAILURE`` latch maps onto the non-zero exit the same way."""
    holder = await OmemoStorage.open(StorageConfig(state_dir=str(self._storage_dir)))
    try:
      self.assertEqual(await self._run_and_stop_on_latch(), 1)
    finally:
      await holder.close()
    # The failed startup released nothing of its own (it never got that far); the holder is the
    # only lock owner, and the composed run left no second process behind.
    self.assertTrue(await _refused(self._port))

  async def test_an_unexpected_startup_failure_exits_non_zero_after_the_full_shutdown(self) -> None:
    # The first boundary's publication crashes unexpectedly: a bug escape, not a typed verdict.
    self._nats_cls.return_value.publish_once.side_effect = RuntimeError("bug escape in the publication path")
    self.assertEqual(await self._run(), 1)
    self._xmpp_cls.return_value.disconnect.assert_awaited()
    self._nats_cls.return_value.close.assert_awaited()
    # The full shutdown released the listener and the storage lock for the next process.
    self.assertTrue(await _refused(self._port))
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(self._storage_dir)))
    await storage.close()

  async def test_a_fatal_bind_failure_exits_non_zero(self) -> None:
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
      blocker.bind(("127.0.0.1", self._port))
      blocker.listen(1)
      self.assertEqual(await self._run(), 1)
    finally:
      blocker.close()
    self._nats_cls.return_value.connect.assert_not_awaited()
    self.assertFalse(self._storage_dir.exists(), "the storage was opened despite the fatal bind failure")

  async def test_a_cancelled_run_bridge_releases_every_started_stage(self) -> None:
    """Cancelling run_bridge runs the uniform shutdown and still propagates the cancellation.

    The composition root owns the process boundary: a caller's cancellation (an embedding timeout,
    a test harness) must not leave the probe listener bound and the OMEMO lock held with no owner.
    The coordinator's own run keeps its started-stage cleanup contract; the composition root closes
    the stages before propagating.
    """
    entered = asyncio.Event()

    async def blocking_connect() -> None:
      entered.set()
      await asyncio.Event().wait()  # never set: models the pinned-policy retry wait

    self._nats_cls.return_value.connect.side_effect = blocking_connect
    task = asyncio.create_task(self._run())
    deadline = asyncio.get_running_loop().time() + 5.0
    while not entered.is_set():
      self.assertLess(asyncio.get_running_loop().time(), deadline, "the NATS connect stage was never reached")
      await asyncio.sleep(0.01)
    task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await task
    # The uniform shutdown ran: the listener is gone and the storage lock is free again.
    self.assertTrue(await _refused(self._port))
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(self._storage_dir)))
    await storage.close()
    await assert_quiescent(self)

  async def test_a_cancelled_run_bridge_keeps_its_cancellation_over_a_drain_bug_escape(self) -> None:
    """A cancelled run_bridge keeps its cancellation even when the shutdown hits a fatal bug.

    The drain can die with an unexpected exception while a cancelled run is being released: the
    shutdown's final check then raises the typed fatal error (application.py, bug escapes). That
    failure is logged for the operator but must not replace the caller's cancellation — the full
    sequence completed either way (main.py's cancellation contract); a bare re-raise in a
    ``finally`` would surface the fatal error instead and drop the cancellation.
    """
    entered = asyncio.Event()
    parked = asyncio.Event()
    calls = {"count": 0}

    async def publish_side_effect(**_kwargs: object) -> wire.PublishAttempt:
      calls["count"] += 1
      if calls["count"] == 1:
        return _confirmed_attempt()
      entered.set()
      raise RuntimeError("bug escape in the publication path")

    self._nats_cls.return_value.publish_once.side_effect = publish_side_effect

    async def parking_disconnect() -> None:
      # Only the first shutdown parks: the cancelled run's interrupted stop() is interrupted here,
      # while the handler's re-run must return immediately so the final check can classify the
      # dead drain.
      if parked.is_set():
        return
      parked.set()
      await asyncio.Event().wait()  # never set: the test's cancellation interrupts this shutdown

    self._xmpp_cls.return_value.disconnect.side_effect = parking_disconnect
    task = asyncio.create_task(self._run())
    try:
      deadline = asyncio.get_running_loop().time() + 5.0
      while self._nats_cls.return_value.publish_once.await_count < 1:
        self.assertLess(asyncio.get_running_loop().time(), deadline, "the first boundary was never published")
        await asyncio.sleep(0.01)
      callback = self._xmpp_cls.call_args.kwargs["on_stream_transition"]
      callback(StreamTransition(state=ConnectionState.DISCONNECTED, reason="transport lost", recovery_scheduled=True))
      await asyncio.wait_for(entered.wait(), 5.0)  # the drain died with the bug escape
      await asyncio.wait_for(parked.wait(), 5.0)  # the run's own shutdown is parked at the disconnect
      with self.assertLogs("xmpp_api_bridge.main", level="ERROR") as captured:
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
          await task
      self.assertTrue(
        any("fatal application failure while releasing a cancelled run" in line for line in captured.output),
        captured.output,
      )
    finally:
      if not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
          await task
    # The uniform shutdown ran inside the cancelled handler before the cancellation propagated.
    self.assertTrue(await _refused(self._port))
    storage = await OmemoStorage.open(StorageConfig(state_dir=str(self._storage_dir)))
    await storage.close()
    await assert_quiescent(self)
