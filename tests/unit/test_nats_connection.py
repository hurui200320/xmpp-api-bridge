"""Unit tests for the NATS connection wrapper (nats_io.connection).

A real broker cannot run hermetically in the unit suite, so the tests substitute the module's declared
nats-py seam (the ``wire`` module) with an autospec'd stand-in and drive the connection callbacks exactly
the way nats-py delivers them: the callbacks captured by the seam are awaited on the event loop. The
runtime status is observed through its public snapshot with the two milestones owned by other components
(and the RPC installation owned by a later slice) pre-set, so the tests see the effects of this wrapper's
reporting in isolation. The real-client behavior, including transport loss and reconnection, is covered
by the integration tests.
"""

import asyncio
import time
import unittest
from collections.abc import Awaitable, Callable
from typing import cast
from unittest import mock
from unittest.mock import MagicMock, create_autospec

from nats.aio.client import Client
from nats.errors import ConnectionReconnectingError
from nats.errors import Error as NatsError
from pydantic import SecretStr

from xmpp_api_bridge.config import NatsConfig
from xmpp_api_bridge.nats_io import connection as connection_module
from xmpp_api_bridge.nats_io import wire
from xmpp_api_bridge.nats_io.connection import NatsConnection
from xmpp_api_bridge.nats_io.validation import StreamFacts, ValidationFailureReason
from xmpp_api_bridge.runtime_status import DegradedReason, RuntimeStatus

_BRIDGE_ID = "bridge-test"
_STREAM = "bridge-test-events"
_PATTERN = "xmpp.v1.event.bridge-test.>"
_SERVERS = ("nats://localhost:4222",)
_VALID_FACTS = StreamFacts(name=_STREAM, subjects=(_PATTERN,), retention="limits", storage="file")
# The name the wrapper gives its self-spawned revalidation tasks; tests join them by name.
_REVALIDATION_TASK_NAME = "nats-stream-revalidation"


def _stub_wire() -> MagicMock:
  """An autospec'd stand-in for the wire module, this wrapper's declared nats-py seam (AGENTS.md).

  ``InspectionError`` keeps its real class object because the wrapper names it in an except clause,
  which requires a genuine exception class even on a stand-in.
  """
  stub = cast("MagicMock", create_autospec(wire, spec_set=True))
  stub.InspectionError = wire.InspectionError
  stub.Client = wire.Client
  return stub


def _config() -> NatsConfig:
  return NatsConfig(servers=_SERVERS, user="bridge", password=SecretStr("pw"), expected_stream=_STREAM)


class NatsConnectionTest(unittest.IsolatedAsyncioTestCase):
  """Shared plumbing: a real RuntimeStatus with the non-NATS-owned conditions isolated for this wrapper."""

  async def asyncSetUp(self) -> None:
    self.status = RuntimeStatus()
    # This slice owns only the transport and stream-validation conditions; the storage and first-boundary
    # milestones belong to other components and the RPC installation to a later slice, so all three are
    # pre-set to isolate the reporting under test here.
    self.status.mark_storage_ready()
    self.status.mark_first_boundary_confirmed()
    self.status.set_rpc_subscriptions_installed(True)
    self.stub = _stub_wire()
    patcher = mock.patch.object(connection_module, "wire", self.stub)
    patcher.start()
    self.addCleanup(patcher.stop)
    self.conn = NatsConnection(_config(), _BRIDGE_ID, self.status)
    self.client = MagicMock(spec=Client)
    self.stub.connect.return_value = self.client

  def _callbacks(self) -> dict[str, Callable[..., Awaitable[None]]]:
    """The callbacks the wrapper registered with wire.connect, exactly as nats-py would hold them."""
    await_args = self.stub.connect.await_args
    assert await_args is not None, "wire.connect was never awaited"
    return dict(await_args.kwargs)

  def _snapshot_reason(self) -> DegradedReason | None:
    return self.status.snapshot().degraded_reason

  async def _wait_until(self, predicate: Callable[[], bool], description: str) -> None:
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
      if predicate():
        return
      await asyncio.sleep(0.01)
    self.fail(f"{description} not reached within 5s")

  async def _wait_for_revalidation_to_finish(self) -> None:
    await self._wait_until(
      lambda: not any(task.get_name() == _REVALIDATION_TASK_NAME for task in asyncio.all_tasks()),
      "the revalidation task to finish",
    )

  async def _connect_and_validate(self) -> None:
    self.stub.inspect_stream.return_value = _VALID_FACTS
    await self.conn.connect()
    outcome = await self.conn.validate_expected_stream()
    self.assertTrue(outcome.ok)
    self.assertIsNone(self._snapshot_reason())


class ConnectTest(NatsConnectionTest):
  async def test_connect_registers_observers_and_reports_the_transport(self) -> None:
    await self.conn.connect()
    # The observer wiring is proven behaviorally: the registered disconnect callback drives the reporting.
    await self._callbacks()["disconnected_cb"]()
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_connect_failure_propagates_without_reporting_and_allows_a_retry(self) -> None:
    # Under the pinned policy nats-py retries inside connect(), so a propagating failure is a non-retried
    # handshake error or caller cancellation; either way nothing was connected and a retry stays possible.
    self.stub.connect.side_effect = NatsError("handshake aborted")
    with self.assertRaises(NatsError):
      await self.conn.connect()
    # The transport was never reported available, so the readiness reason stays in the NATS group.
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)
    self.stub.connect.side_effect = None
    await self._connect_and_validate()
    self.assertIsNone(self._snapshot_reason())

  async def test_startup_connection_errors_are_logged_without_reporting(self) -> None:
    # nats-py retries the initial connect through error_cb; a warning is how an operator sees why startup
    # is still waiting, and the runtime status stays untouched.
    async def failing_connect(
      config: NatsConfig,
      *,
      error_cb: Callable[[Exception], Awaitable[None]],
      disconnected_cb: Callable[[], Awaitable[None]],
      reconnected_cb: Callable[[], Awaitable[None]],
      closed_cb: Callable[[], Awaitable[None]],
    ) -> Client:
      await error_cb(NatsError("no route to server"))
      raise NatsError("handshake aborted")

    self.stub.connect.side_effect = failing_connect
    with self.assertLogs("xmpp_api_bridge.nats_io.connection", level="WARNING") as captured:
      with self.assertRaises(NatsError):
        await self.conn.connect()
    self.assertTrue(any("no route to server" in line for line in captured.output), captured.output)
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_failed_handshake_cannot_report_through_its_callbacks(self) -> None:
    # nats-py may deliver connection callbacks during a retrying or aborted handshake; the wrapper must
    # stay inert for the runtime status until connect() has actually established the connection.
    delivered = asyncio.Event()

    async def failing_connect(
      config: NatsConfig,
      *,
      error_cb: Callable[[Exception], Awaitable[None]],
      disconnected_cb: Callable[[], Awaitable[None]],
      reconnected_cb: Callable[[], Awaitable[None]],
      closed_cb: Callable[[], Awaitable[None]],
    ) -> Client:
      await error_cb(RuntimeError("noise"))
      await disconnected_cb()
      await reconnected_cb()
      await closed_cb()
      delivered.set()
      raise NatsError("handshake rejected")

    self.stub.connect.side_effect = failing_connect
    with self.assertRaises(NatsError):
      await self.conn.connect()
    self.assertTrue(delivered.is_set())
    # None of the pre-connection noise reached the runtime status.
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_connect_is_single_use(self) -> None:
    await self.conn.connect()
    with self.assertRaises(RuntimeError):
      await self.conn.connect()

  async def test_connect_after_close_is_rejected(self) -> None:
    await self.conn.connect()
    await self.conn.close()
    with self.assertRaises(RuntimeError):
      await self.conn.connect()

  async def test_a_concurrent_connect_is_rejected_until_the_first_connect_settles(self) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def gated_connect(
      config: NatsConfig,
      *,
      error_cb: Callable[[Exception], Awaitable[None]],
      disconnected_cb: Callable[[], Awaitable[None]],
      reconnected_cb: Callable[[], Awaitable[None]],
      closed_cb: Callable[[], Awaitable[None]],
    ) -> Client:
      started.set()
      await release.wait()
      return self.client

    self.stub.connect.side_effect = gated_connect
    first = asyncio.create_task(self.conn.connect())
    await started.wait()
    with self.assertRaises(RuntimeError):
      await self.conn.connect()
    release.set()
    await first
    # The first connect completed and reported the transport; only the not-yet-run stream validation
    # keeps the readiness reason in the NATS group.
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_close_during_the_handshake_makes_connect_abandon_the_completed_client(self) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def gated_connect(
      config: NatsConfig,
      *,
      error_cb: Callable[[Exception], Awaitable[None]],
      disconnected_cb: Callable[[], Awaitable[None]],
      reconnected_cb: Callable[[], Awaitable[None]],
      closed_cb: Callable[[], Awaitable[None]],
    ) -> Client:
      started.set()
      await release.wait()
      return self.client

    self.stub.connect.side_effect = gated_connect
    connect_task = asyncio.create_task(self.conn.connect())
    await started.wait()
    await self.conn.close()
    release.set()
    await connect_task
    # The late client is closed instead of adopted: the transport is never reported available and no
    # nats-py task survives; the wrapper stays closed for validation and later connects.
    self.stub.close.assert_awaited_once_with(self.client)
    self.stub.drain.assert_not_awaited()
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)
    outcome = await self.conn.validate_expected_stream()
    self.assertEqual(outcome.reason, ValidationFailureReason.NOT_CONNECTED)
    self.stub.inspect_stream.assert_not_awaited()


class ValidateTest(NatsConnectionTest):
  async def test_a_valid_stream_is_reported_for_its_connection(self) -> None:
    await self._connect_and_validate()
    self.stub.inspect_stream.assert_awaited_once_with(self.client, _STREAM)

  async def test_a_missing_stream_is_reported_with_its_name(self) -> None:
    await self.conn.connect()
    self.stub.inspect_stream.return_value = None
    outcome = await self.conn.validate_expected_stream()
    self.assertFalse(outcome.ok)
    self.assertEqual(outcome.reason, ValidationFailureReason.MISSING)
    self.assertIn(_STREAM, outcome.detail)
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_stream_deviations_are_reported_with_their_reasons(self) -> None:
    await self.conn.connect()
    deviations: tuple[tuple[StreamFacts, ValidationFailureReason], ...] = (
      (
        StreamFacts(name=_STREAM, subjects=("other.>",), retention="limits", storage="file"),
        ValidationFailureReason.SUBJECT_MISMATCH,
      ),
      (
        StreamFacts(name=_STREAM, subjects=(_PATTERN,), retention="interest", storage="file"),
        ValidationFailureReason.UNSUPPORTED_RETENTION,
      ),
      (
        StreamFacts(name=_STREAM, subjects=(_PATTERN,), retention="limits", storage="memory"),
        ValidationFailureReason.UNSUPPORTED_STORAGE,
      ),
    )
    for facts, reason in deviations:
      with self.subTest(reason=reason):
        self.stub.inspect_stream.return_value = facts
        outcome = await self.conn.validate_expected_stream()
        self.assertFalse(outcome.ok)
        self.assertEqual(outcome.reason, reason)
        self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_an_inspection_error_is_reported_verbatim(self) -> None:
    await self.conn.connect()
    self.stub.inspect_stream.side_effect = wire.InspectionError(
      ValidationFailureReason.INSPECTION_UNAUTHORIZED, "unanswered request"
    )
    outcome = await self.conn.validate_expected_stream()
    self.assertFalse(outcome.ok)
    self.assertEqual(outcome.reason, ValidationFailureReason.INSPECTION_UNAUTHORIZED)
    self.assertEqual(outcome.detail, "unanswered request")
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_validation_without_a_connection_fails_without_reporting(self) -> None:
    outcome = await self.conn.validate_expected_stream()
    self.assertEqual(outcome.reason, ValidationFailureReason.NOT_CONNECTED)
    self.assertIn("not connected", outcome.detail)
    self.stub.inspect_stream.assert_not_awaited()

  async def test_validation_after_close_fails_without_reporting(self) -> None:
    await self.conn.connect()
    await self.conn.close()
    self.stub.inspect_stream.return_value = _VALID_FACTS
    outcome = await self.conn.validate_expected_stream()
    self.assertEqual(outcome.reason, ValidationFailureReason.NOT_CONNECTED)
    self.stub.inspect_stream.assert_not_awaited()

  async def test_a_validation_from_a_superseded_connection_is_not_reported(self) -> None:
    # A validation that outlives its own connection must not be reported after the replacement
    # connection's availability transition (docs/20-NATS-Producer.md): the dropped result leaves
    # readiness not-ready until the replacement connection's own validation lands.
    first_started = asyncio.Event()
    first_release = asyncio.Event()
    second_started = asyncio.Event()
    second_release = asyncio.Event()
    calls = {"count": 0}

    async def gated_inspect(client: Client, stream: str) -> StreamFacts | None:
      calls["count"] += 1
      if calls["count"] == 1:
        first_started.set()
        await first_release.wait()
      else:
        second_started.set()
        await second_release.wait()
      return _VALID_FACTS

    await self.conn.connect()
    self.stub.inspect_stream.side_effect = gated_inspect
    stale_task = asyncio.create_task(self.conn.validate_expected_stream())
    await first_started.wait()
    callbacks = self._callbacks()
    await callbacks["disconnected_cb"]()
    await callbacks["reconnected_cb"]()
    await second_started.wait()
    first_release.set()
    outcome = await stale_task
    self.assertTrue(outcome.ok)  # the stale inspection itself succeeded
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)  # but it was not reported
    second_release.set()
    await self._wait_for_revalidation_to_finish()
    # The replacement connection's own validation is what recovers readiness.
    self.assertIsNone(self._snapshot_reason())


class ConnectionObservationTest(NatsConnectionTest):
  async def test_a_disconnect_reports_the_loss_and_invalidates_validation(self) -> None:
    await self._connect_and_validate()
    await self._callbacks()["disconnected_cb"]()
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_reconnect_reports_restoration_and_revalidates_itself(self) -> None:
    await self._connect_and_validate()
    callbacks = self._callbacks()
    await callbacks["disconnected_cb"]()
    await callbacks["reconnected_cb"]()
    # Nobody external can drive the revalidation after a reconnect, so the wrapper does it itself.
    await self._wait_for_revalidation_to_finish()
    self.assertEqual(self.stub.inspect_stream.await_count, 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_a_failed_revalidation_keeps_readiness_withdrawn(self) -> None:
    await self.conn.connect()
    self.stub.inspect_stream.return_value = None
    await self._callbacks()["reconnected_cb"]()
    await self._wait_for_revalidation_to_finish()
    # The transport is back, but this connection has no validated stream.
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_failed_revalidation_is_logged_exactly_once(self) -> None:
    # The failure log has a single home: validate_expected_stream logs a reported failure for the current
    # connection, and the revalidation task adds no second log for the same outcome (see its docstring).
    await self.conn.connect()
    self.stub.inspect_stream.return_value = None
    with self.assertLogs("xmpp_api_bridge.nats_io.connection", level="ERROR") as captured:
      await self._callbacks()["reconnected_cb"]()
      await self._wait_for_revalidation_to_finish()
    self.assertEqual(len([line for line in captured.output if "Expected stream validation failed" in line]), 1)
    self.assertEqual([line for line in captured.output if "revalidation failed after reconnection" in line], [])
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_crashing_revalidation_is_logged_and_does_not_raise(self) -> None:
    await self.conn.connect()

    async def crashing_inspect(client: Client, stream: str) -> StreamFacts | None:
      raise RuntimeError("validation bug")

    self.stub.inspect_stream.side_effect = crashing_inspect
    await self._callbacks()["reconnected_cb"]()
    await self._wait_for_revalidation_to_finish()
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_superseded_revalidation_is_never_logged_as_a_success(self) -> None:
    # A revalidation overtaken by another connection transition must not claim a result for a connection
    # that was already replaced: its discard is debug-visible only, and the revalidated success line
    # appears exactly once, for the validation of the current connection.
    first_started = asyncio.Event()
    first_release = asyncio.Event()
    second_started = asyncio.Event()
    second_release = asyncio.Event()
    calls = {"count": 0}

    async def gated_inspect(client: Client, stream: str) -> StreamFacts | None:
      calls["count"] += 1
      if calls["count"] == 1:
        first_started.set()
        await first_release.wait()
      else:
        second_started.set()
        await second_release.wait()
      return _VALID_FACTS

    await self.conn.connect()
    self.stub.inspect_stream.side_effect = gated_inspect
    callbacks = self._callbacks()
    await callbacks["disconnected_cb"]()
    await callbacks["reconnected_cb"]()
    await first_started.wait()
    running = [task for task in asyncio.all_tasks() if task.get_name() == _REVALIDATION_TASK_NAME and not task.done()]
    self.assertEqual(len(running), 1)
    first_task = running[0]
    await callbacks["disconnected_cb"]()
    await callbacks["reconnected_cb"]()
    await second_started.wait()
    with self.assertLogs("xmpp_api_bridge.nats_io.connection", level="DEBUG") as captured:
      first_release.set()
      await first_task
      second_release.set()
      await self._wait_for_revalidation_to_finish()
    self.assertEqual(len([line for line in captured.output if "revalidated after reconnection" in line]), 1)
    self.assertEqual(
      len([line for line in captured.output if "Discarded a post-reconnect stream validation" in line]), 1
    )
    self.assertIsNone(self._snapshot_reason())

  async def test_an_unexpected_close_reports_the_loss(self) -> None:
    await self._connect_and_validate()
    await self._callbacks()["closed_cb"]()
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_connection_errors_are_log_only(self) -> None:
    await self._connect_and_validate()
    await self._callbacks()["error_cb"](RuntimeError("permissions violation"))
    self.assertIsNone(self._snapshot_reason())


class CloseTest(NatsConnectionTest):
  async def test_close_drains_and_stops_reporting(self) -> None:
    await self._connect_and_validate()
    await self.conn.close()
    self.stub.drain.assert_awaited_once_with(self.client)
    self.stub.close.assert_not_awaited()  # the drain closed the client; no fallback needed
    # Closing never reports a transport transition; the shutdown state owns readiness from here.
    self.assertIsNone(self._snapshot_reason())
    # The callbacks are inert after close began, including a close-time disconnect.
    callbacks = self._callbacks()
    await callbacks["disconnected_cb"]()
    await callbacks["reconnected_cb"]()
    await callbacks["closed_cb"]()
    await callbacks["error_cb"](RuntimeError("noise"))
    self.assertIsNone(self._snapshot_reason())

  async def test_close_joins_a_pending_revalidation(self) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def gated_inspect(client: Client, stream: str) -> StreamFacts | None:
      started.set()
      await release.wait()
      return _VALID_FACTS

    await self.conn.connect()
    self.stub.inspect_stream.side_effect = gated_inspect
    await self._callbacks()["reconnected_cb"]()
    await started.wait()
    await self.conn.close()
    # The gated validation was cancelled and joined, and the drain closed the client.
    await self._wait_for_revalidation_to_finish()
    self.stub.drain.assert_awaited_once_with(self.client)
    self.stub.close.assert_not_awaited()

  async def test_close_falls_back_to_immediate_close_when_the_client_is_reconnecting(self) -> None:
    # nats-py's drain raises immediately while the client is reconnecting mid-outage.
    await self.conn.connect()
    self.stub.drain.side_effect = ConnectionReconnectingError()
    await self.conn.close()
    self.stub.drain.assert_awaited_once_with(self.client)
    self.stub.close.assert_awaited_once_with(self.client)

  async def test_close_falls_back_to_immediate_close_when_the_drain_times_out(self) -> None:
    async def hanging_drain(client: Client) -> None:
      await asyncio.Event().wait()  # never set: the drain hangs until close's drain bound cancels it

    await self.conn.connect()
    self.stub.drain.side_effect = hanging_drain
    # Accelerate only the documented drain bound; the fallback path itself is what is under test.
    with mock.patch.object(connection_module, "_DRAIN_TIMEOUT_SECONDS", 0.05):
      await self.conn.close()
    # The cancelled drain must not leave the fallback undone: the client is closed immediately.
    self.stub.close.assert_awaited_once_with(self.client)

  async def test_a_cancelled_close_still_closes_the_client_and_reraises(self) -> None:
    # A caller abandoning shutdown must not leave nats-py tasks behind either: the fallback closes the
    # client before the cancellation propagates.
    started = asyncio.Event()

    async def hanging_drain(client: Client) -> None:
      started.set()
      await asyncio.Event().wait()  # never set: the cancellation of close() is what ends this await

    await self.conn.connect()
    self.stub.drain.side_effect = hanging_drain
    close_task = asyncio.create_task(self.conn.close())
    await started.wait()
    close_task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await close_task
    self.stub.close.assert_awaited_once_with(self.client)

  async def test_close_without_a_connection_is_inert(self) -> None:
    await self.conn.close()
    self.stub.drain.assert_not_awaited()
    self.stub.close.assert_not_awaited()

  async def test_close_is_idempotent(self) -> None:
    await self.conn.connect()
    await self.conn.close()
    await self.conn.close()
    self.stub.drain.assert_awaited_once_with(self.client)


if __name__ == "__main__":
  unittest.main()
