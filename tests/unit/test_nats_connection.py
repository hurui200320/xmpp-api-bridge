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
# The names the wrapper gives its self-spawned tasks; tests join them by name.
_REVALIDATION_TASK_NAME = "nats-stream-revalidation"
_REBUILD_TASK_NAME = "nats-client-rebuild"


def _stub_wire() -> MagicMock:
  """An autospec'd stand-in for the wire module, this wrapper's declared nats-py seam (AGENTS.md).

  ``InspectionError`` keeps its real class object because the wrapper names it in an except clause,
  which requires a genuine exception class even on a stand-in. ``is_reconnecting`` defaults to False:
  a healthy client, until a test models the dead-reconnection signature.
  """
  stub = cast("MagicMock", create_autospec(wire, spec_set=True))
  stub.InspectionError = wire.InspectionError
  stub.Client = wire.Client
  # The publish result types keep their real class objects too: the wrapper constructs a
  # PublishAttempt in publish_once's no-client branch, and tests assert on its typed outcome.
  stub.PublishAttempt = wire.PublishAttempt
  stub.PublishAttemptOutcome = wire.PublishAttemptOutcome
  stub.is_reconnecting.return_value = False
  # A healthy client by default; the rebuild's adoption check consults this (see _rebuild), and the
  # tests that model a client closed at adoption time override it.
  stub.is_closed.return_value = False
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

  async def asyncTearDown(self) -> None:
    # close() is idempotent and inert without a connection; it joins the wrapper's own tasks
    # (revalidations, watchdog, rebuild) so no task outlives the test (AGENTS.md, coverage rules).
    await self.conn.close()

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

  async def _wait_for_rebuild_to_finish(self) -> None:
    await self._wait_until(
      lambda: not any(task.get_name() == _REBUILD_TASK_NAME for task in asyncio.all_tasks()),
      "the rebuild task to finish",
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
    # The seam classifies the verdict into its typed error (wire.NatsConnectError), so that is what the
    # wrapper's caller sees.
    self.stub.connect.side_effect = wire.NatsConnectError("handshake aborted")
    with self.assertRaises(wire.NatsConnectError):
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
      raise wire.NatsConnectError("handshake aborted")

    self.stub.connect.side_effect = failing_connect
    with self.assertLogs("xmpp_api_bridge.nats_io.connection", level="WARNING") as captured:
      with self.assertRaises(wire.NatsConnectError):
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
      raise wire.NatsConnectError("handshake rejected")

    self.stub.connect.side_effect = failing_connect
    with self.assertRaises(wire.NatsConnectError):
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
    # Wait for the first attempt's report only: the retrying task keeps re-attempting in the
    # background and is joined by close() (module docstring).
    await self._wait_until(lambda: self.stub.inspect_stream.await_count >= 1, "the first revalidation attempt")
    # The transport is back, but this connection has no validated stream.
    self.assertIs(self._snapshot_reason(), DegradedReason.NATS_UNAVAILABLE)

  async def test_a_failed_revalidation_is_retried_until_it_succeeds_and_logged_once_each(self) -> None:
    # The failure log has a single home: validate_expected_stream logs each reported failure for the
    # current connection, and the retrying task adds no second log for any attempt (see its docstring).
    # Two failed attempts keep readiness withdrawn, and the third attempt's success recovers it
    # without any further transport transition (docs/20-NATS-Producer.md, Publication Failure,
    # Readiness, and Recovery).
    await self.conn.connect()
    self.stub.inspect_stream.side_effect = [None, None, _VALID_FACTS]
    with mock.patch.object(connection_module, "_REVALIDATION_RETRY_DELAY_SECONDS", 0.01):
      with self.assertLogs("xmpp_api_bridge.nats_io.connection", level="ERROR") as captured:
        await self._callbacks()["reconnected_cb"]()
        await self._wait_for_revalidation_to_finish()
    self.assertEqual(len([line for line in captured.output if "Expected stream validation failed" in line]), 2)
    self.assertEqual([line for line in captured.output if "revalidation failed" in line], [])
    self.assertEqual(self.stub.inspect_stream.await_count, 3)
    self.assertIsNone(self._snapshot_reason())

  async def test_a_crashing_revalidation_is_logged_and_retried(self) -> None:
    await self.conn.connect()
    calls = {"count": 0}

    async def crashing_then_valid(client: Client, stream: str) -> StreamFacts | None:
      calls["count"] += 1
      if calls["count"] == 1:
        raise RuntimeError("validation bug")
      return _VALID_FACTS

    self.stub.inspect_stream.side_effect = crashing_then_valid
    with mock.patch.object(connection_module, "_REVALIDATION_RETRY_DELAY_SECONDS", 0.01):
      with self.assertLogs("xmpp_api_bridge.nats_io.connection", level="ERROR") as captured:
        await self._callbacks()["reconnected_cb"]()
        await self._wait_for_revalidation_to_finish()
    self.assertEqual(len([line for line in captured.output if "revalidation crashed" in line]), 1)
    self.assertIsNone(self._snapshot_reason())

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
    self.assertEqual(len([line for line in captured.output if "revalidated on connection generation" in line]), 1)
    self.assertEqual(
      len([line for line in captured.output if "Discarded a stream validation from connection generation" in line]), 1
    )
    self.assertIsNone(self._snapshot_reason())

  async def test_a_retrying_revalidation_is_superseded_by_a_newer_transition(self) -> None:
    # A revalidation retrying a failed attempt ends as soon as another transition supersedes its
    # connection, without a further attempt: the replacement connection's own revalidation task
    # carries recovery, and the superseded result is never reported (module docstring).
    await self.conn.connect()
    first_started = asyncio.Event()
    first_release = asyncio.Event()
    calls = {"count": 0}

    async def failing_once_then_valid(client: Client, stream: str) -> StreamFacts | None:
      calls["count"] += 1
      if calls["count"] == 1:
        first_started.set()
        await first_release.wait()
        return None  # missing stream: the first attempt fails
      return _VALID_FACTS

    self.stub.inspect_stream.side_effect = failing_once_then_valid
    with mock.patch.object(connection_module, "_REVALIDATION_RETRY_DELAY_SECONDS", 0.01):
      callbacks = self._callbacks()
      await callbacks["reconnected_cb"]()
      await first_started.wait()
      await callbacks["disconnected_cb"]()
      await callbacks["reconnected_cb"]()
      first_release.set()
      await self._wait_for_revalidation_to_finish()
    # The superseded task made no second attempt; the replacement connection's single attempt succeeded.
    self.assertEqual(self.stub.inspect_stream.await_count, 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_an_unexpected_close_triggers_a_rebuild_and_recovery(self) -> None:
    await self._connect_and_validate()
    await self._callbacks()["closed_cb"]()
    # The closed client is replaced by a fresh one, whose validation runs in the shared revalidation
    # task for its own generation and restores readiness (docs/20-NATS-Producer.md, Publication
    # Failure, Readiness, and Recovery).
    await self._wait_for_rebuild_to_finish()
    await self._wait_for_revalidation_to_finish()
    self.assertEqual(self.stub.connect.await_count, 2)
    self.assertEqual(self.stub.inspect_stream.await_count, 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_connection_errors_are_log_only(self) -> None:
    await self._connect_and_validate()
    await self._callbacks()["error_cb"](RuntimeError("permissions violation"))
    self.assertIsNone(self._snapshot_reason())


class PublicationGateTest(NatsConnectionTest):
  """The publication gate follows the validation lifecycle of the current connection."""

  async def test_the_gate_opens_after_a_successful_validation(self) -> None:
    await self._connect_and_validate()
    await asyncio.wait_for(self.conn.wait_publishable(), timeout=1.0)

  async def test_the_gate_stays_closed_until_the_stream_is_validated(self) -> None:
    await self.conn.connect()
    with self.assertRaises(asyncio.TimeoutError):
      await asyncio.wait_for(self.conn.wait_publishable(), timeout=0.05)

  async def test_a_disconnect_closes_the_gate_until_fresh_validation(self) -> None:
    await self._connect_and_validate()
    callbacks = self._callbacks()
    await callbacks["disconnected_cb"]()
    with self.assertRaises(asyncio.TimeoutError):
      await asyncio.wait_for(self.conn.wait_publishable(), timeout=0.05)
    await callbacks["reconnected_cb"]()
    await self._wait_for_revalidation_to_finish()
    await asyncio.wait_for(self.conn.wait_publishable(), timeout=1.0)

  async def test_a_failed_validation_keeps_the_gate_closed(self) -> None:
    await self.conn.connect()
    self.stub.inspect_stream.return_value = None
    outcome = await self.conn.validate_expected_stream()
    self.assertFalse(outcome.ok)
    with self.assertRaises(asyncio.TimeoutError):
      await asyncio.wait_for(self.conn.wait_publishable(), timeout=0.05)


class RebuildTest(NatsConnectionTest):
  """Client-internal unrecoverable states are replaced by a fresh client (module docstring)."""

  async def test_an_unexpected_close_is_rebuilt_and_revalidated(self) -> None:
    await self._connect_and_validate()
    await self._callbacks()["closed_cb"]()
    await self._wait_for_rebuild_to_finish()
    await self._wait_for_revalidation_to_finish()
    # The fresh client is connected, the stream revalidated for it, readiness restored.
    self.assertEqual(self.stub.connect.await_count, 2)
    self.assertEqual(self.stub.inspect_stream.await_count, 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_a_rebuild_adopting_an_already_closed_client_starts_a_replacement(self) -> None:
    # The adoption window: a fresh client can reach CLOSED while the rebuild is still retiring the old
    # one — its close-time callbacks are inert on the detached wrapper (see _rebuild), so nothing else
    # reports the loss or triggers a rebuild. The completed rebuild must notice the closed client and
    # start the replacement itself (docs/20-NATS-Producer.md, Publication Failure, Readiness, and
    # Recovery); otherwise the wrapper would hold a dead client with the publication gate closed and
    # no nats-py callback left to recover from.
    await self._connect_and_validate()
    closed = MagicMock(spec=Client)
    healthy = MagicMock(spec=Client)
    self.stub.connect.side_effect = [closed, healthy]
    # The first consult is the completed rebuild checking its adopted client, the second the
    # replacement rebuild checking the healthy one; no other code path calls wire.is_closed.
    self.stub.is_closed.side_effect = [True, False]
    await self._callbacks()["closed_cb"]()
    await self._wait_until(lambda: self.stub.connect.await_count == 3, "the replacement rebuild to connect")
    await self._wait_for_rebuild_to_finish()
    await self._wait_for_revalidation_to_finish()
    self.assertEqual(self.stub.connect.await_count, 3)
    self.assertEqual(self.stub.inspect_stream.await_count, 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_the_rebuilt_client_is_what_the_wrapper_uses_afterwards(self) -> None:
    await self._connect_and_validate()
    fresh_client = MagicMock(spec=Client)
    self.stub.connect.return_value = fresh_client
    await self._callbacks()["closed_cb"]()
    await self._wait_for_rebuild_to_finish()
    await self._wait_for_revalidation_to_finish()
    # The wrapper adopts the fresh client for publication attempts and stops touching the dead one.
    await self.conn.publish_once(subject="s", payload=b"p", message_id="m", timeout=1.0)
    self.stub.publish.assert_awaited_once()
    self.assertIs(self.stub.publish.await_args.args[0], fresh_client)
    self.stub.close.assert_any_await(self.client)  # the replaced client was closed best-effort

  async def test_a_failing_rebuild_connect_is_retried_until_it_succeeds(self) -> None:
    await self._connect_and_validate()
    attempts = {"count": 0}
    settled_client = self.stub.connect.return_value

    async def failing_then_ok(
      config: NatsConfig,
      *,
      error_cb: Callable[[Exception], Awaitable[None]],
      disconnected_cb: Callable[[], Awaitable[None]],
      reconnected_cb: Callable[[], Awaitable[None]],
      closed_cb: Callable[[], Awaitable[None]],
    ) -> Client:
      attempts["count"] += 1
      if attempts["count"] == 1:
        raise wire.NatsConnectError("handshake aborted")
      return settled_client

    self.stub.connect.side_effect = failing_then_ok
    with mock.patch.object(connection_module, "_REBUILD_RETRY_DELAY_SECONDS", 0.01):
      await self._callbacks()["closed_cb"]()
      await self._wait_for_rebuild_to_finish()
    await self._wait_for_revalidation_to_finish()
    self.assertEqual(attempts["count"], 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_the_watchdog_rebuilds_a_silently_dead_reconnection(self) -> None:
    # Model the killed-reconnection signature (nats-py 2.17: a handshake PermissionError raises out
    # of the reconnection task with no callback and no client shutdown): the client sits RECONNECTING
    # and no callback fires anymore. The watchdog bounds are accelerated before connect(), so the
    # task's own sleep uses them; the wrapper must replace the client on its own.
    self.stub.is_reconnecting.return_value = True
    with (
      mock.patch.object(connection_module, "_WATCHDOG_INTERVAL_SECONDS", 0.01),
      mock.patch.object(connection_module, "_RECONNECT_DEAD_WINDOW_SECONDS", 0.1),
    ):
      await self._connect_and_validate()
      await self._callbacks()["disconnected_cb"]()
      await self._wait_until(lambda: self.stub.connect.await_count == 2, "the watchdog-triggered rebuild to connect")
      # The rebuild has connected the replacement: stop modeling the dead-reconnection signature so
      # the accelerated watchdog cannot re-trigger while the test waits for the rebuild and its
      # delegated revalidation to finish.
      self.stub.is_reconnecting.return_value = False
      await self._wait_for_rebuild_to_finish()
    await self._wait_for_revalidation_to_finish()
    self.assertEqual(self.stub.connect.await_count, 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_the_watchdog_spares_a_reconnecting_client_with_fresh_activity(self) -> None:
    # A live reconnection loop reports every failed attempt through the error callback; that activity
    # must keep the watchdog idle (module docstring).
    self.stub.is_reconnecting.return_value = True
    with (
      mock.patch.object(connection_module, "_WATCHDOG_INTERVAL_SECONDS", 0.01),
      mock.patch.object(connection_module, "_RECONNECT_DEAD_WINDOW_SECONDS", 0.1),
    ):
      await self._connect_and_validate()
      callbacks = self._callbacks()
      await callbacks["disconnected_cb"]()
      for _ in range(30):
        await asyncio.sleep(0.01)
        await callbacks["error_cb"](RuntimeError("reconnection attempt failed"))
      # No rebuild was started while the error callback kept refreshing the activity marker.
      self.assertEqual(self.stub.connect.await_count, 1)

  async def test_the_watchdog_spares_a_connected_client(self) -> None:
    with mock.patch.object(connection_module, "_WATCHDOG_INTERVAL_SECONDS", 0.02):
      await self._connect_and_validate()
      await asyncio.sleep(0.08)
      self.assertEqual(self.stub.connect.await_count, 1)
      self.assertIsNone(self._snapshot_reason())

  async def test_closing_the_retired_client_does_not_report_against_the_new_connection(self) -> None:
    # Real nats-py fires the disconnect/closed callbacks when close() runs on a client that is not
    # already CLOSED, and the watchdog path's client sits in RECONNECTING (not CLOSED) when the
    # rebuild retires it. The wrapper must detach the old client before adopting the fresh one so
    # those close-time callbacks stay inert; otherwise the retirement would report a transport loss
    # after the new connection's restoration and readiness would stay at NATS_UNAVAILABLE forever
    # (see _rebuild).
    await self._connect_and_validate()
    callbacks = self._callbacks()

    async def close_fires_callbacks(client: Client) -> None:
      await callbacks["disconnected_cb"]()
      await callbacks["closed_cb"]()

    self.stub.close.side_effect = close_fires_callbacks
    self.stub.is_reconnecting.return_value = True
    with (
      mock.patch.object(connection_module, "_WATCHDOG_INTERVAL_SECONDS", 0.01),
      mock.patch.object(connection_module, "_RECONNECT_DEAD_WINDOW_SECONDS", 0.1),
    ):
      await self._callbacks()["disconnected_cb"]()
      await self._wait_until(lambda: self.stub.connect.await_count == 2, "the watchdog rebuild to connect")
      # The rebuilt client connected successfully, so it is not reconnecting: stop modeling the
      # dead-reconnection signature so the watchdog stays idle while the test finishes.
      self.stub.is_reconnecting.return_value = False
      await self._wait_for_rebuild_to_finish()
    await self._wait_for_revalidation_to_finish()
    self.assertEqual(self.stub.connect.await_count, 2)
    self.assertIsNone(self._snapshot_reason())

  async def test_a_close_cancelling_the_retirement_closes_the_fresh_client(self) -> None:
    # close() lands its cancellation wherever the rebuild is suspended; when that is the old client's
    # retirement close, the already-connected fresh client's close never started and it must be
    # closed before the cancellation propagates (NatsConnection.close, "no nats-py task survives the
    # call"; see the handler in _rebuild).
    await self._connect_and_validate()
    fresh_client = MagicMock(spec=Client)
    fresh_connected = asyncio.Event()
    retire_started = asyncio.Event()
    fresh_closed = asyncio.Event()

    async def connect_fresh_second(
      config: NatsConfig,
      *,
      error_cb: Callable[[Exception], Awaitable[None]],
      disconnected_cb: Callable[[], Awaitable[None]],
      reconnected_cb: Callable[[], Awaitable[None]],
      closed_cb: Callable[[], Awaitable[None]],
    ) -> Client:
      if self.stub.connect.await_count >= 2:
        fresh_connected.set()
        return fresh_client
      return self.client

    async def close_with_hanging_retirement(client: Client) -> None:
      if client is fresh_client:
        fresh_closed.set()
        return
      retire_started.set()
      await asyncio.Event().wait()  # the retirement hangs until close()'s cancellation lands here

    self.stub.connect.side_effect = connect_fresh_second
    self.stub.close.side_effect = close_with_hanging_retirement
    await self._callbacks()["closed_cb"]()
    await fresh_connected.wait()
    await retire_started.wait()
    await self.conn.close()
    await self._wait_for_rebuild_to_finish()
    # The fresh client was neither adopted nor leaked: the cancellation handler closed it, and the
    # retirement had already detached the old client, so close() had no client left to drain.
    self.assertTrue(fresh_closed.is_set())
    self.stub.drain.assert_not_awaited()

  async def test_publish_once_without_a_connection_reports_transport_unavailable(self) -> None:
    attempt = await self.conn.publish_once(subject="s", payload=b"p", message_id="m", timeout=1.0)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.TRANSPORT_UNAVAILABLE)
    self.stub.publish.assert_not_awaited()

  async def test_a_close_racing_a_completing_rebuild_close_abandons_the_fresh_client(self) -> None:
    # close() cancels the rebuild while its connect is in flight; a handshake that completes anyway
    # (cancellation swallowed by the transport) must be closed by the rebuild's closing check instead
    # of being adopted for a closing wrapper.
    await self._connect_and_validate()
    started = asyncio.Event()
    release = asyncio.Event()

    async def stubborn_connect(
      config: NatsConfig,
      *,
      error_cb: Callable[[Exception], Awaitable[None]],
      disconnected_cb: Callable[[], Awaitable[None]],
      reconnected_cb: Callable[[], Awaitable[None]],
      closed_cb: Callable[[], Awaitable[None]],
    ) -> Client:
      started.set()
      try:
        await release.wait()
      except asyncio.CancelledError:
        # close() lands its cancellation here; the handshake completes regardless.
        pass
      return self.client

    self.stub.connect.side_effect = stubborn_connect
    await self._callbacks()["closed_cb"]()
    await started.wait()
    await self.conn.close()
    release.set()
    await self._wait_for_rebuild_to_finish()
    # The rebuild saw the closing wrapper and closed the fresh client instead of adopting it.
    self.stub.close.assert_awaited_once_with(self.client)
    self.stub.drain.assert_awaited_once_with(self.client)

  async def test_close_joins_and_stops_an_in_flight_rebuild(self) -> None:
    await self._connect_and_validate()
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
    await self._callbacks()["closed_cb"]()
    await started.wait()
    await self.conn.close()
    # close() cancelled and joined the rebuild, and its own teardown drained the current client; no
    # wrapper task survives the call.
    await self._wait_for_rebuild_to_finish()
    self.stub.drain.assert_awaited_once_with(self.client)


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

  async def test_close_stops_a_retrying_revalidation(self) -> None:
    # A revalidation task sleeping between retry attempts is cancelled and joined by close() like any
    # other wrapper task, so no retry loop outlives the connection (module docstring).
    await self.conn.connect()
    self.stub.inspect_stream.return_value = None  # every attempt fails: the task keeps retrying
    with mock.patch.object(connection_module, "_REVALIDATION_RETRY_DELAY_SECONDS", 0.01):
      await self._callbacks()["reconnected_cb"]()
      await self._wait_until(lambda: self.stub.inspect_stream.await_count >= 1, "the first revalidation attempt")
      await self.conn.close()
    await self._wait_for_revalidation_to_finish()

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
