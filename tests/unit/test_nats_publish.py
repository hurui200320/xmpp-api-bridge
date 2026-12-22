"""Unit tests for the ordered publication path (nats_io.publish).

A real broker cannot run hermetically in the unit suite, so the tests substitute the package's
declared nats-py seam (the ``wire`` module, autospec'd like in test_nats_connection.py) and drive a
real NatsConnection plus a real EventPublisher through them: the wrapper's callbacks, gate, and the
publisher's serial path, retry budget, terminal latch, and shutdown are all exercised in process. The
real-broker behavior is covered by the integration tests in tests/integration/test_nats_publish.py.
"""

import asyncio
import time
import unittest
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import cast
from unittest import mock
from unittest.mock import MagicMock, create_autospec

from nats.aio.client import Client
from pydantic import SecretStr

from xmpp_api_bridge.config import NatsConfig, PublicationRetryConfig
from xmpp_api_bridge.events import ConnectionEvent, ConnectionState
from xmpp_api_bridge.nats_io import connection as connection_module
from xmpp_api_bridge.nats_io import wire
from xmpp_api_bridge.nats_io.connection import NatsConnection
from xmpp_api_bridge.nats_io.publish import EventPublisher, PublicationFailure
from xmpp_api_bridge.nats_io.validation import StreamFacts
from xmpp_api_bridge.runtime_status import DegradedReason, RuntimeStatus

_BRIDGE_ID = "bridge-test"
_STREAM = "bridge-test-events"
_PATTERN = "xmpp.v1.event.bridge-test.>"
_SERVERS = ("nats://localhost:4222",)
_VALID_FACTS = StreamFacts(name=_STREAM, subjects=(_PATTERN,), retention="limits", storage="file")
_EPOCH = "3f7d2c1a-9b4e-4f6a-8c2d-1e5f7a9b3c4d"
_MOMENT = datetime(2026, 12, 22, 12, 34, 56, tzinfo=UTC)
# The names the wrapper gives its self-spawned tasks; tests join them by name.
_REVALIDATION_TASK_NAME = "nats-stream-revalidation"
_REBUILD_TASK_NAME = "nats-client-rebuild"

_CONFIRMED = wire.PublishAttempt(
  wire.PublishAttemptOutcome.CONFIRMED,
  "",
  confirmation=wire.PublishConfirmation(stream=_STREAM, sequence=1, duplicate=False),
)


def _confirmed(sequence: int, *, duplicate: bool = False) -> wire.PublishAttempt:
  return wire.PublishAttempt(
    wire.PublishAttemptOutcome.CONFIRMED,
    "",
    confirmation=wire.PublishConfirmation(stream=_STREAM, sequence=sequence, duplicate=duplicate),
  )


def _transient(detail: str = "no PubAck within 5.0s") -> wire.PublishAttempt:
  return wire.PublishAttempt(wire.PublishAttemptOutcome.TRANSIENT_UNCONFIRMED, detail)


def _transport(detail: str = "the client cannot transmit right now") -> wire.PublishAttempt:
  return wire.PublishAttempt(wire.PublishAttemptOutcome.TRANSPORT_UNAVAILABLE, detail)


def _rejected(detail: str = "the server rejected the publish: message too big") -> wire.PublishAttempt:
  return wire.PublishAttempt(wire.PublishAttemptOutcome.REJECTED, detail)


def _stub_wire() -> MagicMock:
  """An autospec'd stand-in for the wire module, this package's declared nats-py seam (AGENTS.md)."""
  stub = cast("MagicMock", create_autospec(wire, spec_set=True))
  stub.Client = wire.Client
  # InspectionError keeps its real class object: validate_expected_stream names it in an except
  # clause, which requires a genuine exception class even when a test makes inspect_stream raise.
  stub.InspectionError = wire.InspectionError
  stub.is_reconnecting.return_value = False
  # The rebuild's adoption check consults this; the publish tests never rebuild, so a healthy
  # client is the right default here too (mirrors test_nats_connection.py).
  stub.is_closed.return_value = False
  return stub


def _event(state: ConnectionState, reason: str | None = "test reason") -> ConnectionEvent:
  return ConnectionEvent.create(stream_epoch=_EPOCH, state=state, reason=reason)


def _config() -> NatsConfig:
  return NatsConfig(servers=_SERVERS, user="bridge", password=SecretStr("pw"), expected_stream=_STREAM)


class EventPublisherTest(unittest.IsolatedAsyncioTestCase):
  """Shared plumbing: a real wrapper over a stubbed wire seam, plus a real status and publisher."""

  def _retry_config(self) -> PublicationRetryConfig:
    return PublicationRetryConfig(max_attempts=3, timeout_seconds=0.01)

  async def asyncSetUp(self) -> None:
    self.status = RuntimeStatus()
    # The storage and RPC milestones belong to other components and are pre-set to isolate the
    # publication behavior under test here; the first-boundary milestone is NOT pre-set: the
    # publisher owns it.
    self.status.mark_storage_ready()
    self.status.set_rpc_subscriptions_installed(True)
    self.stub = _stub_wire()
    patcher = mock.patch.object(connection_module, "wire", self.stub)
    patcher.start()
    self.addCleanup(patcher.stop)
    self.conn = NatsConnection(_config(), _BRIDGE_ID, self.status)
    self.client = MagicMock(spec=Client)
    self.stub.connect.return_value = self.client
    self.publisher = EventPublisher(self.conn, _BRIDGE_ID, self._retry_config(), self.status)

  async def asyncTearDown(self) -> None:
    await self.conn.close()

  async def _connect_and_validate(self) -> None:
    self.stub.inspect_stream.return_value = _VALID_FACTS
    await self.conn.connect()
    outcome = await self.conn.validate_expected_stream()
    self.assertTrue(outcome.ok)

  def _callbacks(self) -> dict[str, Callable[..., Awaitable[None]]]:
    """The callbacks the wrapper registered with wire.connect, exactly as nats-py would hold them."""
    await_args = self.stub.connect.await_args
    assert await_args is not None, "wire.connect was never awaited"
    return dict(await_args.kwargs)

  def _published_calls(self) -> list[dict[str, object]]:
    """The keyword arguments of every wire.publish call, in order."""
    return [dict(call.kwargs) for call in self.stub.publish.await_args_list]

  async def _wait_for_revalidation_to_finish(self) -> None:
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
      if not any(task.get_name() == _REVALIDATION_TASK_NAME for task in asyncio.all_tasks()):
        return
      await asyncio.sleep(0.01)
    self.fail("the revalidation task did not finish within 5s")

  async def _wait_for_rebuild_to_finish(self) -> None:
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
      if not any(task.get_name() == _REBUILD_TASK_NAME for task in asyncio.all_tasks()):
        return
      await asyncio.sleep(0.01)
    self.fail("the rebuild task did not finish within 5s")


class ConfirmedPublicationTest(EventPublisherTest):
  async def test_a_confirmed_event_returns_and_marks_the_first_boundary(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.return_value = _CONFIRMED
    event = _event(ConnectionState.CONNECTED)
    await self.publisher.publish(event)
    self.stub.publish.assert_awaited_once()
    call = self._published_calls()[0]
    self.assertEqual(call["subject"], f"xmpp.v1.event.{_BRIDGE_ID}.connection")
    self.assertEqual(call["stream"], _STREAM)
    self.assertEqual(call["message_id"], event.event_id)
    self.assertEqual(call["timeout"], self._retry_config().timeout_seconds)
    # The confirmed boundary ends the startup phase: only storage and RPC milestones were pre-set.
    self.assertIsNone(self.status.snapshot().degraded_reason)

  async def test_a_disconnection_event_does_not_mark_the_first_boundary(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.return_value = _CONFIRMED
    await self.publisher.publish(_event(ConnectionState.DISCONNECTED))
    self.assertIs(self.status.snapshot().degraded_reason, DegradedReason.AWAITING_FIRST_STREAM)

  async def test_a_duplicate_ack_confirms_the_event(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.return_value = _confirmed(7, duplicate=True)
    await self.publisher.publish(_event(ConnectionState.RESUMED))
    self.assertIsNone(self.status.snapshot().degraded_reason)

  async def test_the_expected_stream_is_named_on_every_attempt(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.return_value = _CONFIRMED
    await self.publisher.publish(_event(ConnectionState.CONNECTED))
    self.assertEqual(self._published_calls()[0]["stream"], _STREAM)


class SerialOrderTest(EventPublisherTest):
  async def test_concurrent_publications_commit_in_fifo_order(self) -> None:
    await self._connect_and_validate()
    release = asyncio.Event()
    first_seen = asyncio.Event()
    attempt_ids: list[str] = []

    async def gated_publish(client: Client, **kwargs: object) -> wire.PublishAttempt:
      message_id = cast("str", kwargs["message_id"])
      attempt_ids.append(message_id)
      if len(attempt_ids) == 1:
        first_seen.set()
        await release.wait()
      return _confirmed(len(attempt_ids))

    self.stub.publish.side_effect = gated_publish
    first_event = _event(ConnectionState.CONNECTED)
    second_event = _event(ConnectionState.DISCONNECTED)
    first = asyncio.create_task(self.publisher.publish(first_event))
    await first_seen.wait()
    second = asyncio.create_task(self.publisher.publish(second_event))
    # While the first publication is unconfirmed, the second one has not started: at most one
    # unconfirmed publication at any time (docs/20-NATS-Producer.md, Unified Ingestion and
    # Publication Order).
    await asyncio.sleep(0.05)
    self.assertEqual(self.stub.publish.await_count, 1)
    release.set()
    await asyncio.gather(first, second)
    # The JetStream sequence numbers prove the committed order too.
    self.assertEqual(attempt_ids, [first_event.event_id, second_event.event_id])
    self.assertEqual(
      [call["message_id"] for call in self._published_calls()],
      [first_event.event_id, second_event.event_id],
    )

  async def test_a_second_event_starts_only_after_the_first_puback(self) -> None:
    await self._connect_and_validate()
    release = asyncio.Event()

    async def gated_publish(client: Client, **kwargs: object) -> wire.PublishAttempt:
      await release.wait()
      return _CONFIRMED

    self.stub.publish.side_effect = gated_publish
    first = asyncio.create_task(self.publisher.publish(_event(ConnectionState.CONNECTED)))
    second = asyncio.create_task(self.publisher.publish(_event(ConnectionState.DISCONNECTED)))
    await asyncio.sleep(0.05)
    self.assertEqual(self.stub.publish.await_count, 1)
    release.set()
    await asyncio.gather(first, second)
    self.assertEqual(self.stub.publish.await_count, 2)


class RetryTest(EventPublisherTest):
  async def test_retries_reuse_the_identical_event_value_and_identity(self) -> None:
    await self._connect_and_validate()
    event = _event(ConnectionState.CONNECTED)
    self.stub.publish.side_effect = [_transient(), _transient(), _confirmed(1)]
    await self.publisher.publish(event)
    self.assertEqual(self.stub.publish.await_count, 3)
    calls = self._published_calls()
    self.assertTrue(all(call["message_id"] == event.event_id for call in calls), calls)
    self.assertTrue(all(call["payload"] == event.to_json_bytes() for call in calls), calls)

  async def test_a_late_confirmation_within_the_budget_releases_the_path(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.side_effect = [_transient(), _confirmed(1, duplicate=True)]
    await self.publisher.publish(_event(ConnectionState.RESUMED))
    self.assertIsNone(self.status.snapshot().degraded_reason)

  async def test_a_retry_after_a_transient_outcome_honors_the_publication_gate(self) -> None:
    # After a transient unconfirmed attempt the transport can transition before the retry: the gate
    # is re-checked before every attempt, so the retry never transmits on the replacement connection
    # while its stream validation keeps failing — a failed validation stays the recoverable
    # NATS_UNAVAILABLE state instead of burning the retry budget into the terminal latch
    # (docs/20-NATS-Producer.md, Publication Failure, Readiness, and Recovery).
    await self._connect_and_validate()
    calls: list[dict[str, object]] = []
    callbacks = self._callbacks()

    async def transient_with_transition(client: Client, **kwargs: object) -> wire.PublishAttempt:
      calls.append(kwargs)
      if len(calls) == 1:
        # The transition happens under the unconfirmed first attempt; the replacement connection's
        # validation keeps failing (no stream), so its gate stays closed.
        self.stub.inspect_stream.return_value = None
        await callbacks["disconnected_cb"]()
        await callbacks["reconnected_cb"]()
        return _transient()
      return _confirmed(len(calls))

    self.stub.publish.side_effect = transient_with_transition
    with mock.patch.object(connection_module, "_REVALIDATION_RETRY_DELAY_SECONDS", 0.01):
      task = asyncio.create_task(self.publisher.publish(_event(ConnectionState.CONNECTED)))
      await asyncio.sleep(0.05)
      # The retry stayed suspended on the gate: the unvalidated replacement connection was never
      # asked to carry the event.
      self.assertEqual(self.stub.publish.await_count, 1)
      with self.assertRaises(asyncio.TimeoutError):
        await asyncio.wait_for(self.conn.wait_publishable(), timeout=0.05)
      # The operator fixes the cause; the retrying revalidation reopens the gate and the same
      # identity confirms.
      self.stub.inspect_stream.return_value = _VALID_FACTS
      await self._wait_for_revalidation_to_finish()
      await asyncio.wait_for(task, timeout=2.0)
    self.assertEqual(self.stub.publish.await_count, 2)
    self.assertEqual(calls[0]["message_id"], calls[1]["message_id"])
    self.assertIsNone(self.status.snapshot().degraded_reason)

  async def test_budget_exhaustion_latches_a_terminal_failure(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.return_value = _transient()
    with self.assertRaises(PublicationFailure) as ctx:
      await self.publisher.publish(_event(ConnectionState.CONNECTED))
    self.assertTrue(ctx.exception.terminal)
    self.assertEqual(self.stub.publish.await_count, self._retry_config().max_attempts)
    self.assertIs(self.status.snapshot().degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)

  async def test_after_the_latch_later_events_are_refused_unadmitted(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.return_value = _transient()
    with self.assertRaises(PublicationFailure):
      await self.publisher.publish(_event(ConnectionState.CONNECTED))
    # The path never transmits another event, even a late PubAck cannot revive it.
    self.stub.publish.return_value = _CONFIRMED
    with self.assertRaises(PublicationFailure) as ctx:
      await self.publisher.publish(_event(ConnectionState.DISCONNECTED))
    self.assertTrue(ctx.exception.terminal)
    self.assertEqual(self.stub.publish.await_count, self._retry_config().max_attempts)

  async def test_a_caller_queued_on_the_lock_observes_the_latch_after_acquiring(self) -> None:
    await self._connect_and_validate()
    started = asyncio.Event()
    release = asyncio.Event()

    async def gated_publish(client: Client, **kwargs: object) -> wire.PublishAttempt:
      started.set()
      await release.wait()
      return _transient()

    self.stub.publish.side_effect = gated_publish
    first = asyncio.create_task(self.publisher.publish(_event(ConnectionState.CONNECTED)))
    await started.wait()
    second = asyncio.create_task(self.publisher.publish(_event(ConnectionState.DISCONNECTED)))
    await asyncio.sleep(0.05)  # the second caller is queued on the path lock now
    release.set()
    with self.assertRaises(PublicationFailure):
      await first  # exhausts the budget and latches
    # The queued caller observed the latch that happened while it waited: the post-acquire check
    # refuses it before anything is transmitted.
    with self.assertRaises(PublicationFailure) as ctx:
      await second
    self.assertTrue(ctx.exception.terminal)
    self.assertEqual(self.stub.publish.await_count, self._retry_config().max_attempts)

  async def test_a_confirmed_attempt_without_a_confirmation_is_terminal(self) -> None:
    # The wire seam guarantees a confirmation on CONFIRMED; a seam bug must fail loudly instead of
    # marking the boundary confirmed without proof.
    await self._connect_and_validate()
    self.stub.publish.return_value = wire.PublishAttempt(wire.PublishAttemptOutcome.CONFIRMED, "")
    with self.assertRaises(PublicationFailure) as ctx:
      await self.publisher.publish(_event(ConnectionState.CONNECTED))
    self.assertTrue(ctx.exception.terminal)

  async def test_a_rejection_is_terminal_without_further_attempts(self) -> None:
    await self._connect_and_validate()
    self.stub.publish.return_value = _rejected()
    with self.assertRaises(PublicationFailure) as ctx:
      await self.publisher.publish(_event(ConnectionState.CONNECTED))
    self.assertTrue(ctx.exception.terminal)
    self.assertEqual(self.stub.publish.await_count, 1)
    self.assertIs(self.status.snapshot().degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)


class SuspensionTest(EventPublisherTest):
  async def test_transport_outages_suspend_without_consuming_the_budget(self) -> None:
    await self._connect_and_validate()
    calls: list[dict[str, object]] = []
    callbacks = self._callbacks()

    async def four_outages_then_confirm(client: Client, **kwargs: object) -> wire.PublishAttempt:
      calls.append(kwargs)
      if len(calls) <= 4:
        # nats-py reports the transport loss (the disconnect callback) with the failed attempt.
        await callbacks["disconnected_cb"]()
        return _transport()
      return _confirmed(len(calls))

    self.stub.publish.side_effect = four_outages_then_confirm
    task = asyncio.create_task(self.publisher.publish(_event(ConnectionState.CONNECTED)))
    for _ in range(4):
      await asyncio.sleep(0.05)
      # The outage ends: transport is reported and the fresh validation reopens the gate.
      await callbacks["reconnected_cb"]()
      await self._wait_for_revalidation_to_finish()
    await asyncio.wait_for(task, timeout=2.0)
    # Four unconfirmed transport outcomes for a 3-attempt budget: the suspension never consumes the
    # budget (docs/40-Health-Probe.md, State Transitions); the fifth attempt confirms.
    self.assertEqual(self.stub.publish.await_count, 5)
    self.assertIsNone(self.status.snapshot().degraded_reason)

  async def test_a_suspended_event_waits_for_the_gate_and_then_confirms(self) -> None:
    await self._connect_and_validate()
    calls: list[dict[str, object]] = []
    callbacks = self._callbacks()

    async def first_attempt_unconfirmed_then_confirm(client: Client, **kwargs: object) -> wire.PublishAttempt:
      calls.append(kwargs)
      if len(calls) == 1:
        await callbacks["disconnected_cb"]()
        return _transport()
      return _confirmed(1, duplicate=True)

    self.stub.publish.side_effect = first_attempt_unconfirmed_then_confirm
    task = asyncio.create_task(self.publisher.publish(_event(ConnectionState.CONNECTED)))
    await asyncio.sleep(0.05)
    self.assertEqual(self.stub.publish.await_count, 1)
    # Nobody revalidated since the suspension: the path stays suspended, backpressure held.
    await asyncio.sleep(0.05)
    self.assertEqual(self.stub.publish.await_count, 1)
    # The recovery path: the retry keeps the same identity, and the fresh validation reopens the gate.
    await callbacks["reconnected_cb"]()
    await self._wait_for_revalidation_to_finish()
    await asyncio.wait_for(task, timeout=2.0)
    self.assertEqual(self.stub.publish.await_count, 2)
    self.assertEqual(calls[0]["message_id"], calls[1]["message_id"])
    self.assertEqual(calls[0]["payload"], calls[1]["payload"])
    self.assertIsNone(self.status.snapshot().degraded_reason)


class ShutdownTest(EventPublisherTest):
  async def test_a_suspended_caller_is_released_by_close(self) -> None:
    await self._connect_and_validate()
    calls: list[dict[str, object]] = []
    callbacks = self._callbacks()

    async def one_unconfirmed_attempt(client: Client, **kwargs: object) -> wire.PublishAttempt:
      calls.append(kwargs)
      await callbacks["disconnected_cb"]()
      return _transport()

    self.stub.publish.side_effect = one_unconfirmed_attempt
    task = asyncio.create_task(self.publisher.publish(_event(ConnectionState.CONNECTED)))
    await asyncio.sleep(0.05)
    self.assertEqual(self.stub.publish.await_count, 1)
    self.publisher.close()
    with self.assertRaises(PublicationFailure) as ctx:
      await task
    self.assertFalse(ctx.exception.terminal)

  async def test_a_caller_confirmed_after_close_succeeds_and_a_queued_caller_is_released(self) -> None:
    await self._connect_and_validate()
    release = asyncio.Event()

    async def gated_publish(client: Client, **kwargs: object) -> wire.PublishAttempt:
      await release.wait()
      return _CONFIRMED

    self.stub.publish.side_effect = gated_publish
    first = asyncio.create_task(self.publisher.publish(_event(ConnectionState.CONNECTED)))
    second = asyncio.create_task(self.publisher.publish(_event(ConnectionState.DISCONNECTED)))
    await asyncio.sleep(0.05)
    self.publisher.close()
    release.set()
    # The first caller's attempt was already in flight and its event is stored: the confirmed
    # publication succeeds even though close ran meanwhile (the event is durable either way).
    await asyncio.wait_for(first, timeout=2.0)
    # The queued caller never transmitted: it is released with the typed non-terminal failure.
    with self.assertRaises(PublicationFailure) as ctx:
      await second
    self.assertFalse(ctx.exception.terminal)

  async def test_publish_after_close_is_refused_without_touching_nats(self) -> None:
    await self._connect_and_validate()
    self.publisher.close()
    with self.assertRaises(PublicationFailure) as ctx:
      await self.publisher.publish(_event(ConnectionState.CONNECTED))
    self.assertFalse(ctx.exception.terminal)
    self.stub.publish.assert_not_awaited()


if __name__ == "__main__":
  unittest.main()
