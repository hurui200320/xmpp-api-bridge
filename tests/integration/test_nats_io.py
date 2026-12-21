"""Integration tests for the NATS connection wrapper (nats_io) against the real JetStream stack.

These drive the wrapper through its public API with a real RuntimeStatus, real credentials, and a real
NATS 2.15 server (see test_nats_stack.py for the stack and fixture conventions): the stream shapes the
validator must accept and reject, the unauthorized-inspection case the bridge account's scoped
credentials produce, a rejected handshake that keeps retrying until startup is cancelled, a real transport
loss via a container restart, and shutdown without pending tasks.
The stream fixtures follow nats_fixtures.py: every stream a test creates is deleted again by its context
manager, so shared broker state stays order-independent.
"""

import asyncio
import unittest
import uuid
from collections.abc import Callable
from subprocess import CompletedProcess

from nats.aio.client import Client
from nats.js import JetStreamContext
from nats.js.api import RetentionPolicy, StorageType
from nats.js.errors import NotFoundError
from pydantic import SecretStr

from xmpp_api_bridge.config import NatsConfig
from xmpp_api_bridge.nats_io import NatsConnection
from xmpp_api_bridge.nats_io.validation import ValidationFailureReason
from xmpp_api_bridge.runtime_status import DegradedReason, RuntimeStatus

from .compose_stack import docker_compose_available, get_stack
from .nats_fixtures import connect_account, event_stream, jetstream, random_scope
from .nats_server import SERVER_URL, STATIC_BRIDGE_ID, STATIC_STREAM, get_test_nats_server, nats_account

# Generous bounds around a container restart: the disconnect is observed while the restart is still
# running, and the reconnection plus fresh validation must land well within the outer bound.
_OUTAGE_OBSERVE_SECONDS = 60.0
_RECOVERY_SECONDS = 90.0
# Long enough to observe at least two rejected handshake attempts: nats-py retries them every
# reconnect_time_wait (2s by default) inside Client.connect() under the pinned reconnection policy.
_HANDSHAKE_RETRY_OBSERVE_SECONDS = 3.0


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class NatsIoIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """Shared plumbing: stack readiness, wrapper and client bookkeeping, and polling helpers."""

  async def asyncSetUp(self) -> None:
    self._wrappers: list[NatsConnection] = []
    self._clients: list[Client] = []
    await get_test_nats_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    for wrapper in self._wrappers:
      await wrapper.close()
    for client in self._clients:
      if not client.is_closed:
        await client.drain()
    self._wrappers = []
    self._clients = []

  async def _wait_until(self, predicate: Callable[[], bool], description: str, within_seconds: float) -> None:
    deadline = asyncio.get_running_loop().time() + within_seconds
    while asyncio.get_running_loop().time() < deadline:
      if predicate():
        return
      await asyncio.sleep(0.1)
    self.fail(f"{description} not reached within {within_seconds}s")

  def _make_wrapper(
    self, user: str, *, expected_stream: str, bridge_id: str, password: str | None = None
  ) -> tuple[NatsConnection, RuntimeStatus]:
    """A wrapper over a real RuntimeStatus whose non-NATS conditions are pre-set, as in the unit tests."""
    account = nats_account(user)
    config = NatsConfig(
      servers=(SERVER_URL,),
      user=account.user,
      password=SecretStr(account.password if password is None else password),
      expected_stream=expected_stream,
    )
    status = RuntimeStatus()
    status.mark_storage_ready()
    status.mark_first_boundary_confirmed()
    status.set_rpc_subscriptions_installed(True)
    wrapper = NatsConnection(config, bridge_id, status)
    self._wrappers.append(wrapper)
    return wrapper, status

  async def _admin_js(self) -> JetStreamContext:
    client = await connect_account("admin")
    self._clients.append(client)
    return jetstream(client)

  async def _restart_nats(self) -> asyncio.Task[CompletedProcess[bytes]]:
    """Restart the NATS container off the event loop, in the background, and return the restart task.

    The restart runs concurrently with the test so the outage window (disconnect, reconnect) is observed
    live instead of having already passed by the time the blocking call returns.
    """
    return asyncio.create_task(asyncio.to_thread(get_stack().compose, "restart", "nats", timeout=120.0))

  async def _join_restart(self, restart: asyncio.Task[CompletedProcess[bytes]]) -> None:
    result = await restart
    if result.returncode != 0:
      self.fail(f"compose restart failed ({result.returncode}): {result.stderr.decode(errors='replace').strip()}")


class StreamValidationTest(NatsIoIntegrationTest):
  """The validator against real streams, through the bridge's read-only stream-info grant."""

  async def test_accepts_the_documented_limits_stream_with_bridge_credentials(self) -> None:
    wrapper, status = self._make_wrapper("bridge", expected_stream=STATIC_STREAM, bridge_id=STATIC_BRIDGE_ID)
    await wrapper.connect()
    outcome = await wrapper.validate_expected_stream()
    self.assertTrue(outcome.ok, outcome.detail)
    self.assertIsNone(outcome.reason)
    self.assertIsNone(status.snapshot().degraded_reason)

  async def test_accepts_a_workqueue_stream(self) -> None:
    js = await self._admin_js()
    scope = random_scope()
    async with event_stream(js, scope, retention=RetentionPolicy.WORK_QUEUE):
      wrapper, status = self._make_wrapper("admin", expected_stream=scope.stream, bridge_id=scope.bridge_id)
      await wrapper.connect()
      outcome = await wrapper.validate_expected_stream()
      self.assertTrue(outcome.ok, outcome.detail)
      self.assertIsNone(status.snapshot().degraded_reason)

  async def test_rejects_a_missing_stream_without_provisioning_it(self) -> None:
    js = await self._admin_js()
    missing = f"evt-{uuid.uuid4().hex}"
    wrapper, status = self._make_wrapper("admin", expected_stream=missing, bridge_id="bridge-test")
    await wrapper.connect()
    outcome = await wrapper.validate_expected_stream()
    self.assertFalse(outcome.ok)
    self.assertEqual(outcome.reason, ValidationFailureReason.MISSING)
    self.assertIn(missing, outcome.detail)
    # The bridge never repairs a missing stream by creating one (docs/20-NATS-Producer.md).
    with self.assertRaises(NotFoundError):
      await js.stream_info(missing)
    self.assertIs(status.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)

  async def test_rejects_a_stream_with_wrong_subjects(self) -> None:
    js = await self._admin_js()
    scope = random_scope()
    async with event_stream(js, scope, subjects=["unrelated.hierarchy.>"]):
      wrapper, _ = self._make_wrapper("admin", expected_stream=scope.stream, bridge_id=scope.bridge_id)
      await wrapper.connect()
      outcome = await wrapper.validate_expected_stream()
      self.assertEqual(outcome.reason, ValidationFailureReason.SUBJECT_MISMATCH)
      self.assertIn("unrelated.hierarchy.>", outcome.detail)

  async def test_rejects_a_memory_backed_stream(self) -> None:
    js = await self._admin_js()
    scope = random_scope()
    async with event_stream(js, scope, storage=StorageType.MEMORY):
      wrapper, _ = self._make_wrapper("admin", expected_stream=scope.stream, bridge_id=scope.bridge_id)
      await wrapper.connect()
      outcome = await wrapper.validate_expected_stream()
      self.assertEqual(outcome.reason, ValidationFailureReason.UNSUPPORTED_STORAGE)
      self.assertIn("memory", outcome.detail)

  async def test_rejects_an_interest_retention_stream(self) -> None:
    js = await self._admin_js()
    scope = random_scope()
    async with event_stream(js, scope, retention=RetentionPolicy.INTEREST):
      wrapper, _ = self._make_wrapper("admin", expected_stream=scope.stream, bridge_id=scope.bridge_id)
      await wrapper.connect()
      outcome = await wrapper.validate_expected_stream()
      self.assertEqual(outcome.reason, ValidationFailureReason.UNSUPPORTED_RETENTION)
      self.assertIn("interest", outcome.detail)

  async def test_rejects_unauthorized_inspection_and_keeps_the_connection_usable(self) -> None:
    # The bridge account's only stream grant is read-only info about its own stream; inspecting a stream
    # it is not scoped to goes unanswered and must surface as a typed unauthorized inspection.
    js = await self._admin_js()
    scope = random_scope()
    async with event_stream(js, scope):
      wrapper, status = self._make_wrapper("bridge", expected_stream=scope.stream, bridge_id=scope.bridge_id)
      await wrapper.connect()
      for _ in range(2):
        outcome = await wrapper.validate_expected_stream()
        self.assertEqual(outcome.reason, ValidationFailureReason.INSPECTION_UNAUTHORIZED)
      # The -ERR permission report leaves the connection open: the transport report is untouched and a
      # repeated validation still runs.
      self.assertIs(status.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)


class StartupHandshakeTest(NatsIoIntegrationTest):
  """Startup against a rejecting broker under the pinned reconnection policy."""

  async def test_a_rejected_handshake_keeps_retrying_without_reporting_and_cancels_cleanly(self) -> None:
    account = nats_account("bridge")
    wrapper, status = self._make_wrapper(
      "bridge",
      expected_stream=STATIC_STREAM,
      bridge_id=STATIC_BRIDGE_ID,
      password=f"{account.password}-wrong",
    )
    connect_task = asyncio.create_task(wrapper.connect())
    try:
      # Under the pinned policy nats-py retries a rejected handshake inside Client.connect(), so startup
      # keeps waiting (the pre-set milestones make the readiness reason the NATS group) and never reports
      # the transport available; each retry surfaces as a warning naming the cause.
      with self.assertLogs("xmpp_api_bridge.nats_io.connection", level="WARNING") as captured:
        await asyncio.sleep(_HANDSHAKE_RETRY_OBSERVE_SECONDS)
      self.assertFalse(connect_task.done())
      self.assertIs(status.snapshot().degraded_reason, DegradedReason.NATS_UNAVAILABLE)
      retry_lines = [line for line in captured.output if "authorization" in line.lower()]
      self.assertGreaterEqual(len(retry_lines), 2, captured.output)
    finally:
      connect_task.cancel()
      results = await asyncio.gather(connect_task, return_exceptions=True)
    self.assertIsInstance(results[0], asyncio.CancelledError)
    # Abandoning startup cancels connect(); the wire seam closed the client, so no nats-py task survives.
    await asyncio.sleep(0.1)  # let the loop settle after the cancellation
    pending = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
    self.assertEqual(pending, [], "cancelled startup connect left pending tasks behind")


class ConnectionLifecycleTest(NatsIoIntegrationTest):
  """Transport loss and reconnection through a real container restart, and clean shutdown."""

  async def test_a_transport_loss_is_reported_and_the_stream_is_revalidated_after_reconnect(self) -> None:
    wrapper, status = self._make_wrapper("bridge", expected_stream=STATIC_STREAM, bridge_id=STATIC_BRIDGE_ID)
    await wrapper.connect()
    outcome = await wrapper.validate_expected_stream()
    self.assertTrue(outcome.ok, outcome.detail)
    self.assertTrue(status.snapshot().is_ready)

    restart = await self._restart_nats()
    try:
      # The loss is reported while the container is still restarting; liveness stays UP because the
      # NATS_UNAVAILABLE state is recoverable (docs/40-Health-Probe.md, State Transitions).
      await self._wait_until(
        lambda: status.snapshot().degraded_reason is DegradedReason.NATS_UNAVAILABLE,
        "the documented recoverable NATS_UNAVAILABLE status",
        _OUTAGE_OBSERVE_SECONDS,
      )
      self.assertTrue(status.snapshot().is_up)
    finally:
      await self._join_restart(restart)
    # The wrapper reconnects by itself and revalidates the expected stream on the new connection; the
    # static stream survives the restart on its volume, so readiness recovers without any external help.
    await self._wait_until(lambda: status.snapshot().is_ready, "readiness after reconnection", _RECOVERY_SECONDS)

  async def test_shutdown_during_an_outage_completes_without_pending_tasks(self) -> None:
    wrapper, status = self._make_wrapper("bridge", expected_stream=STATIC_STREAM, bridge_id=STATIC_BRIDGE_ID)
    await wrapper.connect()
    await wrapper.validate_expected_stream()
    restart = await self._restart_nats()
    try:
      await self._wait_until(
        lambda: status.snapshot().degraded_reason is DegradedReason.NATS_UNAVAILABLE,
        "the documented recoverable NATS_UNAVAILABLE status",
        _OUTAGE_OBSERVE_SECONDS,
      )
    finally:
      await self._join_restart(restart)
    # Closing mid-outage must complete either way: the drain cannot run, so the fallback closes.
    await asyncio.wait_for(wrapper.close(), timeout=30.0)
    await asyncio.sleep(0.1)  # let the loop settle after the close
    pending = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
    self.assertEqual(pending, [], "shutdown left pending tasks behind")


if __name__ == "__main__":
  unittest.main()
