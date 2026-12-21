"""Integration tests for the JetStream-enabled NATS service of the test stack.

These verify the broker capabilities and the scoped-credential ACL model the
bridge depends on (20-NATS-Producer.md Subject and Stream Model / Retention
Policy Selection / One Logical Consumer; 30-NATS-RPC.md authorization), driven
through a real NATS 2.15 server with real JetStream file storage. They are
also the template for the upcoming nats_io/ wrapper tests: acquire the server
with `await get_test_nats_server().ensure_ready()`, connect accounts with
`connect_account(...)` and model broker resources with the nats_fixtures
helpers.
"""

import asyncio
import contextlib
import unittest
import uuid
from datetime import UTC, datetime

from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import Error as NatsError
from nats.js import JetStreamContext
from nats.js.api import (
  AckPolicy,
  ConsumerConfig,
  DeliverPolicy,
  RetentionPolicy,
  StorageType,
  StreamConfig,
)
from nats.js.errors import NotFoundError

from .compose_stack import docker_compose_available
from .nats_fixtures import (
  PermissionViolationWatcher,
  add_consumer_config,
  add_stream_config,
  connect_account,
  connect_anonymous,
  event_stream,
  event_subject,
  expect_permission_denied,
  jetstream,
  pull_events,
  random_scope,
  subscribe,
)
from .nats_server import (
  STATIC_BRIDGE_ID,
  STATIC_STREAM,
  get_test_nats_server,
  nats_account_quota,
)


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class NatsStackTest(unittest.IsolatedAsyncioTestCase):
  """Shared plumbing: server readiness and connection bookkeeping."""

  async def asyncSetUp(self) -> None:
    self._clients: list[Client] = []
    await get_test_nats_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    # Drain everything this test connected so no task outlives the test
    # (see the coverage rules in AGENTS.md).
    for client in self._clients:
      if not client.is_closed:
        await client.drain()
    self._clients = []

  async def _connect(self, account: str, *, error_cb: PermissionViolationWatcher | None = None) -> Client:
    client = await connect_account(account, error_cb=error_cb)
    self._clients.append(client)
    return client

  async def _connect_js(self, account: str) -> JetStreamContext:
    return jetstream(await self._connect(account))


class NatsStackSmokeTest(NatsStackTest):
  """The stack serves a JetStream-enabled NATS 2.15 and rejects strangers."""

  async def test_server_is_nats_2_15_with_jetstream_enabled(self) -> None:
    client = await self._connect("admin")
    version = client.connected_server_version
    # 20-NATS-Producer.md pins the reference deployment to Server 2.15; the
    # readiness probe enforces the same pin, so a drifted image fails here
    # with the whole suite context instead of only in one test.
    self.assertEqual((version.major, version.minor), (2, 15))
    info = await jetstream(client).account_info()
    # The explicit quota from nats-accounts.conf, compared against the values
    # the credentials parser read from that same file.
    quota = nats_account_quota("APP")
    self.assertEqual(info.limits.max_storage, quota.max_file)
    self.assertEqual(info.limits.max_memory, quota.max_memory)

  async def test_unauthenticated_connections_are_rejected(self) -> None:
    # The server has no no_auth_user and every account requires credentials,
    # so an anonymous client must fail the handshake.
    with self.assertRaises(NatsError) as context:
      await connect_anonymous()
    self.assertIn("Authorization Violation", str(context.exception))


class JetStreamBehaviorTest(NatsStackTest):
  """Retention semantics and durable pull consumption of the modeled streams."""

  async def test_limits_stream_retains_events_after_acknowledgement(self) -> None:
    js = await self._connect_js("admin")
    scope = random_scope()
    async with event_stream(js, scope):
      for index in range(3):
        pub_ack = await js.publish(
          scope.event_subject("message"),
          f"event-{index}".encode(),
          # A stable Nats-Msg-Id is the bridge's publish-retry identity
          # (20-NATS-Producer.md, Event Envelope and Identity).
          headers={"Nats-Msg-Id": f"{scope.stream}-{index}"},
        )
        self.assertEqual(pub_ack.stream, scope.stream)
      # Retrying the same observation under the same identity is deduplicated.
      retry = await js.publish(scope.event_subject("message"), b"event-0", headers={"Nats-Msg-Id": f"{scope.stream}-0"})
      self.assertTrue(retry.duplicate)
      subscription = await pull_events(js, stream=scope.stream, durable=scope.consumer)
      # max_ack_pending=1 keeps at most one delivery outstanding (20-NATS-Producer.md,
      # One Logical Consumer), so consumption is deliberately serial: fetch one
      # event, acknowledge it, then fetch the next.
      payloads: list[bytes] = []
      for _ in range(3):
        delivered = await subscription.fetch(batch=1, timeout=5.0)
        payloads.append(delivered[0].data)
        await delivered[0].ack_sync(timeout=5.0)
      self.assertEqual(payloads, [b"event-0", b"event-1", b"event-2"])
      info = await js.stream_info(scope.stream)
      # Limits retention keeps acknowledged events until an age/count/byte
      # limit removes them; the consumer position is downstream state.
      self.assertEqual(info.state.messages, 3)
      self.assertEqual(info.state.consumer_count, 1)

  async def test_workqueue_stream_removes_events_after_acknowledgement(self) -> None:
    js = await self._connect_js("admin")
    scope = random_scope()
    async with event_stream(js, scope, retention=RetentionPolicy.WORK_QUEUE):
      await js.publish(scope.event_subject("message"), b"only")
      info = await js.stream_info(scope.stream)
      self.assertEqual(info.state.messages, 1)
      subscription = await pull_events(js, stream=scope.stream, durable=scope.consumer)
      delivered = await subscription.fetch(batch=1, timeout=5.0)
      await delivered[0].ack_sync(timeout=5.0)
      info = await js.stream_info(scope.stream)
      # WorkQueue retention releases an event after the first acknowledgement,
      # so the logical downstream's durable handling is what deletes it.
      self.assertEqual(info.state.messages, 0)

  async def test_durable_consumer_resumes_after_reconnect(self) -> None:
    js = await self._connect_js("admin")
    scope = random_scope()
    async with event_stream(js, scope):
      await js.publish(scope.event_subject("message"), b"first")
      await js.publish(scope.event_subject("message"), b"second")
      consumer_connection = await self._connect("admin")
      subscription = await pull_events(jetstream(consumer_connection), stream=scope.stream, durable=scope.consumer)
      delivered = await subscription.fetch(batch=1, timeout=5.0)
      self.assertEqual(delivered[0].data, b"first")
      await delivered[0].ack_sync(timeout=5.0)
      await consumer_connection.drain()
      self._clients.remove(consumer_connection)
      # A new connection binds the same durable consumer by name: the server
      # kept its position, so consumption resumes instead of restarting.
      rebound = await self._connect("admin")
      resumed = await jetstream(rebound).pull_subscribe_bind(durable=scope.consumer, stream=scope.stream)
      remaining = await resumed.fetch(batch=1, timeout=5.0)
      self.assertEqual(remaining[0].data, b"second")


class ScopeIsolationTest(NatsStackTest):
  """Per-test identifiers keep shared broker state order-independent."""

  async def test_parallel_scopes_only_see_their_own_events(self) -> None:
    js = await self._connect_js("admin")
    scope_a, scope_b = random_scope(), random_scope()
    async with event_stream(js, scope_a), event_stream(js, scope_b):
      await js.publish(scope_a.event_subject("message"), b"from-a")
      await js.publish(scope_b.event_subject("connection"), b"from-b")
      sub_a = await pull_events(js, stream=scope_a.stream, durable=scope_a.consumer)
      sub_b = await pull_events(js, stream=scope_b.stream, durable=scope_b.consumer)
      self.assertEqual((await sub_a.fetch(batch=1, timeout=5.0))[0].data, b"from-a")
      self.assertEqual((await sub_b.fetch(batch=1, timeout=5.0))[0].data, b"from-b")
      # Each stream captured exactly one event: the other scope's publish on a
      # different bridgeId never crossed over.
      self.assertEqual((await js.stream_info(scope_a.stream)).state.messages, 1)
      self.assertEqual((await js.stream_info(scope_b.stream)).state.messages, 1)
    # Cleanup removed exactly the fixture-owned streams, not the shared one.
    for scope in (scope_a, scope_b):
      with self.assertRaises(NotFoundError):
        await js.stream_info(scope.stream)
    await js.stream_info(STATIC_STREAM)

  async def test_unsupported_stream_configs_are_creatable_validation_inputs(self) -> None:
    """Interest, memory and subject-mismatch streams exist server-side.

    The bridge's stream validator (issue #10) must reject these retention or
    subject shapes; the fixtures prove the server accepts creating them, so
    those tests can assert the rejection against real streams.
    """
    js = await self._connect_js("admin")
    scope = random_scope()
    async with event_stream(js, scope, retention=RetentionPolicy.INTEREST):
      info = await js.stream_info(scope.stream)
      self.assertEqual(info.config.retention, RetentionPolicy.INTEREST)
    async with event_stream(js, scope, storage=StorageType.MEMORY):
      info = await js.stream_info(scope.stream)
      self.assertEqual(info.config.storage, StorageType.MEMORY)
    async with event_stream(js, scope, subjects=["unrelated.hierarchy.>"]):
      info = await js.stream_info(scope.stream)
      subjects = info.config.subjects or []
      self.assertEqual(subjects, ["unrelated.hierarchy.>"])
      # The mismatch: the stream would silently not capture the bridge's events.
      self.assertNotIn(scope.event_filter(), subjects)


class StaticScopeAclTest(NatsStackTest):
  """The documented permission model of the static bridge scope.

  The credentials in nats-accounts.conf scope every subject to one bridge
  hierarchy (bridgeId and stream are derived from that file by nats_server).
  A denied operation is reported as a `-ERR` on the still-open connection
  (captured by the watcher), so a passing denial assertion also proves the
  connection survived; the positive tests pair with them so a denial can
  never be confused with a misconfigured scope.
  """

  async def test_bridge_credentials_publish_events_and_inspect_their_stream(self) -> None:
    bridge = await self._connect("bridge")
    js_bridge = jetstream(bridge)
    marker = f"acl-{uuid.uuid4().hex}"
    pub_ack = await js_bridge.publish(event_subject(STATIC_BRIDGE_ID, "message"), marker.encode())
    self.assertEqual(pub_ack.stream, STATIC_STREAM)
    # Read-only stream info on the expected stream is the bridge's other grant.
    info = await js_bridge.stream_info(STATIC_STREAM)
    self.assertEqual(info.config.name, STATIC_STREAM)

  async def test_rpc_round_trip_over_the_static_scope(self) -> None:
    """The bridge serves requests its downstream publishes: both directions work."""
    bridge = await self._connect("bridge")
    downstream = await self._connect("downstream")
    served: list[bytes] = []
    replied = asyncio.Event()

    async def serve(message: Msg) -> None:
      served.append(message.data)
      if message.reply:
        await bridge.publish(message.reply, b"pong")
      replied.set()

    await subscribe(bridge, f"xmpp.v1.rpc.{STATIC_BRIDGE_ID}.>", serve)
    await bridge.flush()
    reply = await downstream.request(f"xmpp.v1.rpc.{STATIC_BRIDGE_ID}.status.get", b"ping", timeout=5.0)
    await asyncio.wait_for(replied.wait(), timeout=5.0)
    self.assertEqual(reply.data, b"pong")
    self.assertEqual(served, [b"ping"])

  async def test_downstream_credentials_create_consume_and_acknowledge(self) -> None:
    bridge = await self._connect("bridge")
    downstream = await self._connect("downstream")
    js_downstream = jetstream(downstream)
    # The start time is read between two publishes with distinct payloads:
    # the PubAck of the first publish arrived before started_at was read, so
    # its server-side timestamp is strictly older than the window and the
    # BY_START_TIME boundary becomes observable instead of trusted implicitly.
    pre_window = f"pre-window-{uuid.uuid4().hex}"
    marker = f"consume-{uuid.uuid4().hex}"
    await jetstream(bridge).publish(event_subject(STATIC_BRIDGE_ID, "message"), pre_window.encode())
    started_at = datetime.now(UTC)
    await jetstream(bridge).publish(event_subject(STATIC_BRIDGE_ID, "message"), marker.encode())
    # The consumer base config is the documented one except the start position:
    # this test proves consumption permissions, not the DeliverPolicy.ALL
    # consumer model, and starting at the publish instant keeps it independent
    # of the shared stream's accumulated history.
    consumer = f"cns-{uuid.uuid4().hex[:12]}"
    # The downstream's grants cover consumer creation on the shared stream but
    # not deletion (nats-accounts.conf); the harness removes the durable
    # through ADMIN afterwards so the static scope does not accumulate one
    # consumer per test run.
    js_admin = await self._connect_js("admin")
    try:
      await add_consumer_config(
        js_downstream,
        STATIC_STREAM,
        ConsumerConfig(
          name=consumer,
          durable_name=consumer,
          deliver_policy=DeliverPolicy.BY_START_TIME,
          opt_start_time=started_at,
          ack_policy=AckPolicy.EXPLICIT,
          max_ack_pending=1,
        ),
      )
      subscription = await js_downstream.pull_subscribe_bind(durable=consumer, stream=STATIC_STREAM)
      # Acknowledging stray history is harmless (Limits retention keeps
      # acknowledged events) and lets the next delivery come.
      delivered_payloads: list[bytes] = []
      for _ in range(10):
        delivered = await subscription.fetch(batch=1, timeout=5.0)
        delivered_payloads.append(delivered[0].data)
        if delivered[0].data.decode() == marker:
          await delivered[0].ack_sync(timeout=5.0)
          break
        await delivered[0].ack()
      else:
        self.fail(f"marker {marker!r} not delivered within 10 fetches")
      # The pre-window event must never cross the start-time boundary.
      self.assertNotIn(pre_window.encode(), delivered_payloads)
    finally:
      # NotFoundError only occurs when the creation itself already failed (the
      # original error is propagating); suppressing it keeps cleanup from
      # masking that failure.
      with contextlib.suppress(NotFoundError):
        await js_admin.delete_consumer(STATIC_STREAM, consumer)

  async def test_downstream_cannot_publish_forged_events(self) -> None:
    watcher = PermissionViolationWatcher()
    downstream = await self._connect("downstream", error_cb=watcher)
    admin = await self._connect_js("admin")
    before = (await admin.stream_info(STATIC_STREAM)).state.messages
    await expect_permission_denied(
      downstream, watcher, lambda: downstream.publish(event_subject(STATIC_BRIDGE_ID, "message"), b"forged")
    )
    after = (await admin.stream_info(STATIC_STREAM)).state.messages
    self.assertEqual(before, after)

  async def test_downstream_cannot_invoke_another_bridges_subjects(self) -> None:
    watcher = PermissionViolationWatcher()
    downstream = await self._connect("downstream", error_cb=watcher)
    other_bridge = f"other-bridge-{uuid.uuid4().hex[:8]}"
    await expect_permission_denied(
      downstream,
      watcher,
      lambda: downstream.request(f"xmpp.v1.rpc.{other_bridge}.status.get", b"{}", timeout=1.0),
    )

  async def test_downstream_cannot_subscribe_to_other_bridges_events(self) -> None:
    watcher = PermissionViolationWatcher()
    downstream = await self._connect("downstream", error_cb=watcher)
    other_bridge = f"other-bridge-{uuid.uuid4().hex[:8]}"
    # Event consumption is scoped to this bridge's hierarchy, like the
    # downstream's other grants (see nats-accounts.conf).
    await expect_permission_denied(
      downstream, watcher, lambda: subscribe(downstream, event_subject(other_bridge, "message"))
    )

  async def test_downstream_cannot_administer_or_inspect_other_streams(self) -> None:
    watcher = PermissionViolationWatcher()
    downstream = await self._connect("downstream", error_cb=watcher)
    # A short JetStream timeout keeps denied API requests (which never reach a
    # responder) fast; the watcher capture is the assertion, not the exception.
    js_downstream = jetstream(downstream, timeout=1)
    scope = random_scope()
    await expect_permission_denied(downstream, watcher, lambda: js_downstream.stream_info(scope.stream))
    await expect_permission_denied(
      downstream,
      watcher,
      lambda: add_stream_config(js_downstream, StreamConfig(name=scope.stream, subjects=[scope.event_filter()])),
    )
    await expect_permission_denied(
      downstream,
      watcher,
      lambda: add_consumer_config(
        js_downstream,
        scope.stream,
        ConsumerConfig(
          name=scope.consumer,
          durable_name=scope.consumer,
          deliver_policy=DeliverPolicy.ALL,
          ack_policy=AckPolicy.EXPLICIT,
          max_ack_pending=1,
        ),
      ),
    )

  async def test_bridge_cannot_consume_or_leave_its_own_scope(self) -> None:
    watcher = PermissionViolationWatcher()
    bridge = await self._connect("bridge", error_cb=watcher)
    js_bridge = jetstream(bridge, timeout=1)
    other_bridge = f"other-bridge-{uuid.uuid4().hex[:8]}"
    # Consuming events is the downstream's role; the bridge only publishes.
    await expect_permission_denied(
      bridge, watcher, lambda: subscribe(bridge, event_subject(STATIC_BRIDGE_ID, "message"))
    )
    # Event publication and RPC serving are scoped to the bridge's hierarchy.
    await expect_permission_denied(
      bridge, watcher, lambda: bridge.publish(event_subject(other_bridge, "message"), b"forged")
    )
    await expect_permission_denied(
      bridge, watcher, lambda: bridge.publish(f"xmpp.v1.rpc.{other_bridge}.status.get", b"{}")
    )
    # Stream administration and consumer management are not the bridge's grants.
    scope = random_scope()
    await expect_permission_denied(
      bridge,
      watcher,
      lambda: add_stream_config(js_bridge, StreamConfig(name=scope.stream, subjects=[scope.event_filter()])),
    )
    await expect_permission_denied(
      bridge,
      watcher,
      lambda: add_consumer_config(
        js_bridge,
        STATIC_STREAM,
        ConsumerConfig(
          name=scope.consumer,
          durable_name=scope.consumer,
          deliver_policy=DeliverPolicy.ALL,
          ack_policy=AckPolicy.EXPLICIT,
          max_ack_pending=1,
        ),
      ),
    )
    # Read-only inspection is scoped to the expected stream only.
    await expect_permission_denied(bridge, watcher, lambda: js_bridge.stream_info(scope.stream))
