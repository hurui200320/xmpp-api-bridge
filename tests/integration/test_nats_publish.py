"""Integration tests for the ordered publication path against the real JetStream stack.

These drive a real NatsConnection and EventPublisher with the static bridge credentials (the ACL
only lets the bridge account publish its own event hierarchy, see test_nats_stack.py for the ACL
matrix) against the real NATS 2.15 server: every ConnectionState is published, read back through a
downstream pull consumer, and validated against the real ConnectionEvent schema; identity reuse and
server-side deduplication are proven under the static stream's duplicate window; a container restart
suspends the path and recovery confirms the event; and both terminal cases (retry-budget exhaustion
on unconfirmable publishes, an expected-stream mismatch rejection) are driven against the real
broker.
"""

import asyncio
import json
import unittest
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, cast

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.api import RetentionPolicy, StorageType, StreamConfig
from pydantic import SecretStr

from xmpp_api_bridge.config import NatsConfig, PublicationRetryConfig
from xmpp_api_bridge.events import ConnectionEvent, ConnectionState
from xmpp_api_bridge.nats_io import EventPublisher, NatsConnection, PublicationFailure, wire
from xmpp_api_bridge.runtime_status import DegradedReason, RuntimeStatus

from .compose_stack import docker_compose_available, get_stack
from .nats_fixtures import connect_account, create_event_stream, jetstream, pull_events, random_scope
from .nats_server import SERVER_URL, STATIC_BRIDGE_ID, STATIC_STREAM, get_test_nats_server, nats_account

# The static stream is shared across tests, so every read-back filters by this test's own eventIds;
# the per-test durable consumer carries a random name instead of reused protocol state (AGENTS.md,
# test isolation).
_SCHEMA_PATH = Path(__file__).resolve().parent.parent.parent / "docs" / "nats-schema.yaml"
_EPOCH = "3f7d2c1a-9b4e-4f6a-8c2d-1e5f7a9b3c4d"
_ALL_STATES = (
  ConnectionState.CONNECTED,
  ConnectionState.RESUMED,
  ConnectionState.RECONNECTED_FRESH,
  ConnectionState.DISCONNECTED,
)
# Generous bounds around a container restart: the outage, reconnection, and fresh validation must
# all land well within them (test_nats_io.py uses the same calibration).
_OUTAGE_OBSERVE_SECONDS = 60.0
_RECOVERY_SECONDS = 90.0
# Bounded read-back: this many consecutive empty fetch rounds mean the stream is drained.
_EMPTY_FETCH_LIMIT = 3


def _connection_event_validator() -> Draft202012Validator:
  """A validator rooted at the schema's ConnectionEvent definition, format checking enabled."""
  loaded: Any = yaml.safe_load(_SCHEMA_PATH.read_text(encoding="utf-8"))
  defs = cast("dict[str, Any]", loaded["$defs"])
  schema = {"$ref": "#/$defs/ConnectionEvent", "$defs": defs}
  return Draft202012Validator(schema, format_checker=FormatChecker())


def _event(state: ConnectionState, reason: str | None = None) -> ConnectionEvent:
  return ConnectionEvent.create(stream_epoch=_EPOCH, state=state, reason=reason)


@asynccontextmanager
async def _drained_events(
  js: JetStreamContext,
) -> AsyncGenerator[Callable[[], Awaitable[Msg | None]]]:
  """Yield a zero-argument fetcher that acks and returns one stored message at a time (or None).

  The documented consumer config allows at most one outstanding delivery
  (20-NATS-Producer.md, One Logical Consumer), so the fetcher delivers one message per call and
  acknowledges it before the next: an unacked message would block every later fetch. The consumer
  is created with a random durable name and deleted afterwards, so no consumer state outlives the
  caller (AGENTS.md, test isolation).
  """
  durable = f"pub-{uuid.uuid4().hex[:12]}"
  subscription = await pull_events(js, stream=STATIC_STREAM, durable=durable)

  async def fetch_one() -> Msg | None:
    try:
      batch = await subscription.fetch(batch=1, timeout=1.0)
    except NatsTimeoutError:
      return None
    await batch[0].ack_sync(timeout=5.0)
    return batch[0]

  try:
    yield fetch_one
  finally:
    admin_client = await connect_account("admin")
    try:
      await jetstream(admin_client).delete_consumer(STATIC_STREAM, durable)
    finally:
      await admin_client.drain()


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class PublishIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """Shared plumbing: stack readiness, wrapper/publisher bookkeeping, and read-back helpers."""

  async def asyncSetUp(self) -> None:
    self._wrappers: list[NatsConnection] = []
    self._clients: list[Client] = []
    self.validator = _connection_event_validator()
    await get_test_nats_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    for wrapper in self._wrappers:
      await wrapper.close()
    for client in self._clients:
      if not client.is_closed:
        await client.drain()
    self._wrappers = []
    self._clients = []

  def _make_publisher(
    self,
    *,
    bridge_id: str = STATIC_BRIDGE_ID,
    expected_stream: str = STATIC_STREAM,
    retry: PublicationRetryConfig | None = None,
    user: str = "bridge",
  ) -> tuple[NatsConnection, EventPublisher, RuntimeStatus]:
    """A wrapper plus publisher over a real RuntimeStatus with other components' milestones pre-set."""
    account = nats_account(user)
    config = NatsConfig(
      servers=(SERVER_URL,),
      user=account.user,
      password=SecretStr(account.password),
      expected_stream=expected_stream,
    )
    status = RuntimeStatus()
    status.mark_storage_ready()
    status.set_rpc_subscriptions_installed(True)
    wrapper = NatsConnection(config, bridge_id, status)
    self._wrappers.append(wrapper)
    publisher = EventPublisher(
      wrapper,
      bridge_id,
      retry if retry is not None else PublicationRetryConfig(max_attempts=10, timeout_seconds=5.0),
      status,
    )
    return wrapper, publisher, status

  async def _start_publisher(self, **kwargs: Any) -> tuple[NatsConnection, EventPublisher, RuntimeStatus]:
    """A publisher whose wrapper is connected and whose expected stream passed validation."""
    wrapper, publisher, status = self._make_publisher(**kwargs)
    await wrapper.connect()
    outcome = await wrapper.validate_expected_stream()
    self.assertTrue(outcome.ok, outcome.detail)
    return wrapper, publisher, status

  async def _admin_js(self) -> JetStreamContext:
    client = await connect_account("admin")
    self._clients.append(client)
    return jetstream(client)

  async def _stored_payloads(self, event_ids: set[str] | None = None) -> list[dict[str, Any]]:
    """Every retained event payload (optionally filtered to the given eventIds), in stored order."""
    js = await self._admin_js()
    payloads: list[dict[str, Any]] = []
    async with _drained_events(js) as fetch_one:
      empty_rounds = 0
      while empty_rounds < _EMPTY_FETCH_LIMIT:
        message = await fetch_one()
        if message is None:
          empty_rounds += 1
          continue
        empty_rounds = 0
        payload = cast("dict[str, Any]", json.loads(message.data))
        if event_ids is None or payload.get("eventId") in event_ids:
          payloads.append(payload)
    return payloads

  async def _wait_until(self, predicate: Callable[[], bool], description: str, within_seconds: float) -> None:
    deadline = asyncio.get_running_loop().time() + within_seconds
    while asyncio.get_running_loop().time() < deadline:
      if predicate():
        return
      await asyncio.sleep(0.2)
    self.fail(f"{description} not reached within {within_seconds}s")


class OrderAndPayloadTest(PublishIntegrationTest):
  async def test_every_state_is_published_in_order_with_a_schema_valid_payload(self) -> None:
    _, publisher, status = await self._start_publisher()
    events = [_event(state, f"integration {state.value}") for state in _ALL_STATES]
    for event in events:
      await publisher.publish(event)
    # The first confirmed stream boundary ended the startup phase.
    self.assertIsNone(status.snapshot().degraded_reason)
    ours = await self._stored_payloads({event.event_id for event in events})
    self.assertEqual(len(ours), len(events))
    # The stored order matches the submission order (committed ingestion order).
    self.assertEqual([payload["eventId"] for payload in ours], [event.event_id for event in events])
    for payload in ours:
      errors = list(self.validator.iter_errors(payload))  # pyright: ignore[reportUnknownMemberType] -- jsonschema's iter_errors overloads are not fully typed
      self.assertEqual(errors, [], payload)

  async def test_the_wire_identity_is_the_event_id(self) -> None:
    _, publisher, _ = await self._start_publisher()
    event = _event(ConnectionState.CONNECTED)
    await publisher.publish(event)
    js = await self._admin_js()
    async with _drained_events(js) as fetch_one:
      delivered: Msg | None = None
      empty_rounds = 0
      while delivered is None and empty_rounds < _EMPTY_FETCH_LIMIT:
        message = await fetch_one()
        if message is None:
          empty_rounds += 1
          continue
        empty_rounds = 0
        if message.headers is not None and message.headers.get("Nats-Msg-Id") == event.event_id:
          delivered = message
    self.assertIsNotNone(delivered, "the event was not stored under its Nats-Msg-Id")
    assert delivered is not None
    # The header-level identity that JetStream deduplicates is the event's eventId, and the payload
    # carries the same value.
    self.assertEqual(json.loads(delivered.data)["eventId"], event.event_id)


class DeduplicationTest(PublishIntegrationTest):
  async def test_resending_one_identity_within_the_duplicate_window_stores_it_once(self) -> None:
    _, publisher, _ = await self._start_publisher()
    event = _event(ConnectionState.RESUMED)
    await publisher.publish(event)
    # The same event value published again is the publish-retry scenario: the server deduplicates
    # the Nats-Msg-Id within the stream's duplicate window and confirms the retry with duplicate=True.
    await publisher.publish(event)
    matches = await self._stored_payloads({event.event_id})
    self.assertEqual(len(matches), 1)

  async def test_the_server_confirms_a_retry_as_a_duplicate_ack(self) -> None:
    # The deduplication is observable on the attempt result: the wire seam's CONFIRMED attempt
    # carries the server's duplicate flag for a re-sent Nats-Msg-Id.
    wrapper, _, _ = await self._start_publisher()
    message_id = uuid.uuid4().hex
    payload = _event(ConnectionState.CONNECTED).to_json_bytes()
    first = await wrapper.publish_once(
      subject=f"xmpp.v1.event.{STATIC_BRIDGE_ID}.connection",
      payload=payload,
      message_id=message_id,
      timeout=5.0,
    )
    second = await wrapper.publish_once(
      subject=f"xmpp.v1.event.{STATIC_BRIDGE_ID}.connection",
      payload=payload,
      message_id=message_id,
      timeout=5.0,
    )
    self.assertIs(first.outcome, wire.PublishAttemptOutcome.CONFIRMED, first.detail)
    assert first.confirmation is not None
    self.assertFalse(first.confirmation.duplicate)
    self.assertIs(second.outcome, wire.PublishAttemptOutcome.CONFIRMED, second.detail)
    assert second.confirmation is not None
    self.assertTrue(second.confirmation.duplicate)


class OutageTest(PublishIntegrationTest):
  async def test_an_outage_suspends_the_event_and_recovery_confirms_it_once(self) -> None:
    _, publisher, status = await self._start_publisher()
    # The first-boundary milestone belongs to the composition slice; pre-set it so the readiness
    # reason during the outage is the NATS group's, not the startup phase (test_nats_io.py pattern).
    status.mark_first_boundary_confirmed()
    event = _event(ConnectionState.CONNECTED, "outage test")
    restart = asyncio.create_task(asyncio.to_thread(get_stack().compose, "restart", "nats", timeout=120.0))
    try:
      # The outage is observed first, so the publish runs against a dead transport: the attempt
      # cannot be transmitted and the event stays unconfirmed, with the path holding backpressure
      # until the documented recovery (reconnect + fresh validation).
      await self._wait_until(
        lambda: status.snapshot().degraded_reason is DegradedReason.NATS_UNAVAILABLE,
        "the transport loss to be observed",
        _OUTAGE_OBSERVE_SECONDS,
      )
      publish_task = asyncio.create_task(publisher.publish(event))
      result = await restart
      if result.returncode != 0:
        self.fail(f"compose restart failed ({result.returncode}): {result.stderr.decode(errors='replace').strip()}")
      await asyncio.wait_for(publish_task, timeout=_RECOVERY_SECONDS)
      # Recovery may pass through several transport cycles during the restart tail; readiness is
      # what the publish completion proves plus this bounded wait.
      await self._wait_until(lambda: status.snapshot().is_ready, "readiness after recovery", _RECOVERY_SECONDS)
    finally:
      if not restart.done():
        restart.cancel()
        await asyncio.gather(restart, return_exceptions=True)
    self.assertIsNone(status.snapshot().degraded_reason)
    matches = await self._stored_payloads({event.event_id})
    self.assertEqual(len(matches), 1)


class TerminalFailureTest(PublishIntegrationTest):
  async def test_budget_exhaustion_on_unconfirmable_publishes_latches_a_terminal_failure(self) -> None:
    # The stream that passed validation is deleted underneath the publisher: every publish is
    # addressed to a connected broker but nothing confirms it (no responder for the event subject,
    # the TRANSIENT classification), so the configured budget exhausts and the definitive failure
    # latches for the process lifetime. The scope is ephemeral: its stream was already deleted and
    # its credentials are the admin's, whose publish grant covers the scope's subjects.
    scope = random_scope()
    js = await self._admin_js()
    await create_event_stream(js, scope)
    wrapper, publisher, status = self._make_publisher(
      bridge_id=scope.bridge_id,
      expected_stream=scope.stream,
      user="admin",
      retry=PublicationRetryConfig(max_attempts=2, timeout_seconds=0.5),
    )
    await wrapper.connect()
    outcome = await wrapper.validate_expected_stream()
    self.assertTrue(outcome.ok, outcome.detail)
    self.assertTrue(await js.delete_stream(scope.stream))
    event = _event(ConnectionState.CONNECTED)
    with self.assertRaises(PublicationFailure) as ctx:
      await publisher.publish(event)
    self.assertTrue(ctx.exception.terminal)
    self.assertIs(status.snapshot().degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)
    self.assertFalse(status.snapshot().is_up)
    # The latched path refuses a later event unadmitted, without touching the broker.
    with self.assertRaises(PublicationFailure) as ctx:
      await publisher.publish(_event(ConnectionState.DISCONNECTED))
    self.assertTrue(ctx.exception.terminal)

  async def test_an_expected_stream_mismatch_is_a_definitive_rejection(self) -> None:
    # A publish whose expected stream does not capture the subject gets a definitive JetStream
    # rejection from the server: wire.publish classifies it REJECTED for the publisher's terminal
    # path (unit-covered), here proven against the real server's answer. The wrapper's own
    # validation would refuse this stream for the event hierarchy, so the raw attempt seam carries
    # the publish instead of the gated publisher.
    admin_js = await self._admin_js()
    other_stream = f"other-{uuid.uuid4().hex[:8]}"
    try:
      # nats-py's add_stream carries untyped **params, which strict pyright cannot infer; this test
      # module is the thin seam over nats-py for that call (see nats_fixtures.add_stream_config).
      await admin_js.add_stream(  # pyright: ignore[reportUnknownMemberType]
        config=StreamConfig(
          name=other_stream,
          subjects=[f"xmpp.v1.event.unused-{uuid.uuid4().hex[:8]}.>"],
          retention=RetentionPolicy.LIMITS,
          storage=StorageType.FILE,
        )
      )
      wrapper, _, status = self._make_publisher(expected_stream=other_stream)
      await wrapper.connect()
      attempt = await wrapper.publish_once(
        subject=f"xmpp.v1.event.{STATIC_BRIDGE_ID}.connection",
        payload=_event(ConnectionState.CONNECTED).to_json_bytes(),
        message_id=uuid.uuid4().hex,
        timeout=5.0,
      )
      self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.REJECTED, attempt.detail)
      # The mismatch never latched anything: no publication was confirmed or refused on the ordered
      # path, so the process has no terminal latch (readiness reflects this connection's failed
      # validation instead).
      self.assertTrue(status.snapshot().is_up)
      self.assertIsNot(status.snapshot().degraded_reason, DegradedReason.INGESTION_DELIVERY_FAILURE)
    finally:
      await admin_js.delete_stream(other_stream)


if __name__ == "__main__":
  unittest.main()
