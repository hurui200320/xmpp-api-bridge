"""JetStream fixtures for the integration tests against the local NATS stack.

The stream and consumer shapes modeled here follow the reference deployment in
docs/20-NATS-Producer.md (Subject and Stream Model, Retention Policy Selection,
One Logical Consumer). Every fixture that creates broker state owns exactly
that state: streams are created under per-test random identifiers and deleted
again by the caller's context manager, so shared broker state can never make
tests order-dependent (see the test isolation rules in AGENTS.md).

Public API: EVENT_KINDS, event_subject, event_filter, NatsScope, random_scope,
create_event_stream, event_stream, pull_events, jetstream, add_stream_config,
add_consumer_config, subscribe, connect_anonymous, connect_account,
PermissionViolationWatcher, expect_permission_denied.
"""

import asyncio
import contextlib
import secrets
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

import nats
from nats.aio.client import Client
from nats.aio.msg import Msg
from nats.errors import NoRespondersError
from nats.js import JetStreamContext
from nats.js.api import (
  AckPolicy,
  ConsumerConfig,
  DeliverPolicy,
  RetentionPolicy,
  StorageType,
  StreamConfig,
)

from .nats_server import SERVER_URL, nats_account

EVENT_KINDS = ("message", "presence", "connection")

# How long ACL assertions wait for the server's -ERR to reach the error
# callback after the denied operation.
_VIOLATION_WAIT_SECONDS = 5.0


def event_subject(bridge_id: str, kind: str) -> str:
  """The event subject for one event kind of a bridge."""
  return f"xmpp.v1.event.{bridge_id}.{kind}"


def event_filter(bridge_id: str) -> str:
  """The capture pattern of a bridge's complete event hierarchy."""
  return f"xmpp.v1.event.{bridge_id}.>"


@dataclass(frozen=True)
class NatsScope:
  """Per-test isolation identity: one bridgeId with its stream and consumer.

  bridgeId and stream share one random token so fixtures and logs stay
  attributable; the consumer gets its own because several consumers may be
  created per test. All values match the bridgeId charset rule from
  20-NATS-Producer.md ([A-Za-z0-9_-]+, one subject token).
  """

  bridge_id: str
  stream: str
  consumer: str

  def event_subject(self, kind: str) -> str:
    return event_subject(self.bridge_id, kind)

  def event_filter(self) -> str:
    return event_filter(self.bridge_id)


def random_scope() -> NatsScope:
  """Random identifiers for one test, so shared broker state stays invisible."""
  token = secrets.token_hex(8)
  return NatsScope(
    bridge_id=f"brg-{token}",
    stream=f"evt-{token}",
    consumer=f"cns-{secrets.token_hex(8)}",
  )


async def create_event_stream(
  js: JetStreamContext,
  scope: NatsScope,
  *,
  retention: RetentionPolicy = RetentionPolicy.LIMITS,
  storage: StorageType = StorageType.FILE,
  subjects: list[str] | None = None,
  max_bytes: int | None = None,
) -> None:
  """Create the stream capturing the scope's event subjects.

  Defaults model the documented event stream (File storage, Limits
  retention); the keyword arguments deliberately allow the unsupported
  configurations (Interest retention, memory storage, mismatched subjects)
  that serve as negative validation inputs for the bridge's stream validator.
  """
  await add_stream_config(
    js,
    StreamConfig(
      name=scope.stream,
      subjects=subjects if subjects is not None else [scope.event_filter()],
      retention=retention,
      storage=storage,
      max_bytes=max_bytes,
    ),
  )


@asynccontextmanager
async def event_stream(
  js: JetStreamContext,
  scope: NatsScope,
  *,
  retention: RetentionPolicy = RetentionPolicy.LIMITS,
  storage: StorageType = StorageType.FILE,
  subjects: list[str] | None = None,
  max_bytes: int | None = None,
) -> AsyncGenerator[None]:
  """Create the scope's event stream and delete exactly it afterwards."""
  await create_event_stream(js, scope, retention=retention, storage=storage, subjects=subjects, max_bytes=max_bytes)
  try:
    yield
  finally:
    await js.delete_stream(scope.stream)


def jetstream(client: Client, timeout: float | None = None) -> JetStreamContext:
  """Typed wrapper over nats-py's `Client.jetstream(**opts)` factory.

  nats-py leaves the factory's options untyped, which strict pyright cannot
  infer; this module is the thin seam where such calls stay (AGENTS.md).
  """
  if timeout is None:
    return client.jetstream()  # pyright: ignore[reportUnknownMemberType]
  return client.jetstream(timeout=timeout)  # pyright: ignore[reportUnknownMemberType]


async def add_stream_config(js: JetStreamContext, config: StreamConfig) -> None:
  """Typed wrapper over nats-py's add_stream with untyped **params."""
  await js.add_stream(config=config)  # pyright: ignore[reportUnknownMemberType]


async def add_consumer_config(js: JetStreamContext, stream: str, config: ConsumerConfig) -> None:
  """Typed wrapper over nats-py's add_consumer with untyped **params."""
  await js.add_consumer(stream=stream, config=config)  # pyright: ignore[reportUnknownMemberType]


async def subscribe(client: Client, subject: str, callback: Callable[[Msg], Awaitable[None]] | None = None) -> None:
  """Typed wrapper over nats-py's partially unknown subscription factory."""
  await client.subscribe(subject, cb=callback)  # pyright: ignore[reportUnknownMemberType]


async def connect_anonymous() -> Client:
  """Attempt an unauthenticated connection (the ACL rejection test's operation)."""

  # A no-op error callback keeps the expected auth-rejection noise out of the
  # test output; the test asserts on the raised exception.
  async def ignore_error(_error: Exception) -> None:
    return None

  # The client is constructed explicitly instead of via nats.connect so a
  # rejected handshake can be cleaned up: nats-py raises from
  # _process_connect_init without closing the transport, and the leaked
  # socket would only surface as a ResourceWarning after the test's event
  # loop is gone (the observed suite noise this prevents).
  client = Client()
  try:
    await client.connect(  # pyright: ignore[reportUnknownMemberType]
      SERVER_URL, allow_reconnect=False, connect_timeout=5, max_reconnect_attempts=0, error_cb=ignore_error
    )
  except Exception:
    # Best-effort cleanup: the handshake error is the authoritative failure
    # and is re-raised below, so a close-time transport error must not mask it.
    with contextlib.suppress(Exception):
      await client.close()
    raise
  return client


async def pull_events(js: JetStreamContext, *, stream: str, durable: str) -> JetStreamContext.PullSubscription:
  """Create a durable pull consumer with the documented base config and bind it.

  The consumer is unfiltered so it covers all three event classes, starts at
  DeliverPolicy.ALL, requires explicit acknowledgement, and allows at most one
  outstanding delivery (20-NATS-Producer.md, One Logical Consumer). The
  consumer is created explicitly instead of through pull_subscribe's
  auto-creation, which would silently filter the consumer to one subject.
  """
  await add_consumer_config(
    js,
    stream,
    ConsumerConfig(
      name=durable,
      durable_name=durable,
      deliver_policy=DeliverPolicy.ALL,
      ack_policy=AckPolicy.EXPLICIT,
      max_ack_pending=1,
    ),
  )
  return await js.pull_subscribe_bind(durable=durable, stream=stream)


class PermissionViolationWatcher:
  """Collects errors reported through nats-py's error callback.

  The server reports publish/subscribe permission violations as a `-ERR`
  protocol error and keeps the connection open; nats-py surfaces those only
  through error_cb (nats.aio.client._process_err), never as a raised
  exception, and requires the callback to be a coroutine function. ACL tests
  therefore pass the bound `record` method to `connect_account` and assert on
  the captured errors.
  """

  def __init__(self) -> None:
    self.errors: list[Exception] = []

  async def record(self, error: Exception) -> None:
    self.errors.append(error)

  async def wait_for_violation(self, needle: str, *, after: int = 0) -> str:
    """Wait for a captured error containing `needle`; return its text.

    `after` excludes errors captured before the operation under test started
    (pass the watcher's length then). Fails the test when no matching error
    arrives within _VIOLATION_WAIT_SECONDS, which is also the outcome when
    the operation unexpectedly succeeded because the credentials were too
    broad.
    """
    timeout = _VIOLATION_WAIT_SECONDS
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
      for error in self.errors[after:]:
        # nats-py lowercases the server's -ERR text ("permissions violation
        # for publish to ..."), so the match is case-insensitive.
        text = str(error)
        if needle.lower() in text.lower():
          return text
      await asyncio.sleep(0.05)
    captured = [str(error) for error in self.errors[after:]]
    raise AssertionError(f"no permissions error matching {needle!r} within {timeout}s; captured: {captured}")


async def connect_account(user: str, *, error_cb: PermissionViolationWatcher | None = None) -> Client:
  """Connect to the test server with a static user's credentials."""
  credentials = nats_account(user)
  # Reconnection is disabled so a broker failure fails the test loudly instead
  # of being masked by transparent reconnects; it also makes an auth rejection
  # raise immediately instead of retrying forever.
  # nats.connect's **options parameter is untyped; this module is the thin
  # seam where those calls stay (AGENTS.md).
  return await nats.connect(  # pyright: ignore[reportUnknownMemberType]
    SERVER_URL,
    user=credentials.user,
    password=credentials.password,
    allow_reconnect=False,
    connect_timeout=10,
    max_reconnect_attempts=0,
    # nats-py validates that the callback is a coroutine function, which the
    # watcher instance itself is not; the bound method is.
    error_cb=error_cb.record if error_cb is not None else None,
  )


async def expect_permission_denied(
  client: Client,
  watcher: PermissionViolationWatcher,
  operation: Callable[[], Awaitable[object]],
) -> str:
  """Run `operation` and assert that a permissions violation is reported for it.

  JetStream API requests whose publish is denied raise NoRespondersError or a
  client-side timeout (the denied publish never reaches a responder), so those
  transport symptoms are expected here; the authoritative denial signal is the
  `-ERR` captured by the watcher. Any other exception propagates: an
  authorized-but-failing operation must fail the test loudly instead of being
  misread as a denial.
  """
  marker = len(watcher.errors)
  with contextlib.suppress(NoRespondersError, TimeoutError):
    await operation()
  await client.flush()
  return await watcher.wait_for_violation("Permissions Violation", after=marker)
