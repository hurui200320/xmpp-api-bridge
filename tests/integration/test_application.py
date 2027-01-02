"""Integration tests for the composed application (main.run_bridge) against the real stack.

The composed process runs in-process (``run_bridge`` on the test's own loop) against the real
Prosody and the real JetStream-enabled NATS server: an ephemeral XMPP account, a per-test random
bridgeId and event stream, a real loopback TCP relay in front of Prosody for the stream-loss
scenarios, and real TCP probe clients. The assertions follow issue #17's integration acceptance:
correctly ordered connection events with the documented epoch rules (docs/20-NATS-Producer.md,
Event Envelope and Identity), ``/health=UP`` while ``/ready=NOT_READY`` because the Phase 0
business RPC is absent (docs/40-Health-Probe.md, Readiness Conditions), and a graceful SIGINT
stop that releases every client, socket, task, and lock.

Issue #18 (Phase 0.4.2) closes the remaining end-to-end acceptance: a Direct TLS startup variant
of the composed process, a definitive ingestion failure whose latch answers the real probes
``DOWN`` until the non-zero stop, and an invalid startup (an XMPP session that cannot be
established) with the same terminal-probe contract (docs/40-Health-Probe.md, State Transitions).

The composed bridge's NATS credentials are the admin account's: the statically scoped bridge
account cannot publish to a per-test bridgeId's subjects, and the test isolation rules require
per-test streams (AGENTS.md, "Test isolation"); the scoped-credential behavior itself is covered
by the nats_io suites.
"""

import asyncio
import contextlib
import json
import os
import signal
import socket
import tempfile
import unittest
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from nats.aio.client import Client
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.errors import NotFoundError

from support.quiescence import assert_quiescent
from xmpp_api_bridge.application import ApplicationCoordinator
from xmpp_api_bridge.config import BridgeConfig, TlsMode, load_config
from xmpp_api_bridge.main import compose, run_bridge
from xmpp_api_bridge.omemo_storage import OmemoStorage

from .compose_stack import docker_compose_available
from .nats_fixtures import connect_account, create_event_stream, event_stream, jetstream, pull_events, random_scope
from .nats_server import SERVER_URL, get_test_nats_server, nats_account
from .tcp_relay import TcpRelay
from .xmpp_server import (
  CA_CERT_PATH,
  DIRECT_TLS_PORT,
  DOMAIN,
  HOST,
  STARTTLS_PORT,
  get_test_server,
  settle_server_caps_verification,
  smacks_hibernation_seconds,
)

_PROBE_READ_SECONDS = 2.0
_STARTUP_SECONDS = 60.0
_EVENT_WAIT_SECONDS = 90.0
# The graceful stop's worst case (XMPP disconnect, bounded drain join, NATS drain) plus the
# preempted-startup teardown; a stop that outlives the bound falls back to cancelling the task.
_TEARDOWN_STOP_SECONDS = 30.0
# The worst case of the paths whose terminal latch the tests await: the small publication budget
# the ingestion-failure test configures (its attempts and timeouts), and the XMPP wrapper's
# bounded connect window plus its teardown for the invalid-startup test (the bounds live in
# xmpp/client.py as _CONNECT_TIMEOUT_SECONDS and _DISCONNECT_TIMEOUT_SECONDS). A bound at or
# below the wrapper's own window would race the late latch and misreport it as a missing probe
# answer. The probe poll below fails loudly instead of waiting for _STARTUP_SECONDS when the
# latch never arrives.
_LATCH_SECONDS = 45.0
_HEALTH = b"/health"
_READY = b"/ready"
_UP_BODY = b'{"status":"UP"}'
_DOWN_BODY = b'{"status":"DOWN"}'
_NOT_READY_BODY = b'{"status":"NOT_READY"}'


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


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class ApplicationIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """The composed process end to end: ordered events, probe answers, and a graceful SIGINT stop."""

  async def asyncSetUp(self) -> None:
    self._nats_clients: list[Client] = []
    self._relays: list[TcpRelay] = []
    self._bridge_task: asyncio.Task[int] | None = None
    self._coordinator: ApplicationCoordinator | None = None
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self._storage_dir = Path(self._tmp.name) / "omemo"
    self._config_path = Path(self._tmp.name) / "config.toml"
    await get_test_nats_server().ensure_ready()
    await get_test_server().ensure_ready()
    self._user, self._password = await get_test_server().register_ephemeral_account()
    self._scope = random_scope()
    admin = await connect_account("admin")
    self._nats_clients.append(admin)
    self._js = jetstream(admin)

  async def asyncTearDown(self) -> None:
    # The composed process must not survive the test as leaked tasks: a run_bridge task that is
    # still running is stopped through its coordinator's stop request (cancelling the task alone
    # would skip the uniform teardown and leak the listener, the clients, and the storage lock),
    # with the cancellation as the last-resort fallback after the bounded wait.
    if self._bridge_task is not None and not self._bridge_task.done():
      if self._coordinator is not None:
        self._coordinator.request_stop()
      try:
        await asyncio.wait_for(asyncio.shield(self._bridge_task), _TEARDOWN_STOP_SECONDS)
      except TimeoutError:
        self._bridge_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
          await self._bridge_task
      except Exception:
        # The composed run ended with an unexpected failure during the teardown; the task's
        # outcome was retrieved by this await, and the test's own failure already reports it.
        pass
    elif self._bridge_task is not None:
      # Retrieve a finished task's outcome so no exception stays unretrieved.
      with contextlib.suppress(BaseException):
        self._bridge_task.result()
    for relay in self._relays:
      await relay.close()
    for client in self._nats_clients:
      if not client.is_closed:
        with contextlib.suppress(Exception):
          await client.drain()

  def _bridge_config(
    self,
    relay_port: int,
    *,
    tls_mode: TlsMode = TlsMode.STARTTLS,
    password: str | None = None,
    publication: tuple[int, float] | None = None,
  ) -> BridgeConfig:
    """Write the composed bridge's TOML (per-test identifiers, relayed XMPP endpoint) and parse it.

    ``tls_mode`` selects the transport variant under test (the relay pipes raw bytes, so Direct
    TLS negotiates through it unchanged), ``password`` overrides the account's real password for
    the invalid-startup scenario, and ``publication`` overrides the ``(max_attempts,
    timeout_seconds)`` retry budget the composed publisher runs with.
    """
    account = nats_account("admin")
    lines = [
      f'bridge_id = "{self._scope.bridge_id}"',
      'initial_presence_mode = "BRIDGE"',
      "[xmpp]",
      f'jid = "{self._user}@{DOMAIN}"',
      f'password = "{password if password is not None else self._password}"',
      f'tls_mode = "{tls_mode.value}"',
      f'tls_ca_file = "{CA_CERT_PATH}"',
      f'host = "{HOST}"',
      f"port = {relay_port}",
      "[nats]",
      f'servers = ["{SERVER_URL}"]',
      f'user = "{account.user}"',
      f'password = "{account.password}"',
      f'expected_stream = "{self._scope.stream}"',
    ]
    if publication is not None:
      # The terminal-failure test exhausts the budget quickly; a section the other scenarios
      # omit keeps their timing on the documented defaults.
      attempts, timeout_seconds = publication
      lines += ["[publication]", f"max_attempts = {attempts}", f"timeout_seconds = {timeout_seconds}"]
    lines += [
      "[storage]",
      f'state_dir = "{self._storage_dir}"',
      "[probe]",
      'listen_address = "127.0.0.1"',
      f"listen_port = {_free_port()}",
    ]
    self._config_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return load_config(environ={"XAB_CONFIG": str(self._config_path)})

  async def _start_bridge(
    self,
    *,
    tls_mode: TlsMode = TlsMode.STARTTLS,
    password: str | None = None,
    publication: tuple[int, float] | None = None,
  ) -> tuple[asyncio.Task[int], BridgeConfig, TcpRelay, ApplicationCoordinator]:
    """Start the composed process in-process behind a fresh relay; return the task, config, relay.

    The coordinator is captured through ``run_bridge``'s ``compose`` seam so the test can settle
    the wrapper's server-caps verification (the upstream slixmpp stranding recorded in
    docs/99-TODO.md) while the session is still alive, exactly like the wrapper suites do. The
    keyword arguments forward to ``_bridge_config``.
    """
    relay = TcpRelay(HOST, DIRECT_TLS_PORT if tls_mode is TlsMode.DIRECT_TLS else STARTTLS_PORT)
    self._relays.append(relay)
    relay_port = await relay.start()
    config = self._bridge_config(relay_port, tls_mode=tls_mode, password=password, publication=publication)
    captured: list[ApplicationCoordinator] = []

    def capturing_compose(parsed: BridgeConfig) -> ApplicationCoordinator:
      coordinator = compose(parsed)
      captured.append(coordinator)
      # Record the handle on the test as soon as the coordinator exists: a failed startup wait
      # (``_wait_probe`` below) must still leave ``asyncTearDown`` a coordinator to request the
      # graceful stop on, instead of falling back to the cancellation that skips the uniform
      # teardown (the tearDown docstring).
      self._coordinator = coordinator
      return coordinator

    task = asyncio.create_task(run_bridge(config, compose=capturing_compose))
    self._bridge_task = task
    await self._wait_probe(config, _READY, 503, within_seconds=_STARTUP_SECONDS)
    return task, config, relay, captured[0]

  async def _settle_server_caps(self, coordinator: ApplicationCoordinator) -> None:
    """Settle and detach the wrapper's server-caps verification (docs/99-TODO.md, upstream).

    White-box reach into the coordinator's XMPP wrapper (AGENTS.md, "Underscore means internal"),
    the same reach the shared helper performs on a suite-owned wrapper.
    """
    await settle_server_caps_verification(coordinator._xmpp)  # pyright: ignore[reportPrivateUsage]

  async def _await_xmpp_disconnected(self, coordinator: ApplicationCoordinator) -> None:
    """Wait until the terminal ingestion failure's XMPP disconnect has taken effect.

    White-box reach into the coordinator's XMPP wrapper (AGENTS.md, "Underscore means internal"),
    the same reach ``_settle_server_caps`` performs. The latch lands before the disconnect
    completes (the drain's terminal branch in transition_drain.py; the reaction it shares with the
    startup's first-boundary path is application.py's ``_disconnect_for_terminal_ingestion_failure``),
    so the probe-observed latch alone
    proves nothing about the disconnect; what this assertion pins is the documented consequence
    that the bridge must not keep reconnecting XMPP behind a terminal latch (application.py,
    module docstring), which the probes cannot distinguish.
    """
    deadline = asyncio.get_running_loop().time() + _LATCH_SECONDS
    while coordinator._xmpp.is_connected:  # pyright: ignore[reportPrivateUsage]
      if asyncio.get_running_loop().time() >= deadline:
        self.fail("the terminal ingestion latch did not disconnect the XMPP client")
      await asyncio.sleep(0.05)

  async def _release_test_collaborators(self, relay: TcpRelay) -> None:
    """Release the test's own long-lived collaborators before the quiescence assertion.

    Called after the per-test stream is deleted (its context manager needs the admin client's
    JetStream context), so the drain runs last; a timed-out drain falls back to a hard close so
    no nats-py task outlives the test either way.
    """
    await relay.close()
    if relay in self._relays:
      self._relays.remove(relay)
    for client in self._nats_clients:
      if not client.is_closed:
        try:
          await asyncio.wait_for(client.drain(), 5.0)
        except Exception:
          with contextlib.suppress(Exception):
            await client.close()
    self._nats_clients.clear()

  async def _wait_probe(self, config: BridgeConfig, route: bytes, status: int, *, within_seconds: float) -> None:
    deadline = asyncio.get_running_loop().time() + within_seconds
    last: tuple[int, bytes] | None = None
    while asyncio.get_running_loop().time() < deadline:
      try:
        last = await _probe(config.probe.listen_port, route)
        if last[0] == status:
          return
      except OSError:
        last = None
      await asyncio.sleep(0.1)
    self.fail(f"{route!r} never answered {status} within {within_seconds}s (last: {last})")

  async def _fetch_events(
    self, subscription: JetStreamContext.PullSubscription, total: int, *, within_seconds: float
  ) -> list[dict[str, Any]]:
    """Fetch `total` events with the documented consumer's serial acknowledgement, or fail loudly."""
    events: list[dict[str, Any]] = []
    deadline = asyncio.get_running_loop().time() + within_seconds
    while len(events) < total:
      remaining = asyncio.get_running_loop().time()
      if remaining >= deadline:
        self.fail(f"only {len(events)}/{total} events arrived within {within_seconds}s")
      try:
        batch = await subscription.fetch(batch=total - len(events), timeout=1.0)
      except NatsTimeoutError:
        continue
      for message in batch:
        payload = cast("dict[str, Any]", json.loads(message.data))
        events.append(payload)
        await message.ack_sync(timeout=5.0)
    return events

  async def _subscribe(self) -> JetStreamContext.PullSubscription:
    return await pull_events(self._js, stream=self._scope.stream, durable=f"cns-{uuid.uuid4().hex[:12]}")

  async def _assert_stopped_cleanly(self, config: BridgeConfig) -> None:
    """The process released everything: probe gone, storage lock free for the next process."""
    self.assertTrue(await _refused(config.probe.listen_port), "the probe listener is still serving")
    storage = await OmemoStorage.open(config.storage)
    await storage.close()

  async def test_connection_events_keep_epoch_on_resumption_and_stop_gracefully(self) -> None:
    async with event_stream(self._js, self._scope):
      task, config, relay, coordinator = await self._start_bridge()
      subscription = await self._subscribe()
      try:
        connected = await self._fetch_events(subscription, 1, within_seconds=_EVENT_WAIT_SECONDS)
        self.assertEqual([event["connection"]["state"] for event in connected], ["CONNECTED"])
        self.assertEqual(connected[0]["kind"], "CONNECTION")
        self.assertIsNone(connected[0]["rawXml"])
        epoch = connected[0]["streamEpoch"]
        parsed_at = datetime.fromisoformat(cast("str", connected[0]["receivedAt"]).replace("Z", "+00:00"))
        self.assertIsNotNone(parsed_at.tzinfo)
        self.assertLessEqual(
          (datetime.now(UTC) - parsed_at).total_seconds(), _EVENT_WAIT_SECONDS, "unrealistic receivedAt"
        )
        await self._settle_server_caps(coordinator)
        # /health=UP while /ready=NOT_READY: the Phase 0 RPC subscriptions are absent (issue #17).
        self.assertEqual(await _probe(config.probe.listen_port, _HEALTH), (200, _UP_BODY))
        self.assertEqual(await _probe(config.probe.listen_port, _READY), (503, _NOT_READY_BODY))
        # Transport loss with the server hibernating the session: the recovery resumes it.
        relay.abort_sessions()
        resumed = await self._fetch_events(subscription, 2, within_seconds=_EVENT_WAIT_SECONDS)
        self.assertEqual([event["connection"]["state"] for event in resumed], ["DISCONNECTED", "RESUMED"])
        # The loss selects no new epoch, and the resumption retains the logical stream's epoch.
        self.assertEqual(resumed[0]["streamEpoch"], epoch)
        self.assertEqual(resumed[1]["streamEpoch"], epoch)
        # Ordinary XMPP loss never changes the probe answers (docs/40-Health-Probe.md).
        self.assertEqual(await _probe(config.probe.listen_port, _HEALTH), (200, _UP_BODY))
        self.assertEqual(await _probe(config.probe.listen_port, _READY), (503, _NOT_READY_BODY))
      finally:
        # The signal is sent only while the composed run is still active: a task that already
        # finished restored the platform default handler, and a signal now would raise
        # KeyboardInterrupt in the test runner instead of failing the assertions below.
        if not task.done():
          os.kill(os.getpid(), signal.SIGINT)
      self.assertEqual(await task, 0, "the graceful SIGINT stop must exit with code 0")
      await self._assert_stopped_cleanly(config)
    # The per-test stream is deleted now; releasing the test's own collaborators is next, and the
    # quiescence assertion comes last (the admin client's drain must precede it).
    await self._release_test_collaborators(relay)
    await assert_quiescent(self)

  async def test_failed_resumption_allocates_a_fresh_epoch_and_stops_gracefully(self) -> None:
    async with event_stream(self._js, self._scope):
      task, config, relay, coordinator = await self._start_bridge()
      subscription = await self._subscribe()
      try:
        connected = await self._fetch_events(subscription, 1, within_seconds=_EVENT_WAIT_SECONDS)
        epoch = connected[0]["streamEpoch"]
        await self._settle_server_caps(coordinator)
        # The recovery must find no hibernated session: the relay refuses every reconnect for
        # twice the stack's hibernation window, then reopens (the failed-resumption pattern of
        # the stream-management suite).
        relay.pause_accepting()
        relay.abort_sessions()
        await asyncio.sleep(2 * smacks_hibernation_seconds())
        await relay.resume_accepting()
        fresh = await self._fetch_events(subscription, 2, within_seconds=_EVENT_WAIT_SECONDS)
        self.assertEqual([event["connection"]["state"] for event in fresh], ["DISCONNECTED", "RECONNECTED_FRESH"])
        self.assertEqual(fresh[0]["streamEpoch"], epoch, "the loss must not select a new epoch")
        self.assertNotEqual(fresh[1]["streamEpoch"], epoch, "the fresh stream must allocate a new epoch")
      finally:
        # The signal is sent only while the composed run is still active: a task that already
        # finished restored the platform default handler, and a signal now would raise
        # KeyboardInterrupt in the test runner instead of failing the assertions below.
        if not task.done():
          os.kill(os.getpid(), signal.SIGINT)
      self.assertEqual(await task, 0, "the graceful SIGINT stop must exit with code 0")
      await self._assert_stopped_cleanly(config)
    await self._release_test_collaborators(relay)
    await assert_quiescent(self)

  async def test_direct_tls_startup_reports_events_and_stops_gracefully(self) -> None:
    """The composed process also establishes over Direct TLS (XEP-0368) end to end.

    The wrapper suites cover Direct TLS at the client level; this scenario proves the composed
    startup, first-boundary publication, and probe answers on the second documented transport
    variant (issue #18), with the loss scenarios covered by the STARTTLS runs above.
    """
    async with event_stream(self._js, self._scope):
      task, config, relay, coordinator = await self._start_bridge(tls_mode=TlsMode.DIRECT_TLS)
      subscription = await self._subscribe()
      try:
        connected = await self._fetch_events(subscription, 1, within_seconds=_EVENT_WAIT_SECONDS)
        self.assertEqual([event["connection"]["state"] for event in connected], ["CONNECTED"])
        self.assertIsNone(connected[0]["rawXml"])
        await self._settle_server_caps(coordinator)
        self.assertEqual(await _probe(config.probe.listen_port, _HEALTH), (200, _UP_BODY))
        self.assertEqual(await _probe(config.probe.listen_port, _READY), (503, _NOT_READY_BODY))
      finally:
        # The signal is sent only while the composed run is still active (the comment above).
        if not task.done():
          os.kill(os.getpid(), signal.SIGINT)
      self.assertEqual(await task, 0, "the graceful SIGINT stop must exit with code 0")
      await self._assert_stopped_cleanly(config)
    await self._release_test_collaborators(relay)
    await assert_quiescent(self)

  async def test_a_definitive_ingestion_failure_latches_and_serves_probes_down(self) -> None:
    """A definitive publication failure latches and the running process answers probes DOWN.

    The expected stream is deleted underneath the running bridge, and the transport loss forces a
    DISCONNECTED transition whose publication finds no responder: the configured budget exhausts,
    the terminal latch refuses every later event (the wrapper-level budget-exhaustion pattern of
    test_nats_publish.py), the coordinator disconnects XMPP (asserted below, since the probes
    cannot distinguish it), and the probes answer ``DOWN``/``NOT_READY`` until the stop request
    exits non-zero (docs/40-Health-Probe.md, State Transitions).
    """
    # Manual stream lifecycle: the test deletes the stream mid-run, so the event_stream fixture's
    # cleanup delete would raise on the already-deleted stream (nats-py's delete_stream raises
    # for a missing stream).
    await create_event_stream(self._js, self._scope)
    try:
      # The budget is process-wide, so it also governs the startup boundary publish: the timeout
      # stays generous for that publish on a loaded runner, while the deleted stream makes every
      # post-loss attempt return immediately (no responder), so the two attempts still exhaust in
      # well under the latch bound below.
      task, config, relay, coordinator = await self._start_bridge(publication=(2, 2.0))
      subscription = await self._subscribe()
      try:
        connected = await self._fetch_events(subscription, 1, within_seconds=_EVENT_WAIT_SECONDS)
        self.assertEqual([event["connection"]["state"] for event in connected], ["CONNECTED"])
        await self._settle_server_caps(coordinator)
        self.assertEqual(await _probe(config.probe.listen_port, _HEALTH), (200, _UP_BODY))
        # The loss triggers the transition whose publication cannot be confirmed; the recovery
        # itself is irrelevant to the assertions (the drain ends on the terminal failure).
        await self._js.delete_stream(self._scope.stream)
        relay.abort_sessions()
        # The latch is observed where the contract lives: the real probe answers.
        await self._wait_probe(config, _HEALTH, 503, within_seconds=_LATCH_SECONDS)
        # The latch's XMPP disconnect is invisible to the probes; pin it at its owner so a
        # regression that leaves the client reconnecting behind a terminal latch cannot pass.
        await self._await_xmpp_disconnected(coordinator)
        self.assertEqual(await _probe(config.probe.listen_port, _HEALTH), (503, _DOWN_BODY))
        self.assertEqual(await _probe(config.probe.listen_port, _READY), (503, _NOT_READY_BODY))
      finally:
        # The signal is sent only while the composed run is still active (the comment above).
        if not task.done():
          os.kill(os.getpid(), signal.SIGINT)
      self.assertEqual(await task, 1, "a stop after the latched terminal failure must exit non-zero")
      await self._assert_stopped_cleanly(config)
    finally:
      # The stream was already deleted mid-test (the manual-lifecycle note above), so the delete's
      # only expected outcome is the missing-stream error; that alone is suppressed and any other
      # cleanup failure stays loud (AGENTS.md, the fail-loud rule).
      with contextlib.suppress(NotFoundError):
        await self._js.delete_stream(self._scope.stream)
    await self._release_test_collaborators(relay)
    await assert_quiescent(self)

  async def test_an_unestablishable_xmpp_session_latches_startup_failure_and_serves_probes_down(self) -> None:
    """An XMPP session that cannot be established latches STARTUP_FAILURE and serves probes DOWN.

    Every startup stage before XMPP succeeds against the real stack (listener, storage, NATS
    connect, stream validation); the typed establishment failure with a wrong password latches the
    terminal startup reason, and the process keeps answering ``DOWN``/``NOT_READY`` until the stop
    request exits non-zero (application.py's behavioral contract; docs/40-Health-Probe.md, State
    Transitions). The unit suite covers the exit-code mapping with wrapper mocks; this is its
    real-server counterpart (issue #18). The probes and the exit code cannot tell which startup
    stage latched, so the captured error log pins the latch to the XMPP establishment stage
    (application.py, ``_enter_terminal_startup_failure``) instead of an earlier one.
    """
    async with event_stream(self._js, self._scope):
      with self.assertLogs("xmpp_api_bridge.application", level="ERROR") as captured:
        task, config, relay, _ = await self._start_bridge(password="definitely-not-the-password")
        try:
          # No caps settlement is possible: no session was ever established.
          await self._wait_probe(config, _HEALTH, 503, within_seconds=_LATCH_SECONDS)
          self.assertEqual(await _probe(config.probe.listen_port, _HEALTH), (503, _DOWN_BODY))
          self.assertEqual(await _probe(config.probe.listen_port, _READY), (503, _NOT_READY_BODY))
        finally:
          # The signal is sent only while the composed run is still active (the comment above).
          if not task.done():
            os.kill(os.getpid(), signal.SIGINT)
      self.assertIn(
        "Terminal startup failure: the XMPP session could not be established",
        "\n".join(captured.output),
        "the terminal latch did not come from the XMPP establishment stage",
      )
      self.assertEqual(await task, 1, "a stop after the latched startup failure must exit non-zero")
      await self._assert_stopped_cleanly(config)
    await self._release_test_collaborators(relay)
    await assert_quiescent(self)
