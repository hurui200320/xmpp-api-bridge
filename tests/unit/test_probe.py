"""Unit tests for the minimal HTTP probe listener (src/xmpp_api_bridge/probe/).

Every test drives the real listener over real loopback TCP with real asyncio clients; the only substitute is
the read-only status seam the listener itself declares (AGENTS.md, "Mock hygiene"): a static provider
returning one fixed snapshot, or the real ``RuntimeStatus`` owner. The one exception is the cancellation
test's gated fault injection into the event loop's own sleep (``asyncio.tasks.sleep``, justified at the
patch site), which parks the serving start deterministically — the same pattern as the storage suite's
gated executor seam. Timing tests use sub-second configured deadlines with generous margins, and the client
reader tolerates connection resets so assertions stay deterministic (the listener's close protocol makes
responses reliable; a reset can only follow an already-delivered response or a response-less close).

Contract references point at docs/40-Health-Probe.md.
"""

import asyncio
import socket
import unittest
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from unittest import mock

from xmpp_api_bridge.config import ProbeConfig
from xmpp_api_bridge.probe import ProbeListener, ProbeListenerError

# White-box test module: the digit-bound boundary tests intentionally pin the module's internal constant
# (AGENTS.md, "Module boundaries"), so importing its private name is deliberate here.
from xmpp_api_bridge.probe.listener import (
  _MAX_CONTENT_LENGTH_DIGITS,  # pyright: ignore[reportPrivateUsage] - white-box test, see comment above
)
from xmpp_api_bridge.runtime_status import (
  DegradedReason,
  RuntimeStatus,
  RuntimeStatusProvider,
  RuntimeStatusSnapshot,
  XmppState,
)

_CLIENT_READ_TIMEOUT_SECONDS = 2.0

_GET_HEALTH = b"GET /health HTTP/1.1\r\nHost: probe\r\n\r\n"
_GET_READY = b"GET /ready HTTP/1.1\r\nHost: probe\r\n\r\n"


def _free_port() -> int:
  """Reserve an ephemeral TCP port and release it for the listener to bind immediately afterwards."""
  with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
    sock.bind(("127.0.0.1", 0))
    return int(sock.getsockname()[1])


class _StaticProvider:
  """Read-only provider returning one fixed snapshot: the listener's declared seam, never a mock."""

  def __init__(self, snapshot: RuntimeStatusSnapshot) -> None:
    self._snapshot = snapshot

  def snapshot(self) -> RuntimeStatusSnapshot:
    return self._snapshot


class _FailingProvider:
  """Provider whose snapshot call always raises; a failing provider is a handler failure, not a crash."""

  def snapshot(self) -> RuntimeStatusSnapshot:
    raise RuntimeError("provider is broken")


def _snapshot(reason: DegradedReason | None) -> RuntimeStatusSnapshot:
  return RuntimeStatusSnapshot(degraded_reason=reason, xmpp_state=XmppState.CONNECTED)


def _ready_owner() -> RuntimeStatus:
  """A real owner with every readiness condition satisfied: the documented steady state."""
  owner = RuntimeStatus()
  owner.mark_storage_ready()
  owner.set_nats_transport_available(True)
  owner.set_stream_validated(True)
  owner.set_rpc_subscriptions_installed(True)
  owner.mark_first_boundary_confirmed()
  return owner


@asynccontextmanager
async def _serving_listener(
  status: RuntimeStatusProvider,
  *,
  read_timeout_seconds: float = 5.0,
  max_pending_connections: int = 64,
  max_request_bytes: int = 8192,
  max_header_count: int = 64,
) -> AsyncGenerator[ProbeListener]:
  """Start a real listener on a private loopback port and always stop it afterwards."""
  config = ProbeConfig(
    listen_address="127.0.0.1",
    listen_port=_free_port(),
    max_request_bytes=max_request_bytes,
    max_header_count=max_header_count,
    read_timeout_seconds=read_timeout_seconds,
    max_pending_connections=max_pending_connections,
  )
  listener = ProbeListener(config, status)
  await listener.start()
  try:
    yield listener
  finally:
    await listener.stop()


@asynccontextmanager
async def _client_connection(
  port: int,
) -> AsyncGenerator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
  reader, writer = await asyncio.open_connection("127.0.0.1", port)
  try:
    yield reader, writer
  finally:
    writer.close()
    try:
      await writer.wait_closed()
    except OSError:
      pass


async def _wait_for_probe_handlers() -> None:
  """Wait for the listener's in-flight handler tasks (named ``probe-connection``) to finish."""
  tasks = [task for task in asyncio.all_tasks() if task.get_name() == "probe-connection"]
  if tasks:
    await asyncio.gather(*tasks)


async def _read_reply(reader: asyncio.StreamReader) -> bytes:
  """Read until the server half-closes; a reset only ends the stream (docs/40-Health-Probe.md)."""
  chunks: list[bytes] = []
  while True:
    try:
      chunk = await asyncio.wait_for(reader.read(65_536), _CLIENT_READ_TIMEOUT_SECONDS)
    except ConnectionResetError:
      return b"".join(chunks)
    if not chunk:
      return b"".join(chunks)
    chunks.append(chunk)


async def _exchange(port: int, payload: bytes) -> bytes:
  """Send one payload on a fresh connection and return everything the server sends back."""
  async with _client_connection(port) as (reader, writer):
    writer.write(payload)
    await writer.drain()
    return await _read_reply(reader)


@dataclass(frozen=True, slots=True)
class _Response:
  status_line: str
  headers: dict[str, str]
  body: bytes


def _parse_response(test: unittest.TestCase, raw: bytes) -> _Response:
  head, separator, body = raw.partition(b"\r\n\r\n")
  test.assertTrue(separator, f"no head/body separator in {raw!r}")
  lines = head.decode("ascii").split("\r\n")
  headers: dict[str, str] = {}
  for line in lines[1:]:
    name, colon, value = line.partition(":")
    test.assertTrue(colon, f"malformed response header {line!r}")
    headers[name] = value.strip()
  return _Response(status_line=lines[0], headers=headers, body=body)


def _assert_probe_response(
  test: unittest.TestCase,
  raw: bytes,
  *,
  status_line: str,
  body: bytes,
  content_type: str | None,
) -> _Response:
  """Assert the status line, the exact body, and the header set every response must carry."""
  response = _parse_response(test, raw)
  test.assertEqual(response.status_line, status_line)
  test.assertEqual(response.body, body)
  test.assertEqual(response.headers.get("Cache-Control"), "no-store")
  test.assertEqual(response.headers.get("Connection"), "close")
  test.assertEqual(response.headers.get("Content-Length"), str(len(body)))
  test.assertEqual(response.headers.get("Content-Type"), content_type)
  return response


class ProbeDecisionTest(unittest.IsolatedAsyncioTestCase):
  """The four documented probe decisions (docs/40-Health-Probe.md, Minimal HTTP Contract)."""

  async def test_health_up_answers_200_with_the_documented_body(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      raw = await _exchange(listener.bound_address[1], _GET_HEALTH)
    _assert_probe_response(
      self, raw, status_line="HTTP/1.1 200 OK", body=b'{"status":"UP"}', content_type="application/json"
    )

  async def test_health_down_answers_503_with_the_documented_body(self) -> None:
    provider = _StaticProvider(_snapshot(DegradedReason.INGESTION_DELIVERY_FAILURE))
    async with _serving_listener(provider) as listener:
      raw = await _exchange(listener.bound_address[1], _GET_HEALTH)
    _assert_probe_response(
      self,
      raw,
      status_line="HTTP/1.1 503 Service Unavailable",
      body=b'{"status":"DOWN"}',
      content_type="application/json",
    )

  async def test_ready_answers_200_with_the_documented_body(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      raw = await _exchange(listener.bound_address[1], _GET_READY)
    _assert_probe_response(
      self, raw, status_line="HTTP/1.1 200 OK", body=b'{"status":"READY"}', content_type="application/json"
    )

  async def test_not_ready_answers_503_with_the_documented_body(self) -> None:
    provider = _StaticProvider(_snapshot(DegradedReason.NATS_UNAVAILABLE))
    async with _serving_listener(provider) as listener:
      raw = await _exchange(listener.bound_address[1], _GET_READY)
    _assert_probe_response(
      self,
      raw,
      status_line="HTTP/1.1 503 Service Unavailable",
      body=b'{"status":"NOT_READY"}',
      content_type="application/json",
    )


class RealRuntimeStatusTest(unittest.IsolatedAsyncioTestCase):
  """Probe decisions driven by the real owner, including the real Phase 0 composition state."""

  async def test_initial_phase_zero_state_is_up_but_not_ready(self) -> None:
    async with _serving_listener(RuntimeStatus()) as listener:
      port = listener.bound_address[1]
      health = _parse_response(self, await _exchange(port, _GET_HEALTH))
      ready = _parse_response(self, await _exchange(port, _GET_READY))
    self.assertEqual(health.status_line, "HTTP/1.1 200 OK")
    self.assertEqual(health.body, b'{"status":"UP"}')
    self.assertEqual(ready.status_line, "HTTP/1.1 503 Service Unavailable")
    self.assertEqual(ready.body, b'{"status":"NOT_READY"}')

  async def test_steady_state_owner_answers_200_on_both_endpoints(self) -> None:
    async with _serving_listener(_ready_owner()) as listener:
      port = listener.bound_address[1]
      health = _parse_response(self, await _exchange(port, _GET_HEALTH))
      ready = _parse_response(self, await _exchange(port, _GET_READY))
    self.assertEqual(health.status_line, "HTTP/1.1 200 OK")
    self.assertEqual(ready.status_line, "HTTP/1.1 200 OK")

  async def test_nats_and_xmpp_failures_leave_liveness_untouched(self) -> None:
    """Dependency isolation (docs/40-Health-Probe.md, Liveness Semantics): /health never follows NATS or XMPP."""
    owner = _ready_owner()
    async with _serving_listener(owner) as listener:
      port = listener.bound_address[1]
      steady = _parse_response(self, await _exchange(port, _GET_HEALTH))
      self.assertEqual(steady.status_line, "HTTP/1.1 200 OK")
      owner.set_nats_transport_available(False)
      owner.set_xmpp_state(XmppState.DISCONNECTED)
      degraded = _parse_response(self, await _exchange(port, _GET_HEALTH))
      self.assertEqual(degraded.status_line, "HTTP/1.1 200 OK")
      self.assertEqual(degraded.body, b'{"status":"UP"}')
      owner.set_xmpp_state(XmppState.RECONNECTING)
      still_up = _parse_response(self, await _exchange(port, _GET_HEALTH))
      self.assertEqual(still_up.body, b'{"status":"UP"}')
      ready = _parse_response(self, await _exchange(port, _GET_READY))
      self.assertEqual(ready.status_line, "HTTP/1.1 503 Service Unavailable")
      self.assertEqual(ready.body, b'{"status":"NOT_READY"}')

  async def test_latched_ingestion_failure_makes_health_down(self) -> None:
    owner = _ready_owner()
    owner.latch_ingestion_delivery_failure()
    async with _serving_listener(owner) as listener:
      port = listener.bound_address[1]
      health = _parse_response(self, await _exchange(port, _GET_HEALTH))
      ready = _parse_response(self, await _exchange(port, _GET_READY))
    self.assertEqual(health.status_line, "HTTP/1.1 503 Service Unavailable")
    self.assertEqual(health.body, b'{"status":"DOWN"}')
    self.assertEqual(ready.status_line, "HTTP/1.1 503 Service Unavailable")
    self.assertEqual(ready.body, b'{"status":"NOT_READY"}')

  async def test_latched_startup_failure_makes_health_down(self) -> None:
    owner = _ready_owner()
    owner.latch_startup_failure()
    async with _serving_listener(owner) as listener:
      port = listener.bound_address[1]
      health = _parse_response(self, await _exchange(port, _GET_HEALTH))
      ready = _parse_response(self, await _exchange(port, _GET_READY))
    self.assertEqual(health.status_line, "HTTP/1.1 503 Service Unavailable")
    self.assertEqual(health.body, b'{"status":"DOWN"}')
    self.assertEqual(ready.status_line, "HTTP/1.1 503 Service Unavailable")
    self.assertEqual(ready.body, b'{"status":"NOT_READY"}')

  async def test_graceful_draining_keeps_liveness_up(self) -> None:
    owner = _ready_owner()
    owner.mark_shutting_down()
    async with _serving_listener(owner) as listener:
      port = listener.bound_address[1]
      health = _parse_response(self, await _exchange(port, _GET_HEALTH))
      ready = _parse_response(self, await _exchange(port, _GET_READY))
    self.assertEqual(health.status_line, "HTTP/1.1 200 OK")
    self.assertEqual(health.body, b'{"status":"UP"}')
    self.assertEqual(ready.status_line, "HTTP/1.1 503 Service Unavailable")
    self.assertEqual(ready.body, b'{"status":"NOT_READY"}')


class MethodAndPathTest(unittest.IsolatedAsyncioTestCase):
  """Method and path admission (docs/40-Health-Probe.md, Minimal HTTP Contract)."""

  async def test_non_get_methods_receive_405_with_allow_header(self) -> None:
    for method in (b"POST", b"HEAD", b"PUT", b"DELETE", b"OPTIONS", b"get"):
      with self.subTest(method=method):
        async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
          raw = await _exchange(listener.bound_address[1], method + b" /health HTTP/1.1\r\n\r\n")
        response = _assert_probe_response(
          self, raw, status_line="HTTP/1.1 405 Method Not Allowed", body=b"", content_type=None
        )
        self.assertEqual(response.headers.get("Allow"), "GET")

  async def test_unknown_paths_receive_404(self) -> None:
    for target in (
      b"/",
      b"/other",
      b"/health/",
      b"/ready/",
      b"/health?x=1",
      b"/HEALTH",
      b"//health",
      b"/health/x",
      b"http://probe/health",
    ):
      with self.subTest(target=target):
        async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
          raw = await _exchange(listener.bound_address[1], b"GET " + target + b" HTTP/1.1\r\n\r\n")
        _assert_probe_response(self, raw, status_line="HTTP/1.1 404 Not Found", body=b"", content_type=None)

  async def test_method_check_precedes_path_check(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      raw = await _exchange(listener.bound_address[1], b"POST /bogus HTTP/1.1\r\n\r\n")
    _assert_probe_response(self, raw, status_line="HTTP/1.1 405 Method Not Allowed", body=b"", content_type=None)

  async def test_http_1_0_requests_are_served(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      raw = await _exchange(listener.bound_address[1], b"GET /health HTTP/1.0\r\n\r\n")
    _assert_probe_response(
      self, raw, status_line="HTTP/1.1 200 OK", body=b'{"status":"UP"}', content_type="application/json"
    )


class MalformedRequestTest(unittest.IsolatedAsyncioTestCase):
  """Malformed and oversized input is answered with 400 when a response can be sent safely."""

  async def test_malformed_request_lines_receive_400(self) -> None:
    for payload in (
      b"\r\n\r\n",
      b"GET /health\r\n\r\n",
      b"GET /health HTTP/1.1 extra\r\n\r\n",
      b"GET  /health HTTP/1.1\r\n\r\n",
      b"GET\t/health HTTP/1.1\r\n\r\n",
      b"GET /health HTTP/2.0\r\n\r\n",
      b"GET /health HTTP/9\r\n\r\n",
      b"GET /health HTTP/1.11\r\n\r\n",
    ):
      with self.subTest(payload=payload):
        async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
          raw = await _exchange(listener.bound_address[1], payload)
        _assert_probe_response(self, raw, status_line="HTTP/1.1 400 Bad Request", body=b"", content_type=None)

  async def test_header_violations_receive_400(self) -> None:
    for payload in (
      b"GET /health HTTP/1.1\r\nNoColonHere\r\n\r\n",
      b"GET /health HTTP/1.1\r\nHost : probe\r\n\r\n",
      b"GET /health HTTP/1.1\r\n: empty-name\r\n\r\n",
      b"GET /health HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
      b"GET /health HTTP/1.1\r\nTransfer-Encoding: identity\r\n\r\n",
      b"GET /health HTTP/1.1\r\nContent-Length: 5\r\n\r\n",
      b"GET /health HTTP/1.1\r\nContent-Length: abc\r\n\r\n",
      b"GET /health HTTP/1.1\r\nContent-Length: +0\r\n\r\n",
      b"GET /health HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
      # One digit past the accepted Content-Length bound (the module's _MAX_CONTENT_LENGTH_DIGITS).
      b"GET /health HTTP/1.1\r\nContent-Length: " + b"0" * (_MAX_CONTENT_LENGTH_DIGITS + 1) + b"\r\n\r\n",
      # A digit string past Python's int() conversion limit must still be a clean 400, not a handler failure.
      b"GET /health HTTP/1.1\r\nContent-Length: " + b"9" * 5000 + b"\r\n\r\n",
      # A bare CR, LF, or NUL inside a header line is malformed framing (docs/40-Health-Probe.md).
      b"GET /health HTTP/1.1\r\nHost: probe\n smuggled: x\r\n\r\n",
      b"GET /health HTTP/1.1\r\nX-A: a\rb\r\n\r\n",
      b"GET /health HTTP/1.1\r\nX-A: a\x00b\r\n\r\n",
    ):
      with self.subTest(payload=payload):
        async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
          raw = await _exchange(listener.bound_address[1], payload)
        _assert_probe_response(self, raw, status_line="HTTP/1.1 400 Bad Request", body=b"", content_type=None)

  async def test_zero_content_length_is_accepted(self) -> None:
    payload = b"GET /health HTTP/1.1\r\nContent-Length: 0\r\n\r\n"
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      raw = await _exchange(listener.bound_address[1], payload)
    _assert_probe_response(
      self, raw, status_line="HTTP/1.1 200 OK", body=b'{"status":"UP"}', content_type="application/json"
    )

  async def test_zero_content_length_at_the_digit_bound_is_accepted(self) -> None:
    """Leading zeros up to the module's digit bound stay accepted, so the bound is a length cap, not a value cap."""
    payload = b"GET /health HTTP/1.1\r\nContent-Length: " + b"0" * _MAX_CONTENT_LENGTH_DIGITS + b"\r\n\r\n"
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      raw = await _exchange(listener.bound_address[1], payload)
    _assert_probe_response(
      self, raw, status_line="HTTP/1.1 200 OK", body=b'{"status":"UP"}', content_type="application/json"
    )

  async def test_header_count_limit_is_enforced_with_its_boundary(self) -> None:
    base = b"GET /health HTTP/1.1\r\n"
    async with _serving_listener(_StaticProvider(_snapshot(None)), max_header_count=2) as listener:
      port = listener.bound_address[1]
      within = _parse_response(self, await _exchange(port, base + b"A: 1\r\nB: 2\r\n\r\n"))
      over = _parse_response(self, await _exchange(port, base + b"A: 1\r\nB: 2\r\nC: 3\r\n\r\n"))
    self.assertEqual(within.status_line, "HTTP/1.1 200 OK")
    self.assertEqual(over.status_line, "HTTP/1.1 400 Bad Request")

  async def test_oversized_request_heads_receive_400(self) -> None:
    base = b"GET /health HTTP/1.1\r\n"
    long_header = b"X-Padding: " + b"a" * 100 + b"\r\n"

    def head_of_total_length(total: int) -> bytes:
      """One valid GET /health head of exactly `total` bytes, terminator included."""
      return base + b"X: " + b"a" * (total - len(base) - len(b"X: \r\n\r\n")) + b"\r\n\r\n"

    async with _serving_listener(_StaticProvider(_snapshot(None)), max_request_bytes=64) as listener:
      port = listener.bound_address[1]
      within = _parse_response(self, await _exchange(port, base + b"X: aaaa\r\n\r\n"))
      # The head-read stream limit bounds the bytes before the CRLFCRLF terminator (StreamReader.readuntil),
      # so the largest served head is max_request_bytes + 4 bytes in total; one byte more is a 400.
      at_limit = _parse_response(self, await _exchange(port, head_of_total_length(64 + 4)))
      over_limit = _parse_response(self, await _exchange(port, head_of_total_length(64 + 4 + 1)))
      oversized = _parse_response(self, await _exchange(port, base + long_header + b"\r\n\r\n"))
      unterminated = _parse_response(self, await _exchange(port, b"a" * 200))
    self.assertEqual(within.status_line, "HTTP/1.1 200 OK")
    self.assertEqual(at_limit.status_line, "HTTP/1.1 200 OK")
    self.assertEqual(over_limit.status_line, "HTTP/1.1 400 Bad Request")
    self.assertEqual(oversized.status_line, "HTTP/1.1 400 Bad Request")
    self.assertEqual(unterminated.status_line, "HTTP/1.1 400 Bad Request")

  async def test_declared_request_bodies_are_rejected_without_application_behavior(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      port = listener.bound_address[1]
      get_with_body = _parse_response(
        self, await _exchange(port, b"GET /health HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello")
      )
      post_with_body = _parse_response(
        self, await _exchange(port, b"POST /health HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello")
      )
    self.assertEqual(get_with_body.status_line, "HTTP/1.1 400 Bad Request")
    self.assertEqual(get_with_body.body, b"")
    self.assertEqual(post_with_body.status_line, "HTTP/1.1 405 Method Not Allowed")
    self.assertEqual(post_with_body.headers.get("Allow"), "GET")


class ResponseContentTest(unittest.IsolatedAsyncioTestCase):
  """Responses never expose internal diagnostics or request-derived content (docs/40-Health-Probe.md)."""

  async def test_responses_never_contain_request_derived_content(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      port = listener.bound_address[1]
      header_exchange = await _exchange(port, b"GET /health HTTP/1.1\r\nX-Evil: secret-marker\r\n\r\n")
      path_exchange = await _exchange(port, b"GET /secret-marker-path HTTP/1.1\r\n\r\n")
    self.assertNotIn(b"secret-marker", header_exchange)
    self.assertNotIn(b"secret-marker", path_exchange)


class ReadTimeoutTest(unittest.IsolatedAsyncioTestCase):
  """A read timeout or incomplete request closes the connection without a response."""

  async def test_incomplete_request_is_closed_without_a_response(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None)), read_timeout_seconds=0.3) as listener:
      async with _client_connection(listener.bound_address[1]) as (reader, writer):
        writer.write(b"GET /he")
        await writer.drain()
        self.assertEqual(await _read_reply(reader), b"")

  async def test_silent_client_is_closed_without_a_response(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None)), read_timeout_seconds=0.3) as listener:
      async with _client_connection(listener.bound_address[1]) as (reader, _):
        self.assertEqual(await _read_reply(reader), b"")

  async def test_slow_but_completing_request_within_the_deadline_is_served(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None)), read_timeout_seconds=0.5) as listener:
      async with _client_connection(listener.bound_address[1]) as (reader, writer):
        writer.write(b"GET /he")
        await writer.drain()
        await asyncio.sleep(0.05)
        writer.write(b"alth HTTP/1.1\r\nHost: probe\r\n\r\n")
        await writer.drain()
        response = _parse_response(self, await _read_reply(reader))
    self.assertEqual(response.status_line, "HTTP/1.1 200 OK")

  async def test_client_reset_after_a_valid_request_is_ignored_by_the_listener(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None)), read_timeout_seconds=0.5) as listener:
      async with _client_connection(listener.bound_address[1]) as (_, writer):
        writer.write(_GET_HEALTH)
        await writer.drain()
        writer.transport.abort()  # reset before reading the answer, so the server's write path hits it
        await asyncio.sleep(0.05)
      later = _parse_response(self, await _exchange(listener.bound_address[1], _GET_HEALTH))
    self.assertEqual(later.status_line, "HTTP/1.1 200 OK")

  async def test_peer_hangup_mid_request_is_ignored_by_the_listener(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None)), read_timeout_seconds=0.5) as listener:
      async with _client_connection(listener.bound_address[1]) as (reader, writer):
        writer.write(b"GET /he")
        await writer.drain()
        writer.write_eof()  # graceful half-close: the request head never completes
        self.assertEqual(await _read_reply(reader), b"")
      later = _parse_response(self, await _exchange(listener.bound_address[1], _GET_HEALTH))
    self.assertEqual(later.status_line, "HTTP/1.1 200 OK")


class ConnectionClosureTest(unittest.IsolatedAsyncioTestCase):
  """Each connection handles one request and closes afterwards (docs/40-Health-Probe.md)."""

  async def test_one_response_per_connection_with_pipelined_bytes_unread(self) -> None:
    expected = (
      b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 15\r\n"
      b'Cache-Control: no-store\r\nConnection: close\r\n\r\n{"status":"UP"}'
    )
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      raw = await _exchange(listener.bound_address[1], _GET_HEALTH + _GET_HEALTH)
    self.assertEqual(raw, expected)


class ProviderFailureTest(unittest.IsolatedAsyncioTestCase):
  async def test_failing_provider_closes_the_connection_without_a_response_and_the_listener_survives(self) -> None:
    async with _serving_listener(_FailingProvider()) as listener:
      port = listener.bound_address[1]
      first = await _exchange(port, _GET_HEALTH)
      second = await _exchange(port, _GET_HEALTH)
    self.assertEqual(first, b"")
    # The second connection is still accepted and closed by a live handler: the failure stayed contained.
    self.assertEqual(second, b"")


class AdmissionTest(unittest.IsolatedAsyncioTestCase):
  """Pending connections are bounded and excess load is rejected without a response."""

  async def test_excess_connections_are_closed_without_a_response(self) -> None:
    async with _serving_listener(
      _StaticProvider(_snapshot(None)), read_timeout_seconds=0.5, max_pending_connections=1
    ) as listener:
      port = listener.bound_address[1]
      async with _client_connection(port) as (holder_reader, holder_writer):
        holder_writer.write(b"GET /he")
        await holder_writer.drain()
        # The single slot is held by the incomplete holder request; both fresh connections are rejected.
        first = await _exchange(port, _GET_HEALTH)
        second = await _exchange(port, _GET_READY)
        self.assertEqual(first, b"")
        self.assertEqual(second, b"")
        # Completing the holder's request serves it and frees the slot once the holder closes.
        holder_writer.write(b"alth HTTP/1.1\r\nHost: probe\r\n\r\n")
        await holder_writer.drain()
        served = _parse_response(self, await _read_reply(holder_reader))
        self.assertEqual(served.status_line, "HTTP/1.1 200 OK")
      # Wait for the holder's handler task to finish so the freed admission slot is observable to the next
      # connection (the slot is released in the handler's finally block).
      await _wait_for_probe_handlers()
      recovered = _parse_response(self, await _exchange(port, _GET_HEALTH))
    self.assertEqual(recovered.status_line, "HTTP/1.1 200 OK")

  async def test_bounded_concurrent_clients_are_all_served(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      port = listener.bound_address[1]
      replies = await asyncio.gather(*(_exchange(port, _GET_HEALTH) for _ in range(16)))
    for raw in replies:
      _assert_probe_response(
        self, raw, status_line="HTTP/1.1 200 OK", body=b'{"status":"UP"}', content_type="application/json"
      )


class ListenerLifecycleTest(unittest.IsolatedAsyncioTestCase):
  """Bind failure, single-use lifecycle, and graceful draining."""

  async def test_bind_failure_raises_probe_listener_error(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      address, port = listener.bound_address
      twin = ProbeListener(ProbeConfig(listen_address=address, listen_port=port), _StaticProvider(_snapshot(None)))
      with self.assertRaises(ProbeListenerError):
        await twin.start()

  async def test_start_twice_is_rejected(self) -> None:
    listener = ProbeListener(
      ProbeConfig(listen_address="127.0.0.1", listen_port=_free_port()), _StaticProvider(_snapshot(None))
    )
    await listener.start()
    try:
      with self.assertRaises(ProbeListenerError):
        await listener.start()
    finally:
      await listener.stop()

  async def test_restart_after_stop_is_rejected(self) -> None:
    listener = ProbeListener(
      ProbeConfig(listen_address="127.0.0.1", listen_port=_free_port()), _StaticProvider(_snapshot(None))
    )
    await listener.start()
    await listener.stop()
    with self.assertRaises(ProbeListenerError):
      await listener.start()

  async def test_stop_before_start_is_a_noop_and_the_listener_remains_startable(self) -> None:
    listener = ProbeListener(
      ProbeConfig(listen_address="127.0.0.1", listen_port=_free_port()), _StaticProvider(_snapshot(None))
    )
    await listener.stop()
    await listener.start()
    await listener.stop()

  async def test_stop_is_idempotent(self) -> None:
    async with _serving_listener(_StaticProvider(_snapshot(None))) as listener:
      pass
    await listener.stop()

  async def test_connections_are_refused_after_stop(self) -> None:
    port = _free_port()
    listener = ProbeListener(
      ProbeConfig(listen_address="127.0.0.1", listen_port=port), _StaticProvider(_snapshot(None))
    )
    await listener.start()
    await listener.stop()
    with self.assertRaises(ConnectionRefusedError):
      await asyncio.open_connection("127.0.0.1", port)

  async def test_a_cancelled_start_leaves_a_releasable_server(self) -> None:
    """A cancelled start must not leak the bound listening socket (the staged startup's preemption).

    The composition's stop preemption cancels the startup task while ``start`` is in flight
    (application.py, ``_start_supervised``). CPython's ``create_server`` serves the sockets and then
    awaits one loop iteration before returning, so a cancellation landing there discards the created
    server while its socket stays bound and ``stop`` could no longer reach it. ``start`` therefore
    binds with ``start_serving=False`` and takes ownership of the server before awaiting the serving
    start (start docstring); this test parks exactly that await and proves ``stop`` releases the port.
    """
    port = _free_port()
    listener = ProbeListener(
      ProbeConfig(listen_address="127.0.0.1", listen_port=port), _StaticProvider(_snapshot(None))
    )
    real_sleep = asyncio.tasks.sleep
    reached = asyncio.Event()
    gate = {"armed": True}

    async def gated_sleep(delay: float, result: object = None) -> object:
      # The patch target is the event loop's own sleep (outside the AGENTS.md mock allow-list),
      # justified like the storage suite's gated executor seam: it parks the serving start's
      # one-loop-iteration yield so the cancellation lands deterministically inside it. It parks at
      # most once and then passes every call through.
      if delay == 0 and gate["armed"]:
        gate["armed"] = False
        reached.set()
        await asyncio.Event().wait()  # never set: the test cancels the parked start instead
      return await real_sleep(delay, result)

    with mock.patch("asyncio.tasks.sleep", gated_sleep):
      start_task = asyncio.create_task(listener.start())
      await asyncio.wait_for(reached.wait(), 5.0)
      start_task.cancel()
      with self.assertRaises(asyncio.CancelledError):
        await start_task
    # The instance holds the bound server even though start never returned, so stop can release it.
    self.assertIsNotNone(listener._server)  # pyright: ignore[reportPrivateUsage] - white-box test
    await listener.stop()
    with self.assertRaises(ConnectionRefusedError):
      await asyncio.open_connection("127.0.0.1", port)
    await listener.stop()

  async def test_stop_waits_for_in_flight_handlers_and_leaves_no_tasks(self) -> None:
    listener = ProbeListener(
      ProbeConfig(listen_address="127.0.0.1", listen_port=_free_port(), read_timeout_seconds=0.3),
      _StaticProvider(_snapshot(None)),
    )
    await listener.start()
    reader, writer = await asyncio.open_connection("127.0.0.1", listener.bound_address[1])
    try:
      writer.write(b"GET /he")
      await writer.drain()
      await listener.stop()
      self.assertEqual(await _read_reply(reader), b"")
    finally:
      writer.close()
      try:
        await writer.wait_closed()
      except OSError:
        pass
    leftovers = [task for task in asyncio.all_tasks() if task.get_name() == "probe-connection"]
    self.assertEqual(leftovers, [])


class BoundAddressTest(unittest.IsolatedAsyncioTestCase):
  async def test_bound_address_requires_a_started_listener(self) -> None:
    listener = ProbeListener(
      ProbeConfig(listen_address="127.0.0.1", listen_port=_free_port()), _StaticProvider(_snapshot(None))
    )
    with self.assertRaises(ProbeListenerError):
      _ = listener.bound_address

  async def test_bound_address_reports_the_configured_interface(self) -> None:
    config = ProbeConfig(listen_address="127.0.0.1", listen_port=_free_port())
    listener = ProbeListener(config, _StaticProvider(_snapshot(None)))
    await listener.start()
    try:
      self.assertEqual(listener.bound_address, (config.listen_address, config.listen_port))
    finally:
      await listener.stop()


class ProviderProtocolTest(unittest.TestCase):
  def test_static_provider_satisfies_the_read_only_protocol(self) -> None:
    provider: RuntimeStatusProvider = _StaticProvider(_snapshot(None))
    self.assertIsInstance(provider, RuntimeStatusProvider)
    self.assertTrue(provider.snapshot().is_ready)
