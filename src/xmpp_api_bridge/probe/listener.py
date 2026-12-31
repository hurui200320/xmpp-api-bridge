"""Minimal bounded HTTP probe listener serving /health and /ready (docs/40-Health-Probe.md).

Ownership
=========

This package is the only production code that parses probe HTTP requests and writes probe responses
(AGENTS.md, "Minimal probe ownership"). The listener runs on the bridge's single asyncio event loop through
``asyncio.start_server``; it never touches NATS, XMPP, OMEMO storage, or business logic, and it reads the
probe decisions exclusively through the injected read-only ``RuntimeStatusProvider``: every dispatched request
takes exactly one snapshot. The listener receives the ``ProbeConfig`` section, never the whole configuration
tree (AGENTS.md, "Immutable config objects").

Wire contract
=============

docs/40-Health-Probe.md (Minimal HTTP Contract) is the design source of truth for the endpoints, JSON bodies,
evaluation order, versions, header rules, error-response shapes, close protocol, and admission rejection; this
module implements exactly that. Only the implementation mechanics are recorded here:

- The request head is read until the CRLFCRLF terminator with the stream limit set to ``max_request_bytes``, so
  an over-long or unterminated head surfaces as ``LimitOverrunError`` and is answered with 400.
- Routes and versions are matched as raw request bytes against the literal values below: no decoding, and no
  echo of request-derived content in any response.
- The connection callback is synchronous: while ``max_pending_connections`` requests are in flight or the
  listener is stopping, the new connection is closed without spawning a task, and the kernel backlog is set to
  the same bound.
- A handler task that times out or fails closes only its own connection, so the listener survives; a failing
  status provider is a handler failure, and its connection closes without a fabricated response.

Lifecycle
=========

``start`` binds the listener; a bind failure raises ``ProbeListenerError`` and is fatal at the composition root
(docs/40-Health-Probe.md, Listener and Lifecycle). A cancelled start leaves nothing the caller cannot release:
the instance holds the bound server before the serving start is awaited, so ``stop`` closes it even though
``start`` never returned (the staged startup's stop preemption cancels this stage, application.py). ``stop``
stops admission, closes the listening socket, and waits for the in-flight handlers, whose per-connection
``read_timeout_seconds`` deadline bounds the drain; it is idempotent. A listener instance is single-use: a
stopped listener cannot be started again.

Public API: ``ProbeListener`` and ``ProbeListenerError``.
"""

import asyncio
import logging

from xmpp_api_bridge.config import ProbeConfig
from xmpp_api_bridge.runtime_status import RuntimeStatusProvider

_LOGGER = logging.getLogger(__name__)

# The only supported routes and protocol versions, compared as raw request bytes: no decoding, no echo.
_HEALTH_ROUTE = b"/health"
_READY_ROUTE = b"/ready"
_ROUTES = frozenset({_HEALTH_ROUTE, _READY_ROUTE})
_SUPPORTED_VERSIONS = frozenset({b"HTTP/1.0", b"HTTP/1.1"})
_REQUEST_LINE_SEPARATOR = b" "
_HEAD_TERMINATOR = b"\r\n\r\n"
_DRAIN_CHUNK_BYTES = 65_536

# RFC 9110 token characters; a header name must be a nonempty sequence of these.
_TOKEN_BYTES = frozenset(b"!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")
_TRANSFER_ENCODING_HEADER = b"transfer-encoding"
_CONTENT_LENGTH_HEADER = b"content-length"
# Content-Length digit bound: zero is the only accepted value, so every plausible framing stays far below this,
# and int() is never reached with an input past Python's integer-string conversion digit limit (which raises
# ValueError).
_MAX_CONTENT_LENGTH_DIGITS = 18
# Optional whitespace around a field value (RFC 9110 section 5.6.3).
_OWS = b" \t"

# The exact response bodies from docs/40-Health-Probe.md (Minimal HTTP Contract).
_UP_BODY = b'{"status":"UP"}'
_DOWN_BODY = b'{"status":"DOWN"}'
_READY_BODY = b'{"status":"READY"}'
_NOT_READY_BODY = b'{"status":"NOT_READY"}'

_HTTP_OK: tuple[int, str] = (200, "OK")
_HTTP_BAD_REQUEST: tuple[int, str] = (400, "Bad Request")
_HTTP_NOT_FOUND: tuple[int, str] = (404, "Not Found")
_HTTP_METHOD_NOT_ALLOWED: tuple[int, str] = (405, "Method Not Allowed")
_HTTP_SERVICE_UNAVAILABLE: tuple[int, str] = (503, "Service Unavailable")


class ProbeListenerError(Exception):
  """The probe listener cannot provide its promised operational interface; fatal at the composition root."""


class _RequestRejected(Exception):
  """Internal control flow: the request is answered with this status and the connection is closed."""

  def __init__(self, status: tuple[int, str], *, allow_header: bool = False) -> None:
    super().__init__(status[0])
    self.status = status
    self.allow_header = allow_header


def _is_token(name: bytes) -> bool:
  return bool(name) and all(byte in _TOKEN_BYTES for byte in name)


def _parse_request_head(head: bytes, *, max_header_count: int) -> bytes:
  """Validate one request head and return the probe route; raise ``_RequestRejected`` for every other outcome.

  The evaluation order follows docs/40-Health-Probe.md (Minimal HTTP Contract): request-line shape, version,
  method, path, then the header-level rules.
  """
  lines = head.removesuffix(_HEAD_TERMINATOR).split(b"\r\n")
  request_line = lines[0].split(_REQUEST_LINE_SEPARATOR)
  if len(request_line) != 3 or request_line[2] not in _SUPPORTED_VERSIONS:
    raise _RequestRejected(_HTTP_BAD_REQUEST)
  if request_line[0] != b"GET":
    # Method precedes path: an unsupported method is refused regardless of the target (RFC 9110 section 9.1).
    raise _RequestRejected(_HTTP_METHOD_NOT_ALLOWED, allow_header=True)
  if request_line[1] not in _ROUTES:
    raise _RequestRejected(_HTTP_NOT_FOUND)
  header_lines = lines[1:]
  if len(header_lines) > max_header_count:
    raise _RequestRejected(_HTTP_BAD_REQUEST)
  content_length_seen = False
  for line in header_lines:
    # A bare CR, LF, or NUL inside a header line is malformed framing, never a valid field (docs/40-Health-Probe.md,
    # Minimal HTTP Contract): lines are split on CRLF, so a surviving CR or LF is an embedded line terminator and the
    # name token rule below would only reject it when it lands in the name.
    if b"\r" in line or b"\n" in line or b"\x00" in line:
      raise _RequestRejected(_HTTP_BAD_REQUEST)
    name, separator, value = line.partition(b":")
    if not separator or not _is_token(name):
      raise _RequestRejected(_HTTP_BAD_REQUEST)
    lowered = name.lower()
    if lowered == _TRANSFER_ENCODING_HEADER:
      # Any transfer coding would frame a request body, which the probe contract never accepts.
      raise _RequestRejected(_HTTP_BAD_REQUEST)
    if lowered == _CONTENT_LENGTH_HEADER:
      digits = value.strip(_OWS)
      # Duplicates are rejected outright instead of comparing values: one accepted framing rule, no parsing
      # of attacker-controlled framing combinations.
      if content_length_seen or not digits.isdigit() or len(digits) > _MAX_CONTENT_LENGTH_DIGITS or int(digits) > 0:
        raise _RequestRejected(_HTTP_BAD_REQUEST)
      content_length_seen = True
  return request_line[1]


def _response_bytes(status: tuple[int, str], body: bytes, *, allow_header: bool) -> bytes:
  """Build one complete response; the fixed header set never echoes request content."""
  lines = [f"HTTP/1.1 {status[0]} {status[1]}"]
  if body:
    lines.append("Content-Type: application/json")
  lines.append(f"Content-Length: {len(body)}")
  lines.append("Cache-Control: no-store")
  lines.append("Connection: close")
  if allow_header:
    lines.append("Allow: GET")
  return "\r\n".join(lines).encode() + b"\r\n\r\n" + body


class ProbeListener:
  """Bounded minimal HTTP listener for /health and /ready; the wire contract lives in docs/40-Health-Probe.md."""

  def __init__(self, config: ProbeConfig, status: RuntimeStatusProvider) -> None:
    self._config = config
    self._status = status
    self._server: asyncio.Server | None = None
    self._started = False
    self._admission_closed = False
    self._active = 0
    self._handlers: set[asyncio.Task[None]] = set()

  @property
  def bound_address(self) -> tuple[str, int]:
    """The configured interface and port; only meaningful once the listener is started."""
    if not self._started:
      raise ProbeListenerError("the probe listener is not started")
    return (self._config.listen_address, self._config.listen_port)

  async def start(self) -> None:
    """Bind the listener and start serving; a bind failure is fatal (``ProbeListenerError``), per docs/40.

    Cancellation-safe (the staged startup's stop preemption cancels this stage, application.py): the
    server is bound with ``start_serving=False`` and the instance takes ownership of it (``_server``)
    before the serving start is awaited, so a cancellation during the serving start leaves a server
    ``stop`` can release instead of a bound listening socket nothing references. (CPython's
    ``create_server`` serves the sockets and then awaits one loop iteration before returning; a
    cancellation landing there discards the created server while its socket stays bound.) A
    serving-start failure after a successful bind propagates loudly: it can only be a pathological
    selector failure on a just-bound socket, and the composition's fatal path releases the listener
    either way.
    """
    if self._started:
      raise ProbeListenerError("a probe listener instance cannot be started twice")
    self._admission_closed = False
    try:
      server = await asyncio.start_server(
        self._on_connection,
        self._config.listen_address,
        self._config.listen_port,
        # The stream limit enforces max_request_bytes on the request-head read (module docstring, wire
        # contract); the kernel backlog is bounded by the same admission limit. start_serving=False
        # removes create_server's post-serving await (start docstring); the serving start is awaited
        # below, after the instance already holds the server.
        limit=self._config.max_request_bytes,
        backlog=self._config.max_pending_connections,
        start_serving=False,
      )
    except OSError as exc:
      raise ProbeListenerError(
        f"cannot bind the probe listener on {self._config.listen_address}:{self._config.listen_port}: {exc}"
      ) from exc
    self._server = server
    self._started = True
    await server.start_serving()

  async def stop(self) -> None:
    """Stop admission, close the listening socket, and drain the in-flight handlers; idempotent."""
    self._admission_closed = True
    if self._server is None:
      return
    server, self._server = self._server, None
    server.close()
    await server.wait_closed()
    if self._handlers:
      await asyncio.gather(*list(self._handlers), return_exceptions=True)

  def _on_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Admission gate: bound the in-flight handlers and close everything else without a response."""
    if self._admission_closed or self._active >= self._config.max_pending_connections:
      writer.close()
      return
    self._active += 1
    task = asyncio.create_task(self._handle_connection(reader, writer), name="probe-connection")
    self._handlers.add(task)
    task.add_done_callback(self._handlers.discard)

  async def _handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
      try:
        # One connection occupies at most one admission slot for at most read_timeout_seconds in total,
        # covering the request read, the response write, and the post-response drain (the connection deadline
        # of docs/40-Health-Probe.md, Minimal HTTP Contract).
        async with asyncio.timeout(self._config.read_timeout_seconds):
          await self._serve_one_request(reader, writer)
      except TimeoutError:
        pass  # slow or incomplete client: close silently (docs/40-Health-Probe.md, Minimal HTTP Contract)
      except asyncio.IncompleteReadError:
        pass  # the peer hung up before a full request head arrived: nothing to answer
      except OSError:
        pass  # the peer reset the connection mid-exchange: nothing to answer
      except Exception:
        _LOGGER.exception("probe handler failed; closing the connection without a response")
    finally:
      self._active -= 1
      writer.close()
      try:
        await writer.wait_closed()
      except OSError:
        pass

  async def _serve_one_request(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
      head = await reader.readuntil(_HEAD_TERMINATOR)
      status, body, allow_header = self._evaluate(head)
    except _RequestRejected as rejected:
      status, body, allow_header = rejected.status, b"", rejected.allow_header
    except asyncio.LimitOverrunError:
      # The head grew past max_request_bytes before a terminator appeared; answer 400 without reading further.
      status, body, allow_header = _HTTP_BAD_REQUEST, b"", False
    writer.write(_response_bytes(status, body, allow_header=allow_header))
    await writer.drain()
    # Half-close (the client observes response-then-EOF), then drain unread request bytes so the final close
    # never resets a client that has not read its response yet (docs/40-Health-Probe.md, Minimal HTTP Contract).
    writer.write_eof()
    while await reader.read(_DRAIN_CHUNK_BYTES):
      pass

  def _evaluate(self, head: bytes) -> tuple[tuple[int, str], bytes, bool]:
    """Take one snapshot and map the parsed route onto the documented probe decision."""
    route = _parse_request_head(head, max_header_count=self._config.max_header_count)
    snapshot = self._status.snapshot()
    if route == _HEALTH_ROUTE:
      return (_HTTP_OK, _UP_BODY, False) if snapshot.is_up else (_HTTP_SERVICE_UNAVAILABLE, _DOWN_BODY, False)
    return (_HTTP_OK, _READY_BODY, False) if snapshot.is_ready else (_HTTP_SERVICE_UNAVAILABLE, _NOT_READY_BODY, False)
