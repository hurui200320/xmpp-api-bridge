"""Hermetic in-process XMPP test server for the thin wrapper's unit tests.

Drives the real slixmpp client stack over real localhost sockets (no docker, no mocking): a scripted
C2S session offering exactly what one scenario needs — Direct TLS, a STARTTLS upgrade, plaintext SASL
PLAIN (optionally with SCRAM-SHA-1 advertised for client-side policy probes), resource binding, and
XEP-0199 ping answers. The certificates are self-signed, generated per server with cryptography; a
client configured with ``cert_path`` as its CA bundle verifies the server, while the system trust
store rejects it. A server with ``advertise_mechanisms=False`` offers bind without any SASL round,
so a session can complete without authentication — the scripted shape that exercises the wrapper's
session guards (transport-TLS enforcement for the TLS modes, authentication enforcement in every
mode), because slixmpp's SASL layer refuses unencrypted mechanisms on its own unless the wrapper
relaxes PLAIN for tls_mode DISABLED (see the xmpp package docstring).

Public API: ``FakeXmppServer`` (``start``, ``close``, ``host``, ``port``, ``domain``, ``cert_path``).
"""

import asyncio
import base64
import binascii
import contextlib
import datetime
import ipaddress
import re
import shutil
import ssl
import tempfile
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

_DOMAIN = "srv.unit.test"
_READ_TIMEOUT_SECONDS = 10.0

_STREAM_HEADER = (
  "<?xml version='1.0'?>"
  "<stream:stream from='{domain}' id='fake-stream-id' version='1.0' xml:lang='en' "
  "xmlns='jabber:client' xmlns:stream='http://etherx.jabber.org/streams'>"
)
_STARTTLS_FEATURE = "<stream:features><starttls xmlns='urn:ietf:params:xml:ns:xmpp-tls'/></stream:features>"
_MECHANISMS_FEATURE = (
  "<stream:features><mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'>{mechanisms}</mechanisms></stream:features>"
)
_PLAIN_MECHANISM = "<mechanism>PLAIN</mechanism>"
_SCRAM_MECHANISM = "<mechanism>SCRAM-SHA-1</mechanism>"
_BIND_FEATURE = "<stream:features><bind xmlns='urn:ietf:params:xml:ns:xmpp-bind'/></stream:features>"
_PROCEED = "<proceed xmlns='urn:ietf:params:xml:ns:xmpp-tls'/>"
_SASL_SUCCESS = "<success xmlns='urn:ietf:params:xml:ns:xmpp-sasl'/>"
_SASL_FAILURE = "<failure xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><not-authorized/></failure>"


def _generate_self_signed_cert(cert_path: Path, key_path: Path, domain: str) -> None:
  """Write one self-signed server certificate covering the domain and 127.0.0.1."""
  key = ec.generate_private_key(ec.SECP256R1())
  name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, domain)])
  now = datetime.datetime.now(datetime.UTC)
  cert = (
    x509.CertificateBuilder()
    .subject_name(name)
    .issuer_name(name)
    .public_key(key.public_key())
    .serial_number(x509.random_serial_number())
    .not_valid_before(now - datetime.timedelta(days=1))
    .not_valid_after(now + datetime.timedelta(days=1))
    .add_extension(
      x509.SubjectAlternativeName([x509.DNSName(domain), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]),
      critical=False,
    )
    .sign(key, hashes.SHA256())
  )
  cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
  key_path.write_bytes(
    key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
  )


class _ScriptedPeer:
  """Read/write helper that matches the scripted flow against a possibly coalesced byte stream."""

  def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    self.reader = reader
    self.writer = writer
    self._buffer = b""

  async def take_until(self, pattern: bytes) -> bytes:
    """Consume and return everything up to (not including) the first occurrence of the pattern."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _READ_TIMEOUT_SECONDS
    while pattern not in self._buffer:
      remaining = deadline - loop.time()
      if remaining <= 0:
        raise TimeoutError(f"fake XMPP server never saw {pattern!r}")
      chunk = await asyncio.wait_for(self.reader.read(4096), timeout=remaining)
      if not chunk:
        raise ConnectionError(f"fake XMPP client closed before {pattern!r}")
      self._buffer += chunk
    head, _, self._buffer = self._buffer.partition(pattern)
    return head

  async def send(self, data: str) -> None:
    self.writer.write(data.encode())
    await self.writer.drain()

  async def take_iq(self) -> bytes:
    """Wait for and pop one complete ``<iq>...</iq>`` block."""
    while True:
      start = self._buffer.find(b"<iq ")
      if start != -1:
        end = self._buffer.find(b"</iq>", start)
        if end != -1:
          block = self._buffer[start : end + 5]
          self._buffer = self._buffer[:start] + self._buffer[end + 5 :]
          return block
      if b"</stream:stream>" in self._buffer:
        # The client sent its stream footer (a graceful disconnect): close immediately so the
        # client's close wait resolves through the footer acknowledgement instead of slixmpp's
        # two-second abort fallback.
        raise ConnectionError("fake XMPP client closed the stream with a footer")
      chunk = await asyncio.wait_for(self.reader.read(4096), timeout=_READ_TIMEOUT_SECONDS)
      if not chunk:
        raise ConnectionError("fake XMPP client closed while waiting for an IQ")
      self._buffer += chunk


def _extract_attribute(block: bytes, name: bytes) -> str:
  match = re.search(re.escape(name) + rb'="([^"]+)"', block)
  return match.group(1).decode() if match else ""


class FakeXmppServer:
  """One scripted XMPP server instance; each test starts its own inside its own temp directory."""

  def __init__(
    self,
    *,
    tls: str = "none",
    advertise_mechanisms: bool = True,
    advertise_scram: bool = False,
    reject_auth: bool = False,
    close_after_header: bool = False,
    drop_pings: bool = False,
    ping_error: bool = False,
    assigned_resource: str = "srv-assigned",
  ) -> None:
    self.tls = tls
    self.advertise_mechanisms = advertise_mechanisms
    self.advertise_scram = advertise_scram
    self.reject_auth = reject_auth
    self.close_after_header = close_after_header
    self.drop_pings = drop_pings
    self.ping_error = ping_error
    self.assigned_resource = assigned_resource
    self.domain = _DOMAIN
    self.host = "127.0.0.1"
    self.port = 0
    self.cert_path = Path("/nonexistent/fake.crt")
    self._temp_dir: Path | None = None
    self._server: asyncio.Server | None = None
    self._tasks: set[asyncio.Task[None]] = set()
    self._bound_localpart = "probe"

  async def start(self) -> None:
    """Start listening on an ephemeral localhost port, generating certificates when TLS is enabled."""
    if self._server is not None:
      return
    server_ssl: ssl.SSLContext | None = None
    if self.tls != "none":
      self._temp_dir = Path(tempfile.mkdtemp(prefix="fake-xmpp-"))
      self.cert_path = self._temp_dir / "server.crt"
      key_path = self._temp_dir / "server.key"
      _generate_self_signed_cert(self.cert_path, key_path, self.domain)
      if self.tls == "direct":
        server_ssl = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_ssl.load_cert_chain(self.cert_path, key_path)
    self._server = await asyncio.start_server(self._handle_connection, self.host, 0, ssl=server_ssl)
    self.port = self._server.sockets[0].getsockname()[1]

  async def close(self) -> None:
    """Stop accepting and tear down all live connections and their handler tasks."""
    if self._server is not None:
      self._server.close()
      await self._server.wait_closed()
      self._server = None
    for task in list(self._tasks):
      task.cancel()
    for task in list(self._tasks):
      try:
        await task
      except asyncio.CancelledError:
        # A cancelled session task ends here; a cancellation of close() itself must still propagate.
        if not task.cancelled():
          raise
      except ConnectionError, TimeoutError, OSError:
        pass
    self._tasks.clear()
    if self._temp_dir is not None:
      shutil.rmtree(self._temp_dir, ignore_errors=True)
      self._temp_dir = None

  def _handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    # start_server only auto-schedules coroutine-function callbacks; the task is owned and tracked
    # here, so a plain callback returning None is the correct shape.
    task = asyncio.create_task(self._run_session(_ScriptedPeer(reader, writer)))
    self._tasks.add(task)
    task.add_done_callback(self._tasks.discard)

  async def _run_session(self, peer: _ScriptedPeer) -> None:
    """Run the scripted session; every premature end is a lost test connection, not a server fault."""
    try:
      header = _STREAM_HEADER.format(domain=self.domain)
      await peer.take_until(b"<stream:stream")
      await peer.take_until(b">")
      if self.close_after_header:
        # Drops the stream right after the client's header, before any feature round.
        peer.writer.close()
        raise ConnectionError("fake server closed after header as scripted")
      if self.tls == "starttls":
        await peer.send(header + _STARTTLS_FEATURE)
        await peer.take_until(b"<starttls")
        await peer.take_until(b">")
        await peer.send(_PROCEED)
        # The client upgrades immediately after <proceed/>; swap this connection to TLS server-side.
        # StreamWriter.start_tls picks server_side automatically for a start_server-accepted connection.
        await peer.writer.start_tls(self._server_ssl_context())
        await peer.take_until(b"<stream:stream")
        await peer.take_until(b">")
      features = _BIND_FEATURE
      if self.advertise_mechanisms:
        mechanisms = [_PLAIN_MECHANISM]
        if self.advertise_scram:
          # Advertised but never answered: this server only speaks PLAIN, so the SCRAM entry
          # exists to probe the client-side security policy (SCRAM refuses plaintext streams).
          mechanisms.append(_SCRAM_MECHANISM)
        features = _MECHANISMS_FEATURE.format(mechanisms="".join(mechanisms))
      await peer.send(header + features)
      if self.advertise_mechanisms:
        await self._run_sasl(peer)
        await peer.take_until(b"<stream:stream")
        await peer.take_until(b">")
        await peer.send(header + _BIND_FEATURE)
      await self._serve_iqs(peer)
    except ConnectionError, TimeoutError, asyncio.IncompleteReadError, OSError:
      # The wrapper's guard or a test timeout closed the socket mid-script; expected in several scenarios.
      pass
    finally:
      # A session task that ends without closing its writer leaks an open transport (the unit
      # suite would surface it as ResourceWarning); close it on every exit path.
      peer.writer.close()
      with contextlib.suppress(ConnectionError, OSError):
        await peer.writer.wait_closed()

  async def _run_sasl(self, peer: _ScriptedPeer) -> None:
    """Decode the PLAIN blob; with reject_auth, answer failure and close so the client sees both."""
    auth_head = await peer.take_until(b"</auth>")
    blob = auth_head.rsplit(b">", 1)[-1]
    try:
      _authzid, authcid, _password = base64.b64decode(blob).split(b"\x00", 2)
      self._bound_localpart = authcid.split(b"@", 1)[0].decode()
    except (ValueError, binascii.Error) as exc:
      # UnicodeDecodeError from the decode above is a ValueError subclass, so the non-UTF-8
      # credentials case fails with the same scripted connection loss as a malformed blob.
      raise ConnectionError(f"unreadable PLAIN credentials: {exc}") from exc
    if self.reject_auth:
      await peer.send(_SASL_FAILURE)
      peer.writer.close()
      raise ConnectionError("fake server rejected authentication as scripted")
    await peer.send(_SASL_SUCCESS)

  def _server_ssl_context(self) -> ssl.SSLContext:
    if self._temp_dir is None:
      raise RuntimeError("STARTTLS upgrade requested without generated certificates")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(self.cert_path, self._temp_dir / "server.key")
    return context

  async def _serve_iqs(self, peer: _ScriptedPeer) -> None:
    """Answer bind and ping IQs until the connection closes.

    Ids and the decoded credentials are client-controlled input, so attribute and text values are
    escaped before they are echoed back into the scripted XML.
    """
    while True:
      block = await peer.take_iq()
      iq_id = _extract_attribute(block, b"id")
      if b"<bind" in block:
        match = re.search(rb"<resource>(.*?)</resource>", block)
        resource = match.group(1).decode() if match else self.assigned_resource
        bound_jid = escape(f"{self._bound_localpart}@{self.domain}/{resource}")
        await peer.send(
          f'<iq id={quoteattr(iq_id)} type="result"><bind xmlns="urn:ietf:params:xml:ns:xmpp-bind">'
          f"<jid>{bound_jid}</jid></bind></iq>"
        )
      elif self.drop_pings:
        pass
      elif self.ping_error:
        await peer.send(
          f'<iq id={quoteattr(iq_id)} type="error"><error type="cancel">'
          f'<feature-not-implemented xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>'
        )
      else:
        await peer.send(f'<iq id={quoteattr(iq_id)} type="result"/>')
