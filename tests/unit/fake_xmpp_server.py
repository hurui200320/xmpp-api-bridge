"""Hermetic in-process XMPP test server for the thin wrapper's unit tests.

Drives the real slixmpp client stack over real localhost sockets (no docker, no mocking): a scripted
C2S session offering exactly what one scenario needs — Direct TLS, a STARTTLS upgrade, plaintext SASL
PLAIN, resource binding, XEP-0199 ping answers, XEP-0198 stream management (issue #16: the ``sm``
feature advertisement with the enable/resume round and the acknowledgement element serving, recorded
for the scenario's assertions), and optional scripted phases for the secure XML admission scenarios (a
prolog DTD attack before the stream root with an optional post-prolog phase, a pre-bind phase between
the first feature round and the SASL/bind round, and a post-bind payload script, each with raw
read/write access to the peer). The certificates are self-signed, generated per server with
cryptography; a client configured with ``cert_path`` as its CA bundle verifies the server, while the
system trust store rejects it. A server with ``advertise_mechanisms=False`` offers bind without any
SASL round, so a session can complete without authentication — the scripted shape that exercises the
wrapper's session guards (transport-TLS enforcement for the TLS modes, authentication enforcement in
every mode), because slixmpp's SASL layer refuses unencrypted mechanisms on its own unless the wrapper
relaxes PLAIN for tls_mode DISABLED (see the xmpp package docstring).

Public API: ``FakeXmppServer`` (``start``, ``close``, ``wait_for_connections``, ``host``, ``port``,
``domain``, ``cert_path``, and the ``connections``/``ping_count`` observation counters plus the
stream-management records).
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
from collections.abc import Awaitable, Callable, Coroutine
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape, quoteattr

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

_DOMAIN = "srv.unit.test"
_READ_TIMEOUT_SECONDS = 10.0
_XML_DECL = "<?xml version='1.0'?>"
# The assertion-window hold (``hold_after_footer`` / ``hold_after_stream_error``): how long a managed
# stream whose scripted end has run keeps its TCP connection open. The window must outlast the
# scenario's commit-and-observe beats but stay clearly inside the client's two-second disconnect wait.
_HOLD_AFTER_FOOTER_SECONDS = 1.5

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
_BIND_FEATURE = "<stream:features><bind xmlns='urn:ietf:params:xml:ns:xmpp-bind'/></stream:features>"
_SM_NAMESPACE = "urn:xmpp:sm:3"
_BIND_SM_FEATURE = (
  f"<stream:features><bind xmlns='urn:ietf:params:xml:ns:xmpp-bind'/><sm xmlns='{_SM_NAMESPACE}'/></stream:features>"
)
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
    # Every raw chunk read from the client, kept for wire-level assertions (the element readers
    # consume structured blocks; the raw log answers "what bytes did the client send at all").
    self.raw_received = bytearray()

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
    """Wait for and pop one complete ``<iq>...</iq>`` block (see ``_iq_block_end`` for the boundaries)."""
    while True:
      start = self._buffer.find(b"<iq ")
      if start != -1:
        block_end = _iq_block_end(self._buffer, start)
        if block_end is not None:
          block = self._buffer[start:block_end]
          self._buffer = self._buffer[:start] + self._buffer[block_end:]
          return block
      if b"</stream:stream>" in self._buffer:
        # The client sent its stream footer (a graceful disconnect): close immediately so the
        # client's close wait resolves through the footer acknowledgement instead of slixmpp's
        # two-second abort fallback.
        raise ConnectionError("fake XMPP client closed the stream with a footer")
      chunk = await asyncio.wait_for(self.reader.read(4096), timeout=_READ_TIMEOUT_SECONDS)
      if not chunk:
        raise ConnectionError("fake XMPP client closed while waiting for an IQ")
      self.raw_received += chunk
      self._buffer += chunk

  async def take_element(self, names: tuple[bytes, ...]) -> tuple[bytes, bytes]:
    """Wait for the next complete top-level element whose name is in ``names``; return name and block.

    The stream-management serving loop reads the client's interleaved IQ and SM elements with this
    reader; the boundary rules are the iq reader's (``_element_block_end``), generalized to the
    requested names. A stream footer or a closed transport raises ConnectionError like ``take_iq``.
    """
    pattern = re.compile(rb"<(" + b"|".join(re.escape(name) for name in names) + rb")(?=[\s/>])")
    while True:
      matches = list(pattern.finditer(self._buffer))
      for match in matches:
        name = match.group(1)
        block_end = _element_block_end(self._buffer, match.start(), name)
        if block_end is not None:
          block = self._buffer[match.start() : block_end]
          self._buffer = self._buffer[: match.start()] + self._buffer[block_end:]
          return name, block
      if b"</stream:stream>" in self._buffer:
        raise ConnectionError("fake XMPP client closed the stream with a footer")
      chunk = await asyncio.wait_for(self.reader.read(4096), timeout=_READ_TIMEOUT_SECONDS)
      if not chunk:
        raise ConnectionError("fake XMPP client closed while waiting for a stream element")
      self.raw_received += chunk
      self._buffer += chunk

  async def read_until_close(self, wait_seconds: float = _READ_TIMEOUT_SECONDS) -> bytes:
    """Read until the client closes the connection and return everything received.

    Raises ``TimeoutError`` when the client stays open for the whole window, which is how a scenario
    asserts that no reply arrived and the stream survived an attack.
    """
    accumulated = bytearray()
    while True:
      chunk = await asyncio.wait_for(self.reader.read(4096), timeout=wait_seconds)
      if not chunk:
        return bytes(accumulated)
      accumulated += chunk

  async def read_for(self, wait_seconds: float) -> bytes:
    """Collect every byte received within the window (EOF ends the wait early) and return it.

    Unlike ``read_until_close`` this keeps the received bytes when the window expires instead of
    discarding them with the timeout, so a scenario can assert on the exact wire output — or its
    absence — while the stream stays open.
    """
    accumulated = bytearray()
    deadline = asyncio.get_running_loop().time() + wait_seconds
    while True:
      remaining = deadline - asyncio.get_running_loop().time()
      if remaining <= 0:
        return bytes(accumulated)
      try:
        chunk = await asyncio.wait_for(self.reader.read(4096), timeout=remaining)
      except TimeoutError:
        return bytes(accumulated)
      if not chunk:
        return bytes(accumulated)
      accumulated += chunk


def _iq_block_end(buffer: bytes, start: int) -> int | None:
  """Return the exclusive end of the complete ``<iq>`` block beginning at ``start``, or None.

  A complete block ends at whichever boundary arrives first: a childless iq serializes self-closing
  (``<iq ... />``, slixmpp's form for empty answers) and an iq with children ends at its ``</iq>``.
  The earliest-boundary rule keeps a self-closing iq followed by another iq from being returned as
  one concatenated block. The ``<`` check between the open tag and a ``/>`` candidate distinguishes
  an attribute-only prefix from an open tag with children (XML forbids raw ``<`` in attribute
  values, so a nested element is always visible there); attribute values themselves are produced by
  slixmpp or scripted under this repository's control and never contain ``>``.
  """
  return _element_block_end(buffer, start, b"iq")


def _element_block_end(buffer: bytes, start: int, name: bytes) -> int | None:
  """``_iq_block_end`` generalized to any element name (that reader documents the boundary rules)."""
  end = buffer.find(b"</" + name + b">", start)
  close = buffer.find(b"/>", start)
  if close != -1 and b"<" not in buffer[start + 1 + len(name) : close] and (end == -1 or close < end):
    return close + 2
  if end != -1:
    return end + len(name) + 3
  return None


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
    reject_auth: bool = False,
    close_after_header: bool = False,
    drop_pings: bool = False,
    ping_error: bool = False,
    blanket_iq_results: bool = True,
    assigned_resource: str = "srv-assigned",
    resource_per_session: list[str] | None = None,
    drop_first_pings: int = 0,
    drop_transport_on_first_iq: int = 0,
    unauthenticated_after_first: bool = False,
    prolog_dtd: str | None = None,
    downgrade_second_session: bool = False,
    stream_management: bool = False,
    stream_management_resume: bool = True,
    resume_failed_after_first: bool = False,
    unauthenticated_second_session: bool = False,
    resume_answer_h: int | str | None = None,
    resume_omit_h: bool = False,
    resume_gate: bool = False,
    # The unsolicited-<resumed/> scenarios (issue #16 review): the element rides the feature round
    # that precedes SASL in one write, so the client dispatches it before any authentication ran —
    # no <resume> was ever requested — and the resumed-stream establishment guards (client.py,
    # on_session_resumed) must refuse it as the fail-loud backstop.
    unsolicited_resumed_before_auth: bool = False,
    unsolicited_resumed_after_auth: bool = False,
    # The snapshot-invalidation scenario (issue #16 review): the post-SASL injection rides exactly
    # one connection's feature round — the resume round that lost its transport mid-round is the one
    # whose outstanding-request snapshot a later window must not inherit.
    unsolicited_resumed_on_connection: int | None = None,
    # The unsolicited-<enabled/> scenarios (issue #16 review fixes): the element rides a feature
    # round no <enable/> round requested, in the window the establishment guards cannot catch
    # (after SASL, before bind) or before any authentication ran.
    unsolicited_enabled_before_auth: bool = False,
    unsolicited_enabled_after_auth: bool = False,
    post_prolog: Callable[[_ScriptedPeer], Awaitable[None]] | None = None,
    pre_bind: Callable[[_ScriptedPeer], Awaitable[None]] | None = None,
    # A coroutine function, not any awaitable: the stream-management serving loop runs the phase as
    # its own task (asyncio.create_task requires a coroutine object).
    post_bind: Callable[[_ScriptedPeer], Coroutine[Any, Any, None]] | None = None,
    # The post-resume phase (same shape as post_bind): started as its own task right after a
    # successful <resumed/> answer, so a scenario can redeliver what the server still owes (the
    # stand-in for the server's XEP-0198 resend).
    post_resume: Callable[[_ScriptedPeer], Coroutine[Any, Any, None]] | None = None,
    # When the client closes the managed stream with a footer, hold the TCP connection open for a
    # bounded window instead of closing (the close-window commit scenario): the client's
    # disconnect flow waits for the peer's close for up to two seconds, and the scenario asserts on
    # the bytes that arrive inside that window. Everything received is appended to the peer's
    # ``raw_received`` like any other read.
    hold_after_footer: bool = False,
    # When the server reads a stream:error element from the peer (the scenario's own phase sent it,
    # the managed loop serves it like any other element), hold the TCP connection open for a bounded
    # window before closing (the peer-stream-error scenarios): slixmpp keeps the stream open after a
    # peer stream error, so the hold is what gives a leaked post-error write a window to reach the
    # wire, and the scenario asserts on ``raw_received`` like the footer hold. Without the flag the
    # element simply ends the scripted session.
    hold_after_stream_error: bool = False,
    # The mid-round connection-loss scenarios (issue #16 review fixes): the serving loop drops the
    # connection instead of answering the first N ``<resume>``/``<enable>`` elements it reads, so a
    # round loses its transport while its answer is pending. The counter makes the drop one-shot:
    # the retry's round must be answered, or the scenario would loop by construction.
    drop_connection_on_resume: int = 0,
    drop_connection_on_enable: int = 0,
  ) -> None:
    self.tls = tls
    self.advertise_mechanisms = advertise_mechanisms
    self.reject_auth = reject_auth
    self.close_after_header = close_after_header
    self.drop_pings = drop_pings
    self.ping_error = ping_error
    # The default serving loop answers every non-bind IQ with an empty result (enough for the ping
    # probe). The discovery scenarios answer their own scripted exchanges inside ``post_bind`` and
    # disable the blanket so a late bridge-initiated IQ can never receive a bogus empty result.
    self.blanket_iq_results = blanket_iq_results
    self.assigned_resource = assigned_resource
    # Per-session resource rotation (the recovery scenarios): the Nth session (1-based) binds the
    # Nth entry of this list, the last entry covering every later session. Real servers assign a
    # fresh random resource per c2s session, so a re-established stream lands on a different
    # bound JID; the fake server defaults to one fixed resource, which is exactly the degenerate
    # case that hides bound-JID-keyed state from a recovery test.
    self.resource_per_session = resource_per_session
    # The keepalive-timeout scenarios drop an exact number of ping gets (consumed silently, like
    # ``drop_pings``) so a reconnect fires deterministically once and later probes answer again.
    self.drop_first_pings = drop_first_pings
    # The transport-loss scenarios drop the transport abruptly (EOF without any stream footer) when
    # the first post-bind IQ of a session arrives, for the first N sessions only. The trigger is an
    # inbound IQ, so the drop always lands after the wrapper's connect() has returned: an immediate
    # post-bind close would race the connect window's stream-ended guard instead of exercising the
    # established-session recovery path.
    self.drop_transport_on_first_iq = drop_transport_on_first_iq
    # The downgrade-recovery scenarios: the first session authenticates normally, every later one
    # offers bind without any SASL round, so the wrapper's authentication guard must refuse the
    # re-established stream instead of silently accepting it.
    self.unauthenticated_after_first = unauthenticated_after_first
    # The single-session variant: only the second connection omits the SASL round, so a refused
    # re-establishment converges on the third session (which authenticates normally) instead of
    # looping the refusal forever.
    self.unauthenticated_second_session = unauthenticated_second_session
    # Observation counters for the keepalive scenarios: how many c2s sessions were accepted (the
    # recovery scenarios expect a second one without any owner-driven connect) and how many ping
    # gets were answered with a result or an error reply.
    self.connections = 0
    self.ping_count = 0
    self._dropped_pings = 0
    # Stream-management scenario state (constructor docstring): whether the sm feature is advertised
    # and served, whether <enabled> grants resumption, and whether a <resume> of a later session is
    # answered with <failed/> instead of <resumed/>. The records are the scenario's assertions: the
    # h values the client reported in <a/>, the client's own <r/> requests, the raw <resume>
    # elements, and how many <enable> rounds ran.
    # The downgrade-recovery scenarios' TLS face: the second session offers its features in
    # plaintext without any SASL round, so a re-established stream that the wrapper requires to be
    # encrypted hits the resumed-stream TLS guard; every other session runs the configured TLS and
    # SASL normally, so the recovery converges on a valid stream after the refusal.
    self.downgrade_second_session = downgrade_second_session
    self.stream_management = stream_management
    self.stream_management_resume = stream_management_resume
    self.resume_failed_after_first = resume_failed_after_first
    # A scripted literal for the <resumed/> h answer (the malformed/inconsistent-answer scenarios):
    # when set, every resume answer carries it verbatim instead of the server's inbound counter,
    # which stays a working integer for the rest of the session. The omit flag drops the attribute
    # entirely (the missing-h validation scenarios).
    self.resume_answer_h = resume_answer_h
    self.resume_omit_h = resume_omit_h
    # The resumption-window scenarios' synchronization (resume_gate): the serving loop sets
    # resume_read after recording a <resume> request and waits for release_resume before answering,
    # so the test can land its beats between the request and the answer deterministically.
    self.resume_gate = resume_gate
    self.resume_read = asyncio.Event()
    self.release_resume = asyncio.Event()
    # The remaining one-shot connection drops of the mid-round scenarios (constructor comment).
    self.drop_connection_on_resume = drop_connection_on_resume
    self.drop_connection_on_enable = drop_connection_on_enable
    self.unsolicited_resumed_before_auth = unsolicited_resumed_before_auth
    self.unsolicited_resumed_after_auth = unsolicited_resumed_after_auth
    self.unsolicited_resumed_on_connection = unsolicited_resumed_on_connection
    self.unsolicited_enabled_before_auth = unsolicited_enabled_before_auth
    self.unsolicited_enabled_after_auth = unsolicited_enabled_after_auth
    self.sm_client_acks: list[int] = []
    self.sm_client_requests = 0
    self.sm_resume_requests: list[str] = []
    self.sm_enable_count = 0
    # The server's inbound stanza count for the served SM session: it answers the client's <r/>
    # requests and the <resumed/> handshake with this h. A fresh <enabled> resets it (both sides
    # start at zero on a new stream), a <resumed/> keeps it (the logical stream continues), and a
    # <failed/> resets it (the failure ends the old SM session before the fresh enable).
    self.sm_server_inbound = 0
    self._sm_session_id = 0
    # The raw client bytes that preceded the SASL auth element on the most recent authenticating
    # connection: the condemned-drain scenarios assert that no stream-management acknowledgement
    # precedes authentication on the replacement stream.
    self.pre_auth_client_bytes: bytes | None = None
    # Set after each <enabled/> wire answer: the scripted phases wait on this event instead of
    # polling the counters, because a phase runs inside the serving loop and the loop can only
    # produce those counters while the phase is not blocking it.
    self.sm_enabled: asyncio.Event = asyncio.Event()
    # Diagnostic counter for the enable elements the serving loop read (debug sessions only).
    self.enable_elements_seen = 0
    # A DTD injected into the server prolog (valid XML position, before the stream root); the
    # admission scenarios use it to attack the client's parser during the connect phase. The client's
    # reaction (stream error bytes before the close) is recorded in ``prolog_response``.
    self.prolog_dtd = prolog_dtd
    self.prolog_response: bytes | None = None
    # A one-shot scripted phase running right after the first close of a prolog attack, before the
    # close-observation read resumes; the scenario owns the peer until it returns.
    self.post_prolog = post_prolog
    # A one-shot scripted phase running right after the first feature round, before the SASL/bind
    # round reads the client's answer; the scenario owns the peer until it returns.
    self.pre_bind = pre_bind
    # A one-shot scripted phase running right after the bind answer; the scenario owns the peer until
    # it returns, then the ordinary bind/ping serving loop resumes.
    self.post_bind = post_bind
    self.post_resume = post_resume
    self.hold_after_footer = hold_after_footer
    self.hold_after_stream_error = hold_after_stream_error
    self.domain = _DOMAIN
    self.host = "127.0.0.1"
    self.port = 0
    # Type anchor only: start() always replaces this with the generated certificate's path (the
    # constructor docstring's scenarios read it through the ``client()`` helpers' tls_ca_file).
    self.cert_path = Path("/nonexistent/fake.crt")
    self._temp_dir: Path | None = None
    self._server: asyncio.Server | None = None
    self._tasks: set[asyncio.Task[None]] = set()
    self._bound_localpart = "probe"

  async def start(self) -> None:
    """Start listening on an ephemeral localhost port, always generating the server certificate.

    The certificate exists even for plaintext sessions: a client configured for a TLS mode builds
    its SSL context from ``cert_path`` before any dial (client.py, ``_build_client``), so a
    nonexistent placeholder path here would fail the connect before the scenario's scripted
    behavior ever runs — a trap that once made a refusal scenario pass on the wrong error. The TLS
    contexts only load it when the scenario actually negotiates TLS.
    """
    if self._server is not None:
      return
    server_ssl: ssl.SSLContext | None = None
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

  async def wait_for_connections(self, count: int, timeout_seconds: float = 10.0) -> None:
    """Wait until ``count`` sessions have been accepted; the recovery scenarios' observation point."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while self.connections < count:
      remaining = deadline - loop.time()
      if remaining <= 0:
        raise TimeoutError(f"fake XMPP server saw {self.connections} of {count} expected sessions")
      await asyncio.sleep(0.005)

  async def _run_session(self, peer: _ScriptedPeer) -> None:
    """Run the scripted session; every premature end is a lost test connection, not a server fault."""
    self.connections += 1
    try:
      header = _STREAM_HEADER.format(domain=self.domain)
      if self.prolog_dtd is not None:
        # A DOCTYPE after the XML declaration (valid prolog position) attacks the client's parser
        # before the stream root exists; see _send_prolog for the chunk split.
        header = _XML_DECL + self.prolog_dtd + header[len(_XML_DECL) :]
      await peer.take_until(b"<stream:stream")
      await peer.take_until(b">")
      if self.close_after_header:
        # Drops the stream right after the client's header, before any feature round.
        peer.writer.close()
        raise ConnectionError("fake server closed after header as scripted")
      if self.prolog_dtd is not None:
        # The attack replaces the feature round: the client answers with a stream error and closes;
        # the response bytes are the scenario's observation.
        await self._send_prolog(peer, header, "")
        if self.post_prolog is not None:
          await self.post_prolog(peer)
        try:
          self.prolog_response = await peer.read_until_close()
        except TimeoutError:
          self.prolog_response = b"<stream stayed open>"
        raise ConnectionError("the prolog attack ends the scripted session")
      downgraded = self.downgrade_second_session and self.connections == 2
      if self.tls == "starttls" and not downgraded:
        await self._send_prolog(peer, header, _STARTTLS_FEATURE)
        await peer.take_until(b"<starttls")
        await peer.take_until(b">")
        await peer.send(_PROCEED)
        # The client upgrades immediately after <proceed/>; swap this connection to TLS server-side.
        # StreamWriter.start_tls picks server_side automatically for a start_server-accepted connection.
        await peer.writer.start_tls(self._server_ssl_context())
        await peer.take_until(b"<stream:stream")
        await peer.take_until(b">")
      # The stream-management scenarios advertise <sm/> in every feature round that offers bind,
      # including the unauthenticated downgrade sessions (the resume attempt runs in that round,
      # before bind; slixmpp's resume branch requires 'bind' not in the negotiated features).
      features = _BIND_SM_FEATURE if self.stream_management else _BIND_FEATURE
      advertise = self.advertise_mechanisms and not (
        downgraded
        or (self.unauthenticated_after_first and self.connections > 1)
        or (self.unauthenticated_second_session and self.connections == 2)
      )
      if advertise:
        features = _MECHANISMS_FEATURE.format(mechanisms=_PLAIN_MECHANISM)
      if self.unsolicited_resumed_before_auth or self.unsolicited_enabled_before_auth:
        # The unsolicited-answer scenarios (issue #16): the element rides the feature round that
        # precedes SASL in one write, so the client dispatches it before any authentication ran —
        # no SM round was ever requested — and the gate's unusable-input rule must close the stream
        # wherever the element arrives.
        if self.unsolicited_resumed_before_auth:
          features = features + f"<resumed xmlns='{_SM_NAMESPACE}' h='0'/>"
        else:
          features = features + f"<enabled xmlns='{_SM_NAMESPACE}' id='forged' resume='true'/>"
      await self._send_prolog(peer, header, features)
      if self.unsolicited_resumed_before_auth or self.unsolicited_enabled_before_auth:
        # The refusal closes the client's transport during feature negotiation, so the scripted
        # session ends here (the SASL round below would only wait out its read timeout).
        raise ConnectionError("fake server sent an unsolicited SM answer as scripted")
      if self.pre_bind is not None:
        await self.pre_bind(peer)
      if advertise:
        await self._run_sasl(peer)
        await peer.take_until(b"<stream:stream")
        await peer.take_until(b">")
        # The stream-management scenarios advertise <sm/> next to bind: slixmpp enables after
        # binding (or resumes before it on a later session) inside this same feature round.
        features = _BIND_SM_FEATURE if self.stream_management else _BIND_FEATURE
        if self.unsolicited_resumed_after_auth or self.unsolicited_resumed_on_connection == self.connections:
          # The unsolicited-<resumed/> scenarios (issue #16): the element rides the post-SASL
          # feature round, so the transport and authentication establishment guards (client.py)
          # both pass when the client dispatches it — the shape the gate's unusable-input rule
          # (stream_management.py, _handle_resumed) must close in every negotiation window. The
          # one-shot variant pins exactly one connection's round (the snapshot-invalidation
          # scenario, whose earlier connection must run its own resume round untouched).
          features = features + f"<resumed xmlns='{_SM_NAMESPACE}' h='0'/>"
        if self.unsolicited_enabled_after_auth:
          # The unsolicited-<enabled/> scenario (issue #16 review fixes): the element rides the
          # post-SASL feature round, the window the establishment guards cannot catch — both pass
          # when the client dispatches it — so the gate's outstanding-round rule
          # (stream_management.py, _handle_enabled) must close here.
          features = features + f"<enabled xmlns='{_SM_NAMESPACE}' id='forged' resume='true'/>"
        await peer.send(header + features)
      if self.stream_management:
        await self._serve_managed_session(peer)
      else:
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

  async def _send_prolog(self, peer: _ScriptedPeer, header: str, features: str) -> None:
    """Send the server prolog; with a scripted DTD the payload is split mid-DOCTYPE token.

    The split proves the client's admission keeps parser state across transport chunks: a partial
    declaration in one chunk must not reset or bypass the rejection of the completed one.
    """
    payload = header + features
    if self.prolog_dtd is None:
      await peer.send(payload)
      return
    cut = len(_XML_DECL) + 5  # inside "<!DOCTYPE": the first chunk ends with the partial token
    await peer.send(payload[:cut])
    await peer.send(payload[cut:])

  async def _run_sasl(self, peer: _ScriptedPeer) -> None:
    """Decode the PLAIN blob; with reject_auth, answer failure and close so the client sees both."""
    auth_head = await peer.take_until(b"</auth>")
    # Everything the client wrote before its auth element on this connection (see the record's
    # constructor comment for the scenarios that assert on it).
    self.pre_auth_client_bytes = auth_head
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

  def _session_resource(self) -> str:
    """The resource to assign to the current session (constructor docstring, ``resource_per_session``)."""
    if self.resource_per_session is None:
      return self.assigned_resource
    index = min(self.connections - 1, len(self.resource_per_session) - 1)
    return self.resource_per_session[index]

  async def _serve_iqs(self, peer: _ScriptedPeer) -> None:
    """Answer bind and ping IQs until the connection closes.

    Ids and the decoded credentials are client-controlled input, so attribute and text values are
    escaped before they are echoed back into the scripted XML.
    """
    while True:
      block = await peer.take_iq()
      await self._answer_iq(peer, block)

  async def _answer_iq(self, peer: _ScriptedPeer, block: bytes, *, run_post_bind: bool = True) -> None:
    """Answer one received IQ with the scenario's scripted behavior (the serving loops' shared body).

    ``run_post_bind=False`` hands the phase decision to the caller: the managed loop spawns the
    phase as its own task (its docstring), the plain iq loop keeps the inline semantics.
    """
    iq_id = _extract_attribute(block, b"id")
    iq_type = _extract_attribute(block, b"type")
    if b"<bind" in block:
      match = re.search(rb"<resource>(.*?)</resource>", block)
      resource = match.group(1).decode() if match else self._session_resource()
      bound_jid = escape(f"{self._bound_localpart}@{self.domain}/{resource}")
      await peer.send(
        f'<iq id={quoteattr(iq_id)} type="result"><bind xmlns="urn:ietf:params:xml:ns:xmpp-bind">'
        f"<jid>{bound_jid}</jid></bind></iq>"
      )
      if self.post_bind is not None and run_post_bind:
        # The scripted phase owns the peer until it returns (the admission scenarios synchronize
        # with the test through their own events), then the serving loop resumes.
        await self.post_bind(peer)
    elif self.drop_transport_on_first_iq and self.connections <= self.drop_transport_on_first_iq:
      # EOF without a footer on the first post-bind IQ (constructor docstring): the serving loop
      # never resumes, and the client observes the transport-loss class of stream end.
      peer.writer.close()
      raise ConnectionError("fake server dropped the transport on the first post-bind IQ as scripted")
    elif self.drop_pings:
      pass
    elif b"<ping" in block and self._dropped_pings < self.drop_first_pings:
      # An exact-count drop (constructor docstring): consumed silently like drop_pings, but only
      # for the first N ping gets across all connections.
      self._dropped_pings += 1
    elif self.ping_error:
      if b"<ping" in block:
        self.ping_count += 1
      await peer.send(
        f'<iq id={quoteattr(iq_id)} type="error"><error type="cancel">'
        f'<feature-not-implemented xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>'
      )
    elif not self.blanket_iq_results:
      # The scripted scenarios answer their own IQ exchanges; late bridge-initiated IQs are
      # consumed silently instead of receiving a bogus empty result (constructor docstring).
      pass
    elif iq_type not in ("get", "set"):
      # RFC 6120 section 8.2.3: only a get or set may be answered. A result or error completes its
      # exchange; echoing it back would inject a phantom inbound stanza (which the stream-management
      # scenarios would count).
      pass
    else:
      if b"<ping" in block:
        self.ping_count += 1
      await peer.send(f'<iq id={quoteattr(iq_id)} type="result"/>')

  async def _serve_managed_session(self, peer: _ScriptedPeer) -> None:
    """Serve a stream-management scenario: the IQ traffic plus the SM element round (issue #16).

    The client interleaves bind/ping IQs with ``<enable>``, ``<a/>``, ``<r/>``, and (on a later
    session) ``<resume>`` elements; this loop answers each per the scenario flags and records the
    client's acknowledgement traffic for the test's assertions (constructor docstring). The server's
    own inbound count answers ``<r/>`` and ``<resumed/>``: every received IQ is one handled stanza,
    and the SM protocol elements are not stanzas (XEP-0198). The scripted phase runs as its own task
    (unlike the inline admission phases): it waits on the enable event this loop sets, and a phase
    that blocked this loop could never let the loop produce the event it waits for. A phase
    consequently must not read ``peer.reader`` — this loop owns that stream reader, and a second
    concurrent waiter raises ``RuntimeError`` — phases send and synchronize on events only, while
    the loop keeps reading and recording. With
    ``hold_after_footer``, a footer-closed stream keeps the TCP connection open for a bounded window
    and keeps recording (the constructor comment). The stream:error element is only served as an
    element when the hold flag asks for it: a footer-hold scenario needs the client's own stream
    error to stay unread so the footer path (with its hold) owns the session's end.
    """
    names: tuple[bytes, ...] = (b"iq", b"enable", b"resume", b"a", b"r")
    if self.hold_after_stream_error:
      names = (*names, b"stream:error")
    try:
      while True:
        name, block = await peer.take_element(names)
        if name == b"iq":
          self.sm_server_inbound += 1
          if self.post_bind is not None and b"<bind" in block:
            await self._answer_iq(peer, block, run_post_bind=False)
            # The phase is a coroutine function by type (the constructor comment); the task keeps the
            # test-server lifecycle's no-abandoned-task rule (close() cancels and joins it).
            phase = asyncio.create_task(self.post_bind(peer), name="fake-sm-post-bind")
            self._tasks.add(phase)
            phase.add_done_callback(self._tasks.discard)
          else:
            await self._answer_iq(peer, block)
        elif name == b"enable":
          self.enable_elements_seen += 1
          if self.drop_connection_on_enable > 0:
            # The mid-round drop (constructor comment): the enable round loses its transport while
            # its answer is pending; the retry's round is answered (the counter is one-shot).
            self.drop_connection_on_enable -= 1
            peer.writer.close()
            raise ConnectionError("fake server dropped the connection on the enable round as scripted")
          # A fresh <enabled> starts both sides at zero (the counters of a new SM session): the
          # inbound counter resets here, before the wire answer goes out, and the phase event is
          # set after the answer, so a scripted phase waiting on the event cannot overtake the
          # <enabled/> on the wire with traffic the client must count post-enable.
          self.sm_server_inbound = 0
          if self.stream_management_resume:
            self._sm_session_id += 1
            await peer.send(f"<enabled xmlns='{_SM_NAMESPACE}' id='fake-sm-{self._sm_session_id}' resume='true'/>")
          else:
            await peer.send(f"<enabled xmlns='{_SM_NAMESPACE}'/>")
          self.sm_enabled.set()
          self.sm_enable_count += 1
        elif name == b"a":
          h_value = _extract_attribute(block, b"h")
          self.sm_client_acks.append(int(h_value) if h_value else 0)
        elif name == b"r":
          self.sm_client_requests += 1
          await peer.send(f"<a xmlns='{_SM_NAMESPACE}' h='{self.sm_server_inbound}'/>")
        elif name == b"resume":
          self.sm_resume_requests.append(block.decode())
          if self.drop_connection_on_resume > 0:
            # The mid-round drop (constructor comment): the resume round loses its transport while
            # its answer is pending; the retry's round is answered (the counter is one-shot).
            self.drop_connection_on_resume -= 1
            peer.writer.close()
            raise ConnectionError("fake server dropped the connection on the resume round as scripted")
          if self.resume_failed_after_first:
            # The scripted failure ends the old SM session; the fresh enable after the client's bind
            # starts a new SM session with zeroed counters (the <enable> branch resets them).
            await peer.send(f"<failed xmlns='{_SM_NAMESPACE}'/>")
            self.sm_server_inbound = 0
          else:
            # Resumption continues the logical stream: the counters carry over (XEP-0198). A scripted
            # literal (constructor comment) overrides the counter for the malformed/inconsistent
            # resumed-answer scenarios; the omit flag drops the h attribute entirely (the
            # missing-attribute validation scenarios).
            if self.resume_gate:
              # The resumption-window scenarios synchronize here: the request is on the wire (and
              # recorded above), the answer waits for the test's release.
              self.resume_read.set()
              await asyncio.wait_for(self.release_resume.wait(), _READ_TIMEOUT_SECONDS)
            if self.resume_omit_h:
              answer = f"<resumed xmlns='{_SM_NAMESPACE}'/>"
            else:
              h = self.resume_answer_h if self.resume_answer_h is not None else self.sm_server_inbound
              answer = f"<resumed xmlns='{_SM_NAMESPACE}' h='{h}'/>"
            await peer.send(answer)
            if self.post_resume is not None:
              # The phase runs as its own task (the managed loop's bind-phase rule): it must not
              # block this serving loop.
              phase = asyncio.create_task(self.post_resume(peer), name="fake-sm-post-resume")
              self._tasks.add(phase)
              phase.add_done_callback(self._tasks.discard)
        elif name == b"stream:error":
          # The peer condemned the stream with a stream error (XEP-0198: the SM session dies with
          # it). The scripted session ends here — the element's sender decides what follows on its
          # own side. With the hold flag the connection stays open for the assertion window first,
          # so a leaked post-error client write lands in raw_received (the constructor comment).
          if self.hold_after_stream_error:
            await self._hold_open(peer)
          peer.writer.close()
          raise ConnectionError("fake server's scripted stream error ended the session")
        else:
          raise AssertionError(f"fake server read an unexpected element {name!r}")
    except ConnectionError as exc:
      if not (self.hold_after_footer and "footer" in str(exc)):
        raise
      # The close-window hold (constructor comment): the client sent its stream error and footer and
      # is waiting for the peer's close, so reads continue and everything that arrives inside the
      # window lands in raw_received for the scenario's assertions.
      await self._hold_open(peer)

  async def _hold_open(self, peer: _ScriptedPeer) -> None:
    """Keep reading a held-open connection into ``raw_received`` for the assertion window."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _HOLD_AFTER_FOOTER_SECONDS
    while loop.time() < deadline:
      try:
        chunk = await asyncio.wait_for(peer.reader.read(4096), timeout=0.2)
      except TimeoutError:
        continue
      if not chunk:
        return
      peer.raw_received += chunk
