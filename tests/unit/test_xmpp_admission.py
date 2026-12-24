"""Unit tests for the secure inbound XML admission (src/xmpp_api_bridge/xmpp/admission.py).

Two layers drive the real implementation, no mocks: direct parser tests exercise the secured stream
parser's verdicts byte by byte, and socket tests drive the real slixmpp client stack against the fake
server's scripted attack phases (fake_xmpp_server.py) — the same shape the docs describe: ordinary
stanzas, DTD/entity attacks, excessive size/depth/attributes/extensions, and malformed framing. The
dispatch recorder observes slixmpp's event dispatch, so a rejected stanza provably produces no partial
event and no protocol side effect beyond the documented rejection reply.
"""

import asyncio
import unittest

from defusedxml.common import DTDForbidden
from defusedxml.ElementTree import ParseError
from pydantic import SecretStr
from slixmpp.xmlstream.stanzabase import StanzaBase

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import XmppClient, XmppConnectionError

# White-box tests exercise package-internal names (AGENTS.md, "Underscore means internal").
from xmpp_api_bridge.xmpp.admission import StanzaViolationReason, _SecuredStreamParser  # pyright: ignore[reportPrivateUsage]

from .fake_xmpp_server import FakeXmppServer, _ScriptedPeer  # pyright: ignore[reportPrivateUsage]

_VETOED_NAMESPACE = "urn:xmpp-api-bridge:internal:admission"
_VETOED_TAG_FULL = "{urn:xmpp-api-bridge:internal:admission}vetoed"


def _parser(**overrides: int) -> _SecuredStreamParser:
  """One secured parser with small budgets so attacks stay tiny; overrides tune single budgets."""
  values = {"max_stanza_bytes": 512, "max_depth": 4, "max_attributes": 6, "max_extensions": 3}
  values.update(overrides)
  return _SecuredStreamParser(InboundXmlBudgets(**values))


def _drain(parser: _SecuredStreamParser) -> list[tuple[str, str]]:
  return [(event, element.tag) for event, element in parser.read_events()]


class SecuredStreamParserTest(unittest.TestCase):
  """Direct verdict tests over the parser seam; every branch is pinned byte by byte."""

  def test_clean_stream_yields_every_event_without_verdicts(self) -> None:
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'><m xmlns='jabber:client' id='1'><b>x</b></m></s:stream>")
    self.assertEqual(
      _drain(parser),
      [
        ("start", "{jabber:client}stream"),
        ("start", "{jabber:client}m"),
        ("start", "{jabber:client}b"),
        ("end", "{jabber:client}b"),
        ("end", "{jabber:client}m"),
        ("end", "{jabber:client}stream"),
      ],
    )
    self.assertFalse(parser.take_stream_fatal())
    self.assertIsNone(parser.take_rejection())

  def test_dtd_in_prolog_is_rejected_with_typed_exceptions(self) -> None:
    # The DOCTYPE itself is rejected at its start, before any declaration inside it can be parsed, so
    # external and internal declarations surface as the same typed rejection; no file or network
    # access is ever attempted (docs/30).
    parser = _parser()
    with self.assertRaises(DTDForbidden):
      parser.feed(b"<?xml version='1.0'?><!DOCTYPE s [<!ENTITY e SYSTEM 'file:///etc/passwd'>]>")
    parser = _parser()
    with self.assertRaises(DTDForbidden):
      parser.feed(b"<?xml version='1.0'?><!DOCTYPE s [<!ENTITY a 'aaaa'>]>")

  def test_undefined_entity_queues_the_stock_parse_error(self) -> None:
    # Without a DTD every non-predefined entity is undefined: the ParseError is queued for
    # read_events, which is exactly what slixmpp's stock not-well-formed branch consumes.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"<m xmlns='jabber:client'>&nope;</m>")
    with self.assertRaises(ParseError):
      _drain(parser)

  def test_predefined_entities_parse_without_declarations(self) -> None:
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'><m xmlns='jabber:client'><b>a &amp; b &lt; c</b></m>")
    _ = _drain(parser)  # shape asserted elsewhere; this test pins that nothing rejects the stanza
    self.assertIsNone(parser.take_rejection())

  def test_oversized_stanza_is_condemned_and_substituted(self) -> None:
    # The feeds mirror slixmpp's contract (feed then drain per transport chunk), so the parser sees
    # the stanza open before the pumped body arrives.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    payload = b"<message xmlns='jabber:client' id='big' from='srv.unit.test/x' type='chat'><body>"
    parser.feed(payload)
    events = _drain(parser)
    parser.feed(b"x" * 600)
    parser.feed(b"</body></message>")
    events.extend(_drain(parser))
    # Every intermediate event reaches slixmpp untouched; only the dispatch event carries the inert
    # substitute, so slixmpp's depth bookkeeping stays exact while the stanza is never materialized.
    self.assertEqual(
      events,
      [
        ("start", "{jabber:client}message"),
        ("start", "{jabber:client}body"),
        ("end", "{jabber:client}body"),
        ("end", _VETOED_TAG_FULL),
      ],
    )
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertIs(rejection.reason, StanzaViolationReason.SIZE)
    self.assertEqual(rejection.name, "message")
    self.assertEqual(rejection.stanza_id, "big")
    self.assertEqual(rejection.stanza_type, "chat")
    self.assertEqual(rejection.from_addr, "srv.unit.test/x")
    self.assertFalse(parser.take_stream_fatal())
    self.assertIsNone(parser.take_rejection())  # the verdict is single-shot

  def test_after_a_rejection_the_stream_still_admits_the_next_stanza(self) -> None:
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"<message xmlns='jabber:client' id='big'><body>")
    _drain(parser)
    parser.feed(b"x" * 600)
    parser.feed(b"</body></message>")
    _drain(parser)
    assert parser.take_rejection() is not None
    parser.feed(b"<message xmlns='jabber:client' id='ok'><body>fine</body></message>")
    events = _drain(parser)
    self.assertEqual(events[-1], ("end", "{jabber:client}message"))
    self.assertIsNone(parser.take_rejection())

  def test_gap_bytes_do_not_bill_forward_and_stay_allowance_bounded(self) -> None:
    # Exact billing (module docstring): a stanza's bill is its own serialized bytes, so bytes between
    # stanzas are framing — they never condemn the next stanza, and only the parse-allowance gate
    # bounds them.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"<message xmlns='jabber:client' id='first'/>")
    _drain(parser)
    parser.feed(b"\n" * 200)  # over the stanza budget, under the allowance
    self.assertFalse(parser.take_stream_fatal())
    parser.feed(b"<message xmlns='jabber:client' id='after'/>")
    events = _drain(parser)
    self.assertEqual(events[-1], ("end", "{jabber:client}message"))  # the real element: admitted
    self.assertIsNone(parser.take_rejection())
    parser.feed(b"\n" * 1100)  # the gap itself now exceeds the allowance: framing is abandoned
    self.assertTrue(parser.take_stream_fatal())

  def test_parse_allowance_abandons_framing_without_a_verdict(self) -> None:
    # An unterminated condemned stanza may consume at most one extra budget (module docstring): the
    # bridge stops feeding, drops everything, and the stream close becomes the only reaction.
    parser = _parser(max_stanza_bytes=128)
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"<m xmlns='jabber:client' id='pump'><b>")
    _drain(parser)
    parser.feed(b"y" * 200)
    self.assertFalse(parser.take_stream_fatal())  # condemned, but still within the allowance
    parser.feed(b"y" * 100)
    self.assertTrue(parser.take_stream_fatal())
    self.assertIsNone(parser.take_rejection())  # the stanza never completes, so no reply path runs
    parser.feed(b"never parsed")  # the abandoned parse drops everything after the fatal
    self.assertEqual(_drain(parser), [])

  def test_depth_violation_is_condemned(self) -> None:
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"<message xmlns='jabber:client' id='deep'><a><b><c><d>x</d></c></b></a></message>")
    _drain(parser)
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertIs(rejection.reason, StanzaViolationReason.DEPTH)
    self.assertEqual(rejection.name, "message")

  def test_attribute_total_violation_is_condemned(self) -> None:
    # The budget counts the total over all elements of the stanza (module docstring), so a root that
    # stays under the limit is still condemned by its children's attributes.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(
      b"<message xmlns='jabber:client' id='attrs' from='srv.unit.test/x' to='srv.unit.test/y' type='chat'>"
      b"<c p='1' q='2' r='3'/>"
      b"</message>"
    )
    _drain(parser)
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertIs(rejection.reason, StanzaViolationReason.ATTRIBUTES)

  def test_extension_count_violation_is_condemned(self) -> None:
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"<message xmlns='jabber:client' id='ext'><c/><c/><c/><c/></message>")
    _drain(parser)
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertIs(rejection.reason, StanzaViolationReason.EXTENSIONS)

  def test_stream_header_bytes_are_not_billed_to_the_first_stanza(self) -> None:
    # The root-start offset moves the accounting boundary past the prolog: a padded stream header
    # cannot condemn a small first stanza (module docstring, attribution rule).
    parser = _parser()
    parser.feed(b"<?xml version='1.0'?><s:stream xmlns:s='jabber:client' id='" + b"p" * 600 + b"' version='1.0'>")
    _drain(parser)
    parser.feed(b"<message xmlns='jabber:client' id='first'/>")
    events = _drain(parser)
    self.assertEqual(events[-1], ("end", "{jabber:client}message"))
    self.assertIsNone(parser.take_rejection())

  def test_str_input_is_encoded_before_accounting(self) -> None:
    # The transport normally delivers bytes; a str chunk is encoded so the byte bill stays exact.
    parser = _parser()
    parser.feed("<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed("<message xmlns='jabber:client' id='x' from='srv.unit.test/" + "a" * 600 + "'/>")
    _drain(parser)
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertIs(rejection.reason, StanzaViolationReason.SIZE)
    self.assertFalse(parser.take_stream_fatal())


class AdmissionSocketTest(unittest.IsolatedAsyncioTestCase):
  """End-to-end admission through the real slixmpp stack against the scripted fake server.

  Every scenario releases its scripted attack only after the test has attached its dispatch recorder,
  so the dispatch observations are race-free; the scenario records its wire observations and the test
  body asserts on them.
  """

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._server: FakeXmppServer | None = None
    self._dispatched: list[str] = []
    self._dispatched_event = asyncio.Event()
    self._observations: list[bytes] = []
    self._release = asyncio.Event()

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    if self._server is not None:
      await self._server.close()
    await assert_quiescent(self)

  def _budgets(self) -> InboundXmlBudgets:
    return InboundXmlBudgets(max_stanza_bytes=512, max_depth=4, max_attributes=6, max_extensions=3)

  def _client_for(self, server: FakeXmppServer) -> XmppClient:
    config = XmppConfig(
      jid=f"probe@{server.domain}",
      password=SecretStr("secret-pw"),
      tls_mode=TlsMode.DISABLED,
      host=server.host,
      port=server.port,
    )
    self._client = XmppClient(config, inbound_budgets=self._budgets())
    return self._client

  def _record(self, stanza: StanzaBase) -> None:
    self._dispatched.append(str(stanza["body"]))
    self._dispatched_event.set()

  def _attach_recorder(self) -> None:
    client = self._client
    assert client is not None and client._client is not None  # pyright: ignore[reportPrivateUsage]
    client._client.add_event_handler("message", self._record)  # pyright: ignore[reportPrivateUsage]

  async def _wait_for_dispatch(self, count: int) -> None:
    while len(self._dispatched) < count:
      await asyncio.wait_for(self._dispatched_event.wait(), timeout=5.0)
      self._dispatched_event.clear()

  async def _wait_for_observations(self, count: int) -> None:
    for _ in range(400):
      if len(self._observations) >= count:
        return
      await asyncio.sleep(0.02)
    self.fail(f"only {len(self._observations)} of {count} wire observations arrived")

  def _good_message(self, message_id: str, body: str) -> str:
    return (
      f"<message xmlns='jabber:client' type='chat' from='srv.unit.test/f' to='probe@srv.unit.test' "
      f"id='{message_id}'><body>{body}</body></message>"
    )

  async def start_server(self, **kwargs: object) -> FakeXmppServer:
    server = FakeXmppServer(**kwargs)  # pyright: ignore[reportArgumentType] — scenario kwargs are literal
    await server.start()
    self._server = server
    return server

  async def test_ordinary_message_dispatches_with_predefined_entities(self) -> None:
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(self._good_message("ok1", "a &amp; &lt;b&gt;"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    # Predefined entities survive as their characters, with no declaration anywhere (docs/30).
    self.assertEqual(self._dispatched, ["a & <b>"])

  async def test_oversized_message_is_replied_and_the_stream_continues(self) -> None:
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(self._good_message("big1", "x" * 800))
      self._observations.append(await peer.take_until(b"</message>"))
      await peer.send(self._good_message("ok2", "fine"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    reply = self._observations[0]
    self.assertIn(b'type="error"', reply)
    self.assertIn(b"resource-constraint", reply)
    self.assertIn(b'id="big1"', reply)
    self.assertIn(b'to="srv.unit.test/f"', reply)
    # The rejected stanza produced no partial event; the follow-up stanza proves the stream lived on.
    self.assertEqual(self._dispatched, ["fine"])

  async def test_every_budget_reason_is_replied_and_the_stream_continues(self) -> None:
    # Every attack carries a from address so a reply is legal and observable; the replies prove the
    # reason was a budget violation and the follow-up stanzas prove the stream survived each one.
    attacks = [
      "depth",
      (
        "<message xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='atk-depth'>"
        "<a><b><c><d>x</d></c></b></a></message>"
      ),
      "attributes",
      (
        "<message xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='atk-attrs' "
        "type='chat'><c p='1' q='2' r='3'/></message>"
      ),
      "extensions",
      (
        "<message xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='atk-ext'>"
        "<c/><c/><c/><c/></message>"
      ),
    ]

    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      for index in range(0, len(attacks), 2):
        label, attack = attacks[index], attacks[index + 1]
        await peer.send(attack)
        self._observations.append(f"{label}:".encode() + await peer.take_until(b"</message>"))
        await peer.send(self._good_message(f"ok-{label}", f"fine-{label}"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(3)
    self.assertEqual(len(self._observations), 3)
    for observation in self._observations:
      self.assertIn(b'type="error"', observation, observation)
      self.assertIn(b"resource-constraint", observation, observation)
    # The rejected stanzas produced no partial event; the follow-ups prove the stream lived on.
    self.assertEqual(self._dispatched, ["fine-depth", "fine-attributes", "fine-extensions"])

  async def test_violating_presence_gets_a_presence_error_reply(self) -> None:
    # The reply family mirrors the rejected stanza: an over-budget presence is answered with a
    # presence of type error, not a message. A presence already of type error is never answered.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(
        "<presence xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='p1'>"
        "<show>chat</show><status>s1</status><status>s2</status><status>s3</status><status>s4</status>"
        "</presence>"
      )
      self._observations.append(await peer.take_until(b"</presence>"))
      await peer.send(
        "<presence xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='p2' "
        "type='error'><show>chat</show><status>s1</status><status>s2</status><status>s3</status>"
        "<status>s4</status></presence>"
      )
      try:
        await peer.read_until_close(wait_seconds=1.0)
        self._observations.append(b"STREAM-CLOSED")
      except TimeoutError:
        self._observations.append(b"SILENT")
      await peer.send(self._good_message("ok-p", "fine-p"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    reply = self._observations[0]
    self.assertIn(b"<presence", reply)
    self.assertIn(b'type="error"', reply)
    self.assertIn(b'id="p1"', reply)
    self.assertIn(b"resource-constraint", reply)
    self.assertEqual(self._observations[1], b"SILENT")
    self.assertEqual(self._dispatched, ["fine-p"])

  async def test_unusable_from_address_skips_the_reply_and_keeps_the_stream(self) -> None:
    # A from address slixmpp's JID parser refuses cannot be answered (module docstring): the verdict
    # stands, only the reply is skipped, and the stream continues with the next stanza.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send("<message xmlns='jabber:client' from='@invalid' id='bad-jid'><body>")
      await peer.send("y" * 600)
      await peer.send("</body></message>")
      try:
        await peer.read_until_close(wait_seconds=1.0)
        self._observations.append(b"STREAM-CLOSED")
      except TimeoutError:
        self._observations.append(b"SILENT")
      await peer.send(self._good_message("ok-bad", "fine-bad"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    self.assertEqual(self._observations, [b"SILENT"])
    self.assertEqual(self._dispatched, ["fine-bad"])

  async def test_fromless_violating_stanza_is_dropped_without_a_reply(self) -> None:
    # A stanza without a from has no answerable origin (module docstring): the verdict stands, only
    # the reply is skipped, and the stream continues with the next stanza.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(f"<message xmlns='jabber:client' id='no-from'><body>{'y' * 600}</body></message>")
      try:
        await peer.read_until_close(wait_seconds=1.0)
        self._observations.append(b"STREAM-CLOSED")
      except TimeoutError:
        self._observations.append(b"SILENT")
      await peer.send(self._good_message("ok-nofrom", "fine-nofrom"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    self.assertEqual(self._observations, [b"SILENT"])
    self.assertEqual(self._dispatched, ["fine-nofrom"])

  async def test_violating_error_stanza_gets_no_reply_and_the_stream_continues(self) -> None:
    # docs/20: never answer a stanza already of type error with another error.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      big_error_body = "x" * 800
      await peer.send(
        "<message xmlns='jabber:client' type='error' from='srv.unit.test/f' id='err1'>"
        f"<body>{big_error_body}</body></message>"
      )
      try:
        await peer.read_until_close(wait_seconds=1.0)
        self._observations.append(b"STREAM-CLOSED")
      except TimeoutError:
        self._observations.append(b"SILENT")
      await peer.send(self._good_message("ok3", "fine"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    self.assertEqual(self._observations, [b"SILENT"])
    self.assertEqual(self._dispatched, ["fine"])

  async def test_violating_iq_get_is_answered_and_iq_result_is_not(self) -> None:
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(f"<iq xmlns='jabber:client' type='get' id='g1' from='srv.unit.test/f'><q>{'x' * 800}</q></iq>")
      self._observations.append(await peer.take_until(b"</iq>"))
      await peer.send(f"<iq xmlns='jabber:client' type='result' id='r1' from='srv.unit.test/f'><q>{'x' * 800}</q></iq>")
      try:
        await peer.read_until_close(wait_seconds=1.0)
        self._observations.append(b"STREAM-CLOSED")
      except TimeoutError:
        self._observations.append(b"SILENT")

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._release.set()
    await asyncio.sleep(1.5)
    reply, after_result = self._observations
    self.assertIn(b'type="error"', reply)
    self.assertIn(b'id="g1"', reply)
    self.assertIn(b"resource-constraint", reply)
    self.assertEqual(after_result, b"SILENT")

  async def test_undefined_entity_closes_the_stream_with_not_well_formed(self) -> None:
    # The stock slixmpp branch (module docstring): an undefined entity is a framing violation, answered
    # with the not-well-formed stream error and closed without resumption.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send("<message xmlns='jabber:client' from='srv.unit.test/f' id='e1'><body>&nope;</body></message>")
      self._observations.append(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_observations(1)
    self.assertIn(b"not-well-formed", self._observations[0])
    self.assertEqual(self._dispatched, [])

  async def test_malformed_framing_closes_the_stream_with_not_well_formed(self) -> None:
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send("<message xmlns='jabber:client' from='srv.unit.test/f' id='m1'><body>x</body></mess>")
      self._observations.append(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._release.set()
    await self._wait_for_observations(1)
    self.assertIn(b"not-well-formed", self._observations[0])

  async def test_unterminated_pump_abandons_framing_with_resource_constraint(self) -> None:
    # The parse allowance (module docstring): a condemned stanza without an end cannot be buffered
    # forever, so the bridge closes the stream with a stream-level resource-constraint error.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(f"<message xmlns='jabber:client' from='srv.unit.test/f' id='pump'><body>{'y' * 1100}")
      self._observations.append(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._release.set()
    await self._wait_for_observations(1)
    self.assertIn(b"<stream:error", self._observations[0])
    self.assertIn(b"resource-constraint", self._observations[0])

  async def test_prolog_dtd_attack_closes_with_restricted_xml(self) -> None:
    # A DOCTYPE in the prolog attacks the parser before the stream root exists; the connect fails and
    # the server observes the restricted-xml stream error (the split prolog proves the rejection
    # survives the chunk boundary).
    server = FakeXmppServer(prolog_dtd="<!DOCTYPE s [<!ENTITY e SYSTEM 'file:///etc/passwd'>]>")
    await server.start()
    self._server = server
    with self.assertRaises(XmppConnectionError):
      await self._client_for(server).connect(timeout_seconds=10.0)
    for _ in range(100):
      if server.prolog_response is not None:
        break
      await asyncio.sleep(0.02)
    assert server.prolog_response is not None
    self.assertIn(b"restricted-xml", server.prolog_response)
