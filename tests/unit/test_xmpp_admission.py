"""Unit tests for the secure inbound XML admission (src/xmpp_api_bridge/xmpp/admission.py and
src/xmpp_api_bridge/xmpp/admission_client.py).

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
from slixmpp import ClientXMPP
from slixmpp.xmlstream.stanzabase import StanzaBase

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import XmppClient, XmppConnectionError

# White-box tests exercise package-internal names (AGENTS.md, "Underscore means internal").
from xmpp_api_bridge.xmpp.admission import REJECTED_ELEMENT_TAG, SecuredStreamParser, StanzaViolationReason
from xmpp_api_bridge.xmpp.admission_client import AdmissionClientXMPP
from xmpp_api_bridge.xmpp.stream_management import stream_management_gate
from xmpp_api_bridge.xmpp.stream_management_client import StreamManagementClientXMPP

from .fake_xmpp_server import FakeXmppServer, _ScriptedPeer  # pyright: ignore[reportPrivateUsage]


def _parser(**overrides: int) -> SecuredStreamParser:
  """One secured parser with small budgets so attacks stay tiny; overrides tune single budgets."""
  values = {"max_stanza_bytes": 512, "max_depth": 4, "max_attributes": 6, "max_extensions": 3}
  values.update(overrides)
  return SecuredStreamParser(InboundXmlBudgets(**values))


def _drain(parser: SecuredStreamParser) -> list[tuple[str, str]]:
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

  def test_malformed_framing_error_is_queued_for_read_events_not_feed(self) -> None:
    # The framing-level counterpart of the entity test: a mismatched tag must not raise from feed
    # (a synchronous raise would escape slixmpp's ParseError-only handling into the transport) but
    # surface from read_events, where the stock not-well-formed branch consumes it and the
    # broken-parse verdict latches.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"</mess>")
    with self.assertRaises(ParseError):
      _drain(parser)
    self.assertTrue(parser.take_framing_broken())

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
        ("end", REJECTED_ELEMENT_TAG),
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

  def test_condemned_stanza_records_its_original_tag_on_the_side_channel(self) -> None:
    # The rejection fact travels in-process (issue #33): the substitute element is attribute-free
    # and inert, and take_rejected_original_tag hands the gate the Clark tag the wire actually
    # carried — once per condemned stanza, then nothing.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _ = _drain(parser)
    parser.feed(b"<message xmlns='jabber:client' id='big' type='chat'><body>")
    _ = _drain(parser)
    parser.feed(b"x" * 600)
    _ = _drain(parser)  # the pumped body; the verdict settles only at the closing tag
    parser.feed(b"</body></message>")
    substitutes = [element for event, element in parser.read_events() if event == "end"]
    substitute = substitutes[-1]
    self.assertEqual(substitute.tag, REJECTED_ELEMENT_TAG)
    self.assertEqual(substitute.attrib, {})
    self.assertEqual(parser.take_rejected_original_tag(), "{jabber:client}message")
    self.assertIsNone(parser.take_rejected_original_tag())
    # The verdict channel is independent of the tag channel: the reply path still sees the verdict.
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertEqual(rejection.stanza_id, "big")

  def test_side_channel_hands_one_tag_per_condemned_stanza_in_wire_order(self) -> None:
    # Two condemned stanzas sharing one drain each record their own tag, oldest first (the gate
    # pops them at each substitute's dispatch), and the pops never touch the reply path's verdicts.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _ = _drain(parser)
    message = b"<message xmlns='jabber:client' id='m1' from='srv.unit.test/f'><a><b><c><d>x</d></c></b></a></message>"
    iq = b"<iq xmlns='jabber:client' id='q1' from='srv.unit.test/f' type='get'><a><b><c><d>x</d></c></b></a></iq>"
    parser.feed(message + iq)
    _ = _drain(parser)
    self.assertEqual(parser.take_rejected_original_tag(), "{jabber:client}message")
    self.assertEqual(parser.take_rejected_original_tag(), "{jabber:client}iq")
    self.assertIsNone(parser.take_rejected_original_tag())
    first, second = parser.take_rejection(), parser.take_rejection()
    assert first is not None and second is not None
    self.assertEqual((first.stanza_id, second.stanza_id), ("m1", "q1"))

  def test_non_ascii_stanza_name_bills_its_wire_bytes(self) -> None:
    # The closing tag's width is billed in bytes, not characters (module docstring): the one-character
    # CJK stanza name carries three wire bytes, so this stanza's bill lands at 514 against a 512 budget
    # and is condemned. A character-counting bill would read 512 and admit it.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _ = _drain(parser)
    stanza = "<消 xmlns='jabber:client' id='cjk' from='srv.unit.test/f'><body>" + "y" * 436 + "</body></消>"
    parser.feed(stanza.encode())
    _ = _drain(parser)
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertIs(rejection.reason, StanzaViolationReason.SIZE)
    self.assertEqual(rejection.name, "消")
    self.assertEqual(rejection.stanza_id, "cjk")
    self.assertFalse(parser.take_stream_fatal())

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
    _ = _drain(parser)  # the allowance gate evaluates on parsed state after each drain
    self.assertFalse(parser.take_stream_fatal())
    parser.feed(b"<message xmlns='jabber:client' id='after'/>")
    events = _drain(parser)
    self.assertEqual(events[-1], ("end", "{jabber:client}message"))  # the real element: admitted
    self.assertIsNone(parser.take_rejection())
    parser.feed(b"\n" * 1100)  # the gap itself now exceeds the allowance: framing is abandoned
    _ = _drain(parser)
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
    _ = _drain(parser)  # the allowance gate evaluates on parsed state after each drain
    self.assertFalse(parser.take_stream_fatal())  # condemned, but still within the allowance
    parser.feed(b"y" * 100)
    _ = _drain(parser)
    self.assertTrue(parser.take_stream_fatal())
    self.assertIsNone(parser.take_rejection())  # the stanza never completes, so no reply path runs
    parser.feed(b"never parsed")  # the abandoned parse drops everything after the fatal
    self.assertEqual(_drain(parser), [])

  def test_parse_error_takes_precedence_over_the_allowance_gate(self) -> None:
    # A framing-level parse error and an allowance breach sharing one drain leave exactly one verdict
    # (module docstring): slixmpp's stock branch answers not-well-formed for the drain and closes the
    # stream, so the allowance verdict is suppressed and the close stays single-shot.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    parser.feed(b"<m xmlns='jabber:client' from='srv.unit.test/f'><body>" + b"y" * 1100 + b"&nope;")
    with self.assertRaises(ParseError):
      _ = _drain(parser)
    self.assertFalse(parser.take_stream_fatal())
    self.assertTrue(parser.take_framing_broken())
    self.assertIsNone(parser.take_rejection())  # the stanza never completed
    parser.feed(b"never parsed")  # the broken parse is terminal (the verdict is sticky)
    self.assertEqual(_drain(parser), [])
    self.assertTrue(parser.take_framing_broken())  # sticky, not single-shot: the parse never resumes

  def test_parse_error_after_a_condemned_stanza_keeps_the_verdict_without_a_reply(self) -> None:
    # A framing-level parse error surfaces after a terminated over-budget stanza in the same drain:
    # the stock close already owns the stream's end, so the verdict stands but the reply is dropped
    # (module docstring: nothing may follow a stream error on the wire).
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _drain(parser)
    big = b"<message xmlns='jabber:client' from='srv.unit.test/f' id='big'><body>" + b"x" * 600 + b"</body></message>"
    parser.feed(big + b"<m xmlns='jabber:client' from='srv.unit.test/f'><body>&nope;")
    with self.assertRaises(ParseError):
      _ = _drain(parser)
    self.assertTrue(parser.take_framing_broken())
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertIs(rejection.reason, StanzaViolationReason.SIZE)
    self.assertEqual(rejection.stanza_id, "big")
    self.assertFalse(parser.take_stream_fatal())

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

  def test_coalesced_clean_stanza_is_admitted_next_to_a_condemned_neighbor(self) -> None:
    # Byte-exact billing under a coalesced transport chunk (module docstring): the chunk's bytes bill
    # to the stanzas they actually contain, so the clean stanza's dispatch event is untouched and only
    # the over-budget neighbor is substituted.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _ = _drain(parser)
    clean = b"<message xmlns='jabber:client' id='ok'><body>fine</body></message>"
    big = b"<message xmlns='jabber:client' id='big' from='srv.unit.test/f'><body>" + b"x" * 600 + b"</body></message>"
    parser.feed(clean + big)  # one coalesced transport chunk
    events = _drain(parser)
    self.assertEqual(events[3], ("end", "{jabber:client}message"))
    self.assertEqual(events[-1], ("end", REJECTED_ELEMENT_TAG))
    self.assertFalse(parser.take_stream_fatal())
    rejection = parser.take_rejection()
    assert rejection is not None
    self.assertEqual(rejection.stanza_id, "big")
    self.assertIs(rejection.reason, StanzaViolationReason.SIZE)

  def test_coalesced_terminated_over_budget_stanzas_are_replied_not_fatal(self) -> None:
    # The parse allowance is coalescing-safe (module docstring): two terminated over-budget stanzas
    # sharing one transport chunk beyond the allowance each receive their own SIZE verdict and the
    # stream survives — the chunk is never condemned as a whole.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _ = _drain(parser)
    payload = (
      b"<message xmlns='jabber:client' from='srv.unit.test/f' id='c1'><body>" + b"x" * 600 + b"</body></message>"
      b"<message xmlns='jabber:client' from='srv.unit.test/f' id='c2'><body>" + b"x" * 600 + b"</body></message>"
    )
    parser.feed(payload)
    events = _drain(parser)
    self.assertEqual(events.count(("end", REJECTED_ELEMENT_TAG)), 2)
    self.assertFalse(parser.take_stream_fatal())
    first, second = parser.take_rejection(), parser.take_rejection()
    assert first is not None and second is not None
    self.assertEqual((first.stanza_id, second.stanza_id), ("c1", "c2"))
    self.assertIs(first.reason, StanzaViolationReason.SIZE)
    self.assertIs(second.reason, StanzaViolationReason.SIZE)
    self.assertIsNone(parser.take_rejection())  # every verdict was delivered exactly once

  def test_condemned_stanzas_in_one_drain_each_keep_their_verdict(self) -> None:
    # The verdict queue is per-stanza (module docstring: every condemned stanza is settled): two
    # depth-violating stanzas sharing one chunk each receive their own verdict, oldest first.
    parser = _parser()
    parser.feed(b"<s:stream xmlns:s='jabber:client'>")
    _ = _drain(parser)
    deep = "<message xmlns='jabber:client' id='{}' from='srv.unit.test/f'><a><b><c><d>x</d></c></b></a></message>"
    parser.feed(deep.format("d1").encode() + deep.format("d2").encode())
    _ = _drain(parser)
    first, second = parser.take_rejection(), parser.take_rejection()
    assert first is not None and second is not None
    self.assertEqual((first.stanza_id, second.stanza_id), ("d1", "d2"))
    self.assertIs(first.reason, StanzaViolationReason.DEPTH)
    self.assertIs(second.reason, StanzaViolationReason.DEPTH)
    self.assertIsNone(parser.take_rejection())


class AdmissionClientSeamTest(unittest.TestCase):
  """Direct client-seam tests without a stream: the read seams behave before any parser exists."""

  def test_original_tag_channel_is_empty_before_the_first_parser(self) -> None:
    # The gate pops only after init_parser installed the parser (issue #33); before that the
    # client seam reports an empty channel instead of touching the missing parser.
    client = AdmissionClientXMPP("probe@unit.test", "pw", InboundXmlBudgets())
    self.assertIsNone(client.take_rejected_original_tag())
    # The drain boundary's clear behaves the same way before any parser exists.
    self.assertEqual(client.clear_rejected_original_tags(), [])


class DrainParserSwapTest(unittest.TestCase):
  """The side channel stays balanced across slixmpp's mid-drain parser replacement (issue #33).

  slixmpp's SASL success handler (feature_mechanisms, slixmpp 1.18) is the only caller that
  replaces the parser while a ``data_received`` drain is dispatching; the balance argument this
  pins lives on the side channel (admission.py, ``_rejected_original_tags``). The test drives the
  seam directly: a synchronous inbound filter stands in for the SASL success handler, which needs
  authenticated SASL state to reach.
  """

  def test_rejected_element_after_a_mid_drain_parser_swap_never_reaches_the_gate(self) -> None:
    client = StreamManagementClientXMPP("probe@unit.test", "pw", InboundXmlBudgets(max_stanza_bytes=200))
    client.register_plugin("xep_0198")  # pyright: ignore[reportUnknownMemberType]
    gate = stream_management_gate(client)
    # A resumption identity the swap window must neither destroy nor carry into a later stream.
    gate.config["sm_id"] = "stale-session"

    swapped: list[bool] = []
    dispatched: list[str] = []

    def swap_parser_mid_drain(stanza: StanzaBase) -> StanzaBase:
      # Stands in for slixmpp's SASL success handler: synchronous, mid-drain, at an element's own
      # dispatch, before the parser is asked for its next event.
      if stanza.xml.tag == "{urn:unit.test}swap":
        swapped.append(True)
        client.init_parser()
      return stanza

    def record_dispatch(stanza: StanzaBase) -> StanzaBase:
      dispatched.append(stanza.xml.tag)
      return stanza

    client.add_filter("in", swap_parser_mid_drain)
    client.add_filter("in", record_dispatch)

    # connection_made installs the stream's first parser; without a transport the test installs it
    # itself (slixmpp's data_received drops bytes while self.parser is None).
    client.init_parser()
    client.data_received(
      b"<stream:stream xmlns='jabber:client' xmlns:stream='http://etherx.jabber.org/streams' id='1' version='1.0'>"
    )
    # One drain: the marker swaps the parser, then the oversized <stream:error> is condemned by the
    # swapped-OUT parser. Its substitute must never dispatch — the reset depth bookkeeping aborts
    # the drain at its own end event — so the gate never consults the replacement's empty channel,
    # and the pending tag dies with the parser instead of being misread later.
    client.data_received(
      b"<swap xmlns='urn:unit.test'/>"
      b"<stream:error><text xmlns='urn:ietf:params:xml:ns:xmpp-streams'>" + b"x" * 200 + b"</text></stream:error>"
    )

    self.assertEqual(swapped, [True])
    # The substitute never reached slixmpp's stanza pipeline: the reset bookkeeping dispatches only
    # the condemned element's direct children at the shifted root boundary and never its root, and a
    # child is never replaced by a substitute (admission.py, the ``_rejected_original_tags`` field
    # comment).
    self.assertNotIn(REJECTED_ELEMENT_TAG, dispatched)
    # Pin the dispatch shape the balance argument relies on (docs/99-TODO.md): the <text> child of
    # the oversized <stream:error> dispatches as a top-level stanza before the root's end event
    # aborts the drain; a slixmpp upgrade that changes this shape requires re-deriving the pairing.
    self.assertIn("{urn:ietf:params:xml:ns:xmpp-streams}text", dispatched)
    self.assertEqual(gate.sm_id, "stale-session")
    self.assertFalse(gate._condemned)  # pyright: ignore[reportPrivateUsage]


class DrainBoundaryChannelTest(unittest.TestCase):
  """The drain boundary enforces the rejection side channel's balance invariant (issue #33 review).

  No current code path leaves a tag on the channel across a drain (admission.py, the
  ``_rejected_original_tags`` field comment), so the test injects the leftover to pin the boundary's
  reaction: the stale fact is dropped with a warning instead of surviving into the next drain, where
  a later substitute or a forged marker element could consume it.
  """

  def test_leftover_tag_is_dropped_at_the_drain_boundary_with_a_warning(self) -> None:
    client = AdmissionClientXMPP("probe@unit.test", "pw", InboundXmlBudgets())
    client.init_parser()
    admission = client._admission  # pyright: ignore[reportPrivateUsage]
    assert admission is not None
    admission._rejected_original_tags.append("{jabber:client}message")  # pyright: ignore[reportPrivateUsage]
    with self.assertLogs("xmpp_api_bridge.xmpp.admission_client", level="WARNING") as captured:
      client.data_received(
        b"<stream:stream xmlns='jabber:client' xmlns:stream='http://etherx.jabber.org/streams' id='1' version='1.0'>"
      )
    self.assertTrue(any("kept unconsumed tags" in line for line in captured.output))
    # The stale tag is gone: the next drain starts from an empty channel instead of misclassifying
    # its first vetoed element (or a forged marker element) with the leftover.
    self.assertEqual(list(admission._rejected_original_tags), [])  # pyright: ignore[reportPrivateUsage]


class ForeignClientVetoedMarkerTest(unittest.TestCase):
  """A vetoed-tag element is inert on a client without the admission layer (issue #33 review).

  The xep_0198 registry override (stream_management.py) instantiates the wrapper's plugin for every
  registration, but the side channel lives on the admission client: the gate's guard must treat a
  foreign client's channel as empty instead of raising into the unguarded dispatch.
  """

  def test_vetoed_tag_element_never_raises_on_a_foreign_client(self) -> None:
    client = ClientXMPP("probe@unit.test", "pw")
    client.register_plugin("xep_0198")  # pyright: ignore[reportUnknownMemberType]
    client.init_parser()
    # Both marker shapes in one drain: the dispatch runs the guard's empty-channel path twice and
    # the drain completes — the pre-guard implementation raised AttributeError here instead.
    client.data_received(
      b"<stream:stream xmlns='jabber:client' xmlns:stream='http://etherx.jabber.org/streams' id='1' version='1.0'>"
      b"<vetoed xmlns='urn:xmpp-api-bridge:internal:admission' original-tag='{jabber:client}message'/>"
      b"<vetoed xmlns='urn:xmpp-api-bridge:internal:admission'/>"
    )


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
    self._observation_received = asyncio.Event()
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

  def _record_observation(self, chunk: bytes) -> None:
    """Record one wire observation from a scripted phase and wake the waiting test body."""
    self._observations.append(chunk)
    self._observation_received.set()

  async def _wait_for_observations(self, count: int) -> None:
    # Event-driven: each scripted-phase append wakes this wait, with a recheck after clear() so an
    # append racing the clear can never stall the loop.
    deadline = asyncio.get_running_loop().time() + 10.0
    while len(self._observations) < count:
      self._observation_received.clear()
      if len(self._observations) >= count:
        return
      remaining = deadline - asyncio.get_running_loop().time()
      if remaining <= 0:
        self.fail(f"only {len(self._observations)} of {count} wire observations arrived")
      await asyncio.wait_for(self._observation_received.wait(), remaining)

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
      self._record_observation(await peer.take_until(b"</message>"))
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
    attacks: list[tuple[str, str]] = [
      (
        "depth",
        (
          "<message xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='atk-depth'>"
          "<a><b><c><d>x</d></c></b></a></message>"
        ),
      ),
      (
        "attributes",
        (
          "<message xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='atk-attrs' "
          "type='chat'><c p='1' q='2' r='3'/></message>"
        ),
      ),
      (
        "extensions",
        (
          "<message xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='atk-ext'>"
          "<c/><c/><c/><c/></message>"
        ),
      ),
    ]

    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      for label, attack in attacks:
        await peer.send(attack)
        self._record_observation(f"{label}:".encode() + await peer.take_until(b"</message>"))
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
      self._record_observation(await peer.take_until(b"</presence>"))
      await peer.send(
        "<presence xmlns='jabber:client' from='srv.unit.test/f' to='probe@srv.unit.test' id='p2' "
        "type='error'><show>chat</show><status>s1</status><status>s2</status><status>s3</status>"
        "<status>s4</status></presence>"
      )
      self._record_observation(await peer.read_for(1.0))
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
    # The error-type presence receives no reply at all: no rejection condition reaches the wire while
    # the stream stays open.
    self.assertNotIn(b"resource-constraint", self._observations[1])
    self.assertEqual(self._dispatched, ["fine-p"])

  async def test_unusable_from_address_skips_the_reply_and_keeps_the_stream(self) -> None:
    # A from address slixmpp's JID parser refuses cannot be answered (module docstring): the verdict
    # stands, the reply is skipped before it is built, and the stream continues with the next stanza.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send("<message xmlns='jabber:client' from='@invalid' id='bad-jid'><body>")
      await peer.send("y" * 600)
      await peer.send("</body></message>")
      self._record_observation(await peer.read_for(1.0))
      await peer.send(self._good_message("ok-bad", "fine-bad"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    # No reply reaches the wire in any form: the unusable from is validated before the reply is built,
    # so slixmpp cannot serialize the raw string as the reply's to.
    self.assertNotIn(b"resource-constraint", self._observations[0])
    self.assertNotIn(b"<message", self._observations[0])
    self.assertEqual(self._dispatched, ["fine-bad"])

  async def test_fromless_violating_stanza_is_dropped_without_a_reply(self) -> None:
    # A stanza without a from has no answerable origin (module docstring): the verdict stands, only
    # the reply is skipped, and the stream continues with the next stanza.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(f"<message xmlns='jabber:client' id='no-from'><body>{'y' * 600}</body></message>")
      self._record_observation(await peer.read_for(1.0))
      await peer.send(self._good_message("ok-nofrom", "fine-nofrom"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    # No reply reaches the wire: a fromless stanza has no answerable origin.
    self.assertNotIn(b"resource-constraint", self._observations[0])
    self.assertNotIn(b"<message", self._observations[0])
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
      self._record_observation(await peer.read_for(1.0))
      await peer.send(self._good_message("ok3", "fine"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    # No reply reaches the wire: an error is a completed exchange (docs/20).
    self.assertNotIn(b"resource-constraint", self._observations[0])
    self.assertNotIn(b"<message", self._observations[0])
    self.assertEqual(self._dispatched, ["fine"])

  async def test_violating_iq_get_is_answered_while_result_and_error_are_not(self) -> None:
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(f"<iq xmlns='jabber:client' type='get' id='g1' from='srv.unit.test/f'><q>{'x' * 800}</q></iq>")
      self._record_observation(await peer.take_until(b"</iq>"))
      await peer.send(f"<iq xmlns='jabber:client' type='result' id='r1' from='srv.unit.test/f'><q>{'x' * 800}</q></iq>")
      self._record_observation(await peer.read_for(1.0))
      await peer.send(f"<iq xmlns='jabber:client' type='error' id='e1' from='srv.unit.test/f'><q>{'x' * 800}</q></iq>")
      self._record_observation(await peer.read_for(1.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._release.set()
    await self._wait_for_observations(3)
    reply, result_window, error_window = self._observations
    self.assertIn(b'type="error"', reply)
    self.assertIn(b'id="g1"', reply)
    self.assertIn(b"resource-constraint", reply)
    # Results and errors are completed exchanges: no reply bytes reach the wire for either (module
    # docstring; docs/20: never answer an error with an error).
    self.assertNotIn(b"resource-constraint", result_window)
    self.assertNotIn(b"resource-constraint", error_window)

  async def test_pre_session_violating_stanza_is_dropped_without_a_reply(self) -> None:
    # A reply cannot be issued before the session started: slixmpp queues stanza payloads instead of
    # sending them until the session starts (module docstring), so the pre-session verdict is settled
    # with an explicit drop. A reply parked in that queue must never surface after the bind either.
    async def pre_bind(peer: _ScriptedPeer) -> None:
      attack = f"<message xmlns='jabber:client' from='srv.unit.test/f' id='pre'><body>{'y' * 600}</body></message>"
      await peer.send(attack)
      await asyncio.sleep(0.3)  # the client settles the pre-session verdict before SASL proceeds

    async def scenario(peer: _ScriptedPeer) -> None:
      # The bind answer just went out: a reply parked in slixmpp's pre-session queue would flush with
      # the session start and arrive within this window.
      self._record_observation(await peer.read_for(1.0))
      await self._release.wait()
      await peer.send(self._good_message("ok-pre", "fine-pre"))

    server = await self.start_server(pre_bind=pre_bind, post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    self.assertNotIn(b"resource-constraint", self._observations[0])
    self.assertNotIn(b"<message", self._observations[0])
    self.assertEqual(self._dispatched, ["fine-pre"])

  async def test_undefined_entity_closes_the_stream_with_not_well_formed(self) -> None:
    # The stock slixmpp branch (module docstring): an undefined entity is a framing violation, answered
    # with the not-well-formed stream error and closed without resumption.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send("<message xmlns='jabber:client' from='srv.unit.test/f' id='e1'><body>&nope;</body></message>")
      self._record_observation(await peer.read_until_close(wait_seconds=6.0))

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
      self._record_observation(await peer.read_until_close(wait_seconds=6.0))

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
      self._record_observation(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._release.set()
    await self._wait_for_observations(1)
    self.assertIn(b"<stream:error", self._observations[0])
    self.assertIn(b"resource-constraint", self._observations[0])

  async def test_coalesced_terminated_over_budget_stanzas_are_replied_and_the_stream_continues(self) -> None:
    # Regression for the parse allowance under transport coalescing (module docstring): one chunk
    # carrying two terminated over-budget stanzas beyond the allowance bills each stanza to itself —
    # both replies go out and the stream survives; the chunk is never condemned as a whole.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      big = "<message xmlns='jabber:client' from='srv.unit.test/f' id='co-{}'><body>{}</body></message>"
      await peer.send(big.format("a", "x" * 800) + big.format("b", "x" * 800))
      first = await peer.take_until(b"</message>")
      second = await peer.take_until(b"</message>")
      self._record_observation(first + second)
      await peer.send(self._good_message("ok-co", "fine-co"))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_dispatch(1)
    self.assertEqual(self._observations[0].count(b"resource-constraint"), 2)
    # The rejected stanzas produced no partial event; the follow-up stanza proves the stream lived on.
    self.assertEqual(self._dispatched, ["fine-co"])

  async def test_the_stream_error_is_written_once_inside_the_teardown_window(self) -> None:
    # The close latch (module docstring): after the admission close, bytes arriving inside slixmpp's
    # teardown window re-enter nothing — exactly one stream error and one footer reach the wire.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(f"<message xmlns='jabber:client' from='srv.unit.test/f' id='pump'><body>{'y' * 1100}")
      await asyncio.sleep(0.3)  # the close and its footer land inside slixmpp's two-second teardown window
      for _ in range(2):
        try:
          await peer.send("z" * 400)
        except ConnectionError, OSError:
          break
        await asyncio.sleep(0.1)
      self._record_observation(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._release.set()
    await self._wait_for_observations(1)
    self.assertEqual(self._observations[0].count(b"<stream:error"), 1)
    self.assertEqual(self._observations[0].count(b"</stream:stream>"), 1)
    self.assertIn(b"resource-constraint", self._observations[0])

  async def test_parse_error_and_allowance_breach_write_a_single_stream_error(self) -> None:
    # A framing-level parse error and an allowance breach sharing one drain produce exactly one stream
    # error (module docstring): the stock not-well-formed close owns the stream's end, the allowance
    # verdict is suppressed, and teardown-window bytes cannot re-enter the closed parse.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      await peer.send(f"<message xmlns='jabber:client' from='srv.unit.test/f' id='pump'><body>{'y' * 1100}&nope;")
      await asyncio.sleep(0.3)  # the close and its footer land inside slixmpp's two-second teardown window
      for _ in range(2):
        try:
          await peer.send("z" * 400)
        except ConnectionError, OSError:
          break
        await asyncio.sleep(0.1)
      self._record_observation(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_observations(1)
    wire = self._observations[0]
    self.assertEqual(wire.count(b"not-well-formed"), 1)
    self.assertNotIn(b"resource-constraint", wire)  # the allowance verdict is suppressed
    self.assertEqual(wire.count(b"</stream:stream>"), 1)
    self.assertEqual(self._dispatched, [])

  async def test_parse_error_after_a_condemned_stanza_replies_nothing(self) -> None:
    # The stock close owns the stream's end when framing breaks after a condemned stanza in one drain
    # (module docstring): the verdict stands, but no reply may follow the stream error on the wire.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      big = f"<message xmlns='jabber:client' from='srv.unit.test/f' id='big'><body>{'x' * 600}</body></message>"
      await peer.send(big + "<message xmlns='jabber:client' from='srv.unit.test/f' id='e2'><body>&nope;")
      self._record_observation(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_observations(1)
    wire = self._observations[0]
    self.assertEqual(wire.count(b"not-well-formed"), 1)
    self.assertNotIn(b"resource-constraint", wire)  # the reply cannot follow the stream error
    self.assertEqual(wire.count(b"</stream:stream>"), 1)
    self.assertEqual(self._dispatched, [])

  async def test_fatal_close_answers_pending_rejections_before_the_stream_error(self) -> None:
    # A fatal allowance close sharing a drain with a condemned terminated stanza answers that stanza's
    # reply first, then ends the stream (module docstring): one reply, one stream error, one footer,
    # and no partial event.
    async def scenario(peer: _ScriptedPeer) -> None:
      await self._release.wait()
      big = f"<message xmlns='jabber:client' from='srv.unit.test/f' id='big'><body>{'x' * 600}</body></message>"
      pump = f"<message xmlns='jabber:client' from='srv.unit.test/f' id='pump'><body>{'y' * 3000}"
      await peer.send(big + pump)
      self._record_observation(await peer.read_until_close(wait_seconds=6.0))

    server = await self.start_server(post_bind=scenario)
    await self._client_for(server).connect()
    self._attach_recorder()
    self._release.set()
    await self._wait_for_observations(1)
    wire = self._observations[0]
    # The terminated stanza's rejection reply precedes the stream error; both carry the condition.
    self.assertLess(wire.index(b'id="big"'), wire.index(b"<stream:error"))
    self.assertEqual(wire.count(b"resource-constraint"), 2)  # the reply and the stream error
    self.assertEqual(wire.count(b"<stream:error"), 1)
    self.assertEqual(wire.count(b"</stream:stream>"), 1)
    self.assertEqual(self._dispatched, [])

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

  async def test_restricted_xml_close_is_latched_against_teardown_window_bytes(self) -> None:
    # The close latch spans the restricted-xml admission close (module docstring): bytes arriving
    # inside slixmpp's teardown window re-enter nothing — exactly one stream error and one footer
    # reach the wire, and the abandoned parse never runs again.
    async def scenario(peer: _ScriptedPeer) -> None:
      # The first close: the restricted-xml stream error, then the footer.
      self._record_observation(await peer.take_until(b"</stream:stream>"))
      # Teardown-window bytes pumping the still-open transport: without the latch, the abandoned
      # parse re-raises and slixmpp's stock branch writes a second stream error behind the footer.
      await peer.send("<!ENTITY f 'boom'>]>")
      await peer.send("<stream:stream xmlns:stream='http://etherx.jabber.org/streams'>")

    server = FakeXmppServer(
      prolog_dtd="<!DOCTYPE s [<!ENTITY e SYSTEM 'file:///etc/passwd'>]>",
      post_prolog=scenario,
    )
    await server.start()
    self._server = server
    with self.assertRaises(XmppConnectionError):
      await self._client_for(server).connect(timeout_seconds=10.0)
    for _ in range(100):
      if server.prolog_response is not None:
        break
      await asyncio.sleep(0.02)
    assert server.prolog_response is not None
    # The first close carries exactly one stream error (the take consumed the footer marker itself,
    # so its arrival is the synchronization point), and nothing follows the footer: no second stream
    # error in either wire form, and no second footer.
    self.assertEqual(self._observations[0].count(b"<stream:error"), 1)
    self.assertIn(b"restricted-xml", self._observations[0])
    self.assertNotIn(b"stream:error", server.prolog_response)  # also the malformed doubled-prefix form
    self.assertNotIn(b"not-well-formed", server.prolog_response)
    self.assertNotIn(b"</stream:stream>", server.prolog_response)
