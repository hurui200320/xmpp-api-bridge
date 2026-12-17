"""Unit tests for the inbound stanza translator."""

import datetime
import unittest

from defusedxml import ElementTree
from slixmpp import JID

from tests.unit.stanza_plugins import parse_message, register_message_stanza_plugins
from xmpp_api_bridge.contracts import ReplyReference, TextSegment
from xmpp_api_bridge.xmpp import InboundMessage, translate_inbound_message

OWN_BARE = "bot@xmpp.test"
ARRIVAL = datetime.datetime(2026, 1, 2, 12, 0, 0, tzinfo=datetime.UTC)
DELAY_STAMP = datetime.datetime(2025, 12, 31, 23, 59, 59, tzinfo=datetime.UTC)


def translate(xml: str, *, arrival: datetime.datetime = ARRIVAL, own_stanza_id_trusted: bool = True) -> InboundMessage:
  return translate_inbound_message(
    parse_message(xml),
    own_bare_jid=OWN_BARE,
    arrival=arrival,
    own_stanza_id_trusted=own_stanza_id_trusted,
  )


def chat_xml(inner: str = "<body>hello</body>", **attrs: str) -> str:
  attributes = " ".join(f'{key}="{value}"' for key, value in attrs.items())
  return f'<message xmlns="jabber:client" {attributes}>{inner}</message>'


class TranslatorTest(unittest.TestCase):
  @classmethod
  def setUpClass(cls) -> None:
    register_message_stanza_plugins()

  def test_basic_chat_message(self) -> None:
    result = translate(chat_xml(type="chat", **{"from": "alice@xmpp.test/phone", "to": "bot@xmpp.test", "id": "m-1"}))
    update = result.update
    self.assertEqual(update.type, "message")
    self.assertEqual(update.chat.type, "direct")
    self.assertEqual(update.chat.jid, "alice@xmpp.test")
    sender = update.sender
    assert sender is not None
    self.assertEqual(sender.jid, "alice@xmpp.test")
    self.assertEqual(sender.resource, "phone")
    self.assertIsNone(sender.nick)
    self.assertIsNone(sender.occupant_id)
    self.assertEqual(update.encryption.mechanism, "plaintext")
    self.assertIsNone(update.encryption.sender_device_id)
    self.assertIsNone(update.encryption.fingerprint)
    self.assertIsNone(update.encryption.trust_level)
    self.assertEqual(update.payload.message_id, "m-1")
    self.assertIsNone(update.payload.stanza_id)
    self.assertIsNone(update.payload.stanza_id_by)
    self.assertIsNone(update.payload.origin_id)
    self.assertIsNone(update.payload.reply_to)
    self.assertEqual(update.payload.segments, [TextSegment(type="text", text="hello")])
    self.assertEqual(update.extensions, {})
    self.assertEqual(update.timestamp, ARRIVAL)
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-1")
    self.assertTrue(result.raw_xml.startswith("<message"))
    # raw_xml is standalone, namespace-qualified XML (see the tostring call
    # in translate_inbound_message).
    self.assertEqual(ElementTree.fromstring(result.raw_xml).tag, "{jabber:client}message")

  def test_normal_type_is_translated_like_chat(self) -> None:
    result = translate(chat_xml(type="normal", **{"from": "alice@xmpp.test", "id": "m-2"}))
    self.assertEqual(result.update.chat.type, "direct")
    sender = result.update.sender
    assert sender is not None
    self.assertIsNone(sender.resource)

  def test_origin_id_becomes_message_id_and_dedup_key(self) -> None:
    xml = chat_xml(
      '<body>hi</body><origin-id xmlns="urn:xmpp:sid:0" id="orig-1"/>',
      type="chat",
      **{"from": "alice@xmpp.test/phone", "id": "m-3"},
    )
    result = translate(xml)
    self.assertEqual(result.update.payload.origin_id, "orig-1")
    self.assertEqual(result.update.payload.message_id, "orig-1")
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:orig-1")

  def test_own_stanza_id_is_validated_and_deduped(self) -> None:
    inner = (
      "<body>hi</body>"
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-other" by="alice@xmpp.test"/>'
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-own" by="bot@xmpp.test"/>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-4"}))
    self.assertEqual(result.update.payload.stanza_id, "sid-own")
    self.assertEqual(result.update.payload.stanza_id_by, "bot@xmpp.test")
    self.assertEqual(result.dedup_key, "sid:bot@xmpp.test:sid-own")

  def test_origin_id_wins_over_own_stanza_id_for_message_id(self) -> None:
    inner = (
      "<body>hi</body>"
      '<origin-id xmlns="urn:xmpp:sid:0" id="orig-1"/>'
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-own" by="bot@xmpp.test"/>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-4b"}))
    self.assertEqual(result.update.payload.message_id, "orig-1")
    self.assertEqual(result.update.payload.origin_id, "orig-1")
    self.assertEqual(result.update.payload.stanza_id, "sid-own")
    self.assertEqual(result.update.payload.stanza_id_by, "bot@xmpp.test")
    self.assertEqual(result.dedup_key, "sid:bot@xmpp.test:sid-own")

  def test_untrusted_own_stanza_id_is_ignored(self) -> None:
    inner = (
      "<body>hi</body>"
      '<origin-id xmlns="urn:xmpp:sid:0" id="orig-1"/>'
      '<stanza-id xmlns="urn:xmpp:sid:0" id="sid-own" by="bot@xmpp.test"/>'
    )
    xml = chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-4c"})
    result = translate(xml, own_stanza_id_trusted=False)
    self.assertEqual(result.update.payload.message_id, "orig-1")
    self.assertIsNone(result.update.payload.stanza_id)
    self.assertIsNone(result.update.payload.stanza_id_by)
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:orig-1")

  def test_untrusted_own_stanza_id_is_not_a_synthetic_id(self) -> None:
    inner = '<body>hi</body><stanza-id xmlns="urn:xmpp:sid:0" id="sid-own" by="bot@xmpp.test"/>'
    xml = chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone"})
    result = translate(xml, own_stanza_id_trusted=False)
    self.assertTrue(result.update.payload.message_id)
    self.assertIsNone(result.update.payload.stanza_id)
    self.assertIsNone(result.update.payload.stanza_id_by)
    self.assertIsNone(result.dedup_key)

  def test_own_stanza_id_is_message_id_fallback_without_origin_or_stanza_id(self) -> None:
    inner = '<body>hi</body><stanza-id xmlns="urn:xmpp:sid:0" id="sid-own" by="bot@xmpp.test"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone"}))
    self.assertEqual(result.update.payload.message_id, "sid-own")
    self.assertEqual(result.update.payload.stanza_id, "sid-own")
    self.assertEqual(result.dedup_key, "sid:bot@xmpp.test:sid-own")

  def test_message_id_is_synthesized_when_no_identity_is_present(self) -> None:
    first = translate(chat_xml(type="chat", **{"from": "alice@xmpp.test/phone"}))
    second = translate(chat_xml(type="chat", **{"from": "alice@xmpp.test/phone"}))
    first_id = first.update.payload.message_id
    self.assertTrue(first_id)
    self.assertNotEqual(first_id, second.update.payload.message_id)
    self.assertIsNone(first.dedup_key)
    self.assertIsNone(first.update.payload.origin_id)
    self.assertIsNone(first.update.payload.stanza_id)

  def test_foreign_stanza_id_is_ignored(self) -> None:
    inner = '<body>hi</body><stanza-id xmlns="urn:xmpp:sid:0" id="sid-x" by="alice@xmpp.test"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-5"}))
    self.assertIsNone(result.update.payload.stanza_id)
    self.assertIsNone(result.update.payload.stanza_id_by)
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-5")

  def test_malformed_stanza_id_by_is_ignored(self) -> None:
    inner = '<body>hi</body><stanza-id xmlns="urn:xmpp:sid:0" id="sid-x" by="not a jid@@@"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-6"}))
    self.assertIsNone(result.update.payload.stanza_id)
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-6")

  def test_empty_stanza_id_is_ignored(self) -> None:
    # An empty attribute value is no identity (see _validated_stanza_id):
    # treating it as validated would collide the dedup keys of every such
    # message and could surface as an empty message_id.
    inner = '<body>hi</body><stanza-id xmlns="urn:xmpp:sid:0" id="" by="bot@xmpp.test"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-21"}))
    self.assertIsNone(result.update.payload.stanza_id)
    self.assertIsNone(result.update.payload.stanza_id_by)
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-21")

  def test_reply_reference(self) -> None:
    inner = '<body>ok</body><reply xmlns="urn:xmpp:reply:0" id="m-1" to="alice@xmpp.test/phone"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-7"}))
    self.assertEqual(
      result.update.payload.reply_to,
      ReplyReference(message_id="m-1", to="alice@xmpp.test/phone"),
    )

  def test_reply_without_id_is_dropped(self) -> None:
    inner = '<body>ok</body><reply xmlns="urn:xmpp:reply:0" to="alice@xmpp.test"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-8"}))
    self.assertIsNone(result.update.payload.reply_to)

  def test_reply_without_id_still_strips_the_fallback(self) -> None:
    quoted = "> alice@xmpp.test:\n> quoted line\n"
    inner = (
      f"<body>{quoted}thanks</body>"
      '<reply xmlns="urn:xmpp:reply:0" to="alice@xmpp.test/phone"/>'
      f'<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0">'
      f'<body start="0" end="{len(quoted)}"/></fallback>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-8b"}))
    self.assertIsNone(result.update.payload.reply_to)
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="thanks")])

  def test_reply_fallback_without_reply_element_is_stripped(self) -> None:
    # The fallback is keyed by its `for` namespace; a stanza carrying the
    # quote fallback without a <reply> element must not keep the quote.
    quoted = "> alice@xmpp.test:\n> quoted line\n"
    inner = (
      f"<body>{quoted}fine</body>"
      f'<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0">'
      f'<body start="0" end="{len(quoted)}"/></fallback>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-17c"}))
    self.assertIsNone(result.update.payload.reply_to)
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="fine")])

  def test_reply_fallback_quote_is_stripped(self) -> None:
    quoted = "> alice@xmpp.test:\n> quoted line\n"
    inner = (
      f"<body>{quoted}thanks</body>"
      '<reply xmlns="urn:xmpp:reply:0" id="m-1" to="alice@xmpp.test/phone"/>'
      f'<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0">'
      f'<body start="0" end="{len(quoted)}"/></fallback>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-17"}))
    # The quoted content is available through reply_to and the referenced
    # message; the text segment must not repeat it (docs/api/openapi.yaml,
    # TextSegment).
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="thanks")])
    assert result.update.payload.reply_to is not None
    self.assertEqual(result.update.payload.reply_to.message_id, "m-1")

  def test_reply_without_fallback_range_keeps_the_body(self) -> None:
    inner = '<body>plain text</body><reply xmlns="urn:xmpp:reply:0" id="m-1"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-18"}))
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="plain text")])

  def test_fallback_for_other_namespaces_is_kept(self) -> None:
    inner = (
      "<body>reaction fallback</body>"
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reactions:0">'
      '<body start="0" end="17"/></fallback>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-19"}))
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="reaction fallback")])

  def test_whole_body_fallback_strips_the_entire_body(self) -> None:
    # XEP-0428: a fallback without children, or a body region without
    # offsets, marks the whole body as fallback.
    fallbacks = (
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"/>',
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body/></fallback>',
    )
    for index, fallback in enumerate(fallbacks):
      inner = f'<body>hello</body><reply xmlns="urn:xmpp:reply:0" id="m-1"/>{fallback}'
      result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": f"m-19{index}"}))
      self.assertEqual(result.update.payload.segments, [])

  def test_multiple_fallback_ranges_are_all_removed(self) -> None:
    body = "> first\nkeep me\n> second"
    first_end = len("> first\n")
    second_start = len("> first\nkeep me\n")
    inner = (
      f"<body>{body}</body>"
      '<reply xmlns="urn:xmpp:reply:0" id="m-1"/>'
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0">'
      f'<body start="{second_start}" end="{len(body)}"/>'
      f'<body start="0" end="{first_end}"/>'
      "</fallback>"
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-19c"}))
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="keep me\n")])

  def test_overlapping_fallback_ranges_are_merged(self) -> None:
    inner = (
      "<body>abcdefghij</body>"
      '<reply xmlns="urn:xmpp:reply:0" id="m-1"/>'
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0">'
      '<body start="0" end="5"/><body start="3" end="8"/>'
      "</fallback>"
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-19e"}))
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="ij")])

  def test_fallback_for_subject_keeps_the_body(self) -> None:
    inner = (
      "<body>hello</body>"
      '<reply xmlns="urn:xmpp:reply:0" id="m-1"/>'
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><subject/></fallback>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-19d"}))
    self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="hello")])

  def test_malformed_or_out_of_range_fallback_keeps_the_body(self) -> None:
    # A malformed range and a range outside the body leave the text untouched.
    fallbacks = (
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="x" end="1"/></fallback>',
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="0" end="999"/></fallback>',
      '<fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:reply:0"><body start="-1" end="2"/></fallback>',
    )
    for index, fallback in enumerate(fallbacks):
      inner = f'<body>hello</body><reply xmlns="urn:xmpp:reply:0" id="m-1"/>{fallback}'
      result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": f"m-20{index}"}))
      self.assertEqual(result.update.payload.segments, [TextSegment(type="text", text="hello")])

  def test_delay_stamp_overrides_arrival(self) -> None:
    inner = '<body>old</body><delay xmlns="urn:xmpp:delay" stamp="2025-12-31T23:59:59.000Z" from="xmpp.test"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-9"}))
    self.assertEqual(result.update.timestamp, DELAY_STAMP)

  def test_malformed_delay_stamp_falls_back_to_arrival(self) -> None:
    inner = '<body>old</body><delay xmlns="urn:xmpp:delay" stamp="not-a-timestamp"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-9b"}))
    self.assertEqual(result.update.timestamp, ARRIVAL)

  def test_delay_stamp_with_offset_is_parsed(self) -> None:
    inner = '<body>old</body><delay xmlns="urn:xmpp:delay" stamp="2026-01-01T01:00:00+02:00"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-9c"}))
    self.assertEqual(result.update.timestamp, datetime.datetime(2025, 12, 31, 23, 0, 0, tzinfo=datetime.UTC))

  def test_delay_stamp_without_timezone_falls_back_to_arrival(self) -> None:
    # XEP-0203 requires UTC; a naive stamp is unusable and falls back like an
    # absent one.
    inner = '<body>old</body><delay xmlns="urn:xmpp:delay" stamp="2026-01-01T01:00:00"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-9d"}))
    self.assertEqual(result.update.timestamp, ARRIVAL)

  def test_delay_without_stamp_falls_back_to_arrival(self) -> None:
    inner = '<body>old</body><delay xmlns="urn:xmpp:delay" from="xmpp.test"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-9e"}))
    self.assertEqual(result.update.timestamp, ARRIVAL)

  def test_receipt_request_extension(self) -> None:
    inner = '<body>ack me</body><request xmlns="urn:xmpp:receipts"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-10"}))
    self.assertEqual(result.update.extensions, {"urn:xmpp:receipts": {"request": True}})

  def test_receipt_received_extension(self) -> None:
    inner = '<received xmlns="urn:xmpp:receipts" id="m-1"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-11"}))
    self.assertEqual(result.update.extensions, {"urn:xmpp:receipts": {"received": "m-1"}})

  def test_receipt_request_and_received_extension(self) -> None:
    inner = '<received xmlns="urn:xmpp:receipts" id="m-1"/><request xmlns="urn:xmpp:receipts"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-11b"}))
    self.assertEqual(result.update.extensions, {"urn:xmpp:receipts": {"request": True, "received": "m-1"}})

  def test_receipt_received_without_id_keeps_presence(self) -> None:
    # Presence of <received/> is what makes the stanza itself a receipt; an
    # id-less ack still blocks our own receipt answer.
    inner = '<received xmlns="urn:xmpp:receipts"/><request xmlns="urn:xmpp:receipts"/>'
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-11c"}))
    self.assertEqual(result.update.extensions, {"urn:xmpp:receipts": {"request": True, "received": None}})

  def test_hint_extensions(self) -> None:
    inner = (
      '<body>h</body><store xmlns="urn:xmpp:hints"/><no-store xmlns="urn:xmpp:hints"/><no-copy xmlns="urn:xmpp:hints"/>'
    )
    result = translate(chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-12"}))
    self.assertEqual(result.update.extensions, {"urn:xmpp:hints": {"store": True, "no-store": True, "no-copy": True}})

  def test_bodyless_message_has_empty_segments(self) -> None:
    xml = chat_xml('<request xmlns="urn:xmpp:receipts"/>', type="chat", **{"from": "alice@xmpp.test", "id": "m-13"})
    result = translate(xml)
    self.assertEqual(result.update.payload.segments, [])
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-13")

  def test_sender_jid_without_resource(self) -> None:
    result = translate(chat_xml(type="chat", **{"from": "alice@xmpp.test", "id": "m-14"}))
    sender = result.update.sender
    assert sender is not None
    self.assertIsNone(sender.resource)

  def test_missing_sender_raises(self) -> None:
    with self.assertRaises(ValueError):
      translate(chat_xml(type="chat", id="m-15"))


class JidNormalizationTest(unittest.TestCase):
  @classmethod
  def setUpClass(cls) -> None:
    register_message_stanza_plugins()

  def test_stanza_id_by_with_resource_is_ignored(self) -> None:
    # XEP-0359 requires `by` to be a bare JID; a resource-carrying by must
    # not be normalized into the bridge's own archive.
    inner = '<body>hi</body><stanza-id xmlns="urn:xmpp:sid:0" id="sid-res" by="bot@xmpp.test/elsewhere"/>'
    xml = chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-22"})
    result = translate_inbound_message(
      parse_message(xml),
      own_bare_jid=OWN_BARE,
      arrival=ARRIVAL,
      own_stanza_id_trusted=True,
    )
    self.assertIsNone(result.update.payload.stanza_id)
    self.assertEqual(result.dedup_key, "oid:alice@xmpp.test:alice@xmpp.test:m-22")

  def test_stanza_id_by_is_compared_case_insensitively(self) -> None:
    # slixmpp normalizes JIDs (lowercase node and domain parts); the `by`
    # attribute of a server-assigned stanza-id arrives in the server's
    # canonical form, so the comparison must normalize the same way.
    inner = '<body>hi</body><stanza-id xmlns="urn:xmpp:sid:0" id="sid-1" by="BOT@XMPP.TEST"/>'
    xml = chat_xml(inner, type="chat", **{"from": "alice@xmpp.test/phone", "id": "m-16"})
    result = translate_inbound_message(
      parse_message(xml),
      own_bare_jid=JID("bot@xmpp.test").bare,
      arrival=ARRIVAL,
      own_stanza_id_trusted=True,
    )
    self.assertEqual(result.dedup_key, "sid:bot@xmpp.test:sid-1")
    # The payload reports the normalized `by`, matching the dedup key.
    self.assertEqual(result.update.payload.stanza_id_by, "bot@xmpp.test")
