"""Inbound stanza translation: slixmpp message stanzas to update value objects.

The translator is pure: it turns one already-filtered message stanza (type
``chat`` or ``normal``, not from the bridge's own account; the filtering lives
in :mod:`.client`) into the ``MessageUpdate`` contract of docs/api/openapi.yaml
plus the dedup key and raw XML that the updates event log stores alongside the
payload.

The dedup-key rule below is the single source of truth (AGENTS.md migrates the
architecture invariants into code as they are implemented). The MAM catch-up
phase feeds archived messages through this same pipeline, so the keys must be
stable across bridge restarts:

1. XEP-0359 ``<stanza-id>`` whose ``by`` equals the bridge's bare JID, only
   when that archive has verified via disco#info that it advertises
   ``urn:xmpp:sid:0`` (the client checks once per session before translating
   and passes ``own_stanza_id_trusted``; without the check a sender could
   forge a ``stanza-id`` to steer dedup keys) -> ``sid:{by}:{id}``.
2. Otherwise the sender-chosen identity, ``<origin-id>`` or the stanza id
   attribute -> ``oid:{chat_jid}:{sender_bare}:{id}``. Both JID parts are kept
   even though they coincide in direct chats: the format is shared with the
   future MUC path, where ``chat_jid`` is the room JID.

The OMEMO phase prepends its ciphertext-derived key in front of these.

Per the schema, plaintext inbound messages carry the fixed
``EncryptionInfo(mechanism="plaintext")`` marker, ``chat.jid`` is the peer's
bare JID, and ``payload.message_id`` is the reference id used for replies,
retractions and reactions in 1:1 chats: the sender's origin-id, then the
stanza id attribute, then the locally validated stanza-id, else a synthetic
bridge-local id.

``payload.stanza_id`` and ``stanza_id_by`` report the locally validated
stanza-id only (the pair the dedup key trusts), and stay ``None`` when the
own archive has not been verified; stanza-ids assigned by other archives
stay unexposed. XEP-0428 fallback quoting of replies is stripped
from the body. Body-less stanzas (delivery receipts, markers, XEP-0085 chat
states) are stored like any other message and surface as updates with empty
segments; downstream clients filter them as needed.
"""

import datetime
import uuid
from dataclasses import dataclass
from typing import cast

from slixmpp import JID
from slixmpp.stanza import Message
from slixmpp.xmlstream.tostring import tostring

from ..contracts import (
  Chat,
  EncryptionInfo,
  MessagePayload,
  MessageUpdate,
  ReplyReference,
  Sender,
  TextSegment,
)

RECEIPTS_NS = "urn:xmpp:receipts"
_HINTS_NS = "urn:xmpp:hints"
# XEP-0334 message processing hints; each recognized hint is its own empty element.
_HINT_ELEMENTS = ("store", "no-permanent-store", "no-store", "no-copy", "no-permanent-copy")
_REPLY_NS = "urn:xmpp:reply:0"
STANZA_ID_NS = "urn:xmpp:sid:0"
_FALLBACK_NS = "urn:xmpp:fallback:0"
_DELAY_NS = "urn:xmpp:delay"


@dataclass(frozen=True, slots=True)
class InboundMessage:
  """One translated inbound message, ready for the updates event log.

  ``dedup_key`` feeds the partial unique index on ``updates.dedup_key``;
  ``raw_xml`` is stored in its own column when raw retention is enabled.
  """

  update: MessageUpdate
  dedup_key: str | None
  raw_xml: str


def translate_inbound_message(
  stanza: Message,
  *,
  own_bare_jid: str,
  arrival: datetime.datetime,
  own_stanza_id_trusted: bool,
) -> InboundMessage:
  """Translate one inbound chat/normal message into an :class:`InboundMessage`.

  ``own_bare_jid`` identifies the bridge's own archive; ``own_stanza_id_trusted``
  is the result of its disco#info check for ``urn:xmpp:sid:0`` and gates
  tier-1 dedup keys and ``stanza_id`` exposure (see the module docstring);
  ``arrival`` is the timestamp used when the stanza carries no XEP-0203 delay
  stamp (live messages; MAM catch-up replays carry the archive's stamp).
  """
  sender = _sender_jid(stanza)
  sender_bare = str(sender.bare)
  chat_jid = sender_bare
  body = str(stanza["body"])
  reply_to = _reply_reference(stanza)
  # The XEP-0428 fallback quote belongs to the reply: the quoted content stays
  # available through ``reply_to`` and the referenced message, so the text
  # must not repeat it (docs/api/openapi.yaml, TextSegment). The fallback is
  # keyed by namespace, so stripping runs whether or not a ``<reply>`` element
  # survived _reply_reference.
  body = _strip_reply_fallback(stanza, body)

  validated_stanza_id = _validated_stanza_id(stanza, own_bare_jid=own_bare_jid) if own_stanza_id_trusted else None
  origin_id = _origin_id(stanza)
  stanza_id_attr = str(stanza["id"])

  timestamp = _delay_timestamp(stanza)
  if timestamp is None:
    timestamp = arrival

  reference_id = origin_id or stanza_id_attr
  if reference_id == "":
    reference_id = validated_stanza_id if validated_stanza_id is not None else uuid.uuid4().hex

  extensions: dict[str, dict[str, object]] = {}
  if receipts := _receipt_extension(stanza):
    extensions[RECEIPTS_NS] = receipts
  if hints := _hint_extension(stanza):
    extensions[_HINTS_NS] = hints

  update = MessageUpdate(
    type="message",
    # Envelope fields are not part of the stored payload JSON: event_id needs
    # the row's seq and is materialized by the read path, raw_xml lives in its
    # own column (see xmpp_api_bridge.dispatch.ingest).
    event_id="",
    timestamp=timestamp,
    raw_xml=None,
    chat=Chat(type="direct", jid=chat_jid),
    sender=Sender(jid=sender_bare, resource=sender.resource or None, nick=None, occupant_id=None),
    extensions=extensions,
    encryption=EncryptionInfo(mechanism="plaintext", sender_device_id=None, fingerprint=None, trust_level=None),
    payload=MessagePayload(
      message_id=reference_id,
      stanza_id=validated_stanza_id,
      # The normalized own bare JID (not the raw `by` attribute) keeps the
      # payload and the dedup key stable across servers that render the
      # address differently.
      stanza_id_by=own_bare_jid if validated_stanza_id is not None else None,
      origin_id=origin_id,
      reply_to=reply_to,
      segments=[TextSegment(type="text", text=body)] if body else [],
    ),
  )
  if validated_stanza_id is not None:
    dedup_key = f"sid:{own_bare_jid}:{validated_stanza_id}"
  elif fallback_id := (origin_id or stanza_id_attr):
    dedup_key = f"oid:{chat_jid}:{sender_bare}:{fallback_id}"
  else:
    dedup_key = None
  # Serialize standalone (top_level=True): slixmpp's stream-aware str() omits
  # the root namespace for stanzas attached to a stream, which would leave the
  # stored XML without the jabber:client default namespace.
  return InboundMessage(update=update, dedup_key=dedup_key, raw_xml=tostring(stanza.xml, top_level=True))


def _sender_jid(stanza: Message) -> JID:
  """Return the sender JID; a stanza without a usable sender is a contract violation."""
  sender = cast("JID", stanza["from"])
  if not sender.bare:
    raise ValueError(f"message stanza without a sender: {stanza['id']!r}")
  return sender


def _validated_stanza_id(stanza: Message, *, own_bare_jid: str) -> str | None:
  """First ``stanza-id`` whose ``by`` names the bridge's own archive.

  Callers must only invoke this after verifying the archive advertises
  ``urn:xmpp:sid:0`` (see :func:`translate_inbound_message`).
  """
  for element in stanza.xml.findall(f"{{{STANZA_ID_NS}}}stanza-id"):
    by, sid = element.get("by"), element.get("id")
    # An empty attribute value is no identity (same rule as _origin_id and
    # _reply_reference): a validated empty id would collide the dedup keys
    # of every such message and could surface as an empty message_id.
    if by and sid and _is_own_archive(by, own_bare_jid):
      return sid
  return None


def has_own_archive_stanza_id(stanza: Message, *, own_bare_jid: str) -> bool:
  """Whether the stanza carries a candidate stanza-id for the bridge's own archive.

  Uses the same matching rule as :func:`_validated_stanza_id`; the client
  checks this before spending a disco#info query on the archive-trust verdict
  (see BridgeXmppClient._own_archive_supports_stanza_id).
  """
  return _validated_stanza_id(stanza, own_bare_jid=own_bare_jid) is not None


def _is_own_archive(by: str, own_bare_jid: str) -> bool:
  """Whether a stanza-id's ``by`` names the bridge's own archive.

  The comparison uses the full JID: XEP-0359 requires ``by`` to be a bare
  JID, so a value carrying a resource is rejected instead of normalized to
  the bare address.
  """
  try:
    by_jid: object = JID(by)
    own_jid: object = JID(own_bare_jid)
  except ValueError:
    # slixmpp raises InvalidJID (a ValueError) instead of returning an
    # unusable JID; a malformed address can never name our archive.
    return False
  return str(by_jid) == str(own_jid)


def _origin_id(stanza: Message) -> str | None:
  element = stanza.xml.find(f"{{{STANZA_ID_NS}}}origin-id")
  return None if element is None else (element.get("id") or None)


def _reply_reference(stanza: Message) -> ReplyReference | None:
  element = stanza.xml.find(f"{{{_REPLY_NS}}}reply")
  if element is None or not element.get("id"):
    return None
  return ReplyReference(message_id=element.get("id", ""), to=element.get("to") or None)


def _delay_timestamp(stanza: Message) -> datetime.datetime | None:
  """Parse the XEP-0203 delay stamp, or None when absent or unusable.

  Reads the element straight from the stanza like the other XEP parsers in
  this module, so the translator does not depend on the xep_0203 stanza
  plugin. A stamp that does not parse, or that carries no timezone (XEP-0203
  requires UTC), is treated like an absent stamp: the caller falls back to
  the arrival time.
  """
  element = stanza.xml.find(f"{{{_DELAY_NS}}}delay")
  if element is None:
    return None
  stamp = element.get("stamp")
  if not stamp:
    return None
  try:
    parsed = datetime.datetime.fromisoformat(stamp)
  except ValueError:
    return None
  return parsed if parsed.tzinfo is not None else None


def _strip_reply_fallback(stanza: Message, body: str) -> str:
  """Remove the XEP-0428 fallback regions that quote the replied-to message.

  Reads the fallback straight from the stanza so the translator stays
  independent of the slixmpp stanza plugins; the fallback's ``for`` attribute
  identifies the reply namespace, so the caller does not need to check for a
  ``<reply>`` element first. Per XEP-0428, a fallback without child elements
  or a ``<body>`` region without offsets marks the whole body as fallback,
  and several ranged ``<body>`` regions are all removed from the original
  text. Malformed or out-of-range offsets leave the body untouched.
  """
  fallbacks = stanza.xml.findall(f"{{{_FALLBACK_NS}}}fallback[@for='{_REPLY_NS}']")
  if not fallbacks:
    return body
  ranges: list[tuple[int, int]] = []
  for fallback in fallbacks:
    if len(fallback) == 0:
      return ""
    for body_range in fallback.findall(f"{{{_FALLBACK_NS}}}body"):
      start_attr = body_range.get("start")
      end_attr = body_range.get("end")
      if start_attr is None and end_attr is None:
        return ""
      try:
        start = int(start_attr or "0")
        end = int(end_attr or "0")
      except ValueError:
        return body
      if not 0 <= start < end <= len(body):
        return body
      ranges.append((start, end))
  if not ranges:
    return body
  ranges.sort()
  merged: list[tuple[int, int]] = []
  for start, end in ranges:
    if merged and start <= merged[-1][1]:
      merged[-1] = (merged[-1][0], max(merged[-1][1], end))
    else:
      merged.append((start, end))
  pieces: list[str] = []
  cursor = 0
  for start, end in merged:
    pieces.append(body[cursor:start])
    cursor = end
  pieces.append(body[cursor:])
  return "".join(pieces)


def _receipt_extension(stanza: Message) -> dict[str, object] | None:
  """XEP-0184 delivery receipts: a request, a received ack, or both.

  ``received`` is keyed on the element's presence, not on a non-empty ``id``:
  a stanza carrying ``<received/>`` is itself a receipt even without an id,
  and must never be answered with another receipt (see
  BridgeXmppClient._on_message). The stored value is the acknowledged id, or
  ``None`` when the element carries none.
  """
  receipts: dict[str, object] = {}
  if stanza.xml.find(f"{{{RECEIPTS_NS}}}request") is not None:
    receipts["request"] = True
  received = stanza.xml.find(f"{{{RECEIPTS_NS}}}received")
  if received is not None:
    receipts["received"] = received.get("id") or None
  return receipts or None


def _hint_extension(stanza: Message) -> dict[str, object] | None:
  hints: dict[str, object] = {
    name: True for name in _HINT_ELEMENTS if stanza.xml.find(f"{{{_HINTS_NS}}}{name}") is not None
  }
  return hints or None
