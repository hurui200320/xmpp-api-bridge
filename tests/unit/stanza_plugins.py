"""Shared slixmpp stanza setup for the unit tests that build Message stanzas.

``register_stanza_plugin`` mutates slixmpp's process-global class registry,
so one idempotent call per test module is enough to give standalone
``Message`` objects the XEP interfaces (stanza-id, origin-id, receipts,
reply) that :mod:`xmpp_api_bridge.xmpp` relies on, without spinning up a full
client.
"""

from defusedxml import ElementTree
from slixmpp.plugins.xep_0184.stanza import Received
from slixmpp.plugins.xep_0184.stanza import Request as ReceiptRequest
from slixmpp.plugins.xep_0359.stanza import OriginID, StanzaID
from slixmpp.plugins.xep_0461.stanza import Reply
from slixmpp.stanza import Message
from slixmpp.xmlstream import register_stanza_plugin

_registered = False


def register_message_stanza_plugins() -> None:
  global _registered
  if _registered:
    return
  register_stanza_plugin(Message, StanzaID)
  register_stanza_plugin(Message, OriginID)
  register_stanza_plugin(Message, ReceiptRequest)
  register_stanza_plugin(Message, Received)
  register_stanza_plugin(Message, Reply)
  _registered = True


def parse_message(xml: str) -> Message:
  """Build a Message stanza from a wire-format XML string."""
  return Message(xml=ElementTree.fromstring(xml))
