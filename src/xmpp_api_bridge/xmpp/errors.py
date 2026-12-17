"""Exception types raised across the xmpp package boundary.

The HTTP wiring step maps these to the documented error responses (for
example ``503 XMPP_DISCONNECTED`` for connection states; see
docs/api/openapi.yaml); the wrapper itself only raises and exchanges the
shared value objects from ``xmpp_api_bridge.contracts``, never importing the
HTTP application.
"""


class XmppError(Exception):
  """Base class for XMPP-layer failures."""


class XmppConnectionError(XmppError):
  """The XMPP session could not be established (auth failure, failed connection attempts, or timeout)."""


class XmppInvalidRecipient(XmppError):
  """A send target or reply reference is invalid.

  Covers malformed JID addresses and an empty ``reply_to.message_id``. The
  HTTP wiring step maps this to ``400 BAD_REQUEST`` (the generic validation
  outcome, docs/api/openapi.yaml); the validation itself lives in
  ``xmpp_api_bridge.xmpp.client`` (see ``_validate_jid`` and
  ``send_direct_plaintext``).
  """


class XmppNotConnectedError(XmppError):
  """An operation requires an established XMPP session, but none is active."""
