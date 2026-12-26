"""Typed failures of the XMPP client wrapper.

Callers catch these instead of slixmpp or asyncio internals. Every subclass names one operator-actionable
outcome; the wrapper raises them exclusively (see the ``xmpp`` package docstring for how slixmpp's raw
events map onto them).

Public API: ``XmppClientError``, ``XmppTimeoutError``, ``XmppConnectionError``, ``XmppTlsError``,
``XmppAuthenticationError``, ``XmppPingError``.
"""


class XmppClientError(Exception):
  """Base class of every XMPP wrapper failure."""


class XmppTimeoutError(XmppClientError):
  """A bounded wait elapsed before the awaited outcome (a session, a close, or a ping answer) arrived."""


class XmppConnectionError(XmppClientError):
  """The stream ended before connection setup or a pending operation could complete."""


class XmppTlsError(XmppClientError):
  """Transport TLS failed: certificate trust or hostname mismatch, handshake failure, or a session that
  completed without the configured transport encryption (docs/00-Intro.md, mandatory transport TLS)."""


class XmppAuthenticationError(XmppClientError):
  """The server rejected the credentials or the pinned SASL mechanism."""


class XmppPingError(XmppClientError):
  """A correlated XEP-0199 ping was answered with an IQ error (a completed exchange, not a transport
  failure). The error still proves the wire responsive; ``condition`` names the remote stanza condition."""

  def __init__(self, target: str, condition: str) -> None:
    self.target = target
    self.condition = condition
    super().__init__(f"ping() to {target} was answered with an IQ error ({condition})")
