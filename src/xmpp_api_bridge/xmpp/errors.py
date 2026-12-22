"""Typed failures of the XMPP client wrapper.

Callers catch these instead of slixmpp or asyncio internals. Every subclass names one operator-actionable
outcome; the wrapper raises them exclusively (see the ``xmpp`` package docstring for how slixmpp's raw
events map onto them).

Public API: ``XmppClientError``, ``XmppTimeoutError``, ``XmppConnectionError``, ``XmppTlsError``,
``XmppAuthenticationError``.
"""


class XmppClientError(Exception):
  """Base class of every XMPP wrapper failure."""


class XmppTimeoutError(XmppClientError):
  """A bounded wait elapsed before the awaited outcome (a session, a close, or a ping answer) arrived."""


class XmppConnectionError(XmppClientError):
  """The stream was lost before a session could be established."""


class XmppTlsError(XmppClientError):
  """Transport TLS failed: certificate trust or hostname mismatch, handshake failure, or a session that
  completed without the configured transport encryption (docs/00-Intro.md, mandatory transport TLS)."""


class XmppAuthenticationError(XmppClientError):
  """The server rejected the credentials or the pinned SASL mechanism."""
