"""Value objects returned by the XMPP client wrapper.

The wrapper returns these named records instead of slixmpp stanza objects so callers never decode
implementation objects a second time (AGENTS.md, "Value objects over transport payloads").

Public API: ``SessionInfo``.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class SessionInfo:
  """The session established by a successful connect: the server-confirmed identity and transport facts.

  ``resource`` is the negotiated resourcepart, which may differ from the configured one only when no
  resource was configured and the server assigned one. ``tls_version`` is ``None`` exactly when transport
  TLS is disabled by configuration.
  """

  bound_jid: str
  resource: str
  tls_version: str | None
