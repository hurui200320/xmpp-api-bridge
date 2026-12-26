"""Value objects returned by the XMPP client wrapper.

The wrapper returns these named records instead of slixmpp stanza objects so callers never decode
implementation objects a second time (AGENTS.md, "Value objects over transport payloads").

Public API: ``SessionInfo``, ``SessionEndReason``.
"""

from dataclasses import dataclass
from enum import StrEnum


@dataclass(frozen=True)
class SessionInfo:
  """The session established by a successful connect: the server-confirmed identity and transport facts.

  ``resource`` is the resourcepart as bound by the server and is authoritative: it can differ from
  the configured one when no resource was configured (the server assigns one) or when the server
  overrides a configured one (RFC 6120 section 7.7.1). ``tls_version`` is ``None`` exactly when
  transport TLS is disabled by configuration.
  """

  bound_jid: str
  resource: str
  tls_version: str | None


class SessionEndReason(StrEnum):
  """Why an established session ended, available after its client has been torn down."""

  DISCONNECTED = "disconnected"
  KEEPALIVE_TIMEOUT = "keepalive_timeout"
  KEEPALIVE_FAILED = "keepalive_failed"
  SHUTDOWN = "shutdown"
