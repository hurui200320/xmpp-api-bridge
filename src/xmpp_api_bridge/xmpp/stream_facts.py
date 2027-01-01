"""Small pure readers of a live slixmpp client's stream facts (issue #14, issue #15).

Every function inspects local client state only (negotiated features, transport
socket, bound JID) and performs no I/O; they are the shared vocabulary of the
client lifecycle (``client.py``) and the keepalive supervisor (``keepalive.py``).
slixmpp types stay confined to this package (AGENTS.md, "XMPP access through the
wrapper").

Package-internal module: other packages import the public names from
``xmpp_api_bridge.xmpp``.

Package-internal API: ``reason_text``, ``session_info``, ``stream_is_encrypted``.
"""

import ssl
from datetime import UTC, datetime

from slixmpp import ClientXMPP

from xmpp_api_bridge.xmpp.values import SessionInfo


def reason_text(reason: object) -> str:
  """Render a ``disconnected`` event reason for transition reports and recovery requests; slixmpp
  delivers either the disconnect reason string or the transport exception (xmlstream.py)."""
  if reason is None:
    return "stream lost without a reason"
  if isinstance(reason, str):
    return reason
  return f"{type(reason).__name__}: {reason}"


def stream_is_encrypted(client: ClientXMPP) -> bool:
  """Whether the live stream runs over transport TLS (STARTTLS upgraded or Direct TLS)."""
  # Same signal slixmpp's own SASL security callback uses (feature_mechanisms): a completed STARTTLS
  # upgrade is recorded in the negotiated feature set, and Direct TLS exposes an SSL socket object from
  # the first transport byte. asyncio's TLS transport exposes an SSLObject (not an SSLSocket), so both
  # types must be accepted.
  return "starttls" in client.features or isinstance(client.socket, (ssl.SSLSocket, ssl.SSLObject))


def session_info(client: ClientXMPP, stream_epoch: str) -> SessionInfo:
  """Build the session facts value object from the client's current bound state.

  ``stream_epoch`` is the logical stream's identity the caller holds (the supervisor owns the
  allocation; issue #16): every establishment path passes the epoch it allocated or retained, so a
  session can never report an epoch the stream was not assigned. ``received_at`` is stamped here,
  at the dispatch that observed the establishment — every call site runs inside slixmpp's
  ``session_start``/``session_resumed`` dispatch — so the composition's startup boundary event
  carries the establishment moment as its ``receivedAt`` (``SessionInfo`` docstring).
  """
  return SessionInfo(
    bound_jid=str(client.boundjid),
    resource=client.boundjid.resource,
    tls_version=_tls_version(client),
    stream_epoch=stream_epoch,
    received_at=datetime.now(UTC),
  )


def _tls_version(client: ClientXMPP) -> str | None:
  # Only SSL sockets carry a negotiated version: asyncio exposes the TLS peer as an SSLObject (not an
  # SSLSocket, despite slixmpp's declared attribute type), and a plaintext stream's socket is neither
  # (SessionInfo: tls_version is None exactly when transport TLS is disabled by configuration).
  if isinstance(client.socket, (ssl.SSLSocket, ssl.SSLObject)):
    return client.socket.version()
  return None
