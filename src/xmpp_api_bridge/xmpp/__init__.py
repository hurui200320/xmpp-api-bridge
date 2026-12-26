"""The xmpp package: the only place that imports slixmpp and holds the live XMPP client.

Only this package touches slixmpp (AGENTS.md, "XMPP access through the wrapper"); other packages receive
typed methods and plain value objects and never see slixmpp client objects, stanza implementation objects,
or slixmpp error types. This package owns the client factory, the bounded connect/disconnect lifecycle,
the transport-TLS enforcement, XEP-0199 ping and keepalive (``ping.py``), the secure inbound XML admission
(issue #13, see the ``admission`` module for its contract and for why slixmpp's ``safer-xml-parsing``
extra is not used), and the XEP-0030/XEP-0115 discovery and capabilities advertisement (issue #14);
stanza projection, stream resumption, and RPC handling arrive with their own slices.

Verified slixmpp 1.18 behavior this wrapper relies on; probes live in tests/unit/test_xmpp_client.py
and tests/unit/test_xmpp_disco.py, except the address-selection bullet, which is delegated library
behavior documented from the slixmpp sources (only the delegation itself is probed):

- JID normalization lowercases localpart and domainpart and keeps the resourcepart case-sensitive, so bare
  JIDs compare case-insensitively while full JIDs compare resourcepart-exactly (RFC 7622 equivalence).
- An explicit host/port pair bypasses DNS entirely; production discovery (no host/port) delegates to
  slixmpp's SRV resolution of the JID domain (``_xmpps-client._tcp`` for Direct TLS per XEP-0368,
  ``_xmpp-client._tcp`` for STARTTLS) via aiodns, and slixmpp silently falls back to A/AAAA on the default
  port when no SRV records resolve or aiodns is unavailable. That fallback is slixmpp behavior the bridge
  delegates as-is (see xmlstream.py ``tls_services``/``starttls_services`` and resolver.py); deployments
  that need explicit addressing configure host/port.
- slixmpp itself does not stop authentication when a server skips STARTTLS (the feature handler simply
  steps aside), so the wrapper guards session establishment: with transport TLS configured, an
  unencrypted session is torn down and reported as ``XmppTlsError`` (docs/00-Intro.md, mandatory
  transport TLS). When the server offers no transport TLS at all, slixmpp's SASL security policy
  refuses every mechanism on the plaintext stream and none is ever attempted, so the wrapper
  classifies that refusal as ``XmppTlsError`` too (``on_failed_all_auth``) instead of an
  authentication error that would point the operator at the credentials.
- slixmpp skips SASL and binds directly when a server advertises no mechanisms at all, so the wrapper
  refuses any session that completed without authentication as ``XmppAuthenticationError`` in every
  mode; SASL negotiation is mandatory before resource binding (RFC 6120).
- slixmpp's SASL security policy refuses every mechanism on a plaintext stream by default, so with
  ``tls_mode = DISABLED`` the wrapper permits unencrypted PLAIN — the only mechanism allowed off TLS
  (SaslMechanism) — to keep the documented opt-out operational (docs/00-Intro.md); SCRAM stays
  TLS-only in every mode.
- Protocol IQ answering is delegated to the library: the registered xep_0030/xep_0199 handlers answer
  disco#info, disco#items, and ping gets inside the stream (30-NATS-RPC.md, IQ Handling), and any other
  inbound IQ get/set receives slixmpp's own feature-not-implemented error reply (RFC 6120 section 8.2.3
  requires one). No bridge handler routes these exchanges to events or downstream code, so a
  ping/discovery exchange cannot produce a duplicate downstream response.
- Entity capabilities: the published verification string is computed by the library from the actually
  advertised disco#info (sha-1; the algorithm limitation is recorded in docs/99-TODO.md), and the
  ``caps_node#ver`` node is registered at session establishment, before ``connect`` reports success.
  The advertised feature set is the library's session-bind result: ``http://jabber.org/protocol/disco#info``,
  ``urn:xmpp:ping``, and ``http://jabber.org/protocol/caps``, plus ``jabber:x:data``, which the caps
  machinery's XEP-0004 dependency adds for the data forms it processes.
  Incoming peer caps are processed entirely by the library: an unknown hash falls back to a full
  disco#info query without caching or assignment, and a verification string that does not match the
  recomputed hash is rejected, so caps never fabricate support the bridge does not have.

Package-public names: ``XmppClient``, ``SessionInfo``, ``SessionEndReason``, ``XmppClientError``,
``XmppTimeoutError``, ``XmppConnectionError``, ``XmppTlsError``, ``XmppAuthenticationError``, and
``XmppPingError``. The other modules are package-internal: cross-package callers import only from
``xmpp_api_bridge.xmpp``; the white-box tests of this package may import the modules directly
(AGENTS.md, "Underscore means internal").
"""

from xmpp_api_bridge.xmpp.client import XmppClient
from xmpp_api_bridge.xmpp.errors import (
  XmppAuthenticationError,
  XmppClientError,
  XmppConnectionError,
  XmppPingError,
  XmppTimeoutError,
  XmppTlsError,
)
from xmpp_api_bridge.xmpp.values import SessionEndReason, SessionInfo

__all__ = [
  "XmppClient",
  "SessionEndReason",
  "SessionInfo",
  "XmppAuthenticationError",
  "XmppClientError",
  "XmppConnectionError",
  "XmppPingError",
  "XmppTlsError",
  "XmppTimeoutError",
]
