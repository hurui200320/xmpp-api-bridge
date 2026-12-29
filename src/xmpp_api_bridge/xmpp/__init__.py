"""The xmpp package: the only place that imports slixmpp and holds the live XMPP client.

Only this package touches slixmpp (AGENTS.md, "XMPP access through the wrapper"); other packages receive
typed methods and plain value objects and never see slixmpp client objects, stanza implementation objects,
or slixmpp error types. This package owns the client factory, the bounded connect/disconnect lifecycle,
the transport-TLS enforcement, XEP-0199 ping requests, the keepalive probe loop with same-client recovery
and the typed stream-transition reporting (issue #15, see ``ping.py`` for the request mapping), the
secure inbound XML admission (issue #13, see the ``admission`` module for its contract and for why
slixmpp's ``safer-xml-parsing`` extra is not used), the XEP-0030/XEP-0115 discovery and capabilities
advertisement (issue #14), and the XEP-0198 stream management with its publication-aware handled gate and
stream-epoch allocation (issue #16, see the ``stream_management`` gate, round, and client modules); stanza
projection and RPC handling arrive with their own slices.

Verified slixmpp 1.18 behavior this wrapper relies on; probes live in tests/unit/test_xmpp_client.py,
tests/unit/test_xmpp_disco.py, and tests/unit/test_xmpp_ping.py, except the address-selection bullet,
which is delegated library behavior documented from the slixmpp sources (only the delegation itself is
probed):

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
- Keepalive and recovery (issue #15): slixmpp 1.18 has no automatic reconnection at all — a transport
  loss fires ``session_end`` and ``disconnected`` and nothing retries, and the xep_0199 keepalive would
  both disable itself on that event and, for a ping timeout, call ``reconnect`` outside the wrapper's
  lifecycle. The wrapper therefore owns the probe loop (``ping.py`` request mapping, ``keepalive.py``
  supervisor) and every reconnection: a half-open stream is ended by the wrapper itself — the
  transport is aborted without the closing stream tag when one is live (a graceful close revokes the
  server's XEP-0198 resumption token, XEP-0198), and the no-transport ``disconnect`` branch fires the
  event directly — and the ``disconnected`` handler starts the fresh connection on the same
  client object through the wrapper's own ``connect`` seam. slixmpp's ``XMLStream.reconnect`` is
  deliberately not used (its disposable event handler is neither owned nor cancellable, so a teardown
  racing the recovery could start an unowned attempt). slixmpp delivers ``disconnected`` exactly once
  per transport (``connection_lost``, or the no-transport ``disconnect`` branch), so every event the
  wrapper's ownership guard forwards reports a transition and requests the recovery — including the
  death of a recovery attempt before its ``session_start``, whose own stream end re-enters the same
  path instead of wedging the wrapper on a dead client.
  The same-client object keeps the library's plugin state (disco store, caps node, and — from issue
  #16 — the XEP-0198 resumption state) alive across recovery; the discovery preparation is re-run after
  every fresh re-establishment because the store keys its entries on the bound JID (a server-assigned
  resource changes it), and the fresh-stream transition is reported only once that preparation has
  completed, so the owner's bootstrap can send its initial presence with the capabilities stamp in
  place. The plugin's higher-level ``ping`` is
  not used: it swallows an own-host IQ error answer and times on the wall clock. A keepalive task
  cancelled mid-probe leaves slixmpp's deadline housekeeping to clean the registered handler up; the
  library's timeout callback guards already-done futures, so no late exception escapes a cancelled
  probe.
- Stream management and resumption (issue #16): the library negotiates XEP-0198 on every stream with
  resumption requested, and once enabled it keeps ``sm_id`` and the counters across a transport loss
  (``end_session_on_disconnect`` is False, so ``session_end`` does not fire), which is what lets the
  wrapper's same-client recovery resume instead of re-binding. The wrapper's plugin subclass
  (``stream_management.py``) suppresses the library's immediate inbound ``handled`` advancement and
  drives the counter through the publication-aware gate; a resumed stream re-establishes through
  ``session_resumed`` (``session_start`` does not fire), the logical stream's epoch is allocated per
  fresh establishment and retained across resumption, and a refused establishment discards the
  resumption state so it cannot be re-resumed into the same refusal; every stream-error close
  discards it as well, including the library's framing-violation close through the wrapper's close
  latch, so a condemned stream never attempts resumption (docs/20, Inbound XML Admission). A
  cleanly ended stream — the wrapper's teardown footer, or the peer's closing footer — keeps the
  state but latches the gate's write paths, because nothing may follow the closing tag on the wire
  (docs/20). The resume round is the wrapper's own (the stock round's fixed-name answer waiter
  survives a mid-round transport loss and would collide with the next attempt): it carries a unique
  waiter, a bounded wait, and a guard that keeps a round whose transport died from touching the
  replacement stream's state. The
  resume round itself is withheld from a transport that cannot pass the establishment guards
  (transport TLS when configured, the per-stream authentication fact): the plugin evaluates them
  before the stock feature handler sends ``<resume>`` and ends the stream with the condemned-stream
  close, so the resumption identity never crosses the refused transport and the recovery that
  follows is refused like any other unencrypted or unauthenticated stream; SASL re-runs on the new
  transport before the resume round
  (the library registers its mechanisms feature at order 100 and the SM resume at 9000) and resets
  its authentication fact on every new connection (the ``connected`` event fires from
  ``connection_made``), so the wrapper's per-stream authentication enforcement covers resumed
  establishments with the same ``authenticated`` check as fresh ones.
- Entity capabilities: the published verification string is computed by the library from the actually
  advertised disco#info (sha-1; the algorithm limitation is recorded in docs/99-TODO.md), and the
  ``caps_node#ver`` node is registered at session establishment, before ``connect`` reports success.
  The advertised feature set is the library's session-bind result: ``http://jabber.org/protocol/disco#info``,
  ``urn:xmpp:ping``, and ``http://jabber.org/protocol/caps``, plus ``jabber:x:data``, which the caps
  machinery's XEP-0004 dependency adds for the data forms it processes.
  Incoming peer caps are processed entirely by the library: an unknown hash falls back to a full
  disco#info query without caching or assignment, and a verification string that does not match the
  recomputed hash is rejected, so caps never fabricate support the bridge does not have.

Package-public names: ``XmppClient``, ``SessionInfo``, ``StreamTransition``, ``InboundStanzaToken``,
``XmppClientError``, ``XmppTimeoutError``, ``XmppConnectionError``, ``XmppTlsError``, ``XmppAuthenticationError``,
and ``XmppPingError``. The other modules are package-internal: cross-package callers import only from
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
from xmpp_api_bridge.xmpp.values import InboundStanzaToken, SessionInfo, StreamTransition

__all__ = [
  "XmppClient",
  "SessionInfo",
  "StreamTransition",
  "InboundStanzaToken",
  "XmppAuthenticationError",
  "XmppClientError",
  "XmppConnectionError",
  "XmppPingError",
  "XmppTlsError",
  "XmppTimeoutError",
]
