"""Shared discovery-test constants: the bridge's advertised feature set and a can't-match verstring.

Both discovery suites (unit and integration) assert against the same values, so the knowledge lives
here once (AGENTS.md, "Single Source of Truth").

Public API: ``ADVERTISED_FEATURES``, ``GARBAGE_VERSTRING``.
"""

# The feature set the wrapper's registered plugins advertise at session bind: the three protocol
# namespaces plus jabber:x:data, which the library's XEP-0004 dependency adds for the data forms the
# caps machinery itself processes (xmpp package docstring).
ADVERTISED_FEATURES: frozenset[str] = frozenset(
  {
    "http://jabber.org/protocol/caps",
    "http://jabber.org/protocol/disco#info",
    "urn:xmpp:ping",
    "jabber:x:data",
  }
)

# A verification string that can never match a recomputed hash: valid base64, wrong content.
GARBAGE_VERSTRING: str = "0BAdBase64ThatNeverMatches=="
