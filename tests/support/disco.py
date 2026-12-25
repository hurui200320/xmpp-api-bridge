"""Shared discovery-test knowledge: the advertised feature set, a can't-match verstring, and the
bridge's caps-state waiter.

Both discovery suites (unit and integration) assert against the same feature set and garbage
verstring, and both wait on the same white-box caps state, so the knowledge lives here once
(AGENTS.md, "Single Source of Truth").

Public API: ``ADVERTISED_FEATURES``, ``GARBAGE_VERSTRING``, ``wait_for_verstring``.
"""

import asyncio
import unittest
from typing import cast

from xmpp_api_bridge.xmpp import XmppClient

# White-box: the bridge's caps state is the library's, read through the wrapper's own plugin accessor.
from xmpp_api_bridge.xmpp.client import _caps_plugin  # pyright: ignore[reportPrivateUsage]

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

_WAIT_SECONDS = 10.0


async def _assigned_verstring(client: XmppClient, jid: str) -> str | None:
  """The caps verification string the bridge's library assigned for ``jid``, or None (white-box)."""
  assert client._client is not None  # pyright: ignore[reportPrivateUsage]
  caps = _caps_plugin(client._client)  # pyright: ignore[reportPrivateUsage]
  verstring = await caps.get_verstring(jid)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
  return cast("str | None", verstring)


async def wait_for_verstring(test: unittest.TestCase, client: XmppClient, jid: str, expected: str | None) -> None:
  """Wait until the bridge's caps state settles on ``expected`` for ``jid``, else fail loudly."""
  loop = asyncio.get_running_loop()
  deadline = loop.time() + _WAIT_SECONDS
  while True:
    current = await _assigned_verstring(client, jid)
    if current == expected:
      return
    if loop.time() >= deadline:
      test.fail(f"caps verstring for {jid} never settled on {expected!r} (last: {current!r})")
    await asyncio.sleep(0.05)
