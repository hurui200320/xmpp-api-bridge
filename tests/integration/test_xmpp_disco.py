"""Integration tests for discovery and entity capabilities against the real Prosody stack.

These are the issue #14 acceptance tests: an independent real slixmpp client (its own ephemeral
account, its own plugins) queries the connected bridge over the live server, recomputes the
published caps verification string from the bridge's disco#info response with the independent
XEP-0115 implementation (support/caps.py, not slixmpp's generator), and receives a valid node#ver
response. Further scenarios verify disco#items, cache reuse without a redundant query storm
(the two-presence case the library's per-verstring lock makes deterministic), the unsupported-hash
fallback, and the rejection of invalid caps. Peer caps arrive as directed presence, which the
server delivers between unrelated accounts without any subscription.

Ping and discovery exchanges must be answered exactly once inside the XMPP layer (30-NATS-RPC.md,
IQ Handling): each successful query resolves through the library's own correlation, and the
unknown-node query is answered with an XMPP error instead of silence.

Every test uses its own ephemeral accounts (test isolation rules in AGENTS.md) and tears the
bridge and its peers down before the quiescence check.
"""

import asyncio
import unittest
from typing import cast

from pydantic import SecretStr
from slixmpp import JID, ClientXMPP
from slixmpp.exceptions import IqError
from slixmpp.plugins.xep_0030 import DiscoInfo
from slixmpp.xmlstream.handler import Callback
from slixmpp.xmlstream.matcher import StanzaPath

from support.caps import xep0115_verstring
from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import DiscoConfig, InboundXmlBudgets, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import XmppClient

# White-box: the bridge's caps state is the library's, inspected through the wrapper's own accessor.
from xmpp_api_bridge.xmpp.client import _caps_plugin  # pyright: ignore[reportPrivateUsage]

from .compose_stack import docker_compose_available
from .xmpp_server import (
  CA_CERT_PATH,
  DOMAIN,
  HOST,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  build_ssl_context,
  connect_client,
  disconnect_and_wait,
  get_test_server,
)

# The feature set the bridge's registered plugins advertise at session bind (xmpp package docstring).
_ADVERTISED_FEATURES = {
  "http://jabber.org/protocol/caps",
  "http://jabber.org/protocol/disco#info",
  "urn:xmpp:ping",
  "jabber:x:data",
}

_GARBAGE_VERSTRING = "0BAdBase64ThatNeverMatches=="
_WAIT_SECONDS = 10.0


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppDiscoIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """The issue #14 acceptance criteria against the real Prosody test server."""

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._peers: list[ClientXMPP] = []
    await get_test_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    for peer in self._peers:
      await disconnect_and_wait(peer)
    await assert_quiescent(self)

  def connect_bridge(self, user: str, password: str, resource: str, disco: DiscoConfig) -> XmppClient:
    config = XmppConfig(
      jid=f"{user}@{DOMAIN}/{resource}",
      password=SecretStr(password),
      tls_mode=TlsMode.STARTTLS,
      tls_ca_file=str(CA_CERT_PATH),
      host=HOST,
      port=STARTTLS_PORT,
      disco=disco,
    )
    self._client = XmppClient(config, inbound_budgets=InboundXmlBudgets())
    return self._client

  async def connect_peer(self, user: str, password: str, *, caps: bool, ping: bool = False) -> ClientXMPP:
    """An independent real slixmpp client: the verifying party, never the bridge's own stack."""
    peer = ClientXMPP(f"{user}@{DOMAIN}", password, ssl_context=build_ssl_context())
    peer.enable_starttls = True
    peer.enable_direct_tls = False
    peer.register_plugin("xep_0030")  # pyright: ignore[reportUnknownMemberType]
    if caps:
      peer.register_plugin("xep_0115")  # pyright: ignore[reportUnknownMemberType]
    if ping:
      peer.register_plugin("xep_0199")  # pyright: ignore[reportUnknownMemberType]
    ready = asyncio.Event()

    def on_session_start(_event: object) -> None:
      ready.set()

    peer.add_event_handler("session_start", on_session_start)
    connect_client(peer, STARTTLS_PORT)
    await asyncio.wait_for(ready.wait(), LOGIN_TIMEOUT_SECONDS)
    self._peers.append(peer)
    return peer

  def record_disco_gets(self, peer: ClientXMPP) -> list[str]:
    """Count and record the nodes of every disco#info get the peer receives (the bridge's queries)."""
    gets: list[str] = []
    peer.register_handler(
      Callback(
        "record-disco-info", StanzaPath("iq@type=get/disco_info"), lambda iq: gets.append(iq["disco_info"]["node"])
      )
    )
    return gets

  async def wait_for_gets(self, gets: list[str], minimum: int) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _WAIT_SECONDS
    while len(gets) < minimum:
      if loop.time() >= deadline:
        self.fail(f"the bridge never issued {minimum} disco queries (observed: {gets})")
      await asyncio.sleep(0.05)

  async def bridge_verstring(self, jid: str) -> str | None:
    assert self._client is not None
    assert self._client._client is not None  # pyright: ignore[reportPrivateUsage]
    verstring = await _caps_plugin(self._client._client).get_verstring(jid)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
    return cast("str | None", verstring)

  async def wait_for_bridge_verstring(self, jid: str, expected: str | None) -> None:
    """Wait until the bridge's caps state settles on ``expected`` for ``jid``, else fail loudly."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _WAIT_SECONDS
    while True:
      current = await self.bridge_verstring(jid)
      if current == expected:
        return
      if loop.time() >= deadline:
        self.fail(f"the bridge's verstring for {jid} never settled on {expected!r} (last: {current!r})")
      await asyncio.sleep(0.05)

  def disco_data(self, info: DiscoInfo) -> tuple[list[tuple[str, str, str, str]], set[str]]:
    """Extract (identities, features) from a slixmpp disco#info payload."""
    identities: list[tuple[str, str, str, str]] = list(info["identities"])  # pyright: ignore[reportUnknownArgumentType]
    features = {str(feature) for feature in info["features"]}  # pyright: ignore[reportUnknownArgumentType, reportUnknownVariableType]
    return identities, features

  async def test_independent_client_recomputes_caps_and_receives_node_ver(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    disco = DiscoConfig(
      identity_category="client", identity_type="bot", identity_name="it-bridge", caps_node="https://it.test/caps"
    )
    bridge = self.connect_bridge(bridge_user, bridge_password, "disco-it", disco)
    session = await bridge.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    bridge_jid = session.bound_jid
    peer = await self.connect_peer(peer_user, peer_password, caps=False, ping=True)

    # Base disco#info: the configured identity plus exactly the enabled feature set.
    info_iq = await peer.plugin["xep_0030"].get_info(jid=JID(bridge_jid), timeout=10)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    identities, features = self.disco_data(info_iq["disco_info"])
    self.assertEqual(identities, [("client", "bot", None, "it-bridge")])
    self.assertEqual(features, _ADVERTISED_FEATURES)

    # The acceptance criterion: recompute the published verification string from this very response
    # with the independent implementation, then receive a valid node#ver response.
    ver = xep0115_verstring(
      [(category, itype, lang or "", name) for category, itype, lang, name in identities], features
    )
    node_iq = await peer.plugin["xep_0030"].get_info(jid=JID(bridge_jid), node=f"{disco.caps_node}#{ver}", timeout=10)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    node_identities, node_features = self.disco_data(node_iq["disco_info"])
    self.assertEqual(node_identities, identities)
    self.assertEqual(node_features, features)

    # disco#items: the bridge is a client and lists no items.
    items_iq = await peer.plugin["xep_0030"].get_items(jid=JID(bridge_jid), timeout=10)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    self.assertEqual(set(items_iq["disco_items"]["items"]), set())

    # XEP-0199 ping is answered exactly once inside the stream (30-NATS-RPC.md, IQ Handling).
    ping_iq = peer.make_iq_get(ito=JID(bridge_jid))
    ping_iq.enable("ping")
    ping_result = await ping_iq.send(timeout=10)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    self.assertEqual(str(ping_result["type"]), "result")  # pyright: ignore[reportUnknownArgumentType]

    # An unknown node is answered with an XMPP error, never silence.
    with self.assertRaises(IqError) as caught:
      await peer.plugin["xep_0030"].get_info(jid=JID(bridge_jid), node=f"{disco.caps_node}#other", timeout=10)  # pyright: ignore[reportUnknownMemberType]
    self.assertEqual(str(caught.exception.iq["error"]["condition"]), "item-not-found")  # pyright: ignore[reportUnknownArgumentType, reportUnknownMemberType, reportUnknownVariableType]

  async def test_caps_cache_is_reused_without_a_query_storm(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer1_user, peer1_password = await server.register_ephemeral_account()
    peer2_user, peer2_password = await server.register_ephemeral_account()
    bridge = self.connect_bridge(bridge_user, bridge_password, "disco-it", DiscoConfig())
    session = await bridge.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    bridge_jid = session.bound_jid

    # peer1 publishes its own caps the ordinary way: identity, features, update_caps, then a directed
    # available presence (delivered between unrelated accounts without any subscription).
    peer1 = await self.connect_peer(peer1_user, peer1_password, caps=True)
    gets1 = self.record_disco_gets(peer1)
    peer1.plugin["xep_0030"].add_identity("client", "bot", "peer-one")  # pyright: ignore[reportUnknownMemberType]
    peer1.plugin["xep_0030"].add_feature("urn:example:peer")  # pyright: ignore[reportUnknownMemberType]
    await peer1.plugin["xep_0115"].update_caps(broadcast=False)  # pyright: ignore[reportUnknownMemberType]
    info1 = await peer1.plugin["xep_0030"].get_info(local=True)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    # slixmpp declares get_info's return as Iq, but the local path returns the DiscoInfo payload
    # itself; the declared type is a lie the wrapper convention already documents.
    identities1, features1 = self.disco_data(cast("DiscoInfo", info1))
    ver1 = xep0115_verstring(
      [(category, itype, lang or "", name) for category, itype, lang, name in identities1], features1
    )
    node1 = str(peer1.plugin["xep_0115"].caps_node)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    peer1.send_presence(pto=JID(bridge_jid))
    await self.wait_for_gets(gets1, 1)
    # The bridge fetched exactly the peer's caps node and validated it (assignment proves validation).
    self.assertEqual(gets1[0], f"{node1}#{ver1}")
    await self.wait_for_bridge_verstring(f"{peer1_user}@{DOMAIN}/{peer1.boundjid.resource}", ver1)

    # peer2 republishes the same caps (same node, same verification string) from its own account:
    # the bridge must assign from its per-verstring cache without querying peer1 again.
    peer2 = await self.connect_peer(peer2_user, peer2_password, caps=True)
    presence = peer2.make_presence(pto=JID(bridge_jid))
    presence["caps"]["node"] = node1
    presence["caps"]["hash"] = "sha-1"
    presence["caps"]["ver"] = ver1
    presence.send()
    await self.wait_for_bridge_verstring(f"{peer2_user}@{DOMAIN}/{peer2.boundjid.resource}", ver1)
    # Assignment implies every fetch already happened: peer1 saw exactly its one node#ver query.
    self.assertEqual(gets1, [f"{node1}#{ver1}"])

  async def test_unsupported_hash_falls_back_and_never_assigns(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    bridge = self.connect_bridge(bridge_user, bridge_password, "disco-it", DiscoConfig())
    session = await bridge.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    bridge_jid = session.bound_jid
    peer_jid = f"{peer_user}@{DOMAIN}"

    peer = await self.connect_peer(peer_user, peer_password, caps=False)
    gets = self.record_disco_gets(peer)

    def publish() -> None:
      # sha-256 is outside the library's supported generation map (docs/99-TODO.md): the bridge must
      # fall back to a full disco#info query instead of trusting the hash, and never assign.
      presence = peer.make_presence(pto=JID(bridge_jid))
      presence["caps"]["node"] = "https://peer3.test/caps"
      presence["caps"]["hash"] = "sha-256"
      presence["caps"]["ver"] = "AAAA"
      presence.send()

    publish()
    await self.wait_for_gets(gets, 1)
    self.assertEqual(gets[0], "", "the fallback queries the full disco#info, not a node")
    publish()
    await self.wait_for_gets(gets, 2)
    # Two presences, two full fallback queries, and no verification string ever assigned: unsupported
    # caps are re-fetched rather than cached as support the bridge cannot verify.
    peer_full = f"{peer_jid}/{peer.boundjid.resource}"
    await self.wait_for_bridge_verstring(peer_full, None)
    await asyncio.sleep(0.5)
    await self.wait_for_bridge_verstring(peer_full, None)

  async def test_invalid_caps_verstring_is_rejected_and_requeried(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    bridge = self.connect_bridge(bridge_user, bridge_password, "disco-it", DiscoConfig())
    session = await bridge.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    bridge_jid = session.bound_jid

    # The peer serves its real disco data under the bogus node the invalid verstring names, so the
    # bridge's fetch succeeds and the mismatch between the recomputed hash and the published
    # verification string is what rejects the caps.
    peer = await self.connect_peer(peer_user, peer_password, caps=True)
    gets = self.record_disco_gets(peer)
    node = "https://peer4.test/caps"
    peer.plugin["xep_0030"].add_identity("client", "bot", "peer-four", node=f"{node}#{_GARBAGE_VERSTRING}")  # pyright: ignore[reportUnknownMemberType]
    peer.plugin["xep_0030"].add_feature("urn:example:peer4", node=f"{node}#{_GARBAGE_VERSTRING}")  # pyright: ignore[reportUnknownMemberType]

    def publish() -> None:
      presence = peer.make_presence(pto=JID(bridge_jid))
      presence["caps"]["node"] = node
      presence["caps"]["hash"] = "sha-1"
      presence["caps"]["ver"] = _GARBAGE_VERSTRING
      presence.send()

    publish()
    await self.wait_for_gets(gets, 1)
    self.assertEqual(gets[0], f"{node}#{_GARBAGE_VERSTRING}")
    publish()
    await self.wait_for_gets(gets, 2)
    # Both presences produced a network fetch and the invalid string is never assigned: rejected
    # caps are never trusted from any cache.
    peer_full = f"{peer_user}@{DOMAIN}/{peer.boundjid.resource}"
    await self.wait_for_bridge_verstring(peer_full, None)
    await asyncio.sleep(0.5)
    await self.wait_for_bridge_verstring(peer_full, None)


if __name__ == "__main__":
  unittest.main()
