"""Unit tests for discovery and entity capabilities (issue #14, src/xmpp_api_bridge/xmpp/).

Drives the real slixmpp client stack against the in-process fake server (fake_xmpp_server.py): the
bridge must answer disco#info, disco#items, node#ver, and ping IQ inside the stream with the
configured identity, derive its caps verification string from the actually advertised disco#info
(never configured), and process peer caps entirely through the library — unknown hashes fall back to
a full disco#info query without any assignment, and a verification string that does not match the
recomputed hash is rejected. The XEP-0115 verification-string algorithm is re-implemented here from
the specification, so the published hash is checked against an independent computation instead of
slixmpp's own generator.

Every test tears its client and server down and then requires event-loop quiescence, the task-leak
criterion shared with the lifecycle suites.
"""

import asyncio
import unittest
import xml.etree.ElementTree
from typing import cast
from unittest import mock

from defusedxml.ElementTree import fromstring
from pydantic import SecretStr
from slixmpp import __version__
from slixmpp.exceptions import XMPPError
from slixmpp.plugins.xep_0115 import XEP_0115

from support.caps import xep0115_verstring
from support.disco import ADVERTISED_FEATURES, GARBAGE_VERSTRING, wait_for_verstring
from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import DiscoConfig, InboundXmlBudgets, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import XmppClient, XmppClientError, XmppConnectionError

# White-box tests exercise package-internal names (AGENTS.md, "Underscore means internal").
from xmpp_api_bridge.xmpp.client import (
  _caps_plugin,  # pyright: ignore[reportPrivateUsage]
  _disco_plugin,  # pyright: ignore[reportPrivateUsage]
  _require_verstring,  # pyright: ignore[reportPrivateUsage]
)

from .fake_xmpp_server import FakeXmppServer, _ScriptedPeer  # pyright: ignore[reportPrivateUsage]

_DISCO_INFO_NS = "http://jabber.org/protocol/disco#info"
_DISCO_ITEMS_NS = "http://jabber.org/protocol/disco#items"
_CAPS_NS = "http://jabber.org/protocol/caps"
_PING_NS = "urn:xmpp:ping"
_XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"

_WAIT_SECONDS = 10.0
_SETTLE_SECONDS = 0.8


def _parse(block: bytes) -> xml.etree.ElementTree.Element:
  return fromstring(block.decode())


def _identities(root: xml.etree.ElementTree.Element) -> list[tuple[str, str, str, str]]:
  return [
    (
      element.get("category") or "",
      element.get("type") or "",
      element.get(_XML_LANG) or "",
      element.get("name") or "",
    )
    for element in root.iter(f"{{{_DISCO_INFO_NS}}}identity")
  ]


def _features(root: xml.etree.ElementTree.Element) -> set[str]:
  return {element.get("var") or "" for element in root.iter(f"{{{_DISCO_INFO_NS}}}feature")}


def _query(root: xml.etree.ElementTree.Element, namespace: str) -> xml.etree.ElementTree.Element:
  query = root.find(f"{{{namespace}}}query")
  assert query is not None, f"no query element in {namespace}"
  return query


def _disco_info_result(block: bytes, to: str, node: str, name: str, features: set[str]) -> str:
  """One disco#info result a scripted peer answers a bridge query with, echoing the query's IQ id."""
  feature_elements = "".join(f"<feature var='{feature}'/>" for feature in sorted(features))
  node_attribute = f" node='{node}'" if node else ""
  request = _parse(block)
  iq_id = request.get("id")
  sender = request.get("to")
  return (
    f"<iq id='{iq_id}' type='result' from='{sender}' to='{to}'>"
    f"<query xmlns='{_DISCO_INFO_NS}'{node_attribute}>"
    f"<identity category='client' type='bot' name='{name}'/>{feature_elements}</query></iq>"
  )


class _ScriptedExchange:
  """Gate/done synchronization plus the wire blocks a scripted ``post_bind`` phase records.

  The gate opens after ``connect`` returned, so every scripted query reaches a fully prepared bridge;
  ``done`` closes the phase, and the recorded blocks are the scenario's observations.
  """

  def __init__(self) -> None:
    self.gate = asyncio.Event()
    self.done = asyncio.Event()
    self.blocks: list[bytes] = []

  def record(self, block: bytes) -> bytes:
    self.blocks.append(block)
    return block


class DiscoTestCase(unittest.IsolatedAsyncioTestCase):
  """Shared fixture: one fake server and one client per test, torn down before the quiescence check."""

  _DISCO = DiscoConfig(
    identity_category="client",
    identity_type="bot",
    identity_name="unit-bridge",
    caps_node="https://bridge.example/caps",
  )

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._server: FakeXmppServer | None = None

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    if self._server is not None:
      await self._server.close()
    await assert_quiescent(self)

  async def start_server(self, *, extra_bind_features: str = "") -> FakeXmppServer:
    # Direct TLS keeps the scripted flow identical to the lifecycle suite; blanket results are off
    # because every scenario here answers its own IQ exchanges (fake server docstring).
    server = FakeXmppServer(tls="direct", blanket_iq_results=False, extra_bind_features=extra_bind_features)
    await server.start()
    self._server = server
    return server

  def client(self, server: FakeXmppServer) -> XmppClient:
    self._client = XmppClient(
      XmppConfig(
        jid=f"probe@{server.domain}",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.DIRECT_TLS,
        tls_ca_file=str(server.cert_path),
        host=server.host,
        port=server.port,
        disco=self._DISCO,
      ),
      inbound_budgets=InboundXmlBudgets(),
    )
    return self._client

  def bridge_jid(self, server: FakeXmppServer) -> str:
    return f"probe@{server.domain}/srv-assigned"

  async def connect_and_wait(self, server: FakeXmppServer, exchange: _ScriptedExchange) -> XmppClient:
    """Connect the bridge client and release the scripted scenario's gate, then await its completion."""
    client = self.client(server)
    await client.connect()
    exchange.gate.set()
    await asyncio.wait_for(exchange.done.wait(), _WAIT_SECONDS)
    return client


class DiscoveryAnsweringTest(DiscoTestCase):
  """The bridge answers protocol IQ inside the stream with the configured identity, and the
  library's own fallback errors unknown IQ gets (issue #14)."""

  async def test_bridge_answers_protocol_iq_inside_the_stream(self) -> None:
    server = await self.start_server()
    exchange = _ScriptedExchange()

    async def scenario(peer: _ScriptedPeer) -> None:
      await exchange.gate.wait()
      target = self.bridge_jid(server)
      # Base disco#info: the configured identity plus exactly the enabled feature set.
      await peer.send(f"<iq id='d1' type='get' to='{target}'><query xmlns='{_DISCO_INFO_NS}'/></iq>")
      info_block = exchange.record(await peer.take_iq())
      # disco#items: the bridge is a client, not a service, and lists no items.
      await peer.send(f"<iq id='d2' type='get' to='{target}'><query xmlns='{_DISCO_ITEMS_NS}'/></iq>")
      exchange.record(await peer.take_iq())
      # An unknown node is answered with item-not-found, not silence and not an empty success.
      await peer.send(
        f"<iq id='d3' type='get' to='{target}'><query xmlns='{_DISCO_INFO_NS}' node='unknown-node'/></iq>"
      )
      exchange.record(await peer.take_iq())
      # XEP-0199 ping is answered inside the stream (30-NATS-RPC.md, IQ Handling).
      await peer.send(f"<iq id='d4' type='get' to='{target}'><ping xmlns='{_PING_NS}'/></iq>")
      exchange.record(await peer.take_iq())
      # node#ver: the verification string is recomputed from the base reply's own content — the
      # acceptance criterion — and the node lookup must succeed with identical advertised data.
      ver = xep0115_verstring(_identities(_parse(info_block)), _features(_parse(info_block)))
      await peer.send(
        f"<iq id='d5' type='get' to='{target}'>"
        f"<query xmlns='{_DISCO_INFO_NS}' node='{self._DISCO.caps_node}#{ver}'/></iq>"
      )
      exchange.record(await peer.take_iq())
      # An unknown-namespace IQ get matches no handler: the library's own fallback answers it with
      # feature-not-implemented inside the stream (30-NATS-RPC.md, IQ Handling) — never silence,
      # never a downstream event (package docstring).
      await peer.send(f"<iq id='d6' type='get' to='{target}'><query xmlns='urn:example:unknown'/></iq>")
      exchange.record(await peer.take_iq())
      exchange.done.set()

    server.post_bind = scenario  # pyright: ignore[reportAttributeAccessIssue]
    client = await self.connect_and_wait(server, exchange)
    assert client.is_connected

    info = _parse(exchange.blocks[0])
    self.assertEqual(info.get("type"), "result")
    self.assertEqual(_identities(info), [("client", "bot", "", "unit-bridge")])
    self.assertEqual(_features(info), set(ADVERTISED_FEATURES))

    items = _parse(exchange.blocks[1])
    self.assertEqual(items.get("type"), "result")
    self.assertEqual(list(_query(items, _DISCO_ITEMS_NS)), [])

    unknown = _parse(exchange.blocks[2])
    self.assertEqual(unknown.get("type"), "error")
    self.assertIn(b"item-not-found", exchange.blocks[2])

    ping = _parse(exchange.blocks[3])
    self.assertEqual(ping.get("type"), "result")

    node = _parse(exchange.blocks[4])
    self.assertEqual(node.get("type"), "result")
    self.assertEqual(_identities(node), _identities(info), "node#ver repeats the advertised data")
    self.assertEqual(_features(node), _features(info))

    unhandled = _parse(exchange.blocks[5])
    self.assertEqual(unhandled.get("type"), "error")
    self.assertIn(b"feature-not-implemented", exchange.blocks[5])


class DiscoveryPreparationTest(DiscoTestCase):
  """White-box: the verstring derivation over a real (unconnected) slixmpp client, and the connect
  ownership guard around the preparation's await points."""

  async def test_derives_verstring_from_the_configured_identity(self) -> None:
    client = XmppClient(
      XmppConfig(
        jid="probe@srv.unit.test",
        password=SecretStr("secret-pw"),
        tls_mode=TlsMode.DISABLED,
        disco=self._DISCO,
      ),
      inbound_budgets=InboundXmlBudgets(),
    )
    inner = client._build_client()  # pyright: ignore[reportPrivateUsage]
    await client._prepare_discovery(inner)  # pyright: ignore[reportPrivateUsage]
    disco = _disco_plugin(inner)
    caps = _caps_plugin(inner)
    verstring = cast(
      "str | None",
      await caps.get_verstring(),  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    )
    self.assertIsInstance(verstring, str)
    assert isinstance(verstring, str)
    # The verification string is exactly the XEP-0115 hash over the advertised identity and features,
    # computed here with the independent implementation rather than the library's generator.
    base = await disco.get_info(local=True)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    expected = xep0115_verstring(_identities(base.xml), _features(base.xml))
    self.assertEqual(verstring, expected)
    # The configured caps node owns the derived verification string.
    node_info = await disco.get_info(local=True, node=f"{self._DISCO.caps_node}#{verstring}")  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    self.assertEqual(_identities(node_info.xml), [("client", "bot", "", "unit-bridge")])
    # The verstring is assigned to the bridge's own JID, not left global.
    self.assertEqual(
      await caps.get_verstring(str(inner.boundjid.full)),  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
      verstring,
    )
    # The library's built-in default caps node holds nothing: the configuration, not the library
    # default, decides what the bridge publishes.
    with self.assertRaises(XMPPError):
      await disco.get_info(  # pyright: ignore[reportUnknownMemberType]
        local=True, node=f"http://slixmpp.com/ver/{__version__}#{verstring}"
      )

  async def test_an_empty_derivation_fails_the_wrapper_loudly(self) -> None:
    # The fail-loud gate (_require_verstring): a derivation that produced nothing must surface as a
    # typed error instead of a silently caps-less session (update_caps swallows XMPPError internally).
    with self.assertRaises(XmppClientError):
      _require_verstring(None)
    with self.assertRaises(XmppClientError):
      _require_verstring("")
    _require_verstring("a-valid-verstring=")

  async def test_connect_fails_when_disconnected_during_preparation(self) -> None:
    """The post-preparation ownership guard in connect: a concurrent disconnect completing inside the
    preparation's await points fails the pending connect instead of reporting a session nobody owns
    (class docstring)."""
    server = await self.start_server()
    client = self.client(server)
    entered = asyncio.Event()
    gate = asyncio.Event()
    real_update_caps = XEP_0115.update_caps

    async def gated_update_caps(plugin: XEP_0115, *, broadcast: bool) -> None:
      entered.set()
      # Park inside the preparation's await window until the test's disconnect has fully completed
      # its teardown, so the ownership re-check observes the post-teardown wrapper state.
      await gate.wait()
      await real_update_caps(plugin, broadcast=broadcast)

    # The slixmpp plugin object is the wrapper's declared library seam (AGENTS.md, "Mock hygiene"):
    # the stub only injects a suspension point into the real derivation and then delegates to it,
    # so the guard runs against a genuine preparation over a genuinely connected stream.
    with mock.patch.object(XEP_0115, "update_caps", new=gated_update_caps):
      connect_task = asyncio.create_task(client.connect())
      await asyncio.wait_for(entered.wait(), _WAIT_SECONDS)
      disconnect_task = asyncio.create_task(client.disconnect())
      await asyncio.wait_for(disconnect_task, _WAIT_SECONDS)
      gate.set()
      with self.assertRaises(XmppConnectionError) as caught:
        await connect_task
    self.assertIn("concurrent disconnect", str(caught.exception))
    self.assertFalse(client.is_connected)


class PeerCapsProcessingTest(DiscoTestCase):
  """Peer caps are processed entirely by the library (package docstring): fallback, caching, rejection."""

  async def test_stream_caps_query_waits_for_accepted_binding(self) -> None:
    features = {_DISCO_INFO_NS}
    ver = xep0115_verstring([("client", "bot", "", "server")], features)
    node = "https://server.example/caps"
    server = await self.start_server(
      extra_bind_features=f"<c xmlns='{_CAPS_NS}' hash='sha-1' node='{node}' ver='{ver}'/>"
    )
    exchange = _ScriptedExchange()

    async def scenario(peer: _ScriptedPeer) -> None:
      await exchange.gate.wait()
      query = exchange.record(await peer.take_iq())
      await peer.send(_disco_info_result(query, self.bridge_jid(server), f"{node}#{ver}", "server", features))
      exchange.done.set()

    server.post_bind = scenario  # pyright: ignore[reportAttributeAccessIssue] — configure scripted wire fixture
    client = await self.connect_and_wait(server, exchange)
    self.assertEqual(_parse(exchange.blocks[0]).get("to"), server.domain)
    await wait_for_verstring(self, client, server.domain, ver)

  async def test_unsupported_hash_falls_back_to_a_full_disco_info_query(self) -> None:
    server = await self.start_server()
    exchange = _ScriptedExchange()

    async def scenario(peer: _ScriptedPeer) -> None:
      await exchange.gate.wait()
      # A peer publishing sha-256 caps (outside the library's generation map): the bridge must query
      # the full disco#info (no node) instead of trusting the hash, and must never assign a verstring.
      await peer.send(
        f"<presence from='srv.unit.test' to='{self.bridge_jid(server)}'>"
        f"<c xmlns='{_CAPS_NS}' hash='sha-256' node='https://peer.example/caps' ver='AAAA'/></presence>"
      )
      fallback_get = exchange.record(await peer.take_iq())
      # The peer answers the fallback query, or the library's pending task would wait forever.
      await peer.send(_disco_info_result(fallback_get, self.bridge_jid(server), "", "peer", {_DISCO_INFO_NS}))
      exchange.done.set()

    server.post_bind = scenario  # pyright: ignore[reportAttributeAccessIssue]
    client = await self.connect_and_wait(server, exchange)

    fallback = _parse(exchange.blocks[0])
    self.assertEqual(fallback.get("type"), "get")
    self.assertIsNone(_query(fallback, _DISCO_INFO_NS).get("node"), "the fallback queries the full disco#info")
    # No verification string may ever be assigned for an unsupported hash.
    await wait_for_verstring(self, client, "srv.unit.test", None)
    await asyncio.sleep(_SETTLE_SECONDS)
    await wait_for_verstring(self, client, "srv.unit.test", None)

  async def test_valid_caps_are_cached_and_reused_without_a_second_query(self) -> None:
    server = await self.start_server()
    exchange = _ScriptedExchange()
    peer_features = {_DISCO_INFO_NS, "urn:example:feature"}
    served = xep0115_verstring([("client", "bot", "", "peer-bridge")], peer_features)
    node = "https://peer.example/caps"
    peer_jid = f"peer1@{server.domain}/p1"

    async def scenario(peer: _ScriptedPeer) -> None:
      await exchange.gate.wait()
      presence = (
        f"<presence from='{peer_jid}' to='{self.bridge_jid(server)}'>"
        f"<c xmlns='{_CAPS_NS}' hash='sha-1' node='{node}' ver='{served}'/></presence>"
      )
      # First presence: the bridge fetches node#ver once and validates it against the recomputed hash.
      await peer.send(presence)
      ver_get = exchange.record(await peer.take_iq())
      self.assertIn(f'node="{node}#{served}"', ver_get.decode())
      await peer.send(
        _disco_info_result(ver_get, self.bridge_jid(server), f"{node}#{served}", "peer-bridge", peer_features)
      )
      # Second presence with the same caps: the library's per-verstring cache must serve it without
      # any further query (the per-verstring processing lock also serializes the two presences, so
      # the cache is populated before the second one is evaluated).
      await peer.send(presence)
      quiet = await peer.read_for(_SETTLE_SECONDS)
      self.assertNotIn(b"<iq", quiet)
      exchange.done.set()

    server.post_bind = scenario  # pyright: ignore[reportAttributeAccessIssue]
    client = await self.connect_and_wait(server, exchange)

    # Exactly one node#ver fetch happened, and the verstring was assigned for the peer's JID.
    self.assertEqual(len([block for block in exchange.blocks if b"disco#info" in block]), 1)
    await wait_for_verstring(self, client, peer_jid, served)

  async def test_invalid_caps_verstring_is_rejected_and_requeried(self) -> None:
    server = await self.start_server()
    exchange = _ScriptedExchange()
    peer_features = {_DISCO_INFO_NS, "urn:example:feature"}
    node = "https://peer.example/caps"
    peer_jid = f"peer2@{server.domain}/p2"

    async def scenario(peer: _ScriptedPeer) -> None:
      await exchange.gate.wait()
      presence = (
        f"<presence from='{peer_jid}' to='{self.bridge_jid(server)}'>"
        f"<c xmlns='{_CAPS_NS}' hash='sha-1' node='{node}' ver='{GARBAGE_VERSTRING}'/></presence>"
      )
      # First presence with a verification string that does not match the recomputed hash.
      await peer.send(presence)
      ver_get = exchange.record(await peer.take_iq())
      self.assertIn(f'node="{node}#{GARBAGE_VERSTRING}"', ver_get.decode())
      await peer.send(
        _disco_info_result(
          ver_get, self.bridge_jid(server), f"{node}#{GARBAGE_VERSTRING}", "peer-bridge", peer_features
        )
      )
      # Second presence with the same invalid string: nothing was cached or assigned, so the library
      # must re-query the network rather than trust the rejected data.
      await peer.send(presence)
      ver_get_again = exchange.record(await peer.take_iq())
      self.assertIn(f'node="{node}#{GARBAGE_VERSTRING}"', ver_get_again.decode())
      await peer.send(
        _disco_info_result(
          ver_get_again, self.bridge_jid(server), f"{node}#{GARBAGE_VERSTRING}", "peer-bridge", peer_features
        )
      )
      exchange.done.set()

    server.post_bind = scenario  # pyright: ignore[reportAttributeAccessIssue]
    client = await self.connect_and_wait(server, exchange)

    # Both presences produced a network fetch: rejected caps are never trusted from any cache.
    self.assertEqual(len([block for block in exchange.blocks if b"disco#info" in block]), 2)
    # The rejected verification string is never assigned for the peer's JID.
    await wait_for_verstring(self, client, peer_jid, None)
    await asyncio.sleep(_SETTLE_SECONDS)
    await wait_for_verstring(self, client, peer_jid, None)


if __name__ == "__main__":
  unittest.main()
