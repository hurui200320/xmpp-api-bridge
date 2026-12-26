"""XEP-0199 interoperability, deadlines and keepalive recovery against real Prosody."""

import asyncio
import math
import unittest
from collections.abc import Callable
from dataclasses import dataclass
from typing import cast

from pydantic import SecretStr
from slixmpp import JID, ClientXMPP
from slixmpp.stanza import Iq
from slixmpp.xmlstream import StanzaBase
from slixmpp.xmlstream.handler import Callback
from slixmpp.xmlstream.matcher import StanzaPath

from support.iq import assert_iq_released, registered_client
from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, KeepaliveConfig, XmppConfig
from xmpp_api_bridge.xmpp import (
  SessionEndReason,
  XmppClient,
  XmppClientError,
  XmppConnectionError,
  XmppPingError,
  XmppTimeoutError,
)

from .compose_stack import docker_compose_available
from .tcp_relay import TcpRelay
from .xmpp_server import (
  CA_CERT_PATH,
  DOMAIN,
  HOST,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  connect_peer,
  get_test_server,
)

_WAIT_SECONDS = 10.0
_PING_PATH = "iq@type=get/ping"


@dataclass(frozen=True)
class _PingReply:
  iq_id: str
  sender: str
  recipient: str
  kind: str


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppPingIntegrationTest(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    self.addAsyncCleanup(assert_quiescent, self)
    await get_test_server().ensure_ready()

  async def bridge(self, *, port: int = STARTTLS_PORT, keepalive: KeepaliveConfig | None = None) -> XmppClient:
    user, password = await get_test_server().register_ephemeral_account()
    config = XmppConfig(
      jid=f"{user}@{DOMAIN}/ping-bridge",
      password=SecretStr(password),
      tls_ca_file=str(CA_CERT_PATH),
      host=HOST,
      port=port,
      keepalive=keepalive or KeepaliveConfig(enabled=False),
    )
    bridge = XmppClient(config, inbound_budgets=InboundXmlBudgets())
    self.addAsyncCleanup(bridge.disconnect)
    await bridge.connect(LOGIN_TIMEOUT_SECONDS)
    return bridge

  async def peer(self, *, respond: bool = True) -> ClientXMPP:
    user, password = await get_test_server().register_ephemeral_account()
    peer = await connect_peer(self, f"{user}@{DOMAIN}/ping-peer", password, "xep_0199")
    if not respond:
      self.assertTrue(peer.remove_handler("Ping"))
    return peer

  @staticmethod
  def record_pings(peer: ClientXMPP, respond: Callable[[Iq], None] | None = None) -> asyncio.Queue[Iq]:
    requests: asyncio.Queue[Iq] = asyncio.Queue()

    def on_ping(stanza: StanzaBase) -> None:
      assert isinstance(stanza, Iq)
      requests.put_nowait(stanza)
      if respond is not None:
        respond(stanza)

    peer.register_handler(Callback("Test peer pings", StanzaPath(_PING_PATH), on_ping))
    return requests

  def assert_rtt(self, rtt: float) -> None:
    self.assertTrue(math.isfinite(rtt))
    self.assertGreaterEqual(rtt, 0.0)

  async def test_bidirectional_ping_and_server_ping(self) -> None:
    bridge = await self.bridge()
    peer = await self.peer()
    seen = self.record_pings(peer)
    # Capture callbacks on the actual transport in addition to checking the bridge's typed outcome.
    bridge_wire = registered_client(bridge)
    target = bridge_wire.boundjid.full
    replies: list[_PingReply] = []
    request = peer.make_iq_get(ito=JID(target))
    request.enable("ping")
    request_id = request.xml.attrib["id"]

    def record_reply(stanza: StanzaBase) -> StanzaBase:
      if isinstance(stanza, Iq) and stanza.xml.get("id") == request_id:
        replies.append(_PingReply(request_id, stanza.get_from().full, stanza.get_to().full, stanza.xml.attrib["type"]))
      return stanza

    peer.add_filter("in", record_reply)
    # slixmpp's native Iq.send resolves to the parsed result stanza; its signature is untyped.
    result = await cast("asyncio.Future[Iq]", request.send(timeout=_WAIT_SECONDS))  # pyright: ignore[reportUnknownMemberType]
    self.assertEqual(result.xml.attrib["id"], request_id)
    self.assertEqual(result.xml.attrib["type"], "result")
    self.assert_rtt(await bridge.ping(target=peer.boundjid.full))
    peer_request = await asyncio.wait_for(seen.get(), _WAIT_SECONDS)
    self.assertEqual(peer_request.get_from().full, target)
    self.assertEqual(peer_request.get_to().full, peer.boundjid.full)
    assert_iq_released(self, bridge_wire, peer_request.xml.attrib["id"])
    self.assert_rtt(await bridge.ping())
    self.assertEqual(replies, [_PingReply(request_id, target, peer.boundjid.full, "result")])

  async def test_peer_error_timeout_and_pending_ping_shutdown(self) -> None:
    bridge = await self.bridge()
    peer = await self.peer(respond=False)

    def error_then_silence(iq: Iq) -> None:
      if mode == "error":
        reply = iq.reply()
        reply["error"]["condition"] = "service-unavailable"
        reply.send()  # pyright: ignore[reportUnknownMemberType] — Iq.send is untyped

    mode = "error"
    observed = self.record_pings(peer, error_then_silence)
    with self.assertRaises(XmppPingError) as caught:
      await bridge.ping(target=peer.boundjid.full)
    self.assertEqual(caught.exception.condition, "service-unavailable")
    self.assertEqual(caught.exception.target, peer.boundjid.full)
    observed.get_nowait()

    mode = "silent"
    wire = registered_client(bridge)
    with self.assertRaises(XmppTimeoutError):
      await bridge.ping(timeout_seconds=0.2, target=peer.boundjid.full)
    expired = observed.get_nowait()
    assert_iq_released(self, wire, expired.xml.attrib["id"])
    self.assert_rtt(await bridge.ping())

    async def pending_ping() -> None:
      with self.assertRaises(XmppConnectionError):
        await bridge.ping(timeout_seconds=60.0, target=peer.boundjid.full)

    async with asyncio.TaskGroup() as tasks:
      pending = tasks.create_task(pending_ping())
      request = await asyncio.wait_for(observed.get(), _WAIT_SECONDS)
      late = expired.reply()
      late.send()  # pyright: ignore[reportUnknownMemberType] — Iq.send is untyped
      await asyncio.wait_for(bridge.disconnect(), _WAIT_SECONDS)
      await asyncio.wait_for(pending, _WAIT_SECONDS)
    self.assertIs(await bridge.wait_session_end(), SessionEndReason.SHUTDOWN)
    self.assertFalse(bridge.is_connected)
    assert_iq_released(self, wire, request.xml.attrib["id"])

  async def test_keepalive_timeout_requests_a_fresh_connection(self) -> None:
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self.addAsyncCleanup(relay.close)
    bridge = await self.bridge(port=port, keepalive=KeepaliveConfig(interval_seconds=0.15, timeout_seconds=1.0))
    old = registered_client(bridge)
    first = asyncio.Event()

    def observe_server_pong(stanza: StanzaBase) -> StanzaBase:
      if isinstance(stanza, Iq) and stanza.xml.get("type") == "result":
        first.set()
      return stanza

    old.add_filter("in", observe_server_pong)
    await asyncio.wait_for(first.wait(), _WAIT_SECONDS)
    relay.blackhole_replies(True)
    await asyncio.wait_for(relay.discarded.wait(), _WAIT_SECONDS)
    self.assertIs(await asyncio.wait_for(bridge.wait_session_end(), _WAIT_SECONDS), SessionEndReason.KEEPALIVE_TIMEOUT)
    await asyncio.wait_for(relay.session_closed.wait(), _WAIT_SECONDS)
    self.assertFalse(bridge.is_connected)
    self.assertFalse(old.scheduled_events)
    self.assertEqual(relay.accepted, 1)

    relay.blackhole_replies(False)
    connected = await bridge.connect(LOGIN_TIMEOUT_SECONDS)
    self.assertEqual(connected.bound_jid, old.boundjid.full)
    self.assertIsNot(registered_client(bridge), old)
    self.assertEqual(relay.accepted, 2)
    self.assert_rtt(await bridge.ping())
    peer = await self.peer()
    self.assert_rtt(await bridge.ping(target=peer.boundjid.full))

  async def test_transport_loss_finishes_pending_iq_and_reports_disconnect(self) -> None:
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self.addAsyncCleanup(relay.close)
    bridge = await self.bridge(port=port)
    wire = registered_client(bridge)
    peer = await self.peer(respond=False)
    observed = self.record_pings(peer)

    async def pending_ping() -> None:
      with self.assertRaises(XmppConnectionError):
        await bridge.ping(timeout_seconds=60.0, target=peer.boundjid.full)

    async with asyncio.TaskGroup() as tasks:
      pending = tasks.create_task(pending_ping())
      request = await asyncio.wait_for(observed.get(), _WAIT_SECONDS)
      await relay.close()
      self.assertIs(await asyncio.wait_for(bridge.wait_session_end(), _WAIT_SECONDS), SessionEndReason.DISCONNECTED)
      await asyncio.wait_for(pending, _WAIT_SECONDS)
    self.assertFalse(bridge.is_connected)
    assert_iq_released(self, wire, request.xml.attrib["id"])
    with self.assertRaises(XmppClientError):
      await bridge.ping()

  async def test_missing_peer_returns_server_generated_iq_error(self) -> None:
    bridge = await self.bridge()
    peer = await self.peer()
    missing = f"{peer.boundjid.bare}/unbound-resource"
    with self.assertRaises(XmppPingError) as caught:
      await bridge.ping(target=missing)
    self.assertEqual(caught.exception.target, missing)
    self.assertEqual(caught.exception.condition, "service-unavailable")
    self.assert_rtt(await bridge.ping())
