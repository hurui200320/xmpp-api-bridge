"""Drive the real XEP-0199 plugin and session lifecycle against an in-process socket peer."""

import asyncio
import math
import unittest
from xml.etree.ElementTree import Element, fromstring

from pydantic import SecretStr
from slixmpp import ClientXMPP

from support.iq import assert_iq_released, registered_client
from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, KeepaliveConfig, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import (
  SessionEndReason,
  XmppClient,
  XmppClientError,
  XmppConnectionError,
  XmppTimeoutError,
)

from .fake_xmpp_server import FakeXmppServer, _ScriptedPeer  # pyright: ignore[reportPrivateUsage] — scripted wire fixture

_WAIT_SECONDS = 3.0
_PEER = "peer@srv.unit.test/Desk"
_PING_TAG = "{urn:xmpp:ping}ping"


class XmppPingTest(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    self.peers: asyncio.Queue[_ScriptedPeer] = asyncio.Queue()
    self.release_peer = asyncio.Event()
    self.server = FakeXmppServer(post_bind=self._record_peer, blanket_iq_results=False)
    await self.server.start()
    self.addAsyncCleanup(self._close_server)

  async def _record_peer(self, peer: _ScriptedPeer) -> None:
    self.peers.put_nowait(peer)
    await self.release_peer.wait()

  async def _close_server(self) -> None:
    self.release_peer.set()
    await self.server.close()
    await assert_quiescent(self)

  async def _disconnect_bridge(self, client: XmppClient) -> None:
    # The ordinary fake-server loop reads the footer once the scripted test stops owning the socket.
    self.release_peer.set()
    await client.disconnect()

  def bridge(self, keepalive: KeepaliveConfig | None = None) -> XmppClient:
    config = XmppConfig(
      jid=f"probe@{self.server.domain}/bridge",
      password=SecretStr("secret-pw"),
      tls_mode=TlsMode.DISABLED,
      host=self.server.host,
      port=self.server.port,
      keepalive=keepalive or KeepaliveConfig(enabled=False),
    )
    client = XmppClient(config, inbound_budgets=InboundXmlBudgets())
    self.addAsyncCleanup(self._disconnect_bridge, client)
    return client

  async def peer(self) -> _ScriptedPeer:
    return await asyncio.wait_for(self.peers.get(), _WAIT_SECONDS)

  async def take_ping(self, peer: _ScriptedPeer, target: str) -> Element:
    iq = fromstring(await asyncio.wait_for(peer.take_iq(), _WAIT_SECONDS))
    self.assertEqual((iq.get("type"), iq.get("to")), ("get", target))
    self.assertIsNotNone(iq.find(_PING_TAG))
    self.assertTrue(iq.get("id"))
    return iq

  def assert_released(self, slix: ClientXMPP, iq: Element) -> None:
    assert_iq_released(self, slix, iq.attrib["id"])

  async def test_concurrent_pings_only_settle_with_their_own_valid_reply(self) -> None:
    bridge = self.bridge()
    session = await bridge.connect()
    peer = await self.peer()
    observer = registered_client(bridge)
    async with asyncio.TaskGroup() as tasks:
      first = tasks.create_task(bridge.ping(target=_PEER))
      peer_iq = await self.take_ping(peer, _PEER)
      peer_id = peer_iq.attrib["id"]
      second = tasks.create_task(bridge.ping())
      server_iq = await self.take_ping(peer, self.server.domain)
      server_id = server_iq.attrib["id"]
      self.assertNotEqual(peer_id, server_id)
      await peer.send(
        f"<message id='{peer_id}' from='{_PEER}'><body>Same ID, different stanza</body></message>"
        f"<iq id='{peer_id}' type='get' from='{_PEER}'><ping xmlns='urn:xmpp:ping'/></iq>"
        f"<iq id='{peer_id}' type='result' from='peer@{self.server.domain}/desk'/>"
        f"<iq id='{peer_id}' type='result' from='peer@{self.server.domain}'/>"
        f"<iq id='{peer_id}' type='result'/>"
        f"<iq id='{peer_id}' type='result' from='{_PEER}' to='other@{self.server.domain}'/>"
        f"<iq id='{peer_id}' type='error' from='{_PEER}'><error type='cancel'/></iq>"
        f"<iq id='{server_id}' type='result' to='{session.bound_jid}'/>"
      )
      # The same-ID inbound request is independently answered; the outbound peer ping remains pending.
      response = fromstring(await asyncio.wait_for(peer.take_iq(), _WAIT_SECONDS))
      self.assertEqual((response.get("id"), response.get("type"), response.get("to")), (peer_id, "result", _PEER))
      self.assertTrue(math.isfinite(await asyncio.wait_for(second, _WAIT_SECONDS)))
      self.assertFalse(first.done())
      reply = f"<iq id='{peer_id}' type='result' from='{_PEER}' to='{session.bound_jid}'/>"
      await peer.send(reply + reply)
      self.assertTrue(math.isfinite(await asyncio.wait_for(first, _WAIT_SECONDS)))
    self.assert_released(observer, peer_iq)
    self.assert_released(observer, server_iq)
    self.assertNotIn(b"<iq", await peer.read_for(0.05))

  async def test_cancelled_and_timed_out_requests_leave_no_callback(self) -> None:
    bridge = self.bridge()
    await bridge.connect()
    peer = await self.peer()
    observer = registered_client(bridge)

    async with asyncio.TaskGroup() as tasks:
      cancelled = tasks.create_task(bridge.ping(20.0, target=_PEER))
      cancelled_iq = await self.take_ping(peer, _PEER)
      cancelled.cancel()
      with self.assertRaises(asyncio.CancelledError):
        await cancelled
      self.assert_released(observer, cancelled_iq)

      async def expire() -> None:
        with self.assertRaises(XmppTimeoutError):
          await bridge.ping(0.1, target=_PEER)

      timed_out = tasks.create_task(expire())
      expired_iq = await self.take_ping(peer, _PEER)
      await timed_out
      self.assert_released(observer, expired_iq)
      subsequent = tasks.create_task(bridge.ping(target=_PEER))
      new_iq = await self.take_ping(peer, _PEER)
      ids = {request.attrib["id"] for request in (cancelled_iq, expired_iq, new_iq)}
      self.assertEqual(len(ids), 3)
      await peer.send(
        f"<iq id='{cancelled_iq.attrib['id']}' type='result' from='{_PEER}'/>"
        f"<iq id='{expired_iq.attrib['id']}' type='result' from='{_PEER}'/>"
        f"<iq id='barrier' type='get' from='{_PEER}'><ping xmlns='urn:xmpp:ping'/></iq>"
      )
      self.assertEqual(fromstring(await asyncio.wait_for(peer.take_iq(), _WAIT_SECONDS)).get("id"), "barrier")
      self.assertFalse(subsequent.done())
      await peer.send(f"<iq id='{new_iq.attrib['id']}' type='result' from='{_PEER}'/>")
      await asyncio.wait_for(subsequent, _WAIT_SECONDS)

  async def test_peer_target_and_deadline_validation(self) -> None:
    bridge = self.bridge()
    with self.assertRaises(XmppClientError):
      await bridge.wait_session_end()
    await bridge.connect()
    for target in ("@invalid", "", f"peer@{self.server.domain}", self.server.domain):
      with self.subTest(target=target), self.assertRaises(XmppClientError):
        await bridge.ping(target=target)
    for timeout in (0.0, -1.0, math.nan, math.inf, -math.inf):
      with self.subTest(timeout=timeout), self.assertRaises(ValueError):
        await bridge.ping(timeout)

  async def test_server_drop_fails_pending_ping_and_notifies_all_waiters(self) -> None:
    bridge = self.bridge()
    await bridge.connect()
    peer = await self.peer()
    observer = registered_client(bridge)
    async with asyncio.TaskGroup() as tasks:

      async def ping_until_disconnect() -> None:
        with self.assertRaises(XmppConnectionError):
          await bridge.ping(20.0, target=_PEER)

      waiting_ping = tasks.create_task(ping_until_disconnect())
      request = await self.take_ping(peer, _PEER)
      cancelled = tasks.create_task(bridge.wait_session_end())
      survivor = tasks.create_task(bridge.wait_session_end())
      await asyncio.sleep(0)  # Both waiters are now suspended on the session-end notification.
      cancelled.cancel()
      with self.assertRaises(asyncio.CancelledError):
        await cancelled
      peer.writer.close()
      self.assertIs(await asyncio.wait_for(survivor, _WAIT_SECONDS), SessionEndReason.DISCONNECTED)
      await asyncio.wait_for(waiting_ping, _WAIT_SECONDS)
    self.assertFalse(bridge.is_connected)
    self.assert_released(observer, request)
    self.assertIs(await bridge.wait_session_end(), SessionEndReason.DISCONNECTED)

  async def test_keepalive_does_not_overlap_and_an_iq_error_keeps_the_session(self) -> None:
    bridge = self.bridge(KeepaliveConfig(interval_seconds=0.03, timeout_seconds=1.0))
    await bridge.connect()
    peer = await self.peer()
    observer = registered_client(bridge)
    first = await self.take_ping(peer, self.server.domain)
    self.assertNotIn(b"<iq", await peer.read_for(0.12))
    await peer.send(
      f"<iq id='{first.attrib['id']}' type='error'><error type='cancel'>"
      "<service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>"
    )
    second = await self.take_ping(peer, self.server.domain)
    await peer.send(f"<iq id='{second.attrib['id']}' type='result'/>")
    third = await self.take_ping(peer, self.server.domain)
    self.assertTrue(bridge.is_connected)
    session = bridge._session  # pyright: ignore[reportPrivateUsage] — verify the scheduled task retires at shutdown
    assert session is not None and session.keepalive is not None
    await self._disconnect_bridge(bridge)
    self.assertTrue(session.keepalive.done())
    self.assertIs(await bridge.wait_session_end(), SessionEndReason.SHUTDOWN)
    for request in (first, second, third):
      self.assert_released(observer, request)

  async def test_disabled_keepalive_still_answers_inbound_pings(self) -> None:
    bridge = self.bridge(KeepaliveConfig(enabled=False, interval_seconds=0.02, timeout_seconds=0.05))
    await bridge.connect()
    peer = await self.peer()
    await peer.send(f"<iq id='ping-when-disabled' type='get' from='{_PEER}'><ping xmlns='urn:xmpp:ping'/></iq>")
    response = fromstring(await asyncio.wait_for(peer.take_iq(), _WAIT_SECONDS))
    self.assertEqual((response.get("id"), response.get("type")), ("ping-when-disabled", "result"))
    self.assertNotIn(b"<iq", await peer.read_for(0.10))
    self.assertTrue(bridge.is_connected)

  async def test_cancelling_disconnect_waiter_leaves_one_teardown_in_progress(self) -> None:
    bridge = self.bridge(KeepaliveConfig(interval_seconds=0.03, timeout_seconds=0.25))
    await bridge.connect()
    peer = await self.peer()
    wire = registered_client(bridge)
    request = await self.take_ping(peer, self.server.domain)
    async with asyncio.TaskGroup() as tasks:
      shutdown = tasks.create_task(bridge.disconnect())
      await asyncio.sleep(0)  # The caller starts teardown and reaches its shielded wait.
      self.assertFalse(bridge.is_connected)
      shutdown.cancel()
      with self.assertRaises(asyncio.CancelledError):
        await shutdown
      self.release_peer.set()
      await bridge.disconnect()  # Joins the same teardown.
    self.assertIs(await bridge.wait_session_end(), SessionEndReason.SHUTDOWN)
    self.assert_released(wire, request)

  async def test_keepalive_timeout_closes_the_stream_before_reconnecting(self) -> None:
    bridge = self.bridge(KeepaliveConfig(interval_seconds=0.03, timeout_seconds=0.10))
    old_session = await bridge.connect()
    observer = registered_client(bridge)
    peer = await self.peer()
    unanswered = await self.take_ping(peer, self.server.domain)
    self.assertIs(await asyncio.wait_for(bridge.wait_session_end(), _WAIT_SECONDS), SessionEndReason.KEEPALIVE_TIMEOUT)
    self.assertIsNone(observer.transport)
    self.assert_released(observer, unanswered)
    self.assertFalse(bridge.is_connected)
    self.assertEqual(await bridge.connect(), old_session)
    self.assertIsNot(registered_client(bridge), observer)
    new_peer = await self.peer()
    fresh = await self.take_ping(new_peer, self.server.domain)
    await new_peer.send(f"<iq id='{fresh.attrib['id']}' type='result'/>")
    await self.take_ping(new_peer, self.server.domain)  # The first new probe settled and scheduled another.
