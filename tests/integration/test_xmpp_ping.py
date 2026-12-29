"""Integration tests for XEP-0199 ping and keepalive against the real Prosody stack (issue #15).

These tests exercise what the scripted fake server cannot: real server-generated ping answers and
IQ error replies (routing a ping to a nonexistent entity), inbound pings from an independent peer
answered by the bridge's xep_0199 responder inside the stream, and the keepalive recovery against a
real broker-backed server through an impairing relay — a blackholed reply path (the half-open class)
and an abruptly closed relayed transport (the connection-loss class) must both re-establish the
session on the same client without any owner-driven connect, and report the transitions.

Every test registers its own ephemeral accounts (test isolation rules in AGENTS.md); the relay is
transparent for TLS, so the bridge's certificate validation sees Prosody's real certificate.
"""

import asyncio
import math
import unittest
from collections.abc import Awaitable, Callable

from pydantic import SecretStr
from slixmpp import JID, ClientXMPP
from slixmpp.plugins.xep_0199 import XEP_0199

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, KeepaliveConfig, TlsMode, XmppConfig
from xmpp_api_bridge.events import ConnectionState
from xmpp_api_bridge.xmpp import XmppClient, XmppPingError, XmppTimeoutError
from xmpp_api_bridge.xmpp.values import StreamTransition

from .compose_stack import docker_compose_available
from .tcp_relay import TcpRelay
from .xmpp_server import (
  CA_CERT_PATH,
  DOMAIN,
  HOST,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  build_ssl_context,
  caps_verstring_for_current_jid,
  connect_client,
  disconnect_and_wait,
  get_test_server,
  settle_server_caps_verification,
)

# Shortened cadence for the recovery scenarios: one probe misses its deadline roughly half a second
# after connect returns, and the re-established session answers every later probe.
_RECOVERY_CADENCE = KeepaliveConfig(interval_seconds=0.3, timeout_seconds=0.1)


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppPingIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """The issue #15 acceptance criteria against the real Prosody test server."""

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._peers: list[ClientXMPP] = []
    self._relays: list[TcpRelay] = []
    self.transitions: list[StreamTransition] = []
    await get_test_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    for peer in self._peers:
      await disconnect_and_wait(peer)
    for relay in self._relays:
      await relay.close()
    await assert_quiescent(self)

  def connect_bridge(
    self,
    user: str,
    password: str,
    *,
    port: int = STARTTLS_PORT,
    keepalive: KeepaliveConfig | None = None,
    on_transition: Callable[[StreamTransition], None] | None = None,
  ) -> XmppClient:
    config = XmppConfig(
      jid=f"{user}@{DOMAIN}",
      password=SecretStr(password),
      tls_mode=TlsMode.STARTTLS,
      tls_ca_file=str(CA_CERT_PATH),
      host=HOST,
      port=port,
      keepalive=keepalive if keepalive is not None else KeepaliveConfig(),
    )
    self._client = XmppClient(config, inbound_budgets=InboundXmlBudgets(), on_stream_transition=on_transition)
    return self._client

  async def connect_peer(self, user: str, password: str) -> ClientXMPP:
    """An independent real slixmpp client with the ping plugin: the counterpart, never the bridge stack."""
    peer = ClientXMPP(f"{user}@{DOMAIN}", password, ssl_context=build_ssl_context())
    peer.enable_starttls = True
    peer.enable_direct_tls = False
    peer.register_plugin("xep_0199")  # pyright: ignore[reportUnknownMemberType]
    ready = asyncio.Event()

    def on_session_start(_event: object) -> None:
      ready.set()

    peer.add_event_handler("session_start", on_session_start)
    connect_client(peer, STARTTLS_PORT)
    await asyncio.wait_for(ready.wait(), LOGIN_TIMEOUT_SECONDS)
    self._peers.append(peer)
    return peer

  def peer_ping_plugin(self, peer: ClientXMPP) -> XEP_0199:
    return peer.plugin["xep_0199"]

  async def wait_until(
    self,
    predicate: Callable[[], bool | Awaitable[bool]],
    timeout_seconds: float = 10.0,
    message: str = "condition never held",
  ) -> None:
    """Poll an observation until it holds; a deadline miss fails the test deterministically."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    while True:
      result = predicate()
      if isinstance(result, Awaitable):
        result = await result
      if result:
        return
      if loop.time() >= deadline:
        self.fail(f"{message} within {timeout_seconds:g}s")
      await asyncio.sleep(0.01)

  async def test_bridge_ping_server_round_trip(self) -> None:
    user, password = await get_test_server().register_ephemeral_account()
    client = self.connect_bridge(user, password)
    await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))
    self.assertGreaterEqual(rtt, 0.0)

  async def test_bridge_pings_a_real_peer_full_jid(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    client = self.connect_bridge(bridge_user, bridge_password)
    await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    peer = await self.connect_peer(peer_user, peer_password)
    # The peer's xep_0199 responder answers the routed ping get; the full JID targets its exact
    # session, whose responsiveness is what the round trip measures.
    rtt = await client.ping(target=str(peer.boundjid))
    self.assertTrue(math.isfinite(rtt))
    self.assertGreaterEqual(rtt, 0.0)

  async def test_peer_pings_the_bridge_inside_the_stream(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    client = self.connect_bridge(bridge_user, bridge_password)
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    peer = await self.connect_peer(peer_user, peer_password)
    # The bridge's registered xep_0199 handler answers inside the stream; no NATS event or bridge
    # handler is involved in this protocol exchange.
    result = await self.peer_ping_plugin(peer).send_ping(JID(session.bound_jid), timeout=10.0)  # pyright: ignore[reportUnknownMemberType]
    self.assertEqual(result["type"], "result")

  async def test_ping_to_a_nonexistent_peer_maps_to_ping_error(self) -> None:
    user, password = await get_test_server().register_ephemeral_account()
    client = self.connect_bridge(user, password)
    await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    # A full JID with no session behind it: the server generates the IQ error reply itself.
    target = f"nobody-{user}@{DOMAIN}/absent-resource"
    with self.assertRaises(XmppPingError) as caught:
      await client.ping(target=target)
    self.assertEqual(caught.exception.target, target)
    self.assertEqual(caught.exception.condition, "service-unavailable")

  async def test_keepalive_timeout_recovers_through_a_relay(self) -> None:
    # The blackholed reply path is the half-open class: the bridge's ping reaches Prosody, the
    # answer never comes back, and the deadline miss must drive the same-client recovery. The
    # transition callback re-enables forwarding the moment the loss is reported — synchronously
    # before slixmpp's reconnect handler establishes the new session — so the recovered stream's
    # handshake flows normally and Prosody's answers arrive again.
    # Stream management (issue #16): the half-open teardown aborts the transport without the
    # closing stream tag (keepalive.py), so mod_smacks keeps the session hibernated and the
    # recovery's <resume> succeeds — the reported state is RESUMED, like the abrupt-loss class.
    server = get_test_server()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    bridge_user, bridge_password = await server.register_ephemeral_account()

    def record(transition: StreamTransition) -> None:
      self.transitions.append(transition)
      if transition.state is ConnectionState.DISCONNECTED:
        relay.blackhole_replies(False)

    client = self.connect_bridge(
      bridge_user, bridge_password, port=port, keepalive=_RECOVERY_CADENCE, on_transition=record
    )
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    relay.blackhole_replies(True)
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    # The relay accepted the recovery's new connection without any owner-driven connect, and the
    # wrapper stayed connected throughout.
    self.assertGreaterEqual(relay.accepted, 2)
    self.assertTrue(client.is_connected)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RESUMED],
    )
    lost, back = self.transitions
    self.assertTrue(lost.recovery_scheduled)
    self.assertIsNotNone(lost.reason)
    self.assertIsNotNone(back.session)
    # The resumed stream is the same logical stream: the bound identity Prosody assigned on the
    # first establishment is retained, not replaced with a fresh random resource, and so is the
    # logical stream's epoch.
    if back.session is not None:
      self.assertEqual(back.session.bound_jid, session.bound_jid)
      self.assertEqual(back.session.stream_epoch, session.stream_epoch)
    # The recovery re-ran the discovery preparation for the server-assigned resource: the caps
    # verification string is assigned to the new bound JID again.
    self.assertIsNotNone(await caps_verstring_for_current_jid(client))
    # The recovered session answers pings again: the reply path is re-enabled and the stream works.
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))

  async def test_relayed_transport_loss_recovers(self) -> None:
    # An abrupt relay-side close with no stream footer is the connection-loss class; the recovery
    # must re-establish through the same relay (the listener never closes) and report both
    # transitions. The default keepalive cadence keeps probing and never fires during this test.
    # Stream management (issue #16): the abrupt EOF hibernates the SM session server-side and the
    # recovery resumes it, so the reported state is RESUMED, not a fresh re-establishment.
    server = get_test_server()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    bridge_user, bridge_password = await server.register_ephemeral_account()
    client = self.connect_bridge(bridge_user, bridge_password, port=port, on_transition=self.transitions.append)
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    relay.abort_sessions()
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    self.assertGreaterEqual(relay.accepted, 2)
    self.assertTrue(client.is_connected)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RESUMED],
    )
    lost, back = self.transitions
    self.assertTrue(lost.recovery_scheduled)
    self.assertIsNotNone(back.session)
    # The resumed stream is the same logical stream: the bound resource Prosody assigned on the
    # first establishment is retained, not replaced with a fresh random one.
    if back.session is not None:
      self.assertEqual(back.session.bound_jid, session.bound_jid)
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))

  async def test_relayed_transport_loss_recovers_with_keepalive_disabled(self) -> None:
    # docs/00-Intro.md: disabling keepalive leaves transport-loss recovery in place. The relay's
    # abrupt close is the connection-loss class; the disconnected handler re-establishes on the same
    # client with no probe loop involved, and the recovered session answers pings again. With
    # stream management (issue #16) the abrupt EOF hibernates the SM session server-side, so the
    # recovery resumes it instead of re-establishing a fresh stream.
    server = get_test_server()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    bridge_user, bridge_password = await server.register_ephemeral_account()
    client = self.connect_bridge(
      bridge_user,
      bridge_password,
      port=port,
      keepalive=KeepaliveConfig(enabled=False),
      on_transition=self.transitions.append,
    )
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    relay.abort_sessions()
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    self.assertGreaterEqual(relay.accepted, 2)
    self.assertTrue(client.is_connected)
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RESUMED],
    )
    lost, back = self.transitions
    self.assertTrue(lost.recovery_scheduled)
    self.assertIsNotNone(back.session)
    # The resumed stream is the same logical stream: the bound resource Prosody assigned on the
    # first establishment is retained, not replaced with a fresh random one.
    if back.session is not None:
      self.assertEqual(back.session.bound_jid, session.bound_jid)
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))

  async def test_faulty_transition_receiver_does_not_break_recovery(self) -> None:
    # The typed receiver is the composition's fresh-stream bootstrap trigger; a faulty one must
    # not break slixmpp's event dispatch nor the recovery machinery (keepalive.py): every report
    # failure is logged, and the re-established session still comes up and answers pings.
    server = get_test_server()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    bridge_user, bridge_password = await server.register_ephemeral_account()

    def broken_receiver(transition: StreamTransition) -> None:
      self.transitions.append(transition)
      if transition.state is ConnectionState.DISCONNECTED:
        relay.blackhole_replies(False)
      raise RuntimeError("receiver is broken")

    client = self.connect_bridge(
      bridge_user, bridge_password, port=port, keepalive=_RECOVERY_CADENCE, on_transition=broken_receiver
    )
    await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    relay.blackhole_replies(True)
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="ERROR") as logs:
      await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    self.assertTrue(any("stream transition receiver failed" in line for line in logs.output))
    self.assertTrue(client.is_connected)
    # The half-open teardown aborts without the closing stream tag (keepalive.py), so the
    # server-side SM session survives and the recovery resumes (issue #16).
    self.assertEqual(
      [transition.state for transition in self.transitions],
      [ConnectionState.DISCONNECTED, ConnectionState.RESUMED],
    )
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))

  async def test_probes_during_a_backoff_recovery_find_no_stream(self) -> None:
    # A recovery whose TCP path is gone (the relay refuses new connections) leaves slixmpp's
    # attempt loop in its rescheduled backoff with no transport at all: the probe loop keeps its
    # cadence, every probe finds no stream, and no recovery request is stacked onto the one the
    # disconnected handler already started. Reopening the listener lets the pending backoff land
    # the resumed session, which answers probes again. The pause stays well under slixmpp's first
    # backoff step (3s: the first attempt raises the wait counter to 1 and the reschedule computes
    # 1*2+1), so the recovery's landing attempt comes ~3s after the loss — inside the stack's
    # hibernation window (smacks_hibernation_seconds(), read from tests/xmpp_server/prosody.cfg.lua)
    # — where the server-side SM session is still alive and the resumption succeeds (issue #16). A
    # longer pause would push the landing attempt onto the later backoff steps, against the hibernation deadline.
    server = get_test_server()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    bridge_user, bridge_password = await server.register_ephemeral_account()
    client = self.connect_bridge(
      bridge_user,
      bridge_password,
      port=port,
      keepalive=KeepaliveConfig(interval_seconds=0.1, timeout_seconds=0.05),
      on_transition=self.transitions.append,
    )
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    # Pause the listener before killing the live stream, so the recovery attempt cannot sneak an
    # accept in: the port refuses from the first attempt on.
    relay.pause_accepting()
    relay.abort_sessions()
    with self.assertLogs("xmpp_api_bridge.xmpp.keepalive", level="DEBUG") as logs:
      await self.wait_until(
        lambda: any(transition.state is ConnectionState.DISCONNECTED for transition in self.transitions),
        message="the loss transition",
      )
      # A probe cadence (0.1s) of pause still logs several no-stream probes while the recovery's
      # connection attempts back off.
      await asyncio.sleep(0.3)
    self.assertTrue(any("found no stream" in line for line in logs.output))
    await relay.resume_accepting()
    await self.wait_until(lambda: len(self.transitions) >= 2, message="the recovery transition pair")
    self.assertGreaterEqual(relay.accepted, 2)
    self.assertTrue(client.is_connected)
    # The landing attempt targets the hibernation window (see the pause above), but under load it
    # can land past the server-side SM session's expiry, where the recovery re-establishes a fresh
    # stream instead of resuming. Both outcomes are correct recovery behavior (docs/10), so the
    # assertion accepts either and pins the retained-resource rule only on the resumed one.
    self.assertIn(
      self.transitions[1].state,
      (ConnectionState.RESUMED, ConnectionState.RECONNECTED_FRESH),
      msg="the recovery neither resumed nor re-established",
    )
    lost, back = self.transitions
    self.assertTrue(lost.recovery_scheduled)
    self.assertIsNotNone(back.session)
    if back.state is ConnectionState.RESUMED and back.session is not None:
      # The resumed stream is the same logical stream: the bound resource Prosody assigned on the
      # first establishment is retained, not replaced with a fresh random one.
      self.assertEqual(back.session.bound_jid, session.bound_jid)
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))

  async def test_disconnect_during_a_pending_ping_ends_it_with_a_typed_error(self) -> None:
    server = get_test_server()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self._relays.append(relay)
    bridge_user, bridge_password = await server.register_ephemeral_account()
    client = self.connect_bridge(bridge_user, bridge_password, port=port, keepalive=KeepaliveConfig(enabled=False))
    await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    await settle_server_caps_verification(client)
    # Blackhole the reply path so the explicit ping cannot complete, then tear the session down
    # while it is pending: the wrapper's teardown never abandons tasks, and the pending request
    # resolves through the library's deadline housekeeping with the typed timeout.
    relay.blackhole_replies(True)
    ping_task = asyncio.create_task(client.ping(timeout_seconds=2.0))
    await asyncio.sleep(0.2)
    await client.disconnect()
    with self.assertRaises(XmppTimeoutError):
      await asyncio.wait_for(ping_task, timeout=5.0)

  async def test_keepalive_disabled_bridge_stays_connected_without_transitions(self) -> None:
    # Disabling the probes leaves inbound pings, manual pings, and transport-loss recovery in
    # place (docs/00-Intro.md); a quiet real session produces no transition reports at all.
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    client = self.connect_bridge(bridge_user, bridge_password, keepalive=KeepaliveConfig(enabled=False))
    await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))
    await asyncio.sleep(1.0)
    self.assertTrue(client.is_connected)
    self.assertEqual(self.transitions, [])


if __name__ == "__main__":
  unittest.main()
