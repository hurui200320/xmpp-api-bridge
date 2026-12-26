"""Integration tests for the thin XMPP client wrapper against the local Prosody stack.

These are the issue #12 acceptance tests: authenticate and bind over both real c2s transports
(5222/STARTTLS and 5223/Direct TLS) with the generated CA, verify the negotiated resource and the
XMPP ping capability, and reject untrusted/mismatched certificates and invalid authentication
without leaving reconnect tasks behind. The connect settings come from XmppConfig exactly as the
bridge will receive them.

The admission suite (issue #13) adds the ordinary-path confidence the fake-server unit tests cannot
provide: messages relayed by the real server dispatch through the admission layer, and an over-budget
relayed message is answered with the documented stanza error while the stream survives it. Prosody
only ever sends well-formed stanzas, so the attack shapes stay in the unit suite.

Every test uses its own ephemeral account (test isolation rules in AGENTS.md); the negative TLS
tests need no account at all because TLS fails before authentication.
"""

import asyncio
import math
import unittest

from pydantic import SecretStr
from slixmpp import JID, ClientXMPP
from slixmpp.xmlstream.stanzabase import StanzaBase

from support.quiescence import assert_quiescent
from xmpp_api_bridge.config import InboundXmlBudgets, SaslMechanism, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import (
  XmppAuthenticationError,
  XmppClient,
  XmppConnectionError,
  XmppTimeoutError,
  XmppTlsError,
)

from .compose_stack import docker_compose_available
from .tcp_relay import TcpRelay
from .xmpp_server import (
  CA_CERT_PATH,
  DIRECT_TLS_PORT,
  DOMAIN,
  HOST,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  build_ssl_context,
  connect_client,
  disconnect_and_wait,
  get_test_server,
)

_CYCLE_COUNT = 3


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppClientIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """The issue #12 acceptance criteria against the real Prosody test server."""

  async def asyncSetUp(self) -> None:
    self.addAsyncCleanup(assert_quiescent, self)
    await get_test_server().ensure_ready()

  def client(self, xmpp_config: XmppConfig) -> XmppClient:
    client = XmppClient(xmpp_config, inbound_budgets=InboundXmlBudgets())
    self.addAsyncCleanup(client.disconnect)
    return client

  def config(
    self,
    user: str,
    password: SecretStr,
    *,
    tls_mode: TlsMode,
    port: int,
    resource: str | None = None,
    sasl_mechanism: SaslMechanism | None = None,
    trust_test_ca: bool = True,
  ) -> XmppConfig:
    return XmppConfig(
      jid=f"{user}@{DOMAIN}" + (f"/{resource}" if resource is not None else ""),
      password=password,
      tls_mode=tls_mode,
      tls_ca_file=str(CA_CERT_PATH) if trust_test_ca else None,
      host=HOST,
      port=port,
      sasl_mechanism=sasl_mechanism,
    )

  async def test_starttls_connect_bind_and_ping(self) -> None:
    user, password = await get_test_server().register_ephemeral_account()
    client = self.client(
      self.config(user, SecretStr(password), tls_mode=TlsMode.STARTTLS, port=STARTTLS_PORT, resource="it-1")
    )
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertTrue(client.is_connected)
    self.assertEqual(session.bound_jid, f"{user}@{DOMAIN}/it-1")
    self.assertEqual(session.resource, "it-1")
    # The negotiated session must be encrypted; the version names the negotiated TLS protocol.
    self.assertIsNotNone(session.tls_version)
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))
    self.assertGreaterEqual(rtt, 0.0)

  async def test_direct_tls_connect_bind_and_ping(self) -> None:
    user, password = await get_test_server().register_ephemeral_account()
    client = self.client(
      self.config(user, SecretStr(password), tls_mode=TlsMode.DIRECT_TLS, port=DIRECT_TLS_PORT, resource="it-1")
    )
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertTrue(client.is_connected)
    self.assertEqual(session.bound_jid, f"{user}@{DOMAIN}/it-1")
    self.assertIsNotNone(session.tls_version)
    rtt = await client.ping()
    self.assertTrue(math.isfinite(rtt))
    self.assertGreaterEqual(rtt, 0.0)

  async def test_server_assigned_resource(self) -> None:
    user, password = await get_test_server().register_ephemeral_account()
    client = self.client(self.config(user, SecretStr(password), tls_mode=TlsMode.STARTTLS, port=STARTTLS_PORT))
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    # No resource configured: the server assigns one, and the wrapper reports what the server bound.
    self.assertTrue(session.resource)
    self.assertEqual(session.bound_jid, f"{user}@{DOMAIN}/{session.resource}")

  async def test_pinned_sasl_mechanism(self) -> None:
    # The test server advertises SCRAM-SHA-1 (not SHA-256); pinning an advertised mechanism must
    # authenticate with exactly that mechanism.
    user, password = await get_test_server().register_ephemeral_account()
    client = self.client(
      self.config(
        user,
        SecretStr(password),
        tls_mode=TlsMode.STARTTLS,
        port=STARTTLS_PORT,
        resource="it-1",
        sasl_mechanism=SaslMechanism.SCRAM_SHA_1,
      )
    )
    session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertTrue(client.is_connected)
    self.assertEqual(session.resource, "it-1")

  async def test_pinned_mechanism_not_advertised_is_rejected(self) -> None:
    # The test server advertises SCRAM-SHA-1 (not SCRAM-SHA-256), so pinning SCRAM-SHA-256 leaves
    # no usable mechanism. Registering the account isolates the mechanism-availability path from
    # the credential-rejection path: an unregistered account would also fail authentication, but
    # as a rejected credential, which is a different operator-actionable cause.
    user, password = await get_test_server().register_ephemeral_account()
    client = self.client(
      self.config(
        user,
        SecretStr(password),
        tls_mode=TlsMode.STARTTLS,
        port=STARTTLS_PORT,
        sasl_mechanism=SaslMechanism.SCRAM_SHA_256,
      )
    )
    with self.assertRaises(XmppAuthenticationError):
      await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertFalse(client.is_connected)
    # White-box: the failed attempt tore the slixmpp client down completely (AGENTS.md,
    # "Underscore means internal", white-box tests may exercise internals).
    self.assertIsNone(client._client)  # pyright: ignore[reportPrivateUsage]

  async def test_untrusted_certificate_is_rejected_on_both_transports(self) -> None:
    # No tls_ca_file: the system trust store cannot verify the locally generated CA.
    for tls_mode, port in ((TlsMode.STARTTLS, STARTTLS_PORT), (TlsMode.DIRECT_TLS, DIRECT_TLS_PORT)):
      with self.subTest(tls_mode=tls_mode):
        client = self.client(
          self.config("probe", SecretStr("secret"), tls_mode=tls_mode, port=port, trust_test_ca=False)
        )
        with self.assertRaises(XmppTlsError):
          await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
        self.assertFalse(client.is_connected)
        await assert_quiescent(self)

  async def test_certificate_name_mismatch_is_rejected(self) -> None:
    # slixmpp verifies the certificate against the JID domain. On Direct TLS the JID domain is the
    # SNI and verification name, so a domain the certificate does not cover fails the TLS handshake.
    # On the STARTTLS path the server rejects the unknown target domain at stream open
    # (host-unknown) before STARTTLS is even offered, so the typed outcome there is a pre-session
    # stream closure rather than a TLS failure. Both rejections are the documented negative behavior.
    with self.subTest(tls_mode=TlsMode.DIRECT_TLS):
      client = self.client(
        XmppConfig(
          jid="probe@wrong.test",
          password=SecretStr("secret"),
          tls_mode=TlsMode.DIRECT_TLS,
          tls_ca_file=str(CA_CERT_PATH),
          host=HOST,
          port=DIRECT_TLS_PORT,
        )
      )
      with self.assertRaises(XmppTlsError):
        await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
      self.assertFalse(client.is_connected)
      await assert_quiescent(self)
    with self.subTest(tls_mode=TlsMode.STARTTLS):
      client = self.client(
        XmppConfig(
          jid="probe@wrong.test",
          password=SecretStr("secret"),
          tls_mode=TlsMode.STARTTLS,
          tls_ca_file=str(CA_CERT_PATH),
          host=HOST,
          port=STARTTLS_PORT,
        )
      )
      with self.assertRaises(XmppConnectionError):
        await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
      self.assertFalse(client.is_connected)
      await assert_quiescent(self)

  async def test_invalid_authentication_is_rejected_without_leaving_reconnect_tasks(self) -> None:
    user, _ = await get_test_server().register_ephemeral_account()
    client = self.client(
      self.config(user, SecretStr("definitely-not-the-password"), tls_mode=TlsMode.STARTTLS, port=STARTTLS_PORT)
    )
    with self.assertRaises(XmppAuthenticationError):
      await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertFalse(client.is_connected)
    # White-box: the failed attempt tore the slixmpp client down completely, so its retry loop is
    # gone (AGENTS.md, "Underscore means internal", white-box tests may exercise internals).
    self.assertIsNone(client._client)  # pyright: ignore[reportPrivateUsage]
    await assert_quiescent(self)

  async def test_repeated_connect_disconnect_cycles_leak_nothing(self) -> None:
    user, password = await get_test_server().register_ephemeral_account()
    for index in range(_CYCLE_COUNT):
      with self.subTest(cycle=index):
        client = self.client(
          self.config(
            user, SecretStr(password), tls_mode=TlsMode.DIRECT_TLS, port=DIRECT_TLS_PORT, resource=f"cycle-{index}"
          )
        )
        session = await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
        self.assertEqual(session.resource, f"cycle-{index}")
        rtt = await client.ping()
        self.assertGreaterEqual(rtt, 0.0)
        await client.disconnect()
        self.assertFalse(client.is_connected)
        await assert_quiescent(self)

  async def test_startup_deadline_and_shutdown_while_waiting_for_prosody(self) -> None:
    user, password = await get_test_server().register_ephemeral_account()
    relay = TcpRelay(HOST, STARTTLS_PORT)
    port = await relay.start()
    self.addAsyncCleanup(relay.close)
    relay.blackhole_replies(True)
    client = self.client(self.config(user, SecretStr(password), tls_mode=TlsMode.STARTTLS, port=port))

    async def reach_startup_deadline() -> None:
      with self.assertRaises(XmppTimeoutError):
        await client.connect(timeout_seconds=1.0)

    async with asyncio.TaskGroup() as tasks:
      connecting = tasks.create_task(reach_startup_deadline())
      await asyncio.wait_for(relay.discarded.wait(), LOGIN_TIMEOUT_SECONDS)
      await connecting
    await asyncio.wait_for(relay.session_closed.wait(), LOGIN_TIMEOUT_SECONDS)
    self.assertFalse(client.is_connected)

    relay.discarded.clear()
    relay.session_closed.clear()

    async def connect_until_shutdown() -> None:
      with self.assertRaises(XmppConnectionError):
        await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)

    async with asyncio.TaskGroup() as tasks:
      connecting = tasks.create_task(connect_until_shutdown())
      await asyncio.wait_for(relay.discarded.wait(), LOGIN_TIMEOUT_SECONDS)
      await client.disconnect()
      await connecting
    await asyncio.wait_for(relay.session_closed.wait(), LOGIN_TIMEOUT_SECONDS)
    self.assertFalse(client.is_connected)

    relay.blackhole_replies(False)
    await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertGreaterEqual(await client.ping(), 0.0)


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppAdmissionIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """The admission layer against the real Prosody stack (issue #13 integration scope)."""

  # A budget well above any legitimate test stanza but far below Prosody's relay tolerance, so the
  # oversized scenario stays comfortably clear of server-side caps on both sides.
  _BUDGET = InboundXmlBudgets(max_stanza_bytes=8192, max_depth=32, max_attributes=128, max_extensions=128)
  _RELAY_WAIT_SECONDS = 10.0

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    self._peer: ClientXMPP | None = None
    await get_test_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    if self._peer is not None:
      await disconnect_and_wait(self._peer)
    await assert_quiescent(self)

  def config(self, user: str, password: str, resource: str) -> XmppConfig:
    return XmppConfig(
      jid=f"{user}@{DOMAIN}/{resource}",
      password=SecretStr(password),
      tls_mode=TlsMode.STARTTLS,
      tls_ca_file=str(CA_CERT_PATH),
      host=HOST,
      port=STARTTLS_PORT,
    )

  async def connect_bridge(self, user: str, password: str, resource: str) -> XmppClient:
    self._client = XmppClient(self.config(user, password, resource), inbound_budgets=self._BUDGET)
    await self._client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    return self._client

  async def connect_peer(self, user: str, password: str) -> ClientXMPP:
    peer = ClientXMPP(f"{user}@{DOMAIN}", password, ssl_context=build_ssl_context())
    peer.enable_starttls = True
    peer.enable_direct_tls = False
    ready = asyncio.Event()

    def on_session_start(_event: object) -> None:
      ready.set()

    peer.add_event_handler("session_start", on_session_start)
    connect_client(peer, STARTTLS_PORT)
    await asyncio.wait_for(ready.wait(), LOGIN_TIMEOUT_SECONDS)
    self._peer = peer
    return peer

  async def test_relayed_message_dispatches_through_admission(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    bridge = await self.connect_bridge(bridge_user, bridge_password, "admission-it")
    peer = await self.connect_peer(peer_user, peer_password)

    dispatched: list[str] = []
    got = asyncio.Event()

    def record(stanza: StanzaBase) -> None:
      dispatched.append(str(stanza["body"]))
      got.set()

    assert bridge._client is not None  # pyright: ignore[reportPrivateUsage]
    bridge._client.add_event_handler("message", record)  # pyright: ignore[reportPrivateUsage]
    peer.send_message(mto=JID(f"{bridge_user}@{DOMAIN}/admission-it"), mbody="relay & relay", mtype="chat")
    await asyncio.wait_for(got.wait(), self._RELAY_WAIT_SECONDS)
    # The relayed stanza passed admission untouched, including the predefined entity.
    self.assertEqual(dispatched, ["relay & relay"])

  async def test_oversized_relayed_message_is_replied_and_the_stream_continues(self) -> None:
    server = get_test_server()
    bridge_user, bridge_password = await server.register_ephemeral_account()
    peer_user, peer_password = await server.register_ephemeral_account()
    bridge = await self.connect_bridge(bridge_user, bridge_password, "admission-it")
    peer = await self.connect_peer(peer_user, peer_password)
    bridge_jid = f"{bridge_user}@{DOMAIN}/admission-it"

    bridge_dispatched: list[str] = []
    bridge_got = asyncio.Event()

    def bridge_record(stanza: StanzaBase) -> None:
      bridge_dispatched.append(str(stanza["body"]))
      bridge_got.set()

    assert bridge._client is not None  # pyright: ignore[reportPrivateUsage]
    bridge._client.add_event_handler("message", bridge_record)  # pyright: ignore[reportPrivateUsage]

    peer_received: list[str] = []
    peer_got = asyncio.Event()

    def peer_record(stanza: StanzaBase) -> None:
      peer_received.append(f"{stanza['type']}:{stanza['error']['condition']}")
      peer_got.set()

    # slixmpp dispatches error-type messages under the message_error event name, not message.
    peer.add_event_handler("message", peer_record)
    peer.add_event_handler("message_error", peer_record)

    # The relayed body exceeds the bridge's configured stanza budget (8 KiB) but stays inside the
    # parse allowance (2x), so Prosody relays it and the bridge answers the documented
    # resource-constraint stanza error instead of abandoning framing.
    peer.send_message(mto=JID(bridge_jid), mbody="y" * 12000, mtype="chat")
    await asyncio.wait_for(peer_got.wait(), self._RELAY_WAIT_SECONDS)
    self.assertEqual(peer_received, ["error:resource-constraint"])
    self.assertEqual(bridge_dispatched, [])

    # The stream survived the rejection: a normal relayed message still dispatches.
    peer.send_message(mto=JID(bridge_jid), mbody="still here", mtype="chat")
    await asyncio.wait_for(bridge_got.wait(), self._RELAY_WAIT_SECONDS)
    self.assertEqual(bridge_dispatched, ["still here"])


if __name__ == "__main__":
  unittest.main()
