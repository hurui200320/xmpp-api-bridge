"""Integration tests for the thin XMPP client wrapper against the local Prosody stack.

These are the issue #12 acceptance tests: authenticate and bind over both real c2s transports
(5222/STARTTLS and 5223/Direct TLS) with the generated CA, verify the negotiated resource and the
XMPP ping capability, and reject untrusted/mismatched certificates and invalid authentication
without leaving reconnect tasks behind. The connect settings come from XmppConfig exactly as the
bridge will receive them.

Every test uses its own ephemeral account (test isolation rules in AGENTS.md); the negative TLS
tests need no account at all because TLS fails before authentication.
"""

import asyncio
import unittest

from pydantic import SecretStr

from xmpp_api_bridge.config import SaslMechanism, TlsMode, XmppConfig
from xmpp_api_bridge.xmpp import (
  XmppAuthenticationError,
  XmppClient,
  XmppConnectionError,
  XmppTlsError,
)

from .compose_stack import docker_compose_available
from .xmpp_server import (
  CA_CERT_PATH,
  DIRECT_TLS_PORT,
  DOMAIN,
  HOST,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  get_test_server,
)

_QUIESCENCE_SETTLE_ROUNDS = 50
_QUIESCENCE_ROUND_SECONDS = 0.1
_CYCLE_COUNT = 3


async def assert_quiescent(test: unittest.TestCase) -> None:
  """Require that no task except the test's own remains: connect/disconnect cycles leak nothing."""
  for _ in range(_QUIESCENCE_SETTLE_ROUNDS):
    tasks = {task for task in asyncio.all_tasks() if task is not asyncio.current_task()}
    if not tasks:
      return
    await asyncio.wait(tasks, timeout=_QUIESCENCE_ROUND_SECONDS)
  remaining = sorted(task.get_name() for task in asyncio.all_tasks() if task is not asyncio.current_task())
  test.fail(f"background tasks remain after teardown: {remaining}")


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppClientIntegrationTest(unittest.IsolatedAsyncioTestCase):
  """The issue #12 acceptance criteria against the real Prosody test server."""

  async def asyncSetUp(self) -> None:
    self._client: XmppClient | None = None
    await get_test_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    if self._client is not None:
      await self._client.disconnect()
    await assert_quiescent(self)

  def client(self, xmpp_config: XmppConfig) -> XmppClient:
    self._client = XmppClient(xmpp_config)
    return self._client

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
    # The test server does not advertise SCRAM-SHA-256: pinning it must fail authentication instead
    # of silently falling back to another mechanism.
    user, _ = await get_test_server().register_ephemeral_account()
    client = self.client(
      self.config(
        user,
        SecretStr("not-needed"),
        tls_mode=TlsMode.STARTTLS,
        port=STARTTLS_PORT,
        sasl_mechanism=SaslMechanism.SCRAM_SHA_256,
      )
    )
    with self.assertRaises(XmppAuthenticationError):
      await client.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertFalse(client.is_connected)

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


if __name__ == "__main__":
  unittest.main()
