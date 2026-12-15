"""Smoke tests for the local test XMPP server.

These verify the server capabilities the bridge depends on, over both c2s
transports, with real TLS verification against the local CA. They are also the
template for future integration tests: acquire the shared server with
`await get_test_server().ensure_ready()` and log in a client with `_login()`.
"""

import asyncio
import unittest
import uuid
from collections.abc import Iterable
from typing import cast

from slixmpp import JID, ClientXMPP
from slixmpp.plugins.xep_0030.stanza.info import DiscoInfo, IdentityType

from .xmpp_server import (
  DIRECT_TLS_PORT,
  DOMAIN,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  build_ssl_context,
  connect_client,
  disconnect_and_wait,
  docker_compose_available,
  get_test_server,
  load_accounts,
)


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class XmppServerSmokeTest(unittest.IsolatedAsyncioTestCase):
  """Smoke tests for the local test XMPP server (xmpp.test)."""

  async def asyncSetUp(self) -> None:
    self._clients: list[ClientXMPP] = []
    await get_test_server().ensure_ready()

  async def asyncTearDown(self) -> None:
    # Disconnect everything this test logged in, not just the last client.
    for client in self._clients:
      await disconnect_and_wait(client)
    self._clients = []

  def _make_client(self) -> ClientXMPP:
    user, password = load_accounts()[0]
    client = ClientXMPP(f"{user}@{DOMAIN}", password, ssl_context=build_ssl_context())
    # register_plugin's third parameter is untyped in slixmpp 1.18, which
    # strict pyright reports on every call.
    client.register_plugin("xep_0030")  # pyright: ignore[reportUnknownMemberType]
    client.register_plugin("xep_0199")  # pyright: ignore[reportUnknownMemberType]
    return client

  async def _login(self, port: int, *, direct_tls: bool) -> ClientXMPP:
    """Connect and authenticate, verifying the CA-signed server certificate."""
    client = self._make_client()
    client.enable_direct_tls = direct_tls
    client.enable_starttls = not direct_tls
    ready = asyncio.Event()

    def on_session_start(_event: object) -> None:
      ready.set()

    client.add_event_handler("session_start", on_session_start)
    connect_client(client, port)
    try:
      await asyncio.wait_for(ready.wait(), timeout=LOGIN_TIMEOUT_SECONDS)
    except TimeoutError as exc:
      await disconnect_and_wait(client)
      raise AssertionError(f"login on port {port} did not complete") from exc
    self._clients.append(client)
    return client

  async def _disco_features(self, jid: str) -> tuple[Iterable[IdentityType], Iterable[str]]:
    client = await self._login(STARTTLS_PORT, direct_tls=False)
    # get_info()'s bare **kwargs makes the member type partially unknown to
    # strict pyright, and stanzabase plugin access is untyped.
    info = await client.plugin["xep_0030"].get_info(jid=JID(jid))  # pyright: ignore[reportUnknownMemberType]
    disco_info = cast(DiscoInfo, info["disco_info"])
    return disco_info.get_identities(), disco_info.get_features()

  async def test_starttls_login_and_ping(self) -> None:
    client = await self._login(STARTTLS_PORT, direct_tls=False)
    rtt = await client.plugin["xep_0199"].ping(jid=JID(DOMAIN))
    self.assertIsInstance(rtt, float)

  async def test_direct_tls_login_and_ping(self) -> None:
    client = await self._login(DIRECT_TLS_PORT, direct_tls=True)
    rtt = await client.plugin["xep_0199"].ping(jid=JID(DOMAIN))
    self.assertIsInstance(rtt, float)

  async def test_host_advertises_bridge_dependencies(self) -> None:
    identities, features = await self._disco_features(DOMAIN)
    self.assertTrue(any(identity[0] == "server" for identity in identities))
    # message carbons
    self.assertIn("urn:xmpp:carbons:2", features)

  async def test_account_advertises_mam_stanza_id_and_pep(self) -> None:
    user = load_accounts()[0][0]
    _identities, features = await self._disco_features(f"{user}@{DOMAIN}")
    # message archive management (MAM) lives on the account, not the domain
    self.assertIn("urn:xmpp:mam:2", features)
    # server-assigned stanza-ids (XEP-0359); the bridge's dedup design only
    # trusts them when the assigning entity advertises urn:xmpp:sid:0
    self.assertIn("urn:xmpp:sid:0", features)
    # PEP/pubsub, required for OMEMO key distribution
    self.assertIn("http://jabber.org/protocol/pubsub", features)
    self.assertIn("http://jabber.org/protocol/pubsub#publish", features)
    self.assertIn("http://jabber.org/protocol/pubsub#auto-create", features)

  async def test_muc_component_advertises_muc_and_mam(self) -> None:
    identities, features = await self._disco_features(f"conference.{DOMAIN}")
    self.assertTrue(any(identity[0] == "conference" for identity in identities))
    self.assertIn("http://jabber.org/protocol/muc", features)
    self.assertIn("urn:xmpp:mam:2", features)

  async def test_muc_occupant_id(self) -> None:
    """XEP-0421 occupant ids: advertised by rooms and stamped on our presence.

    The bridge maps these ids to `Sender.occupant_id`, which survives
    nick changes in semi-anonymous rooms, so the capability must be on by
    default (built into mod_muc since Prosody 13).
    """
    client = await self._login(STARTTLS_PORT, direct_tls=False)
    client.register_plugin("xep_0045")  # pyright: ignore[reportUnknownMemberType]
    # Random room name: the shared stack accumulates rooms between tests
    # (see the test isolation rules in AGENTS.md).
    room = JID(f"{uuid.uuid4().hex}@conference.{DOMAIN}")
    own_presence, _subject, _occupants, _history = await client.plugin["xep_0045"].join_muc_wait(
      room, "smoke", timeout=30.0
    )
    _identities, features = await self._disco_features(str(room))
    self.assertIn("urn:xmpp:occupant-id:0", features)
    occupant_id = own_presence.xml.find("{urn:xmpp:occupant-id:0}occupant-id")
    if occupant_id is None:
      self.fail("own presence carries no XEP-0421 occupant-id")
    self.assertTrue(occupant_id.get("id"))

  async def test_upload_component_advertises_http_upload(self) -> None:
    _identities, features = await self._disco_features(f"upload.{DOMAIN}")
    # XEP-0363 HTTP File Upload namespace (v0.7+)
    self.assertIn("urn:xmpp:http:upload:0", features)
