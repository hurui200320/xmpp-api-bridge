"""Integration tests: the bridge XMPP layer against the local Prosody stack.

These are the first tests importing xmpp_api_bridge against a live server
(see AGENTS.md, "Coverage gates"). The bridge account and the peer are
ephemeral registrations per the test isolation rules in AGENTS.md; the
shared stack's fixed accounts are never touched.

The composition mirrors what main.py will do in the HTTP wiring step (SQLite
init, then the XMPP client on the same loop); the HTTP layer is not involved
yet, so assertions read the updates event log through UpdatesRepository.
"""

import asyncio
import secrets
import tempfile
import unittest
from pathlib import Path
from typing import cast

from defusedxml import ElementTree
from pydantic import SecretStr
from slixmpp import JID, ClientXMPP
from slixmpp.stanza import Message
from slixmpp.xmlstream.handler import Callback
from slixmpp.xmlstream.matcher import MatchXPath
from slixmpp.xmlstream.stanzabase import StanzaBase

from xmpp_api_bridge.config import XmppConfig
from xmpp_api_bridge.contracts import ReplyReference
from xmpp_api_bridge.db import Database, UpdateRecord, UpdatesRepository
from xmpp_api_bridge.dispatch import UpdateIngestor, UpdateNotifier
from xmpp_api_bridge.xmpp import BRIDGE_PLUGINS, BridgeXmppClient, InboundMessage, XmppConnectionError, build_client

from .xmpp_server import (
  DOMAIN,
  HOST,
  LOGIN_TIMEOUT_SECONDS,
  STARTTLS_PORT,
  build_ssl_context,
  connect_client,
  disconnect_and_wait,
  docker_compose_available,
  get_test_server,
)

_POLL_TIMEOUT_SECONDS = 30.0


async def _ignore_inbound(_message: InboundMessage) -> None:
  """Inbound callback for tests that do not inspect the event log."""


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class PlaintextDmIntegrationTest(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    await get_test_server().ensure_ready()
    bridge_user, bridge_password = await get_test_server().register_ephemeral_account()
    peer_user, peer_password = await get_test_server().register_ephemeral_account()
    self.bridge_jid = f"{bridge_user}@{DOMAIN}"
    self.peer_bare_jid = f"{peer_user}@{DOMAIN}"
    self.peer_full_jid = f"{self.peer_bare_jid}/integ-peer"
    self.db = await Database.open(Path(self._tmp.name) / "bridge.db")
    self.addAsyncCleanup(self.db.close)
    self.updates = UpdatesRepository(self.db)
    self.notifier = UpdateNotifier()
    self.ingestor = UpdateIngestor(updates=self.updates, notifier=self.notifier, store_raw_xml=True)
    self.inbound_messages: list[InboundMessage] = []

    async def capture_and_ingest(message: InboundMessage) -> None:
      self.inbound_messages.append(message)
      await self.ingestor.ingest(message)

    config = XmppConfig(
      jid=self.bridge_jid,
      password=SecretStr(bridge_password),
      host=HOST,
      port=STARTTLS_PORT,
    )
    self.bridge_client = build_client(config=config, ssl_context=build_ssl_context())
    self.bridge = BridgeXmppClient(
      config=config,
      client=self.bridge_client,
      on_inbound=capture_and_ingest,
    )
    self.addAsyncCleanup(self.bridge.disconnect)
    await self.bridge.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.peer = await self._login_peer(peer_password)
    # Round trip through the peer's stream: the pong proves Prosody processed
    # the peer's presence, so the sends below cannot race it into offline
    # storage. slixmpp plugin access is untyped in 1.18.
    await asyncio.wait_for(
      self.peer.plugin["xep_0199"].ping(jid=JID(DOMAIN)),  # pyright: ignore[reportUnknownMemberType]
      LOGIN_TIMEOUT_SECONDS,
    )
    self.peer_messages: asyncio.Queue[Message] = asyncio.Queue()
    self.peer_receipts: asyncio.Queue[Message] = asyncio.Queue()
    # Absorb every message stanza: the built-in "message" event only fires
    # for stanzas with a body (see BridgeXmppClient in xmpp/client.py), and
    # the receipt acks observed here have none.
    self.peer.register_handler(
      Callback(
        "test-peer-observer",
        MatchXPath(f"{{{self.peer.default_ns}}}message"),
        self._on_peer_message,
      )
    )

  def _on_peer_message(self, stanza: StanzaBase) -> None:
    # Receipt acks have no body; DMs have no receipt element. The two queues
    # keep the tests independent of stanza ordering.
    message = cast("Message", stanza)  # the callback matcher only passes message stanzas
    if message["receipt"]:
      self.peer_receipts.put_nowait(message)
    elif message["body"]:
      self.peer_messages.put_nowait(message)

  def _new_peer_message(self, *, stype: str, sto: str) -> Message:
    # ClientXMPP.Message is partially unknown to strict pyright.
    return self.peer.Message(stype=stype, sto=sto)  # pyright: ignore[reportUnknownMemberType]

  async def _login_peer(self, password: str) -> ClientXMPP:
    client = ClientXMPP(self.peer_full_jid, password, ssl_context=build_ssl_context())
    # Cleanup is registered as soon as the client exists so a failure later in
    # asyncSetUp (e.g. the presence probe) still disconnects the peer.
    self.addAsyncCleanup(disconnect_and_wait, client)
    for plugin in BRIDGE_PLUGINS:
      # register_plugin's parameters are untyped in slixmpp 1.18.
      client.register_plugin(plugin)  # pyright: ignore[reportUnknownMemberType]
    ready = asyncio.Event()

    def on_session_start(_event: object) -> None:
      # Available presence: without it the server routes messages for the
      # bare JID to offline storage instead of this connection.
      client.send_presence()
      ready.set()

    client.add_event_handler("session_start", on_session_start)
    connect_client(client, STARTTLS_PORT)
    try:
      await asyncio.wait_for(ready.wait(), timeout=LOGIN_TIMEOUT_SECONDS)
    except TimeoutError as exc:
      raise AssertionError("peer login did not complete") from exc
    return client

  async def _stored_updates(self, *, minimum: int) -> list[UpdateRecord]:
    """Poll the updates log until at least ``minimum`` rows exist."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _POLL_TIMEOUT_SECONDS
    records: list[UpdateRecord] = []
    while loop.time() < deadline:
      records = await self.updates.fetch_after(0, 100)
      if len(records) >= minimum:
        return records
      await asyncio.sleep(0.1)
    raise AssertionError(f"only {len(records)} updates stored within {_POLL_TIMEOUT_SECONDS}s")

  async def _received(self, queue: asyncio.Queue[Message], *, description: str) -> Message:
    try:
      return await asyncio.wait_for(queue.get(), timeout=_POLL_TIMEOUT_SECONDS)
    except TimeoutError as exc:
      raise AssertionError(f"no {description} received within {_POLL_TIMEOUT_SECONDS}s") from exc

  async def test_inbound_dm_is_stored_as_message_update(self) -> None:
    origin_id = f"peer-{secrets.token_hex(4)}"
    stanza_id = f"stanza-{secrets.token_hex(4)}"
    stanza = self._new_peer_message(stype="chat", sto=self.bridge_jid)
    stanza["id"] = stanza_id
    stanza["body"] = "hello bridge"
    stanza["origin_id"]["id"] = origin_id
    stanza["request_receipt"] = True
    stanza.send()
    records = await self._stored_updates(minimum=1)
    payload = records[0].payload
    assert isinstance(payload, dict)
    message_payload = payload["payload"]
    assert isinstance(message_payload, dict)
    encryption = payload["encryption"]
    assert isinstance(encryption, dict)
    self.assertEqual(payload["type"], "message")
    self.assertEqual(payload["chat"], {"type": "direct", "jid": self.peer_bare_jid})
    self.assertEqual(
      payload["sender"],
      {"jid": self.peer_bare_jid, "resource": "integ-peer", "nick": None, "occupant_id": None},
    )
    self.assertEqual(encryption["mechanism"], "plaintext")
    self.assertEqual(message_payload["message_id"], origin_id)
    self.assertEqual(message_payload["segments"], [{"type": "text", "text": "hello bridge"}])
    self.assertEqual(payload["extensions"], {"urn:xmpp:receipts": {"request": True}})
    self.assertNotIn("event_id", payload)
    self.assertNotIn("raw_xml", payload)
    self.assertIsNotNone(records[0].raw_xml)
    assert records[0].raw_xml is not None
    self.assertIn("<body>hello bridge</body>", records[0].raw_xml)
    # raw_xml is standalone, namespace-qualified XML (see the tostring call
    # in xmpp/translator.py).
    root = ElementTree.fromstring(records[0].raw_xml)
    self.assertEqual(root.tag, "{jabber:client}message")
    # The bridge answered the XEP-0184 receipt request; receipts acknowledge
    # the stanza id attribute, not the origin-id.
    receipt = await self._received(self.peer_receipts, description="delivery receipt")
    self.assertEqual(receipt["receipt"], stanza_id)

  async def test_duplicate_inbound_message_is_dropped_without_wake(self) -> None:
    stanza = self._new_peer_message(stype="chat", sto=self.bridge_jid)
    stanza["id"] = f"dup-{secrets.token_hex(4)}"
    stanza["body"] = "ingested once"
    stanza.send()
    records = await self._stored_updates(minimum=1)
    self.assertEqual(len(records), 1)
    self.assertEqual(len(self.inbound_messages), 1)
    first = self.inbound_messages[0]
    # Prosody's own-archive stanza-id gives the message its tier-1 dedup key.
    self.assertIsNotNone(first.dedup_key)
    generation = self.notifier.generation
    await self.ingestor.ingest(first)
    # The dedup collision commits no row and must not wake long-poll waiters.
    self.assertEqual(self.notifier.generation, generation)
    self.assertEqual(len(await self.updates.fetch_after(0, 100)), 1)

  async def test_bodyless_receipt_is_stored_with_empty_segments(self) -> None:
    acked_id = f"bridge-out-{secrets.token_hex(4)}"
    ack = self._new_peer_message(stype="chat", sto=self.bridge_jid)
    ack["receipt"] = acked_id
    ack.send()
    records = await self._stored_updates(minimum=1)
    payload = records[0].payload
    assert isinstance(payload, dict)
    message_payload = payload["payload"]
    assert isinstance(message_payload, dict)
    self.assertEqual(message_payload["segments"], [])
    self.assertEqual(payload["extensions"], {"urn:xmpp:receipts": {"received": acked_id}})

  async def test_bridge_send_reaches_peer_with_origin_id(self) -> None:
    message_id = await self.bridge.send_direct_plaintext(to=self.peer_bare_jid, text="hello peer")
    stanza = await self._received(self.peer_messages, description="direct message")
    # The full from-JID carries the server-stamped bridge resource.
    self.assertTrue(str(stanza["from"]).startswith(f"{self.bridge_jid}/"))
    self.assertEqual(stanza["type"], "chat")
    self.assertTrue(stanza["id"])
    self.assertEqual(stanza["body"], "hello peer")
    self.assertEqual(stanza["origin_id"]["id"], message_id)

  async def test_bridge_send_with_reply_carries_reply_element(self) -> None:
    message_id = await self.bridge.send_direct_plaintext(
      to=self.peer_bare_jid,
      text="a reply",
      reply_to=ReplyReference(message_id="target-1", to=self.peer_bare_jid),
    )
    stanza = await self._received(self.peer_messages, description="reply message")
    self.assertEqual(stanza["type"], "chat")
    self.assertTrue(stanza["id"])
    self.assertEqual(stanza["body"], "a reply")
    self.assertEqual(stanza["origin_id"]["id"], message_id)
    self.assertEqual(stanza["reply"]["id"], "target-1")
    self.assertEqual(stanza["reply"]["to"], self.peer_bare_jid)

  async def test_inbound_reply_stores_reference_and_strips_fallback(self) -> None:
    stanza = self._new_peer_message(stype="chat", sto=self.bridge_jid)
    stanza["id"] = f"reply-{secrets.token_hex(4)}"
    stanza["body"] = "thanks"
    stanza["reply"]["id"] = "hello-1"
    stanza["reply"]["to"] = self.peer_full_jid
    # XEP-0461 quoted fallback for clients without reply support; the bridge
    # must strip it from the text segment (docs/api/openapi.yaml, TextSegment).
    stanza["reply"].add_quoted_fallback("hello bridge", "integ-peer")
    stanza.send()
    records = await self._stored_updates(minimum=1)
    payload = records[0].payload
    assert isinstance(payload, dict)
    message_payload = payload["payload"]
    assert isinstance(message_payload, dict)
    self.assertEqual(
      message_payload["reply_to"],
      {"message_id": "hello-1", "to": self.peer_full_jid},
    )
    self.assertEqual(message_payload["segments"], [{"type": "text", "text": "thanks"}])

  async def test_prosody_stanza_id_becomes_the_dedup_key(self) -> None:
    stanza = self._new_peer_message(stype="chat", sto=self.bridge_jid)
    stanza["id"] = f"sid-msg-{secrets.token_hex(4)}"
    stanza["body"] = "archived"
    stanza.send()
    records = await self._stored_updates(minimum=1)
    payload = records[0].payload
    assert isinstance(payload, dict)
    message_payload = payload["payload"]
    assert isinstance(message_payload, dict)
    # Prosody archives every routed message for the bridge's own account and
    # stamps a stanza-id with `by` equal to the bridge's bare JID (tier 1 of
    # the dedup rule in xmpp/translator.py).
    stanza_id = message_payload["stanza_id"]
    self.assertIsInstance(stanza_id, str)
    assert isinstance(stanza_id, str)
    self.assertTrue(stanza_id)
    self.assertEqual(message_payload["stanza_id_by"], self.bridge_jid)
    self.assertEqual(records[0].dedup_key, f"sid:{self.bridge_jid}:{stanza_id}")

  async def test_reconnects_after_stream_drop(self) -> None:
    reconnected = asyncio.Event()

    def on_session_start(_event: object) -> None:
      reconnected.set()

    self.bridge_client.add_event_handler("session_start", on_session_start)
    transport = self.bridge_client.transport
    assert transport is not None
    # Abrupt transport loss simulates a network drop; the wrapper must
    # restart the connect attempt loop without an explicit connect() call.
    transport.abort()
    await asyncio.wait_for(reconnected.wait(), timeout=LOGIN_TIMEOUT_SECONDS)
    self.assertTrue(self.bridge.is_connected)
    message_id = await self.bridge.send_direct_plaintext(to=self.peer_bare_jid, text="back online")
    stanza = await self._received(self.peer_messages, description="post-reconnect direct message")
    self.assertEqual(stanza["origin_id"]["id"], message_id)
    self.assertEqual(stanza["body"], "back online")


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class ConnectionFailureIntegrationTest(unittest.IsolatedAsyncioTestCase):
  async def test_wrong_password_raises_connection_error(self) -> None:
    await get_test_server().ensure_ready()
    user, _password = await get_test_server().register_ephemeral_account()
    config = XmppConfig(
      jid=f"{user}@{DOMAIN}",
      password=SecretStr("definitely-wrong-password"),
      host=HOST,
      port=STARTTLS_PORT,
    )
    bridge = BridgeXmppClient(
      config=config,
      client=build_client(config=config, ssl_context=build_ssl_context()),
      on_inbound=_ignore_inbound,
    )
    self.addAsyncCleanup(bridge.disconnect)
    with self.assertRaises(XmppConnectionError):
      await bridge.connect(timeout_seconds=LOGIN_TIMEOUT_SECONDS)
    self.assertFalse(bridge.is_connected)
