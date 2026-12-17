"""Unit tests for the update ingestor and the long-poll notifier."""

import asyncio
import datetime
import sqlite3
import ssl
import tempfile
import unittest
from pathlib import Path
from unittest.mock import create_autospec

from pydantic import SecretStr
from slixmpp import JID, ClientXMPP
from slixmpp.plugins.xep_0030 import XEP_0030
from slixmpp.stanza import Message
from slixmpp.xmlstream.handler import CoroutineCallback

from tests.unit.stanza_plugins import parse_message, register_message_stanza_plugins
from xmpp_api_bridge.config import XmppConfig
from xmpp_api_bridge.contracts import (
  Chat,
  EncryptionInfo,
  MessagePayload,
  MessageUpdate,
  Sender,
  TextSegment,
)
from xmpp_api_bridge.db import Database, UpdatesRepository
from xmpp_api_bridge.dispatch import UpdateIngestor, UpdateNotifier
from xmpp_api_bridge.xmpp import BridgeXmppClient, InboundMessage, build_client

FIXED_TIME = datetime.datetime(2026, 1, 2, 12, 0, 0, tzinfo=datetime.UTC)


def sample_message(*, dedup_key: str | None, body: str = "hello") -> InboundMessage:
  update = MessageUpdate(
    type="message",
    event_id="",
    timestamp=FIXED_TIME,
    raw_xml=None,
    chat=Chat(type="direct", jid="alice@xmpp.test"),
    sender=Sender(jid="alice@xmpp.test", resource="phone", nick=None, occupant_id=None),
    extensions={"urn:xmpp:receipts": {"request": True}},
    encryption=EncryptionInfo(mechanism="plaintext", sender_device_id=None, fingerprint=None, trust_level=None),
    payload=MessagePayload(
      message_id="m-1",
      stanza_id=None,
      stanza_id_by=None,
      origin_id=None,
      reply_to=None,
      segments=[TextSegment(type="text", text=body)],
    ),
  )
  return InboundMessage(update=update, dedup_key=dedup_key, raw_xml="<message/>")


class UpdateNotifierTest(unittest.IsolatedAsyncioTestCase):
  async def test_generation_starts_at_zero_and_increments_on_wake(self) -> None:
    notifier = UpdateNotifier()
    self.assertEqual(notifier.generation, 0)
    await notifier.wake()
    self.assertEqual(notifier.generation, 1)
    await notifier.wake()
    self.assertEqual(notifier.generation, 2)

  async def test_wait_for_change_returns_immediately_when_generation_differs(self) -> None:
    notifier = UpdateNotifier()
    seen = notifier.generation
    await notifier.wake()
    # The snapshot was taken before the wake, like a long-poll reader: the
    # wake that raced the caller is still observed without waiting.
    self.assertEqual(await notifier.wait_for_change(seen, timeout_seconds=0.0), seen + 1)

  async def test_zero_timeout_reports_unchanged_generation(self) -> None:
    notifier = UpdateNotifier()
    self.assertEqual(await notifier.wait_for_change(0, timeout_seconds=0.0), 0)

  async def test_wait_for_change_wakes_on_notify(self) -> None:
    notifier = UpdateNotifier()
    seen = notifier.generation

    async def wake_later() -> None:
      await asyncio.sleep(0.01)
      await notifier.wake()

    task = asyncio.create_task(notifier.wait_for_change(seen, timeout_seconds=2.0))
    waker = asyncio.create_task(wake_later())
    self.assertEqual(await asyncio.wait_for(task, 2.0), seen + 1)
    await waker

  async def test_wake_releases_all_waiters(self) -> None:
    # wake() must be a broadcast (notify_all): a long-poll endpoint can have
    # several requests waiting on the same log.
    notifier = UpdateNotifier()
    seen = notifier.generation

    async def wake_later() -> None:
      await asyncio.sleep(0.01)
      await notifier.wake()

    waker = asyncio.create_task(wake_later())
    results = await asyncio.gather(
      notifier.wait_for_change(seen, timeout_seconds=2.0),
      notifier.wait_for_change(seen, timeout_seconds=2.0),
      notifier.wait_for_change(seen, timeout_seconds=2.0),
    )
    self.assertEqual(results, [seen + 1, seen + 1, seen + 1])
    await waker

  async def test_wait_for_change_times_out_without_wake(self) -> None:
    notifier = UpdateNotifier()
    self.assertEqual(await notifier.wait_for_change(0, timeout_seconds=0.05), 0)

  async def test_cancelled_waiter_does_not_hold_the_lock(self) -> None:
    notifier = UpdateNotifier()
    task = asyncio.create_task(notifier.wait_for_change(0, timeout_seconds=10.0))
    await asyncio.sleep(0.01)
    task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await task
    # A later wake must not block on a leaked condition lock.
    await asyncio.wait_for(notifier.wake(), 1.0)
    self.assertEqual(notifier.generation, 1)


class UpdateIngestorTest(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.db = await Database.open(Path(self._tmp.name) / "bridge.db")
    self.addAsyncCleanup(self.db.close)
    self.updates = UpdatesRepository(self.db)
    # The real notifier: it runs hermetically (pure asyncio), so the mock
    # hygiene rules forbid substituting it. Wakes are observed through the
    # notifier's generation (see observe_next_wake) instead of mock calls.
    self.notifier = UpdateNotifier()
    self.ingestor = UpdateIngestor(updates=self.updates, notifier=self.notifier, store_raw_xml=True)
    # The committed row is only readable through the async repository, so the
    # wake observer reads the log with its own stdlib connection (white-box
    # test access; AGENTS.md scopes the repository-gating rule to production
    # code). Reading committed state right when wait_for_change returns is
    # what makes "woken after commit" observable.
    self.reader = sqlite3.connect(Path(self._tmp.name) / "bridge.db")
    # sqlite3's close is synchronous, so this goes through the sync cleanup
    # list; closing order relative to the writer connection does not matter.
    self.addCleanup(self.reader.close)

  def committed_seq(self) -> int:
    """Latest committed ``seq`` as a reader outside the writer connection sees it."""
    row = self.reader.execute("SELECT COALESCE(MAX(seq), 0) FROM updates").fetchone()
    assert row is not None
    return int(row[0])

  def observe_next_wake(self, *, timeout_seconds: float = 2.0) -> asyncio.Task[tuple[int, int]]:
    """Start a waiter that records the new generation and committed seq at wake.

    The generation snapshot happens immediately, so a wake that lands before
    the task's first step is still observed (wait_for_change checks the
    generation on entry). The seq is read right after the wait returns,
    proving the row was already committed when the waiter resumed.
    """
    seen = self.notifier.generation

    async def observe() -> tuple[int, int]:
      generation = await self.notifier.wait_for_change(seen, timeout_seconds=timeout_seconds)
      return generation, self.committed_seq()

    return asyncio.create_task(observe())

  async def test_ingest_stores_row_and_wakes_waiters_after_commit(self) -> None:
    seen = self.notifier.generation
    observer = self.observe_next_wake()
    await self.ingestor.ingest(sample_message(dedup_key="oid:k:m-1"))
    generation, seq_at_wake = await asyncio.wait_for(observer, 2.0)
    # The waiter woke on this insert and saw the committed row (the atomic
    # order in AGENTS.md, "Internal architecture invariants": long-poll
    # clients read the log right after being woken).
    self.assertEqual(generation, seen + 1)
    self.assertEqual(seq_at_wake, 1)
    records = await self.updates.fetch_after(0, 10)
    self.assertEqual(len(records), 1)
    record = records[0]
    self.assertEqual(record.type, "message")
    self.assertEqual(record.dedup_key, "oid:k:m-1")
    self.assertEqual(record.raw_xml, "<message/>")
    payload = record.payload
    assert isinstance(payload, dict)
    self.assertEqual(
      payload,
      {
        "type": "message",
        "timestamp": "2026-01-02T12:00:00Z",
        "chat": {"type": "direct", "jid": "alice@xmpp.test"},
        "sender": {"jid": "alice@xmpp.test", "resource": "phone", "nick": None, "occupant_id": None},
        "extensions": {"urn:xmpp:receipts": {"request": True}},
        "encryption": {"mechanism": "plaintext", "sender_device_id": None, "fingerprint": None, "trust_level": None},
        "payload": {
          "message_id": "m-1",
          "stanza_id": None,
          "stanza_id_by": None,
          "origin_id": None,
          "reply_to": None,
          "segments": [{"type": "text", "text": "hello"}],
        },
      },
    )
    # Envelope fields are materialized by the read path, never stored.
    self.assertNotIn("event_id", payload)
    self.assertNotIn("raw_xml", payload)

  async def test_raw_xml_retention_can_be_disabled(self) -> None:
    ingestor = UpdateIngestor(updates=self.updates, notifier=self.notifier, store_raw_xml=False)
    await ingestor.ingest(sample_message(dedup_key=None))
    records = await self.updates.fetch_after(0, 10)
    self.assertIsNone(records[0].raw_xml)

  async def test_dedup_collision_drops_silently_and_skips_wake(self) -> None:
    message = sample_message(dedup_key="oid:k:m-1")
    seen = self.notifier.generation
    await self.ingestor.ingest(message)
    self.assertEqual(self.notifier.generation, seen + 1)
    await self.ingestor.ingest(message)
    # The duplicate commits no row and must not wake waiters.
    self.assertEqual(self.notifier.generation, seen + 1)
    self.assertEqual(len(await self.updates.fetch_after(0, 10)), 1)

  async def test_messages_without_dedup_key_are_always_stored(self) -> None:
    seen = self.notifier.generation
    await self.ingestor.ingest(sample_message(dedup_key=None))
    await self.ingestor.ingest(sample_message(dedup_key=None))
    # One wake per stored message; both rows are visible.
    self.assertEqual(self.notifier.generation, seen + 2)
    self.assertEqual(len(await self.updates.fetch_after(0, 10)), 2)


class BuildClientTest(unittest.IsolatedAsyncioTestCase):
  # Async tests so slixmpp binds each client to the runner's event loop;
  # constructing a client outside a running loop makes slixmpp create (and
  # leak) one per test.
  async def test_builds_jid_with_configured_resource(self) -> None:
    config = XmppConfig(jid="bot@xmpp.test", password=SecretStr("pw"))
    client = build_client(config=config)
    self.assertEqual(str(client.boundjid), "bot@xmpp.test/api-bridge")
    # slixmpp additionally registers its built-in stream features and the
    # dependencies of the plugins above (e.g. xep_0428 for xep_0461).
    self.assertTrue(
      {"xep_0030", "xep_0184", "xep_0199", "xep_0203", "xep_0359", "xep_0461"} <= {name for name in client.plugin}
    )

  async def test_explicit_resource_in_jid_wins(self) -> None:
    config = XmppConfig(jid="bot@xmpp.test/custom", password=SecretStr("pw"))
    client = build_client(config=config)
    self.assertEqual(str(client.boundjid), "bot@xmpp.test/custom")

  async def test_trailing_slash_jid_uses_configured_resource(self) -> None:
    config = XmppConfig(jid="bot@xmpp.test/", password=SecretStr("pw"))
    client = build_client(config=config)
    self.assertEqual(str(client.boundjid), "bot@xmpp.test/api-bridge")

  async def test_plugin_auto_receipt_ack_is_disabled(self) -> None:
    config = XmppConfig(jid="bot@xmpp.test", password=SecretStr("pw"))
    client = build_client(config=config)
    # The wrapper answers receipts after the update is committed and honors
    # auto_answer_receipts; slixmpp's plugin auto-ack must not run in parallel.
    self.assertFalse(client.plugin["xep_0184"].auto_ack)  # pyright: ignore[reportUnknownMemberType]

  async def test_ssl_context_is_passed_through(self) -> None:
    config = XmppConfig(jid="bot@xmpp.test", password=SecretStr("pw"))
    context = ssl.create_default_context()
    client = build_client(config=config, ssl_context=context)
    self.assertIs(client.ssl_context, context)


class ClientIngestionWiringTest(unittest.IsolatedAsyncioTestCase):
  """The composition seam the integration tests exercise: client callback -> ingestor.

  The slixmpp client is a spec'd mock (the allowed seam for the thin xmpp/
  layer); constructing the real client is covered by BuildClientTest, and the
  full round trip over a live server belongs to the integration suite.
  """

  async def asyncSetUp(self) -> None:
    register_message_stanza_plugins()
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.db = await Database.open(Path(self._tmp.name) / "bridge.db")
    self.addAsyncCleanup(self.db.close)
    self.updates = UpdatesRepository(self.db)
    self.notifier = UpdateNotifier()
    self.ingestor = UpdateIngestor(updates=self.updates, notifier=self.notifier, store_raw_xml=True)
    config = XmppConfig(jid="bot@xmpp.test", password=SecretStr("pw"), host="127.0.0.1", port=5222)
    slix = create_autospec(ClientXMPP, instance=True)
    slix.boundjid = JID("bot@xmpp.test/api-bridge")
    slix.transport = None
    loop = asyncio.get_running_loop()
    slix.disconnected = loop.create_future()
    disco = create_autospec(XEP_0030, instance=True)
    supported = loop.create_future()
    supported.set_result(True)
    disco.supports.return_value = supported
    slix.plugin = {"xep_0030": disco}

    def mimic_slixmpp_disconnect(*, wait: float) -> None:
      # slixmpp resolves the current `disconnected` future and replaces it
      # with a fresh pending one; without this the cleanup would wait out
      # the full disconnect timeout on a future nothing resolves (see the
      # regression test in test_xmpp_client). The wrapper passes its bounded
      # graceful-close wait as the keyword argument.
      assert wait >= 0.0
      current = slix.disconnected
      if not current.done():
        current.set_result(None)
      slix.disconnected = loop.create_future()

    slix.disconnect.side_effect = mimic_slixmpp_disconnect
    self.slix = slix
    self.bridge = BridgeXmppClient(
      config=config,
      client=slix,
      on_inbound=self.ingestor.ingest,
      clock=lambda: FIXED_TIME,
    )
    self.addAsyncCleanup(self.bridge.disconnect)

  def registered_message_callback(self) -> CoroutineCallback:
    for call in self.slix.register_handler.call_args_list:
      if isinstance(call.args[0], CoroutineCallback):
        return call.args[0]
    raise AssertionError("no message callback registered")

  async def dispatch(self, message: Message) -> None:
    # White-box access to the internal dispatch handler (see test_xmpp_client.dispatch);
    # the autospec'd slixmpp client's callback method is untyped.
    await self.bridge._on_message(message)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]

  async def test_bridge_client_feeds_ingestor(self) -> None:
    message = parse_message(
      '<message xmlns="jabber:client" type="chat" from="alice@xmpp.test/phone" id="m1"><body>wired</body></message>'
    )
    await self.dispatch(message)
    records = await self.updates.fetch_after(0, 10)
    self.assertEqual(len(records), 1)
    payload = records[0].payload
    assert isinstance(payload, dict)
    message_payload = payload["payload"]
    assert isinstance(message_payload, dict)
    self.assertEqual(message_payload["segments"], [{"type": "text", "text": "wired"}])

  async def test_ignored_message_types_never_reach_the_log(self) -> None:
    message = parse_message(
      '<message xmlns="jabber:client" type="groupchat" from="room@conference.xmpp.test/alice" id="m2">'
      "<body>hi</body></message>"
    )
    await self.dispatch(message)
    self.assertEqual(await self.updates.latest_seq(), 0)

  async def test_message_callback_is_registered(self) -> None:
    self.assertIsInstance(self.registered_message_callback(), CoroutineCallback)
