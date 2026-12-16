import tempfile
import time
import unittest
import uuid
from pathlib import Path

from xmpp_api_bridge.db import (
  INSTANCE_EPOCH_KEY,
  Database,
  IdempotencyRepository,
  JsonValue,
  MediaRefRepository,
  MetaRepository,
  MucNickJidCacheRepository,
  RoomRepository,
  UpdatesRepository,
  dumps_json,
  loads_json,
  now_ms,
)

FIXED_MS = 1_700_000_000_000
EARLIER_MS = FIXED_MS - 1000
LATER_MS = FIXED_MS + 1000


def fixed_clock() -> int:
  return FIXED_MS


def earlier_clock() -> int:
  return EARLIER_MS


def later_clock() -> int:
  return LATER_MS


class RepositoryTestCase(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)
    self.db = await Database.open(self.tmp_path / "bridge.db")
    self.addAsyncCleanup(self.db.close)


class MetaRepositoryTest(RepositoryTestCase):
  async def test_get_missing_key_returns_none(self) -> None:
    repo = MetaRepository(self.db)
    self.assertIsNone(await repo.get("missing"))

  async def test_set_and_overwrite(self) -> None:
    repo = MetaRepository(self.db, clock=fixed_clock)
    await repo.set("k", "v1")
    self.assertEqual(await repo.get("k"), "v1")
    await repo.set("k", "v2")
    self.assertEqual(await repo.get("k"), "v2")
    self.assertEqual(
      await self.db.fetch_one("SELECT value, updated_at FROM meta WHERE key = ?", ("k",)), ("v2", FIXED_MS)
    )

  async def test_instance_epoch_created_once(self) -> None:
    repo = MetaRepository(self.db, clock=fixed_clock)
    epoch = await repo.get_or_create_instance_epoch()
    self.assertEqual(uuid.UUID(epoch).version, 4)
    again = await repo.get_or_create_instance_epoch()
    self.assertEqual(again, epoch)
    self.assertEqual(await repo.get(INSTANCE_EPOCH_KEY), epoch)


class UpdatesRepositoryTest(RepositoryTestCase):
  async def test_insert_and_fetch(self) -> None:
    repo = UpdatesRepository(self.db, clock=fixed_clock)
    self.assertEqual(
      await repo.insert(update_type="message", payload={"a": 1}, raw_xml="<message/>", dedup_key="sid:1"), 1
    )
    self.assertEqual(await repo.insert(update_type="reaction", payload={"b": [True, None]}), 2)
    records = await repo.fetch_after(0, 10)
    self.assertEqual([record.seq for record in records], [1, 2])
    first = records[0]
    self.assertEqual(first.type, "message")
    self.assertEqual(first.dedup_key, "sid:1")
    self.assertEqual(first.payload, {"a": 1})
    self.assertEqual(first.raw_xml, "<message/>")
    self.assertEqual(first.created_at_ms, FIXED_MS)
    second = records[1]
    self.assertEqual(second.type, "reaction")
    self.assertIsNone(second.dedup_key)
    self.assertEqual(second.payload, {"b": [True, None]})
    self.assertIsNone(second.raw_xml)
    self.assertEqual([record.seq for record in await repo.fetch_after(1, 10)], [2])
    self.assertEqual([record.seq for record in await repo.fetch_after(0, 1)], [1])
    self.assertEqual(await repo.fetch_after(2, 10), [])

  async def test_dedup_key_blocks_duplicate_insert(self) -> None:
    repo = UpdatesRepository(self.db, clock=fixed_clock)
    self.assertEqual(await repo.insert(update_type="message", payload={"n": 1}, dedup_key="sid:room:1"), 1)
    self.assertIsNone(await repo.insert(update_type="message", payload={"n": 2}, dedup_key="sid:room:1"))
    records = await repo.fetch_after(0, 10)
    self.assertEqual(len(records), 1)
    self.assertEqual(records[0].payload, {"n": 1})
    # NULL dedup keys are exempt from the partial unique index.
    third = await repo.insert(update_type="message", payload={"n": 3})
    fourth = await repo.insert(update_type="message", payload={"n": 4})
    assert third is not None
    assert fourth is not None
    self.assertGreater(third, 1)
    self.assertGreater(fourth, third)

  async def test_oldest_latest_and_delete(self) -> None:
    repo = UpdatesRepository(self.db, clock=fixed_clock)
    self.assertEqual(await repo.latest_seq(), 0)
    self.assertIsNone(await repo.oldest_seq())
    await repo.insert(update_type="a", payload={})
    await repo.insert(update_type="b", payload={})
    self.assertEqual(await repo.latest_seq(), 2)
    self.assertEqual(await repo.oldest_seq(), 1)
    self.assertEqual(await repo.delete_older_than(FIXED_MS + 1), 2)
    self.assertEqual(await repo.latest_seq(), 0)
    self.assertIsNone(await repo.oldest_seq())
    # AUTOINCREMENT keeps seq monotonic after TTL deletions so old cursors never alias new events.
    self.assertEqual(await repo.insert(update_type="c", payload={}), 3)
    self.assertEqual(await repo.latest_seq(), 3)
    self.assertEqual(await repo.oldest_seq(), 3)

  async def test_delete_older_than_selects_by_timestamp(self) -> None:
    await UpdatesRepository(self.db, clock=earlier_clock).insert(update_type="old", payload={})
    await UpdatesRepository(self.db, clock=later_clock).insert(update_type="new", payload={})
    repo = UpdatesRepository(self.db, clock=fixed_clock)
    self.assertEqual(await repo.delete_older_than(FIXED_MS), 1)
    remaining = await repo.fetch_after(0, 10)
    self.assertEqual([record.type for record in remaining], ["new"])


class MediaRefRepositoryTest(RepositoryTestCase):
  async def test_insert_and_get(self) -> None:
    repo = MediaRefRepository(self.db, clock=fixed_clock)
    self.assertIsNone(await repo.get("m_missing"))
    await repo.insert(
      media_id="m_1",
      source_url="aesgcm://upload.example.com/f#00",
      is_encrypted=True,
      chat_jid="alice@example.com",
      filename="photo.jpg",
      mime_type="image/jpeg",
    )
    record = await repo.get("m_1")
    assert record is not None
    self.assertEqual(record.media_id, "m_1")
    self.assertEqual(record.source_url, "aesgcm://upload.example.com/f#00")
    self.assertTrue(record.is_encrypted)
    self.assertEqual(record.filename, "photo.jpg")
    self.assertEqual(record.mime_type, "image/jpeg")
    self.assertEqual(record.chat_jid, "alice@example.com")
    self.assertEqual(record.created_at_ms, FIXED_MS)

  async def test_optional_fields_and_delete_older_than(self) -> None:
    await MediaRefRepository(self.db, clock=earlier_clock).insert(
      media_id="m_old",
      source_url="https://upload.example.com/old",
      is_encrypted=False,
      chat_jid="bob@example.com",
    )
    await MediaRefRepository(self.db, clock=fixed_clock).insert(
      media_id="m_new",
      source_url="https://upload.example.com/new",
      is_encrypted=False,
      chat_jid="bob@example.com",
    )
    repo = MediaRefRepository(self.db, clock=fixed_clock)
    old = await repo.get("m_old")
    assert old is not None
    self.assertFalse(old.is_encrypted)
    self.assertIsNone(old.filename)
    self.assertIsNone(old.mime_type)
    self.assertEqual(await repo.delete_older_than(FIXED_MS), 1)
    self.assertIsNone(await repo.get("m_old"))
    self.assertIsNotNone(await repo.get("m_new"))


class RoomRepositoryTest(RepositoryTestCase):
  async def test_upsert_get_all_delete(self) -> None:
    await RoomRepository(self.db, clock=earlier_clock).upsert(
      room_jid="b@muc.example.com", nick="bot", password="secret"
    )
    repo = RoomRepository(self.db, clock=fixed_clock)
    await repo.upsert(room_jid="a@muc.example.com", nick="api")
    rooms = await repo.all()
    self.assertEqual([room.room_jid for room in rooms], ["a@muc.example.com", "b@muc.example.com"])
    room_b = await repo.get("b@muc.example.com")
    assert room_b is not None
    self.assertEqual(room_b.nick, "bot")
    self.assertEqual(room_b.password, "secret")
    self.assertEqual(room_b.joined_at_ms, EARLIER_MS)
    self.assertIsNone(room_b.last_mam_id)
    self.assertIsNone(room_b.last_mam_ts_ms)
    room_a = await repo.get("a@muc.example.com")
    assert room_a is not None
    self.assertIsNone(room_a.password)
    self.assertEqual(room_a.joined_at_ms, FIXED_MS)
    self.assertIsNone(await repo.get("missing@muc.example.com"))
    self.assertTrue(await repo.delete("a@muc.example.com"))
    self.assertFalse(await repo.delete("a@muc.example.com"))
    self.assertEqual([room.room_jid for room in await repo.all()], ["b@muc.example.com"])

  async def test_upsert_preserves_join_time_and_mam_cursor(self) -> None:
    repo = RoomRepository(self.db, clock=earlier_clock)
    await repo.upsert(room_jid="room@muc.example.com", nick="oldnick", password="pw")
    await repo.update_mam_cursor("room@muc.example.com", last_mam_id="mam-1", last_mam_ts_ms=123)
    newer = RoomRepository(self.db, clock=fixed_clock)
    await newer.upsert(room_jid="room@muc.example.com", nick="newnick")
    room = await newer.get("room@muc.example.com")
    assert room is not None
    self.assertEqual(room.nick, "newnick")
    self.assertIsNone(room.password)
    self.assertEqual(room.joined_at_ms, EARLIER_MS)
    self.assertEqual(room.last_mam_id, "mam-1")
    self.assertEqual(room.last_mam_ts_ms, 123)

  async def test_update_mam_cursor_clears_with_none(self) -> None:
    repo = RoomRepository(self.db, clock=fixed_clock)
    await repo.upsert(room_jid="room@muc.example.com", nick="bot")
    await repo.update_mam_cursor("room@muc.example.com", last_mam_id="mam-1", last_mam_ts_ms=123)
    await repo.update_mam_cursor("room@muc.example.com", last_mam_id=None, last_mam_ts_ms=None)
    room = await repo.get("room@muc.example.com")
    assert room is not None
    self.assertIsNone(room.last_mam_id)
    self.assertIsNone(room.last_mam_ts_ms)
    # upsert must not resurrect a cleared cursor: it only replaces nick and password.
    await repo.upsert(room_jid="room@muc.example.com", nick="bot2")
    room = await repo.get("room@muc.example.com")
    assert room is not None
    self.assertEqual(room.nick, "bot2")
    self.assertIsNone(room.last_mam_id)

  async def test_update_mam_cursor_on_missing_room_is_noop(self) -> None:
    repo = RoomRepository(self.db)
    await repo.update_mam_cursor("missing@muc.example.com", last_mam_id="x", last_mam_ts_ms=1)
    self.assertIsNone(await repo.get("missing@muc.example.com"))


class MucNickJidCacheRepositoryTest(RepositoryTestCase):
  async def test_upsert_lookup_and_update(self) -> None:
    repo = MucNickJidCacheRepository(self.db, clock=earlier_clock)
    self.assertIsNone(await repo.lookup("room@muc.example.com", "alice"))
    await repo.upsert(room_jid="room@muc.example.com", nick="alice", real_bare_jid="alice@example.com")
    self.assertEqual(await repo.lookup("room@muc.example.com", "alice"), "alice@example.com")
    self.assertIsNone(await repo.lookup("other@muc.example.com", "alice"))
    newer = MucNickJidCacheRepository(self.db, clock=fixed_clock)
    await newer.upsert(room_jid="room@muc.example.com", nick="alice", real_bare_jid="alice@new.example.com")
    self.assertEqual(await repo.lookup("room@muc.example.com", "alice"), "alice@new.example.com")
    self.assertEqual(
      await self.db.fetch_one(
        "SELECT updated_at_ms FROM muc_nick_jid_cache WHERE room_jid = ? AND nick = ?",
        ("room@muc.example.com", "alice"),
      ),
      (FIXED_MS,),
    )

  async def test_delete_for_room_drops_only_that_rooms_entries(self) -> None:
    repo = MucNickJidCacheRepository(self.db)
    await repo.upsert(room_jid="room@muc.example.com", nick="alice", real_bare_jid="alice@example.com")
    await repo.upsert(room_jid="room@muc.example.com", nick="bob", real_bare_jid="bob@example.com")
    await repo.upsert(room_jid="other@muc.example.com", nick="alice", real_bare_jid="alice@example.com")
    self.assertEqual(await repo.delete_for_room("room@muc.example.com"), 2)
    self.assertIsNone(await repo.lookup("room@muc.example.com", "alice"))
    self.assertIsNone(await repo.lookup("room@muc.example.com", "bob"))
    self.assertEqual(await repo.lookup("other@muc.example.com", "alice"), "alice@example.com")


class IdempotencyRepositoryTest(RepositoryTestCase):
  async def test_insert_if_absent_stores_and_duplicate_returns_winner(self) -> None:
    repo = IdempotencyRepository(self.db, clock=fixed_clock)
    self.assertIsNone(await repo.get("key-1"))
    response: JsonValue = {"sent": True, "message_ids": ["a", "b"], "results": [{"status": "succeeded"}]}
    self.assertIsNone(
      await repo.insert_if_absent(idem_key="key-1", request_hash="hash-1", status_code=200, response=response)
    )
    record = await repo.get("key-1")
    assert record is not None
    self.assertEqual(record.idem_key, "key-1")
    self.assertEqual(record.request_hash, "hash-1")
    self.assertEqual(record.status_code, 200)
    self.assertEqual(record.response, response)
    self.assertEqual(record.created_at_ms, FIXED_MS)
    # A losing concurrent call must not overwrite the stored row: the caller
    # is expected to return the winner's response instead of its own.
    winner = await repo.insert_if_absent(idem_key="key-1", request_hash="hash-2", status_code=422, response={})
    assert winner is not None
    self.assertEqual(winner, record)

  async def test_delete_older_than(self) -> None:
    await IdempotencyRepository(self.db, clock=earlier_clock).insert_if_absent(
      idem_key="old", request_hash="h", status_code=200, response={}
    )
    await IdempotencyRepository(self.db, clock=later_clock).insert_if_absent(
      idem_key="new", request_hash="h", status_code=200, response={}
    )
    repo = IdempotencyRepository(self.db, clock=fixed_clock)
    self.assertEqual(await repo.delete_older_than(FIXED_MS), 1)
    self.assertIsNone(await repo.get("old"))
    self.assertIsNotNone(await repo.get("new"))


class JsonCodecTest(unittest.TestCase):
  def test_dumps_uses_compact_separators(self) -> None:
    self.assertEqual(dumps_json({"a": 1, "b": [True, None, "x"]}), '{"a":1,"b":[true,null,"x"]}')

  def test_dumps_and_loads_round_trip(self) -> None:
    value = {"text": "你好", "nested": {"n": 1.5, "flag": False}, "empty": None}
    self.assertEqual(loads_json(dumps_json(value)), value)

  def test_dumps_rejects_values_without_valid_json_representation(self) -> None:
    with self.assertRaises(ValueError):
      dumps_json({"bad": float("nan")})


class ClockTest(unittest.TestCase):
  def test_now_ms_returns_epoch_milliseconds(self) -> None:
    value = now_ms()
    self.assertIsInstance(value, int)
    self.assertLess(abs(value - int(time.time() * 1000)), 5000)
