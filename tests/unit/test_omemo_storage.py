import asyncio
import sqlite3
import tempfile
import unittest
from pathlib import Path

from omemo import JSONType

from xmpp_api_bridge.db import (
  Database,
  OmemoStorageException,
  SqliteOmemoStorage,
  dumps_json,
)

FIXED_MS = 1_700_000_000_000
LATER_MS = FIXED_MS + 1000


def fixed_clock() -> int:
  return FIXED_MS


def later_clock() -> int:
  return LATER_MS


class SqliteOmemoStorageTest(unittest.IsolatedAsyncioTestCase):
  async def asyncSetUp(self) -> None:
    self._tmp = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)
    self.db_path = self.tmp_path / "bridge.db"
    self.db = await Database.open(self.db_path)
    self.addAsyncCleanup(self.db.close)
    self.storage = SqliteOmemoStorage(self.db, clock=fixed_clock)

  async def test_store_load_delete_round_trip(self) -> None:
    value: JSONType = {"ratchet": [1, 2, 3], "label": "session", "active": True, "extra": None}
    await self.storage.store("session:alice:123", value)
    loaded = await self.storage.load("session:alice:123")
    self.assertTrue(loaded.is_just)
    self.assertEqual(loaded.from_just(), value)
    await self.storage.delete("session:alice:123")
    self.assertTrue((await self.storage.load("session:alice:123")).is_nothing)

  async def test_load_missing_key_returns_nothing(self) -> None:
    self.assertTrue((await self.storage.load("missing")).is_nothing)

  async def test_delete_missing_key_is_a_noop(self) -> None:
    await self.storage.delete("missing")
    self.assertTrue((await self.storage.load("missing")).is_nothing)

  async def test_store_persists_immediately(self) -> None:
    value: JSONType = {"device_id": 42, "keys": ["a", "b"]}
    await self.storage.store("identity", value)
    raw = sqlite3.connect(self.db_path)
    try:
      row = raw.execute("SELECT value_json, updated_at FROM omemo_kv WHERE key = ?", ("identity",)).fetchone()
    finally:
      raw.close()
    self.assertEqual(row, (dumps_json(value), FIXED_MS))
    await self.storage.delete("identity")
    raw = sqlite3.connect(self.db_path)
    try:
      deleted = raw.execute("SELECT value_json FROM omemo_kv WHERE key = ?", ("identity",)).fetchone()
    finally:
      raw.close()
    self.assertIsNone(deleted)

  async def test_fresh_instance_reads_persisted_value(self) -> None:
    await self.storage.store("session", {"step": 1})
    fresh = SqliteOmemoStorage(self.db)
    loaded = await fresh.load("session")
    self.assertEqual(loaded.from_just(), {"step": 1})

  async def test_upsert_updates_value_and_timestamp(self) -> None:
    await self.storage.store("session", {"step": 1})
    await SqliteOmemoStorage(self.db, clock=later_clock).store("session", {"step": 2})
    loaded = await SqliteOmemoStorage(self.db).load("session")
    self.assertEqual(loaded.from_just(), {"step": 2})
    self.assertEqual(
      await self.db.fetch_one("SELECT value_json, updated_at FROM omemo_kv WHERE key = ?", ("session",)),
      ('{"step":2}', LATER_MS),
    )

  async def test_corrupt_stored_value_is_wrapped(self) -> None:
    """A stored value that is not valid JSON must surface as StorageException."""
    await self.db.execute("INSERT INTO omemo_kv (key, value_json, updated_at) VALUES ('corrupt', '{not json', 1)")
    with self.assertRaises(OmemoStorageException):
      await self.storage.load("corrupt")

  async def test_unencodable_value_is_wrapped(self) -> None:
    """A value without a valid JSON representation must surface as StorageException."""
    bad: JSONType = {"nan": float("nan")}
    with self.assertRaises(OmemoStorageException):
      await self.storage.store("bad", bad)
    self.assertIsNone(await self.db.fetch_one("SELECT value_json FROM omemo_kv WHERE key = 'bad'"))

  async def test_storage_errors_are_wrapped(self) -> None:
    await self.db.execute("DROP TABLE omemo_kv")
    with self.assertRaises(OmemoStorageException):
      await self.storage.store("key", {"a": 1})
    with self.assertRaises(OmemoStorageException):
      await self.storage.load("key")
    with self.assertRaises(OmemoStorageException):
      await self.storage.delete("key")

  async def test_transaction_guard_errors_are_wrapped(self) -> None:
    """A rejected statement must surface as StorageException, not DatabaseError.

    python-omemo's Storage contract requires the hooks to raise
    StorageException on every failure; like every other Database failure,
    the cross-task transaction guard raises DatabaseError, which the hooks
    must wrap.
    """
    started = asyncio.Event()
    release = asyncio.Event()

    async def holder() -> None:
      async with self.db.transaction():
        started.set()
        await release.wait()  # keep the guard active while storage is probed

    holder_task = asyncio.create_task(holder())
    await started.wait()
    try:
      with self.assertRaises(OmemoStorageException):
        await self.storage.store("guarded", {"v": 1})
      with self.assertRaises(OmemoStorageException):
        await self.storage.load("guarded")
      with self.assertRaises(OmemoStorageException):
        await self.storage.delete("guarded")
    finally:
      release.set()
      await holder_task

  async def test_closed_connection_errors_are_wrapped(self) -> None:
    """A closed connection raises DatabaseError, which must also be wrapped."""
    await self.db.close()
    with self.assertRaises(OmemoStorageException):
      await self.storage.load("key")
    with self.assertRaises(OmemoStorageException):
      await self.storage.store("key", {"v": 1})
    with self.assertRaises(OmemoStorageException):
      await self.storage.delete("key")
