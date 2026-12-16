import asyncio
import contextlib
import sqlite3
import tempfile
import unittest
from pathlib import Path

import aiosqlite

from xmpp_api_bridge.db.sqlite import (
  MIGRATIONS,
  Database,
  DatabaseError,
  Migration,
  apply_migrations,
)

EXPECTED_TABLES = {
  "idempotency_keys",
  "media_refs",
  "meta",
  "muc_nick_jid_cache",
  "omemo_kv",
  "rooms",
  "updates",
}
EXPECTED_INDEXES = {
  "idx_idempotency_created_at",
  "idx_media_refs_created_at",
  "idx_updates_created_at",
  "idx_updates_dedup",
}


class DatabaseOpenTest(unittest.IsolatedAsyncioTestCase):
  def setUp(self) -> None:
    self._tmp: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)

  async def _open(self, path: Path | None = None) -> Database:
    db = await Database.open(self.tmp_path / "bridge.db" if path is None else path)
    self.addAsyncCleanup(db.close)
    return db

  async def test_open_applies_required_pragmas(self) -> None:
    db = await self._open()
    self.assertEqual(await db.fetch_one("PRAGMA journal_mode"), ("wal",))
    self.assertEqual(await db.fetch_one("PRAGMA synchronous"), (2,))
    self.assertEqual(await db.fetch_one("PRAGMA foreign_keys"), (1,))
    self.assertEqual(await db.fetch_one("PRAGMA busy_timeout"), (5000,))

  async def test_open_creates_schema_and_version(self) -> None:
    db = await self._open()
    self.assertEqual(await db.fetch_one("PRAGMA user_version"), (1,))
    table_rows = await db.fetch_all("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
    index_rows = await db.fetch_all("SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%'")
    self.assertEqual({row[0] for row in table_rows}, EXPECTED_TABLES)
    self.assertEqual({row[0] for row in index_rows}, EXPECTED_INDEXES)

  async def test_open_creates_missing_parent_directories(self) -> None:
    path = self.tmp_path / "nested" / "data" / "bridge.db"
    await self._open(path)
    self.assertTrue(path.exists())

  async def test_open_reuses_existing_database(self) -> None:
    db = await self._open()
    await db.execute("INSERT INTO meta (key, value, updated_at) VALUES (?, ?, ?)", ("probe", "kept", 1))
    await db.close()
    reopened = await self._open()
    self.assertEqual(await reopened.fetch_one("SELECT value FROM meta WHERE key = ?", ("probe",)), ("kept",))
    self.assertEqual(await reopened.fetch_one("PRAGMA user_version"), (1,))

  async def test_close_is_idempotent_and_blocks_reuse(self) -> None:
    db = await self._open()
    await db.close()
    await db.close()
    with self.assertRaises(DatabaseError):
      _ = db.connection

  async def test_open_rejects_non_wal_journal_mode(self) -> None:
    with self.assertRaises(DatabaseError) as context:
      await Database.open(":memory:")
    self.assertIn("WAL", str(context.exception))

  async def test_open_rejects_garbage_file(self) -> None:
    # The connection itself opens lazily, so the "file is not a database"
    # error only surfaces on the first pragma statement.
    path = self.tmp_path / "garbage.db"
    path.write_bytes(b"this is not a sqlite database" * 32)
    with self.assertRaises(DatabaseError) as context:
      await Database.open(path)
    self.assertIn("failed to configure SQLite connection", str(context.exception))

  async def test_open_wraps_missing_parent_error(self) -> None:
    blocker = self.tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")
    with self.assertRaises(DatabaseError) as context:
      await Database.open(blocker / "bridge.db")
    self.assertIn("cannot open SQLite database", str(context.exception))

  async def test_open_wraps_directory_path_error(self) -> None:
    with self.assertRaises(DatabaseError) as context:
      await Database.open(self.tmp_path)
    self.assertIn("cannot open SQLite database", str(context.exception))

  async def test_open_rejects_newer_schema_version(self) -> None:
    db = await self._open()
    await db.execute("PRAGMA user_version = 2")
    await db.close()
    with self.assertRaises(DatabaseError) as context:
      await Database.open(self.tmp_path / "bridge.db")
    self.assertIn("newer", str(context.exception))

  async def test_open_rejects_unversioned_existing_tables(self) -> None:
    path = self.tmp_path / "legacy.db"
    legacy = await Database.open(path, migrations=())
    self.addAsyncCleanup(legacy.close)
    await legacy.execute("CREATE TABLE stray (x INTEGER)")
    await legacy.close()
    with self.assertRaises(DatabaseError) as context:
      await Database.open(path)
    self.assertIn("stray", str(context.exception))


class DatabaseTransactionTest(unittest.IsolatedAsyncioTestCase):
  def setUp(self) -> None:
    self._tmp: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)

  async def asyncSetUp(self) -> None:
    self.db_path = self.tmp_path / "bridge.db"
    self.db = await Database.open(self.db_path)
    self.addAsyncCleanup(self.db.close)

  async def test_transaction_commits(self) -> None:
    self.assertFalse(self.db.connection.in_transaction)
    async with self.db.transaction():
      await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES (?, ?, ?)", ("k", "v", 1))
    self.assertFalse(self.db.connection.in_transaction)
    self.assertEqual(await self.db.fetch_one("SELECT value FROM meta WHERE key = ?", ("k",)), ("v",))

  async def test_transaction_rolls_back_on_error(self) -> None:
    with self.assertRaises(RuntimeError):
      async with self.db.transaction():
        await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES (?, ?, ?)", ("k", "v", 1))
        raise RuntimeError("boom")
    self.assertIsNone(await self.db.fetch_one("SELECT value FROM meta WHERE key = ?", ("k",)))
    self.assertFalse(self.db.connection.in_transaction)

  async def test_transaction_rejects_nesting(self) -> None:
    async with self.db.transaction():
      with self.assertRaises(DatabaseError):
        async with self.db.transaction():
          pass

  async def test_transaction_rejects_statements_from_other_tasks(self) -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def owner() -> None:
      async with self.db.transaction():
        started.set()
        await release.wait()  # keep the transaction open while the other task runs

    owner_task = asyncio.create_task(owner())
    await started.wait()
    # Every statement path must fail loudly instead of silently joining the
    # open transaction and sharing its commit or rollback fate.
    with self.assertRaises(DatabaseError):
      await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES ('intruder', 'v', 1)")
    with self.assertRaises(DatabaseError):
      await self.db.fetch_one("SELECT value FROM meta WHERE key = 'intruder'")
    with self.assertRaises(DatabaseError):
      async with contextlib.AsyncExitStack() as stack:
        await stack.enter_async_context(self.db.transaction())
    release.set()
    await owner_task
    # The rejected statements never ran, and the owner released its claim.
    self.assertIsNone(await self.db.fetch_one("SELECT value FROM meta WHERE key = 'intruder'"))
    self.assertEqual(await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES ('later', 'v', 1)"), 1)

  async def test_owner_guard_clears_after_commit(self) -> None:
    async def owner() -> None:
      async with self.db.transaction():
        await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES ('guard', 'v', 1)")

    await asyncio.create_task(owner())
    # The main task differs from the (finished) owner task, so this fails
    # unless the owner claim was released on commit.
    self.assertEqual(await self.db.fetch_one("SELECT value FROM meta WHERE key = 'guard'"), ("v",))

  async def test_owner_guard_clears_after_rollback(self) -> None:
    async def owner() -> None:
      async with self.db.transaction():
        raise RuntimeError("boom")

    with self.assertRaises(RuntimeError):
      await asyncio.create_task(owner())
    # Same check after a rollback instead of a commit.
    self.assertEqual(await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES ('guard', 'v', 1)"), 1)

  async def test_close_during_transaction_reports_closed_afterwards(self) -> None:
    """Closing while a transaction is open must release the owner claim.

    ``close()`` discards the uncommitted changes of the open transaction; if
    the claim survived, later statements would fail with the cross-task
    transaction guard message instead of the closed-connection one.
    """
    started = asyncio.Event()
    suspended = asyncio.Event()  # never set: the owner stays suspended until cancelled

    async def owner() -> None:
      async with self.db.transaction():
        started.set()
        await suspended.wait()

    owner_task = asyncio.create_task(owner())
    await started.wait()
    await self.db.close()
    with self.assertRaises(DatabaseError) as context:
      await self.db.execute("SELECT 1")
    self.assertIn("closed", str(context.exception))
    # Join the cancelled owner: its unwind must tolerate the closed connection
    # instead of replacing the cancellation with a new error.
    owner_task.cancel()
    with self.assertRaises(asyncio.CancelledError):
      await owner_task

  async def test_transaction_wraps_commit_failure_and_unwinds(self) -> None:
    # A deferred foreign key only fails at COMMIT time, so this exercises the
    # commit-failure path hermetically.
    await self.db.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
    await self.db.execute(
      "CREATE TABLE child (pid INTEGER NOT NULL REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)"
    )
    with self.assertRaises(DatabaseError) as context:
      async with self.db.transaction():
        await self.db.execute("INSERT INTO child (pid) VALUES (1)")
    self.assertIn("failed to commit", str(context.exception))
    # The failure branch rolled the open transaction back; the violating row is
    # gone and the connection accepts a new transaction.
    self.assertFalse(self.db.connection.in_transaction)
    self.assertEqual(await self.db.fetch_one("SELECT COUNT(*) FROM child"), (0,))
    async with self.db.transaction():
      await self.db.execute("INSERT INTO parent (id) VALUES (1)")
    self.assertEqual(await self.db.fetch_one("SELECT COUNT(*) FROM parent"), (1,))

  async def test_transaction_wraps_begin_failure_and_unwinds(self) -> None:
    # A second connection holding the write lock keeps BEGIN IMMEDIATE from
    # acquiring it; a short busy timeout turns the wait into a fast, hermetic
    # failure instead of the configured five seconds.
    locker = sqlite3.connect(self.db_path)
    self.addCleanup(locker.close)
    locker.execute("BEGIN IMMEDIATE")
    await self.db.execute("PRAGMA busy_timeout = 50")
    try:
      with self.assertRaises(DatabaseError) as context:
        async with self.db.transaction():
          pass
      self.assertIn("failed to begin", str(context.exception))
    finally:
      await self.db.execute("PRAGMA busy_timeout = 5000")
    locker.rollback()
    # The failed BEGIN left no open transaction behind and the connection is
    # immediately usable again.
    self.assertFalse(self.db.connection.in_transaction)
    async with self.db.transaction():
      await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES ('after', 'v', 1)")
    self.assertEqual(await self.db.fetch_one("SELECT value FROM meta WHERE key = 'after'"), ("v",))

  async def test_cancellation_while_begin_executes_unwinds(self) -> None:
    """A task cancelled while BEGIN is still executing must not leave an open transaction.

    aiosqlite queues a statement before the awaiting task sees its result, so
    a cancellation lands at the ``BEGIN`` await while BEGIN still takes effect
    on the connection; the unwind's ``ROLLBACK`` must then clean it up. A
    second connection holds the write lock, which keeps BEGIN from finishing
    until the lock is released and makes the window deterministic.
    """
    locker = sqlite3.connect(self.db_path)
    self.addCleanup(locker.close)
    locker.execute("BEGIN IMMEDIATE")  # hold the write lock

    enter_task = asyncio.create_task(self.db.transaction().__aenter__())
    await asyncio.sleep(0)  # let the task queue BEGIN and suspend on it
    enter_task.cancel()  # BEGIN cannot have finished: the write lock is held
    locker.rollback()  # release the lock; BEGIN completes, then ROLLBACK runs
    with self.assertRaises(asyncio.CancelledError):
      await enter_task
    # The unwind rolled the half-opened transaction back and the connection is
    # immediately usable again.
    self.assertFalse(self.db.connection.in_transaction)
    async with self.db.transaction():
      await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES ('post', 'v', 1)")
    self.assertEqual(await self.db.fetch_one("SELECT value FROM meta WHERE key = 'post'"), ("v",))


class DatabaseStatementTest(unittest.IsolatedAsyncioTestCase):
  def setUp(self) -> None:
    self._tmp: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)

  async def asyncSetUp(self) -> None:
    self.db = await Database.open(self.tmp_path / "bridge.db")
    self.addAsyncCleanup(self.db.close)

  async def test_statement_errors_surface_as_database_error(self) -> None:
    """Driver failures must surface as DatabaseError, never as raw sqlite3.Error.

    ``Database`` is the single translation point for SQL errors (see its class
    docstring): the repositories and the OMEMO storage above it handle one
    exception type, with the driver error preserved as ``__cause__``.
    """
    with self.assertRaises(DatabaseError) as syntax_context:
      await self.db.execute("NOT VALID SQL")
    self.assertNotIsInstance(syntax_context.exception, sqlite3.Error)
    self.assertIsInstance(syntax_context.exception.__cause__, sqlite3.Error)
    with self.assertRaises(DatabaseError):
      await self.db.fetch_one("NOT VALID SQL")
    with self.assertRaises(DatabaseError):
      await self.db.fetch_all("SELECT * FROM missing_table")
    await self.db.execute_insert("INSERT INTO meta (key, value, updated_at) VALUES ('dup', 'v', 1)")
    with self.assertRaises(DatabaseError) as pk_context:
      await self.db.execute_insert("INSERT INTO meta (key, value, updated_at) VALUES ('dup', 'v', 2)")
    self.assertIsInstance(pk_context.exception.__cause__, sqlite3.IntegrityError)

  async def test_statement_error_inside_transaction_rolls_back(self) -> None:
    """A wrapped statement failure inside a transaction must still unwind it."""
    with self.assertRaises(DatabaseError):
      async with self.db.transaction():
        await self.db.execute("INSERT INTO meta (key, value, updated_at) VALUES ('k', 'v', 1)")
        await self.db.execute("NOT VALID SQL")
    self.assertIsNone(await self.db.fetch_one("SELECT value FROM meta WHERE key = 'k'"))


class MigrationRunnerTest(unittest.IsolatedAsyncioTestCase):
  def setUp(self) -> None:
    self._tmp: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)

  async def _connection(self) -> tuple[aiosqlite.Connection, Database]:
    path = self.tmp_path / "migrate.db"
    connection = await aiosqlite.connect(path, isolation_level=None)
    self.addAsyncCleanup(connection.close)
    return connection, Database(path, connection)

  async def test_applies_pending_migrations_and_is_idempotent(self) -> None:
    connection, db = await self._connection()
    migrations = (
      Migration(version=1, name="one", statements=("CREATE TABLE a (x INTEGER)",)),
      Migration(
        version=2,
        name="two",
        statements=("CREATE TABLE b (y TEXT)", "CREATE INDEX idx_b_y ON b(y)"),
      ),
    )
    self.assertEqual(await apply_migrations(connection, migrations), 2)
    self.assertEqual(await db.fetch_one("PRAGMA user_version"), (2,))
    self.assertEqual(
      await db.fetch_all("SELECT name FROM sqlite_master WHERE name IN ('a', 'b', 'idx_b_y') ORDER BY name"),
      [("a",), ("b",), ("idx_b_y",)],
    )
    # A second run skips applied migrations (plain CREATE TABLE would fail if re-run).
    self.assertEqual(await apply_migrations(connection, migrations), 2)

  async def test_applies_only_missing_migrations(self) -> None:
    connection, db = await self._connection()
    migrations = (
      Migration(version=1, name="one", statements=("CREATE TABLE a (x INTEGER)",)),
      Migration(version=2, name="two", statements=("CREATE TABLE b (y TEXT)",)),
    )
    self.assertEqual(await apply_migrations(connection, migrations[:1]), 1)
    self.assertEqual(await db.fetch_one("PRAGMA user_version"), (1,))
    self.assertEqual(await apply_migrations(connection, migrations), 2)
    self.assertEqual(await db.fetch_one("SELECT name FROM sqlite_master WHERE name = 'b'"), ("b",))

  async def test_failing_migration_rolls_back_schema_and_version(self) -> None:
    connection, db = await self._connection()
    migrations = (
      Migration(version=1, name="one", statements=("CREATE TABLE a (x INTEGER)",)),
      Migration(
        version=2,
        name="broken",
        statements=("CREATE TABLE b (y TEXT)", "NOT VALID SQL"),
      ),
    )
    with self.assertRaises(DatabaseError) as context:
      await apply_migrations(connection, migrations)
    message = str(context.exception)
    self.assertIn("2", message)
    self.assertIn("broken", message)
    self.assertEqual(await db.fetch_one("PRAGMA user_version"), (1,))
    self.assertEqual(await db.fetch_one("SELECT name FROM sqlite_master WHERE name = 'a'"), ("a",))
    self.assertIsNone(await db.fetch_one("SELECT name FROM sqlite_master WHERE name = 'b'"))

  async def test_commit_failure_rolls_back_schema_and_version(self) -> None:
    # A deferred foreign key only fails at COMMIT time, so this exercises the
    # COMMIT-failure path of the migration transaction hermetically. The runner
    # test connections default to foreign_keys = OFF, so enable it explicitly.
    connection, db = await self._connection()
    await db.execute("PRAGMA foreign_keys = ON")
    migrations = (
      Migration(version=1, name="one", statements=("CREATE TABLE a (x INTEGER)",)),
      Migration(
        version=2,
        name="deferred_fk_violation",
        statements=(
          "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
          "CREATE TABLE child (pid INTEGER NOT NULL REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)",
          "INSERT INTO child (pid) VALUES (1)",
        ),
      ),
    )
    with self.assertRaises(DatabaseError) as context:
      await apply_migrations(connection, migrations)
    message = str(context.exception)
    self.assertIn("2", message)
    self.assertIn("deferred_fk_violation", message)
    # Migration 1 survived; migration 2 is fully rolled back including its
    # COMMIT-time failure, and the connection is immediately usable again.
    self.assertEqual(await db.fetch_one("PRAGMA user_version"), (1,))
    self.assertEqual(await db.fetch_one("SELECT name FROM sqlite_master WHERE name = 'a'"), ("a",))
    self.assertIsNone(await db.fetch_one("SELECT name FROM sqlite_master WHERE name = 'parent'"))
    self.assertIsNone(await db.fetch_one("SELECT name FROM sqlite_master WHERE name = 'child'"))
    self.assertFalse(db.connection.in_transaction)

  async def test_validation_rejects_non_consecutive_migrations(self) -> None:
    connection, _ = await self._connection()
    bad_lists = (
      (Migration(version=2, name="skip", statements=()),),
      (
        Migration(version=1, name="one", statements=()),
        Migration(version=3, name="gap", statements=()),
      ),
      (
        Migration(version=1, name="one", statements=()),
        Migration(version=1, name="dup", statements=()),
      ),
    )
    for migrations in bad_lists:
      with self.subTest(versions=[m.version for m in migrations]):
        with self.assertRaises(ValueError):
          await apply_migrations(connection, migrations)

  async def test_rejects_newer_user_version(self) -> None:
    connection, db = await self._connection()
    await db.execute("PRAGMA user_version = 9")
    with self.assertRaises(DatabaseError) as context:
      await apply_migrations(connection, MIGRATIONS)
    self.assertIn("newer", str(context.exception))

  async def test_rejects_unversioned_existing_tables(self) -> None:
    connection, db = await self._connection()
    await db.execute("CREATE TABLE stray (x INTEGER)")
    with self.assertRaises(DatabaseError) as context:
      await apply_migrations(connection, MIGRATIONS)
    self.assertIn("stray", str(context.exception))

  async def test_empty_migration_list_returns_zero(self) -> None:
    connection, db = await self._connection()
    self.assertEqual(await apply_migrations(connection, ()), 0)
    self.assertEqual(await db.fetch_one("PRAGMA user_version"), (0,))

  def test_default_migrations_start_at_version_one(self) -> None:
    self.assertEqual([migration.version for migration in MIGRATIONS], [1])
