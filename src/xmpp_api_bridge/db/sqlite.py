"""SQLite connection management, connection pragmas and schema migrations.

This module is the single home for the database schema (see AGENTS.md,
"Single homes"): every DDL statement in the project lives in ``MIGRATIONS``.
Migrations are append-only: shipped entries must never be edited, only new
entries may be appended with the next consecutive version number. The applied
version is tracked with ``PRAGMA user_version`` and each migration (schema
statements plus the version bump) runs inside one ``BEGIN IMMEDIATE``
transaction, so a crash or failure leaves the database at the previous version.
"""

import asyncio
import contextlib
import sqlite3
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import cast

import aiosqlite


class DatabaseError(Exception):
  """Raised when the database cannot be opened, configured or migrated."""


@dataclass(frozen=True, slots=True)
class Migration:
  """One append-only schema migration applied as an atomic transaction."""

  version: int
  name: str
  statements: tuple[str, ...]


_MIGRATION_1_STATEMENTS: tuple[str, ...] = (
  # 1. Global metadata (instance_epoch, direct-chat MAM cursors, ...).
  """
  CREATE TABLE meta (
      key        TEXT PRIMARY KEY,
      value      TEXT NOT NULL,
      updated_at INTEGER NOT NULL
  )
  """,
  # 2. OMEMO keys, ratchet sessions, device lists and trust state for
  #    python-omemo's Storage contract.
  """
  CREATE TABLE omemo_kv (
      key        TEXT PRIMARY KEY,
      value_json TEXT NOT NULL,
      updated_at INTEGER NOT NULL
  )
  """,
  # 3. Inbound event log (read-only for consumers, pruned by TTL).
  """
  CREATE TABLE updates (
      seq            INTEGER PRIMARY KEY AUTOINCREMENT,
      type           TEXT NOT NULL,
      dedup_key      TEXT,
      payload_json   TEXT NOT NULL,
      raw_xml        TEXT,
      created_at_ms  INTEGER NOT NULL
  )
  """,
  # Partial unique index: dedup_key only needs to be unique when present.
  """
  CREATE UNIQUE INDEX idx_updates_dedup
      ON updates(dedup_key) WHERE dedup_key IS NOT NULL
  """,
  """
  CREATE INDEX idx_updates_created_at
      ON updates(created_at_ms)
  """,
  # 4. Inbound media references (no file store, pruned by TTL).
  """
  CREATE TABLE media_refs (
      media_id       TEXT PRIMARY KEY,
      source_url     TEXT NOT NULL,
      is_encrypted   INTEGER NOT NULL,
      filename       TEXT,
      mime_type      TEXT,
      chat_jid       TEXT NOT NULL,
      created_at_ms  INTEGER NOT NULL
  )
  """,
  """
  CREATE INDEX idx_media_refs_created_at
      ON media_refs(created_at_ms)
  """,
  # 5. Persisted MUC rooms with their per-room MAM cursors.
  """
  CREATE TABLE rooms (
      room_jid       TEXT PRIMARY KEY,
      nick           TEXT NOT NULL,
      password       TEXT,
      last_mam_id    TEXT,
      last_mam_ts_ms INTEGER,
      joined_at_ms   INTEGER NOT NULL
  )
  """,
  # 6. MUC nick -> real bare JID cache (resolves senders of archived messages).
  """
  CREATE TABLE muc_nick_jid_cache (
      room_jid       TEXT NOT NULL,
      nick           TEXT NOT NULL,
      real_bare_jid  TEXT NOT NULL,
      updated_at_ms  INTEGER NOT NULL,
      PRIMARY KEY (room_jid, nick)
  )
  """,
  # 7. Idempotency cache for send endpoints (pruned by TTL).
  """
  CREATE TABLE idempotency_keys (
      idem_key       TEXT PRIMARY KEY,
      request_hash   TEXT NOT NULL,
      status_code    INTEGER NOT NULL,
      response_json  TEXT NOT NULL,
      created_at_ms  INTEGER NOT NULL
  )
  """,
  """
  CREATE INDEX idx_idempotency_created_at
      ON idempotency_keys(created_at_ms)
  """,
)

MIGRATIONS: tuple[Migration, ...] = (Migration(version=1, name="initial_schema", statements=_MIGRATION_1_STATEMENTS),)

# Per-connection settings required by the architecture invariants (AGENTS.md).
# journal_mode is persistent in the file but re-asserted on every connection;
# synchronous, foreign_keys and busy_timeout are per-connection and therefore
# must be set on each open.
_CONNECTION_PRAGMAS: tuple[str, ...] = (
  "PRAGMA synchronous = FULL",
  "PRAGMA foreign_keys = ON",
  "PRAGMA busy_timeout = 5000",
)


def _validate_migrations(migrations: Sequence[Migration]) -> None:
  for expected, migration in enumerate(migrations, start=1):
    if migration.version != expected:
      raise ValueError(
        f"migrations must be numbered consecutively from 1: expected version {expected}, got {migration.version}"
      )


async def _execute(connection: aiosqlite.Connection, sql: str) -> None:
  async with connection.execute(sql):
    pass


async def _unwind_transaction(connection: aiosqlite.Connection) -> None:
  """Best-effort ``ROLLBACK`` of an open transaction.

  aiosqlite queues a statement before the awaiting task sees its result, so a
  cancellation or a failed ``COMMIT`` can land while ``BEGIN`` is still
  executing (or has already taken effect). Every unwind therefore
  unconditionally attempts ``ROLLBACK``: when no transaction is active the
  driver raises and the suppression swallows it. The suppression is
  deliberately broad (``Exception``, not just ``sqlite3.Error``) because the
  unwind must never mask the exception that triggered it, e.g. a driver
  ``ValueError`` from a connection closed mid-transaction.
  """
  with contextlib.suppress(Exception):
    await _execute(connection, "ROLLBACK")


async def _user_version(connection: aiosqlite.Connection) -> int:
  async with connection.execute("PRAGMA user_version") as cursor:
    row = await cursor.fetchone()
  assert row is not None  # PRAGMA user_version always returns exactly one row.
  return cast("tuple[int]", tuple(row))[0]


async def _existing_tables(connection: aiosqlite.Connection) -> list[str]:
  async with connection.execute(
    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
  ) as cursor:
    rows = await cursor.fetchall()
  return [cast("tuple[str]", tuple(row))[0] for row in rows]


async def _apply_pragmas(connection: aiosqlite.Connection) -> None:
  try:
    async with connection.execute("PRAGMA journal_mode = WAL") as cursor:
      row = await cursor.fetchone()
    mode: object = None if row is None else cast("object", row[0])
    if mode != "wal":
      raise DatabaseError(f"SQLite refused WAL journal mode (got {mode!r})")
    for statement in _CONNECTION_PRAGMAS:
      await _execute(connection, statement)
  except sqlite3.Error as exc:
    raise DatabaseError(f"failed to configure SQLite connection: {exc}") from exc


async def apply_migrations(connection: aiosqlite.Connection, migrations: Sequence[Migration] = MIGRATIONS) -> int:
  """Apply all pending migrations in order and return the resulting schema version.

  Each migration runs in its own transaction together with its
  ``PRAGMA user_version`` bump; ``PRAGMA user_version`` is transactional in
  SQLite, so a failing migration rolls back both schema and version.
  """
  _validate_migrations(migrations)
  current = await _user_version(connection)
  latest = migrations[-1].version if migrations else 0
  if current > latest:
    raise DatabaseError(f"database schema version {current} is newer than the newest supported version {latest}")
  if current == 0:
    tables = await _existing_tables(connection)
    if tables:
      raise DatabaseError(
        f"database has no schema version but already contains tables ({', '.join(tables)}); "
        "refusing to migrate an unknown schema"
      )
  for migration in migrations:
    if migration.version <= current:
      continue
    try:
      await _execute(connection, "BEGIN IMMEDIATE")
      try:
        for statement in migration.statements:
          await _execute(connection, statement)
        await _execute(connection, f"PRAGMA user_version = {migration.version:d}")
        # COMMIT stays inside the guarded block: its failure (e.g. a deferred
        # constraint, or a cancellation landing on the await) must unwind the
        # migration transaction like any other failure.
        await _execute(connection, "COMMIT")
      except BaseException:
        await _unwind_transaction(connection)
        raise
    except sqlite3.Error as exc:
      raise DatabaseError(f"migration {migration.version} ({migration.name}) failed: {exc}") from exc
  return latest


class Database:
  """One open SQLite connection configured for the bridge.

  The connection runs in autocommit mode (``isolation_level=None``), so every
  single statement is committed immediately; use :meth:`transaction` for
  multi-statement atomic blocks. ``transaction`` must not be nested.

  The statement methods and the :attr:`connection` property are package-internal: only the repositories
  and the OMEMO storage of this package may call them. Modules outside the ``db`` package go through the
  repositories for data access and through :meth:`transaction` for atomic blocks (see AGENTS.md,
  "Module boundaries — Kotlin-style encapsulation").

  Statement methods (:meth:`execute`, :meth:`execute_insert`, :meth:`fetch_one`,
  :meth:`fetch_all`) translate every ``sqlite3.Error`` into
  :class:`DatabaseError` (see :meth:`_statement`), so callers above this class
  handle a single exception type; the original driver exception remains
  available as ``__cause__``.

  The connection is shared between all tasks of the process, and SQLite
  transactions are per-connection: while :meth:`transaction` is open, every
  statement from any other task would execute inside that transaction and
  share its fate (including being erased by its rollback). Any statement
  issued from a task other than the transaction owner therefore raises
  :class:`DatabaseError` instead of corrupting data. :meth:`transaction` is
  only safe where no other task touches the database while it is held.
  """

  def __init__(self, path: Path, connection: aiosqlite.Connection) -> None:
    self.path = path
    self._connection: aiosqlite.Connection | None = connection
    self._transaction_task: asyncio.Task[object] | None = None

  @classmethod
  async def open(cls, path: str | Path, *, migrations: Sequence[Migration] = MIGRATIONS) -> Database:
    """Open (creating if needed) the database, enforce pragmas and migrate."""
    sqlite_path = Path(path)
    try:
      sqlite_path.parent.mkdir(parents=True, exist_ok=True)
      connection = await aiosqlite.connect(sqlite_path, isolation_level=None)
    except (OSError, sqlite3.Error) as exc:
      raise DatabaseError(f"cannot open SQLite database {sqlite_path}: {exc}") from exc
    try:
      await _apply_pragmas(connection)
      await apply_migrations(connection, migrations)
    except BaseException:
      with contextlib.suppress(Exception):
        await connection.close()
      raise
    return cls(sqlite_path, connection)

  @property
  def connection(self) -> aiosqlite.Connection:
    """Raw aiosqlite access; bypasses the cross-transaction task guard of :meth:`execute`.

    Package-internal: see the class docstring for the audience restriction.
    """
    if self._connection is None:
      raise DatabaseError("database connection is closed")
    return self._connection

  async def close(self) -> None:
    """Close the connection and release any open transaction claim.

    Closing while a transaction is open discards its uncommitted changes
    (sqlite does not commit implicitly on close); the claim must be released
    as well, so later statements fail with the closed-connection message
    instead of the cross-task transaction guard message of
    :meth:`_check_transaction_owner`.
    """
    connection = self._connection
    if connection is None:
      return
    self._connection = None
    self._transaction_task = None
    await connection.close()

  @asynccontextmanager
  async def transaction(self) -> AsyncGenerator[None]:
    """Run a block inside one ``BEGIN IMMEDIATE`` transaction.

    While the transaction is open, statements from any other task raise
    :class:`DatabaseError` (see the class docstring for why). Every exit path,
    including a cancellation that lands while ``BEGIN`` is still executing,
    goes through :func:`_unwind_transaction` so the connection never stays in
    an ownerless open transaction. Failures of ``BEGIN`` or ``COMMIT`` raise
    :class:`DatabaseError`; exceptions raised by the body propagate unchanged.
    """
    connection = self.connection
    if self._transaction_task is not None and self._transaction_task is not asyncio.current_task():
      raise DatabaseError("another task holds an open database transaction")
    if connection.in_transaction:
      raise DatabaseError("nested database transactions are not supported")
    self._transaction_task = asyncio.current_task()
    try:
      try:
        await _execute(connection, "BEGIN IMMEDIATE")
      except sqlite3.Error as exc:
        await _unwind_transaction(connection)
        raise DatabaseError(f"failed to begin database transaction: {exc}") from exc
      except BaseException:
        await _unwind_transaction(connection)
        raise
      try:
        yield
      except BaseException:
        await _unwind_transaction(connection)
        raise
      try:
        await _execute(connection, "COMMIT")
      except sqlite3.Error as exc:
        await _unwind_transaction(connection)
        raise DatabaseError(f"failed to commit database transaction: {exc}") from exc
      except BaseException:  # pragma: no cover - cancelling the fast COMMIT await is not hermetically testable
        # aiosqlite runs queued statements even when the awaiting task was
        # cancelled, so a failed COMMIT can leave the transaction open while
        # the coroutine only sees the cancellation; the unwind mirrors the
        # BEGIN path (see _unwind_transaction for the suppression policy).
        await _unwind_transaction(connection)
        raise
    finally:
      self._transaction_task = None

  def _check_transaction_owner(self) -> None:
    """Reject statements from tasks other than the open transaction's owner."""
    if self._transaction_task is not None and self._transaction_task is not asyncio.current_task():
      raise DatabaseError(
        "another task holds an open database transaction; statements from other tasks would join it and share its fate"
      )

  @asynccontextmanager
  async def _statement(self, sql: str, parameters: Sequence[object]) -> AsyncGenerator[aiosqlite.Cursor]:
    """Yield one executed cursor, translating driver failures into :class:`DatabaseError`.

    See the class docstring for the single-exception-type contract; the
    original driver exception stays available as ``__cause__``.
    """
    self._check_transaction_owner()
    try:
      async with self.connection.execute(sql, parameters) as cursor:
        yield cursor
    except sqlite3.Error as exc:
      raise DatabaseError(f"database statement failed: {exc}") from exc

  async def execute(self, sql: str, parameters: Sequence[object] = ()) -> int:
    """Execute a DML statement and return the number of affected rows.

    Non-DML statements (``SELECT``, ``PRAGMA``) report ``rowcount`` ``-1``;
    use :meth:`fetch_one` / :meth:`fetch_all` for queries.
    """
    async with self._statement(sql, parameters) as cursor:
      return cursor.rowcount

  async def execute_insert(self, sql: str, parameters: Sequence[object] = ()) -> tuple[int, int | None]:
    """Execute an ``INSERT`` and return ``(rowcount, lastrowid)``.

    ``rowcount`` is ``0`` when the statement (e.g. ``INSERT OR IGNORE``)
    inserted nothing; ``lastrowid`` is only meaningful when it did.
    """
    async with self._statement(sql, parameters) as cursor:
      return cursor.rowcount, cursor.lastrowid

  async def fetch_one(self, sql: str, parameters: Sequence[object] = ()) -> tuple[object, ...] | None:
    """Execute a query and return the first row, or ``None`` when there is none."""
    async with self._statement(sql, parameters) as cursor:
      row = await cursor.fetchone()
    if row is None:
      return None
    return cast("tuple[object, ...]", tuple(row))

  async def fetch_all(self, sql: str, parameters: Sequence[object] = ()) -> list[tuple[object, ...]]:
    """Execute a query and return all rows."""
    async with self._statement(sql, parameters) as cursor:
      rows = await cursor.fetchall()
    return [cast("tuple[object, ...]", tuple(row)) for row in rows]
