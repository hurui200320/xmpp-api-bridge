"""Data access objects for the bridge's SQLite tables.

Each repository groups the queries of one table and owns its row decoding.
JSON columns are serialized and decoded through :mod:`json_codec`. Callers
combine repository calls with :meth:`Database.transaction` when a
multi-statement operation needs atomicity. All database failures surface as
:class:`~xmpp_api_bridge.db.sqlite.DatabaseError` (see :class:`Database` for
the single translation point); this module never catches or translates them.
"""

import uuid
from dataclasses import dataclass
from typing import cast

from .clock import Clock, now_ms
from .json_codec import JsonValue, dumps_json, loads_json
from .sqlite import Database

INSTANCE_EPOCH_KEY = "instance_epoch"


@dataclass(frozen=True, slots=True)
class UpdateRecord:
  """One row of the ``updates`` event log, with the payload already decoded."""

  seq: int
  type: str
  dedup_key: str | None
  payload: JsonValue
  raw_xml: str | None
  created_at_ms: int


@dataclass(frozen=True, slots=True)
class MediaRefRecord:
  """One row of the ``media_refs`` table."""

  media_id: str
  source_url: str
  is_encrypted: bool
  filename: str | None
  mime_type: str | None
  chat_jid: str
  created_at_ms: int


@dataclass(frozen=True, slots=True)
class RoomRecord:
  """One row of the ``rooms`` table."""

  room_jid: str
  nick: str
  password: str | None
  last_mam_id: str | None
  last_mam_ts_ms: int | None
  joined_at_ms: int


@dataclass(frozen=True, slots=True)
class IdempotencyRecord:
  """One row of the ``idempotency_keys`` table, with the response decoded."""

  idem_key: str
  request_hash: str
  status_code: int
  response: JsonValue
  created_at_ms: int


def _decode_update(row: tuple[object, ...]) -> UpdateRecord:
  seq, update_type, dedup_key, payload_json, raw_xml, created_at_ms = cast(
    "tuple[int, str, str | None, str, str | None, int]", row
  )
  return UpdateRecord(
    seq=seq,
    type=update_type,
    dedup_key=dedup_key,
    payload=loads_json(payload_json),
    raw_xml=raw_xml,
    created_at_ms=created_at_ms,
  )


def _decode_media_ref(row: tuple[object, ...]) -> MediaRefRecord:
  media_id, source_url, is_encrypted, filename, mime_type, chat_jid, created_at_ms = cast(
    "tuple[str, str, int, str | None, str | None, str, int]", row
  )
  return MediaRefRecord(
    media_id=media_id,
    source_url=source_url,
    is_encrypted=bool(is_encrypted),
    filename=filename,
    mime_type=mime_type,
    chat_jid=chat_jid,
    created_at_ms=created_at_ms,
  )


def _decode_room(row: tuple[object, ...]) -> RoomRecord:
  room_jid, nick, password, last_mam_id, last_mam_ts_ms, joined_at_ms = cast(
    "tuple[str, str, str | None, str | None, int | None, int]", row
  )
  return RoomRecord(
    room_jid=room_jid,
    nick=nick,
    password=password,
    last_mam_id=last_mam_id,
    last_mam_ts_ms=last_mam_ts_ms,
    joined_at_ms=joined_at_ms,
  )


def _decode_idempotency(row: tuple[object, ...]) -> IdempotencyRecord:
  idem_key, request_hash, status_code, response_json, created_at_ms = cast("tuple[str, str, int, str, int]", row)
  return IdempotencyRecord(
    idem_key=idem_key,
    request_hash=request_hash,
    status_code=status_code,
    response=loads_json(response_json),
    created_at_ms=created_at_ms,
  )


def _first_value(row: tuple[object, ...] | None) -> object:
  assert row is not None  # Callers only pass aggregate queries that always return one row.
  return row[0]


class MetaRepository:
  """Key/value access to the ``meta`` table plus the instance epoch."""

  def __init__(self, db: Database, *, clock: Clock = now_ms) -> None:
    self._db = db
    self._clock = clock

  async def get(self, key: str) -> str | None:
    row = await self._db.fetch_one("SELECT value FROM meta WHERE key = ?", (key,))
    return None if row is None else cast("str", _first_value(row))

  async def set(self, key: str, value: str) -> None:
    await self._db.execute(
      "INSERT INTO meta (key, value, updated_at) VALUES (?, ?, ?) "
      "ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
      (key, value, self._clock()),
    )

  async def get_or_create_instance_epoch(self) -> str:
    """Return the instance epoch, creating a UUIDv4 value when absent.

    The transaction makes the read and the create atomic: a caller that starts
    while another holds the transaction fails loudly on the cross-task guard
    instead of racing it, so two different epochs can never be observed or
    stored.
    """
    async with self._db.transaction():
      existing = await self.get(INSTANCE_EPOCH_KEY)
      if existing is not None:
        return existing
      epoch = str(uuid.uuid4())
      await self.set(INSTANCE_EPOCH_KEY, epoch)
      return epoch


class UpdatesRepository:
  """Query and maintenance access to the ``updates`` event log."""

  def __init__(self, db: Database, *, clock: Clock = now_ms) -> None:
    self._db = db
    self._clock = clock

  async def insert(
    self,
    *,
    update_type: str,
    payload: JsonValue,
    raw_xml: str | None = None,
    dedup_key: str | None = None,
  ) -> int | None:
    """Append an update; return its ``seq``, or ``None`` when ``dedup_key`` is a duplicate.

    ``INSERT OR IGNORE`` ignores *every* constraint violation, not only the
    partial unique index on ``dedup_key``. A ``None`` return therefore maps
    1:1 to a dedup collision only while ``dedup_key`` is the sole constraint
    a typed caller can violate (the remaining columns are NOT NULL and never
    receive null through these signatures). If a future migration adds
    constraints (CHECK, foreign keys, further unique indexes), replace the
    ignore with a conflict target scoped to the dedup index, otherwise other
    constraint failures start masquerading as duplicates and silently drop
    updates.

    A dedup collision still consumes a rowid, so the ``seq`` sequence is
    sparse: only ordering and ``seq > cursor`` comparisons are meaningful,
    never density or counts.
    """
    rowcount, lastrowid = await self._db.execute_insert(
      "INSERT OR IGNORE INTO updates (type, dedup_key, payload_json, raw_xml, created_at_ms) VALUES (?, ?, ?, ?, ?)",
      (update_type, dedup_key, dumps_json(payload), raw_xml, self._clock()),
    )
    if rowcount == 0:
      return None
    assert lastrowid is not None  # An inserted row always gets an AUTOINCREMENT rowid.
    return lastrowid

  async def fetch_after(self, seq: int, limit: int) -> list[UpdateRecord]:
    rows = await self._db.fetch_all(
      "SELECT seq, type, dedup_key, payload_json, raw_xml, created_at_ms "
      "FROM updates WHERE seq > ? ORDER BY seq ASC LIMIT ?",
      (seq, limit),
    )
    return [_decode_update(row) for row in rows]

  async def latest_seq(self) -> int:
    value = _first_value(await self._db.fetch_one("SELECT COALESCE(MAX(seq), 0) FROM updates"))
    return cast("int", value)

  async def oldest_seq(self) -> int | None:
    value = _first_value(await self._db.fetch_one("SELECT MIN(seq) FROM updates"))
    return cast("int | None", value)

  async def delete_older_than(self, cutoff_ms: int) -> int:
    return await self._db.execute("DELETE FROM updates WHERE created_at_ms < ?", (cutoff_ms,))


class MediaRefRepository:
  """Access to the ``media_refs`` table of inbound media references."""

  def __init__(self, db: Database, *, clock: Clock = now_ms) -> None:
    self._db = db
    self._clock = clock

  async def insert(
    self,
    *,
    media_id: str,
    source_url: str,
    is_encrypted: bool,
    chat_jid: str,
    filename: str | None = None,
    mime_type: str | None = None,
  ) -> None:
    await self._db.execute(
      "INSERT INTO media_refs (media_id, source_url, is_encrypted, filename, mime_type, chat_jid, created_at_ms) "
      "VALUES (?, ?, ?, ?, ?, ?, ?)",
      (media_id, source_url, int(is_encrypted), filename, mime_type, chat_jid, self._clock()),
    )

  async def get(self, media_id: str) -> MediaRefRecord | None:
    row = await self._db.fetch_one(
      "SELECT media_id, source_url, is_encrypted, filename, mime_type, chat_jid, created_at_ms "
      "FROM media_refs WHERE media_id = ?",
      (media_id,),
    )
    return None if row is None else _decode_media_ref(row)

  async def delete_older_than(self, cutoff_ms: int) -> int:
    return await self._db.execute("DELETE FROM media_refs WHERE created_at_ms < ?", (cutoff_ms,))


class RoomRepository:
  """Access to the persisted MUC rooms in the ``rooms`` table."""

  def __init__(self, db: Database, *, clock: Clock = now_ms) -> None:
    self._db = db
    self._clock = clock

  async def upsert(self, *, room_jid: str, nick: str, password: str | None = None) -> None:
    """Persist a room; an existing row keeps its join time and MAM cursor.

    The nick and password are replaced on conflict, so calling again without a
    password clears a previously stored one.
    """
    await self._db.execute(
      "INSERT INTO rooms (room_jid, nick, password, joined_at_ms) VALUES (?, ?, ?, ?) "
      "ON CONFLICT(room_jid) DO UPDATE SET nick = excluded.nick, password = excluded.password",
      (room_jid, nick, password, self._clock()),
    )

  async def get(self, room_jid: str) -> RoomRecord | None:
    row = await self._db.fetch_one(
      "SELECT room_jid, nick, password, last_mam_id, last_mam_ts_ms, joined_at_ms FROM rooms WHERE room_jid = ?",
      (room_jid,),
    )
    return None if row is None else _decode_room(row)

  async def all(self) -> list[RoomRecord]:
    rows = await self._db.fetch_all(
      "SELECT room_jid, nick, password, last_mam_id, last_mam_ts_ms, joined_at_ms FROM rooms ORDER BY room_jid"
    )
    return [_decode_room(row) for row in rows]

  async def delete(self, room_jid: str) -> bool:
    return await self._db.execute("DELETE FROM rooms WHERE room_jid = ?", (room_jid,)) > 0

  async def update_mam_cursor(
    self,
    room_jid: str,
    *,
    last_mam_id: str | None,
    last_mam_ts_ms: int | None,
  ) -> None:
    """Advance the room's MAM catch-up position.

    Passing ``None`` clears the position and makes the next reconnect re-pull
    the archive up to the configured MAM age limit; only do this deliberately
    (e.g. for a purge flow).
    """
    await self._db.execute(
      "UPDATE rooms SET last_mam_id = ?, last_mam_ts_ms = ? WHERE room_jid = ?",
      (last_mam_id, last_mam_ts_ms, room_jid),
    )


class MucNickJidCacheRepository:
  """Access to the ``muc_nick_jid_cache`` nick-to-bare-JID mapping."""

  def __init__(self, db: Database, *, clock: Clock = now_ms) -> None:
    self._db = db
    self._clock = clock

  async def upsert(self, *, room_jid: str, nick: str, real_bare_jid: str) -> None:
    await self._db.execute(
      "INSERT INTO muc_nick_jid_cache (room_jid, nick, real_bare_jid, updated_at_ms) VALUES (?, ?, ?, ?) "
      "ON CONFLICT(room_jid, nick) DO UPDATE SET "
      "real_bare_jid = excluded.real_bare_jid, updated_at_ms = excluded.updated_at_ms",
      (room_jid, nick, real_bare_jid, self._clock()),
    )

  async def lookup(self, room_jid: str, nick: str) -> str | None:
    row = await self._db.fetch_one(
      "SELECT real_bare_jid FROM muc_nick_jid_cache WHERE room_jid = ? AND nick = ?",
      (room_jid, nick),
    )
    return None if row is None else cast("str", _first_value(row))

  async def delete_for_room(self, room_jid: str) -> int:
    """Drop all cached mappings of one room; call when the bot leaves the room."""
    return await self._db.execute("DELETE FROM muc_nick_jid_cache WHERE room_jid = ?", (room_jid,))


class IdempotencyRepository:
  """Access to the ``idempotency_keys`` send-response cache."""

  def __init__(self, db: Database, *, clock: Clock = now_ms) -> None:
    self._db = db
    self._clock = clock

  async def get(self, idem_key: str) -> IdempotencyRecord | None:
    row = await self._db.fetch_one(
      "SELECT idem_key, request_hash, status_code, response_json, created_at_ms "
      "FROM idempotency_keys WHERE idem_key = ?",
      (idem_key,),
    )
    return None if row is None else _decode_idempotency(row)

  async def insert_if_absent(
    self,
    *,
    idem_key: str,
    request_hash: str,
    status_code: int,
    response: JsonValue,
  ) -> IdempotencyRecord | None:
    """Store a send response under an idempotency key.

    Returns ``None`` when this call stored the row (the caller returns its own
    response), or the already-stored record of the request that won the race
    (the caller returns that record's response instead of its own). The stored
    row cannot realistically vanish between losing the race and the lookup
    below: only the TTL cleaner deletes rows, and its window is far longer
    than a task switch.

    On a lost race the returned record may carry a different ``request_hash``:
    the caller must compare it against its own and reject the request when
    they differ, since the same key was reused for a different request body.
    The repository itself cannot express that policy.
    """
    rowcount, _ = await self._db.execute_insert(
      "INSERT OR IGNORE INTO idempotency_keys (idem_key, request_hash, status_code, response_json, created_at_ms) "
      "VALUES (?, ?, ?, ?, ?)",
      (idem_key, request_hash, status_code, dumps_json(response), self._clock()),
    )
    if rowcount > 0:
      return None
    return await self.get(idem_key)

  async def delete_older_than(self, cutoff_ms: int) -> int:
    return await self._db.execute("DELETE FROM idempotency_keys WHERE created_at_ms < ?", (cutoff_ms,))
