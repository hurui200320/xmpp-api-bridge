"""SQLite-backed implementation of python-omemo's :class:`omemo.storage.Storage`.

python-omemo requires writes and deletions to be persistent before the call
returns (see the :class:`omemo.storage.Storage` contract); the autocommit
connection of :class:`Database` guarantees that each single-statement write is
committed immediately.

The same contract requires the hooks to raise :class:`StorageException` on
failure. Every failure of the :class:`Database` layer, SQL errors included,
already surfaces as :class:`~xmpp_api_bridge.db.sqlite.DatabaseError` (see
the :class:`~xmpp_api_bridge.db.sqlite.Database` docstring for the single
translation point), and codec failures raise ``ValueError``; the hooks
translate both into ``StorageException`` so the OMEMO session manager never
sees a foreign exception type.
"""

from typing import cast

from omemo import JSONType, Just, Maybe, Nothing, Storage, StorageException

from .clock import Clock, now_ms
from .json_codec import dumps_json, loads_json
from .sqlite import Database, DatabaseError


class OmemoStorageException(StorageException):
  """Raised when the SQLite OMEMO key/value store fails."""


class SqliteOmemoStorage(Storage):
  """OMEMO key/value storage persisted in the ``omemo_kv`` table."""

  def __init__(self, db: Database, *, clock: Clock = now_ms) -> None:
    super().__init__()
    self._db = db
    self._clock = clock

  async def _load(self, key: str) -> Maybe[JSONType]:
    try:
      row = await self._db.fetch_one("SELECT value_json FROM omemo_kv WHERE key = ?", (key,))
      if row is None:
        return Nothing()
      value_json = cast("tuple[str]", row)[0]
      return Just(cast("JSONType", loads_json(value_json)))
    except (DatabaseError, ValueError) as exc:
      raise OmemoStorageException(f"failed to load OMEMO key {key!r}: {exc}") from exc

  async def _store(self, key: str, value: JSONType) -> None:
    try:
      await self._db.execute(
        "INSERT INTO omemo_kv (key, value_json, updated_at) VALUES (?, ?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
        (key, dumps_json(value), self._clock()),
      )
    except (DatabaseError, ValueError) as exc:
      raise OmemoStorageException(f"failed to store OMEMO key {key!r}: {exc}") from exc

  async def _delete(self, key: str) -> None:
    try:
      await self._db.execute("DELETE FROM omemo_kv WHERE key = ?", (key,))
    except DatabaseError as exc:
      raise OmemoStorageException(f"failed to delete OMEMO key {key!r}: {exc}") from exc
