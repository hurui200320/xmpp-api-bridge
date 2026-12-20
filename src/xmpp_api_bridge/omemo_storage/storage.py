"""Durable file-backed OMEMO state storage: the single owner of the bridge's local OMEMO state.

Ownership
=========

This package is the only production code that creates, inspects, locks, reads, writes, or deletes anything
under the configured OMEMO state directory (AGENTS.md, "Single homes" and "Storage-gated OMEMO state"). It
implements the library-declared ``omemo.storage.Storage`` interface that slixmpp-omemo's XEP-0384 plugin
consumes, so callers receive the library's value types (``Maybe[JSONType]``) and never see state files, paths,
or descriptors. The composition root opens and closes the storage (AGENTS.md, "Constructor wiring"); no other
module may do so.

Layout and key encoding
=======================

Every stored value is one file directly inside the state directory, named after the SHA-256 digest of the
storage key's UTF-8 encoding plus ``.json``. The library's keys are arbitrary Python strings (slash-separated
paths containing bare JIDs and long base64 blobs), so the digest keeps file names fixed-size and
filesystem-safe, and path traversal from a hostile or malformed key is impossible by construction. Each value
file embeds the plain-text key in its envelope, and loading verifies the match, so a digest collision or a file
moved to another name fails loudly instead of silently returning another key's state.

Envelope format
===============

A value file contains one compact UTF-8 JSON object ``{"format": 1, "key": ..., "value": ...}``. Loading
validates the exact field set, the format version, and the embedded key; anything else — invalid UTF-8, invalid
JSON, a wrong shape, an unknown format version, widened file permissions — raises ``OmemoStorageStateError``
rather than degrading into a missing key. Serialization rejects NaN and Infinity floats (``allow_nan=False``),
which JSON cannot represent; a value that cannot be represented is a caller bug and fails loudly without
writing anything.

Durability contract
===================

``_store`` and ``_delete`` complete their filesystem work before returning (AGENTS.md, "OMEMO persistence"): a
fresh temporary file is written and fsynced in the state directory itself, ``os.replace`` atomically replaces
the committed file (or ``os.unlink`` removes it), and the parent directory is fsynced so the rename or removal
survives a power failure. Deleting a missing key is idempotent success. A hard crash can leave an unused
``.tmp-`` file behind; such leftovers are inert — loads only ever read the committed digest-named files — and
are never cleaned up by later stores, because scanning the directory would race with concurrent stores. If the
state directory disappears under the running lock, every operation fails loudly instead of silently degrading
into empty state.

Exclusive lock
==============

``open`` creates ``storage.lock`` inside the state directory and holds a ``flock(LOCK_EX | LOCK_NB)`` on it for
the instance's whole lifetime. flock locks belong to the open file description, not to the process, so a second
storage instance in the same process conflicts exactly like a second process; POSIX record locks are unusable
here because they are per-process and silently released by any close of the file. A lock conflict raises
``OmemoStorageUnavailableError``; ``close`` releases the lock, is idempotent, and reopening afterwards is clean.

Permissions
===========

The state directory is created with mode 0700 (forced explicitly after creation, because ``mkdir`` masks the
mode with the process umask) and every file inside is created with mode 0600. An existing directory or file
with group or other access is rejected loudly instead of being silently repaired: remediation belongs to the
operator, and silently widening or narrowing permissions could mask a security incident. The configured path is
trusted operator configuration, so no symlink hardening is attempted.

Concurrency
===========

All blocking filesystem work runs on worker threads through ``asyncio.to_thread`` on the bridge's single event
loop; only paths and pure JSON data cross that boundary, never live slixmpp objects. Concurrent stores of
different keys are independent and each individually atomic. Concurrent stores of the same key are individually
atomic full-value replacements, so the committed state is never torn; the last completed replacement wins, and
ordering across keys is the event-publication layer's responsibility, not the storage's.

Public API: ``OmemoStorage``, ``OmemoStorageError``, ``OmemoStorageStateError``, and
``OmemoStorageUnavailableError``.
"""

import asyncio
import contextlib
import errno
import fcntl
import hashlib
import json
import logging
import os
import stat
import tempfile
from pathlib import Path
from typing import Any, cast

from omemo.storage import Just, Maybe, Nothing, Storage, StorageException
from omemo.types import JSONType

from xmpp_api_bridge.config import StorageConfig

_LOGGER = logging.getLogger(__name__)

# The only value-envelope version this build reads or writes; a different version in an existing file is
# unsupported state and fails loudly instead of being guessed at.
_ENVELOPE_FORMAT_VERSION = 1
_ENVELOPE_KEYS = frozenset({"format", "key", "value"})
_VALUE_FILE_SUFFIX = ".json"
_LOCK_FILE_NAME = "storage.lock"
# Temporary files share the state directory so os.replace stays atomic; the prefix keeps them out of the
# digest-named namespace that loads read.
_TEMP_FILE_PREFIX = ".tmp-"
_STATE_DIR_MODE = 0o700
_STATE_FILE_MODE = 0o600


class OmemoStorageError(StorageException):
  """Base type for every error raised by this implementation, including use of a closed storage."""


class OmemoStorageStateError(OmemoStorageError):
  """On-disk OMEMO state is corrupt, tampered with, unsupported, or has unsafe permissions."""


class OmemoStorageUnavailableError(OmemoStorageError):
  """The OMEMO state directory or its files cannot be created, locked, read, or written."""


def _value_file_name(key: str) -> str:
  """Map an arbitrary storage key to its fixed-size, traversal-proof committed file name."""
  return f"{hashlib.sha256(key.encode()).hexdigest()}{_VALUE_FILE_SUFFIX}"


def _serialize_envelope(key: str, value: JSONType) -> bytes:
  """Render one value envelope; a value outside JSON's domain fails loudly without writing anything."""
  envelope: dict[str, JSONType] = {"format": _ENVELOPE_FORMAT_VERSION, "key": key, "value": value}
  try:
    return json.dumps(envelope, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
  except (ValueError, TypeError) as exc:
    # allow_nan=False rejects NaN and Infinity floats, which JSON cannot represent; circular references and
    # non-JSON types are caller bugs of the same kind. Nothing has been written at this point.
    raise OmemoStorageError(f"the value stored for key {key!r} is not representable as JSON") from exc


def _parse_envelope(key: str, raw: bytes) -> JSONType:
  """Decode and validate one stored value envelope; every violation is a loud ``OmemoStorageStateError``."""
  try:
    text = raw.decode("utf-8")
  except UnicodeDecodeError as exc:
    raise OmemoStorageStateError(f"the stored state for key {key!r} is not valid UTF-8") from exc
  try:
    document: Any = json.loads(text)
  except json.JSONDecodeError as exc:
    raise OmemoStorageStateError(f"the stored state for key {key!r} is not valid JSON") from exc
  if not isinstance(document, dict):
    raise OmemoStorageStateError(f"the stored state for key {key!r} is not a value envelope")
  entries = cast("dict[Any, Any]", document)
  if entries.keys() != _ENVELOPE_KEYS:
    raise OmemoStorageStateError(
      f"the stored state for key {key!r} does not carry exactly the expected envelope fields"
    )
  version = entries["format"]
  if type(version) is not int:
    # type() instead of isinstance() so a JSON true/false (a bool, not the integer 1) cannot pass as a version.
    raise OmemoStorageStateError(f"the stored state for key {key!r} carries a non-integer envelope format")
  if version != _ENVELOPE_FORMAT_VERSION:
    raise OmemoStorageStateError(
      f"the stored state for key {key!r} uses unsupported envelope format version {version}; this build "
      f"supports version {_ENVELOPE_FORMAT_VERSION} only"
    )
  stored_key = entries["key"]
  if not isinstance(stored_key, str) or stored_key != key:
    raise OmemoStorageStateError(
      f"the stored state found for key {key!r} embeds a different key; refusing to return another key's state"
    )
  return cast("JSONType", entries["value"])


def _ensure_state_directory(state_dir: Path) -> None:
  """Create the state directory with restrictive permissions, or validate an existing one.

  A freshly created directory is forced to 0700 because ``mkdir`` masks its mode with the process umask. An
  existing directory is never modified: unsafe permissions fail startup loudly instead of being silently
  repaired, because remediation belongs to the operator (module docstring, "Permissions").
  """
  try:
    os.mkdir(state_dir, _STATE_DIR_MODE)
  except FileExistsError:
    pass
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"cannot create the OMEMO state directory {state_dir} (parents must exist): {exc.strerror}"
    ) from exc
  else:
    try:
      # Race-only: nothing between our own mkdir and this chmod can remove or break the directory.
      os.chmod(state_dir, _STATE_DIR_MODE)  # pragma: no cover - see comment above
    except OSError as exc:  # pragma: no cover - see comment above
      raise OmemoStorageUnavailableError(
        f"cannot restrict the permissions of the OMEMO state directory {state_dir}: {exc.strerror}"
      ) from exc
  _check_state_directory(state_dir)


def _check_state_directory(state_dir: Path) -> None:
  """Require a directory that group and other users cannot enter, read, or write."""
  try:
    directory_stat = os.stat(state_dir)
  except OSError as exc:  # pragma: no cover - race-only: the directory cannot vanish between mkdir and here
    raise OmemoStorageUnavailableError(f"cannot inspect the OMEMO state directory {state_dir}: {exc.strerror}") from exc
  if not stat.S_ISDIR(directory_stat.st_mode):
    raise OmemoStorageStateError(f"the configured OMEMO state path {state_dir} is not a directory")
  if directory_stat.st_mode & 0o077:
    raise OmemoStorageStateError(
      f"the OMEMO state directory {state_dir} must not be accessible by group or other users"
    )


def _acquire_lock(lock_path: Path) -> int:
  """Create and exclusively lock the lock file, returning its descriptor (module docstring, "Exclusive lock")."""
  try:
    lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, _STATE_FILE_MODE)
  except (
    OSError
  ) as exc:  # pragma: no cover - unreachable via open(): _check_state_directory rejects a broken directory first
    raise OmemoStorageUnavailableError(f"cannot open the OMEMO storage lock file {lock_path}: {exc.strerror}") from exc
  try:
    try:
      fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
      if exc.errno in (errno.EACCES, errno.EAGAIN):
        raise OmemoStorageUnavailableError(
          f"the OMEMO state directory {lock_path.parent} is already locked; a second bridge or storage "
          "instance cannot coexist with the lock holder"
        ) from exc
      raise OmemoStorageUnavailableError(
        f"cannot lock the OMEMO storage lock file {lock_path}: {exc.strerror}"
      ) from exc
    try:
      # Diagnostic content only: lock ownership is kernel state, not this file's content.
      os.ftruncate(lock_fd, 0)
      os.write(lock_fd, f"{os.getpid()}\n".encode())
      os.fsync(lock_fd)
    except OSError as exc:  # pragma: no cover - race-only: the fd we just opened O_RDWR cannot break here
      raise OmemoStorageUnavailableError(
        f"cannot initialize the OMEMO storage lock file {lock_path}: {exc.strerror}"
      ) from exc
  except BaseException:
    os.close(lock_fd)
    raise
  return lock_fd


def _release_lock(lock_fd: int) -> None:
  """Release and close the lock descriptor; teardown failures propagate as raw OSErrors (fail loudly)."""
  try:
    fcntl.flock(lock_fd, fcntl.LOCK_UN)
  finally:
    os.close(lock_fd)


def _fsync_directory(state_dir: Path) -> None:
  """fsync the state directory so a preceding rename or unlink survives a power failure."""
  try:
    directory_fd = os.open(state_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
  except OSError as exc:  # pragma: no cover - race-only: the directory cannot vanish between the rename and here
    raise OmemoStorageUnavailableError(
      f"cannot open the OMEMO state directory {state_dir} for its durability sync: {exc.strerror}"
    ) from exc
  try:
    os.fsync(directory_fd)
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"cannot flush the OMEMO state directory {state_dir} to stable storage: {exc.strerror}"
    ) from exc
  finally:
    os.close(directory_fd)


def _load_sync(key: str, state_dir: Path, path: Path) -> Maybe[JSONType]:
  """Read and validate one committed value file; a missing file is a missing key, everything else is loud."""
  try:
    file_stat = os.stat(path)
  except FileNotFoundError as exc:
    if not state_dir.is_dir():
      raise OmemoStorageUnavailableError(
        f"the OMEMO state directory {state_dir} disappeared while the storage holds its exclusive lock"
      ) from exc
    return Nothing[JSONType]()
  except OSError as exc:
    raise OmemoStorageUnavailableError(f"cannot inspect the stored state file {path}: {exc.strerror}") from exc
  if not stat.S_ISREG(file_stat.st_mode) or file_stat.st_mode & 0o077:
    raise OmemoStorageStateError(f"the stored state file {path} must be a regular file that only its owner can access")
  try:
    raw = path.read_bytes()
  except OSError as exc:  # pragma: no cover - race-only: the file cannot vanish between the two calls above
    raise OmemoStorageUnavailableError(f"cannot read the stored state file {path}: {exc.strerror}") from exc
  return Just(_parse_envelope(key, raw))


def _store_sync(key: str, state_dir: Path, path: Path, value: JSONType) -> None:
  """Durably write one value: temporary file, file fsync, atomic replace, directory fsync."""
  payload = _serialize_envelope(key, value)
  try:
    temp_fd, temp_name = tempfile.mkstemp(dir=state_dir, prefix=_TEMP_FILE_PREFIX, suffix=_VALUE_FILE_SUFFIX)
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"cannot create a temporary file in the OMEMO state directory {state_dir}: {exc.strerror}"
    ) from exc
  temp_path = Path(temp_name)
  try:
    with os.fdopen(temp_fd, "wb") as handle:
      handle.write(payload)
      handle.flush()
      os.fsync(handle.fileno())
    os.replace(temp_path, path)
  except OSError as exc:
    with contextlib.suppress(OSError):
      os.unlink(temp_path)
    raise OmemoStorageUnavailableError(f"cannot store the state for key {key!r} at {path}: {exc.strerror}") from exc
  _fsync_directory(state_dir)


def _delete_sync(state_dir: Path, path: Path) -> None:
  """Durably remove one value file; deleting a missing key is idempotent success (library contract)."""
  try:
    os.unlink(path)
  except FileNotFoundError as exc:
    # A missing value file is a missing key — unless the whole state directory vanished under the lock,
    # which must fail loudly like every other operation instead of reporting silent idempotent success.
    if not state_dir.is_dir():
      raise OmemoStorageUnavailableError(
        f"the OMEMO state directory {state_dir} disappeared while the storage holds its exclusive lock"
      ) from exc
    return
  except OSError as exc:
    raise OmemoStorageUnavailableError(f"cannot delete the stored state file {path}: {exc.strerror}") from exc
  _fsync_directory(state_dir)


def _open_state(state_dir: Path) -> int:
  """Recover or create the state directory and take the mandatory exclusive lock; returns the lock descriptor."""
  _ensure_state_directory(state_dir)
  return _acquire_lock(state_dir / _LOCK_FILE_NAME)


class OmemoStorage(Storage):
  """Durable file-backed implementation of the library-declared ``omemo.storage.Storage`` interface.

  The instance holds the exclusive state-directory lock for its whole lifetime: ``open`` is the only
  constructor, ``close`` is the only release path, and using the storage after ``close`` raises
  ``OmemoStorageError``. All library-facing operations are durable before they return.
  """

  def __init__(self, state_dir: Path, lock_fd: int) -> None:
    """Internal constructor: callers must use ``open``, which has already created and locked the directory."""
    super().__init__()
    self._state_dir = state_dir
    self._lock_fd: int | None = lock_fd

  @classmethod
  async def open(cls, config: StorageConfig) -> OmemoStorage:
    """Create or recover the state directory and take the mandatory exclusive lock (40-Health-Probe.md)."""
    state_dir = Path(config.state_dir)
    lock_fd = await asyncio.to_thread(_open_state, state_dir)
    _LOGGER.debug("OMEMO storage opened and locked at %s", state_dir)
    return cls(state_dir, lock_fd)

  async def close(self) -> None:
    """Release the exclusive lock and close the descriptor; idempotent, so cleanup paths may call it twice."""
    if self._lock_fd is None:
      return
    lock_fd = self._lock_fd
    self._lock_fd = None
    await asyncio.to_thread(_release_lock, lock_fd)
    _LOGGER.debug("OMEMO storage lock released at %s", self._state_dir)

  def _ensure_open(self) -> None:
    """Reject use of a closed storage loudly; the lock descriptor's presence proves ownership."""
    if self._lock_fd is None:
      raise OmemoStorageError("the OMEMO storage is closed and cannot be used anymore")

  async def _load(self, key: str) -> Maybe[JSONType]:
    """Load one value; a missing key returns Nothing while corrupt or unsafe state raises loudly."""
    self._ensure_open()
    return await asyncio.to_thread(_load_sync, key, self._state_dir, self._state_dir / _value_file_name(key))

  async def _store(self, key: str, value: JSONType) -> None:
    """Durably store one value before returning (AGENTS.md, "OMEMO persistence")."""
    self._ensure_open()
    path = self._state_dir / _value_file_name(key)
    await asyncio.to_thread(_store_sync, key, self._state_dir, path, value)

  async def _delete(self, key: str) -> None:
    """Durably delete one value before returning; deleting a missing key is idempotent success."""
    self._ensure_open()
    path = self._state_dir / _value_file_name(key)
    await asyncio.to_thread(_delete_sync, self._state_dir, path)
