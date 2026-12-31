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
validates the exact field set, the format version, and the embedded key, rejects NaN and Infinity literals and
numeric literals that overflow to infinity, and rejects duplicate object keys anywhere in the document; anything
else — invalid UTF-8, invalid JSON, a wrong shape, an unknown format version, widened file permissions — raises
``OmemoStorageStateError`` rather than degrading into a missing key. Both serialization (``allow_nan=False``) and
loading reject NaN and Infinity because JSON cannot represent them, and loading additionally rejects number
literals outside the finite float range (for example ``1e999``) that Python would otherwise parse to infinity: a
value that cannot be represented is a caller bug and fails loudly without writing anything, and a planted literal
of that kind is corrupt state. Duplicate keys are rejected because parsing collapses them last-value-wins, which
would hide a doubled field from the exact-field-set check.

Durability contract
===================

``_store`` and ``_delete`` complete their filesystem work before returning (AGENTS.md, "OMEMO persistence"): a
fresh temporary file is written and fsynced in the state directory itself, ``os.replace`` atomically replaces
the committed file (or ``os.unlink`` removes it), and the parent directory is fsynced so the rename or removal
survives a power failure. Creating the state directory or the lock file syncs the respective parent directory
as well, so the directory entries themselves survive a crash immediately after first startup. Deleting a
missing key is idempotent success. A hard crash can leave an unused ``.tmp-`` file behind; such leftovers are
inert during runtime — loads only ever read the committed digest-named files, and stores leave ``.tmp-`` entries
alone because scanning the directory would race with concurrent stores. ``open`` sweeps every ``.tmp-`` entry
after taking the exclusive lock, when no store can be in flight, so leftovers are removed without a race at the
next startup, and the sweep's removals are flushed by the state-directory sync that also records the lock
file's entry. If the state directory disappears under the running lock, every operation fails loudly instead of
silently degrading into empty state.

Exclusive lock
==============

``open`` creates ``storage.lock`` inside the state directory and holds a ``flock(LOCK_EX | LOCK_NB)`` on it for
the instance's whole lifetime. flock locks belong to the open file description, not to the process, so a second
storage instance in the same process conflicts exactly like a second process; POSIX record locks are unusable
here because they are per-process and silently released by any close of the file. A lock conflict raises
``OmemoStorageUnavailableError``; ``close`` releases the lock, is idempotent, and reopening afterwards is clean.
Because exclusivity depends on the lock file's directory entry surviving, every operation that reaches the
filesystem re-verifies that the held descriptor still refers to ``storage.lock`` at its original path, and fails
loudly when the lock file was removed or replaced under a live holder instead of silently admitting a second
instance. The library's optional in-memory value cache is disabled so that every load reaches the filesystem and
re-verifies lock ownership exactly like a store or delete; no operation can silently succeed on stale in-memory
state, and the write path is fsync-bound anyway, so uncached reads add negligible cost.

Permissions
===========

The state directory is created with mode 0700 and every file inside is forced to mode 0600 via ``fchmod``:
creation-time mode arguments are masked by the process umask, so the exact modes are always forced explicitly.
An existing directory or value file with group or other access is rejected loudly instead of being silently
repaired: remediation belongs to the operator, and silently widening or narrowing permissions could mask a
security incident. The lock file is the exception: it carries no state (only a diagnostic pid), so its mode is
forced back to 0600 at every open. The configured path is trusted operator configuration, so no symlink
hardening is attempted.

Concurrency
===========

All blocking filesystem work runs on worker threads through ``asyncio.to_thread`` on the bridge's single event
loop; only paths and pure JSON data cross that boundary, never live slixmpp objects. Concurrent stores of
different keys are independent and each individually atomic. Concurrent stores of the same key are individually
atomic full-value replacements, so the committed state is never torn; the last completed replacement wins, and
ordering across keys is the event-publication layer's responsibility, not the storage's. A worker thread cannot
be stopped by the caller's cancellation, so ``open`` owns the cancelled-open contract: a cancellation while the
open is in flight joins the worker, releases the lock the worker acquired, and re-raises (``_release_cancelled_open``).
A cancelled open therefore leaves the directory lockable and leaks no descriptor, exactly like a failed open.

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
import math
import os
import stat
import tempfile
from pathlib import Path
from typing import Any, NoReturn, cast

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
  try:
    encoded = key.encode()
  except UnicodeEncodeError as exc:
    # Lone surrogates cannot be UTF-8 encoded; the library contract requires StorageException subclasses,
    # so an unencodable key fails as a typed error exactly like an unrepresentable value.
    raise OmemoStorageError(f"the storage key {key!r} is not encodable as UTF-8") from exc
  return f"{hashlib.sha256(encoded).hexdigest()}{_VALUE_FILE_SUFFIX}"


def _serialize_envelope(key: str, value: JSONType) -> bytes:
  """Render one value envelope; a value outside JSON's domain fails loudly without writing anything."""
  envelope: dict[str, JSONType] = {"format": _ENVELOPE_FORMAT_VERSION, "key": key, "value": value}
  try:
    return json.dumps(envelope, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
  except (ValueError, TypeError) as exc:
    # allow_nan=False rejects NaN and Infinity floats, which JSON cannot represent; circular references and
    # non-JSON types are caller bugs of the same kind. Nothing has been written at this point.
    raise OmemoStorageError(f"the value stored for key {key!r} is not representable as JSON") from exc


def _reject_json_constant(constant: str) -> NoReturn:
  """Reject a NaN or Infinity literal; ``json.loads`` calls this hook for them (RFC JSON has no such values)."""
  raise ValueError(f"{constant} literals are not representable in JSON")


def _parse_finite_float(text: str) -> float:
  """Parse a JSON float and reject overflow to infinity; JSON cannot represent non-finite numbers."""
  value = float(text)
  if not math.isfinite(value):
    raise ValueError("numeric literal outside the finite float range")
  return value


def _pairs_without_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
  """Reject duplicate object keys; ``json.loads`` otherwise collapses them last-value-wins (module docstring)."""
  document: dict[str, Any] = {}
  for entry_key, entry_value in pairs:
    if entry_key in document:
      raise ValueError(f"duplicate object key {entry_key!r}")
    document[entry_key] = entry_value
  return document


def _parse_envelope(key: str, raw: bytes) -> JSONType:
  """Decode and validate one stored value envelope; every violation is a loud ``OmemoStorageStateError``."""
  try:
    text = raw.decode("utf-8")
  except UnicodeDecodeError as exc:
    raise OmemoStorageStateError(f"the stored state for key {key!r} is not valid UTF-8") from exc
  try:
    document: Any = json.loads(
      text,
      parse_constant=_reject_json_constant,
      parse_float=_parse_finite_float,
      object_pairs_hook=_pairs_without_duplicates,
    )
  except ValueError as exc:
    # ValueError covers json.JSONDecodeError, the NaN/Infinity literal rejection of _reject_json_constant, the
    # overflowing-number rejection of _parse_finite_float, and the duplicate-key rejection of
    # _pairs_without_duplicates.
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


def _ensure_state_directory(state_dir: Path) -> bool:
  """Create the state directory with restrictive permissions, or validate an existing one.

  A freshly created directory is forced to 0700 because ``mkdir`` masks its mode with the process umask. An
  existing directory is never modified: unsafe permissions fail startup loudly instead of being silently
  repaired, because remediation belongs to the operator (module docstring, "Permissions"). Returns whether
  this call created the directory, so the caller can sync the parent for the new entry's durability.
  """
  created = False
  try:
    os.mkdir(state_dir, _STATE_DIR_MODE)
    created = True
  except FileExistsError:
    pass
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"cannot create the OMEMO state directory {state_dir} (parents must exist): {exc.strerror}"
    ) from exc
  else:
    # Race-only: nothing between our own mkdir and this chmod can remove or break the directory, so only the
    # OSError handler below is excluded from coverage; the chmod statement itself runs under the
    # hostile-umask unit test.
    try:
      os.chmod(state_dir, _STATE_DIR_MODE)
    except OSError as exc:  # pragma: no cover - race-only, see comment above
      raise OmemoStorageUnavailableError(
        f"cannot restrict the permissions of the OMEMO state directory {state_dir}: {exc.strerror}"
      ) from exc
  _check_state_directory(state_dir)
  return created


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
  except OSError as exc:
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
      # Prove the locked inode is still the one at the directory entry before initializing it: a file
      # replaced between open and flock must fail the acquisition (module docstring, "Exclusive lock").
      _verify_lock_ownership(lock_fd, lock_path.parent)
      # Diagnostic content only: lock ownership is kernel state, not this file's content. The fchmod forces
      # the mode because os.open masks it with the process umask (module docstring, "Permissions").
      os.fchmod(lock_fd, _STATE_FILE_MODE)
      os.ftruncate(lock_fd, 0)
      os.write(lock_fd, f"{os.getpid()}\n".encode())
      os.fsync(lock_fd)
    except OSError as exc:  # pragma: no cover - a real I/O failure (e.g. ENOSPC) cannot be triggered hermetically
      raise OmemoStorageUnavailableError(
        f"cannot initialize the OMEMO storage lock file {lock_path}: {exc.strerror}"
      ) from exc
  except BaseException:
    # Teardown must not mask the original failure: the explicit unlock is best-effort, and _release_lock closes
    # the descriptor in a finally, so closing releases the flock even when the unlock fails.
    with contextlib.suppress(OSError):
      _release_lock(lock_fd)
    raise
  return lock_fd


def _release_lock(lock_fd: int) -> None:
  """Release and close the lock descriptor; teardown failures propagate as raw OSErrors (fail loudly)."""
  try:
    fcntl.flock(lock_fd, fcntl.LOCK_UN)
  finally:
    os.close(lock_fd)


def _verify_lock_ownership(lock_fd: int, state_dir: Path) -> None:
  """Re-verify that the held descriptor still refers to the lock file at its directory entry.

  Deleting and recreating ``storage.lock`` under a live holder would otherwise let a second instance lock the
  replacement inode and run concurrently (module docstring, "Exclusive lock"). The inode number alone could
  theoretically collide after reuse, so the identity comparison includes the device and the change time.
  """
  lock_path = state_dir / _LOCK_FILE_NAME
  try:
    entry = os.stat(lock_path)
    held = os.fstat(lock_fd)
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"the OMEMO storage lock file {lock_path} disappeared while the storage holds its exclusive lock"
    ) from exc
  held_identity = (held.st_dev, held.st_ino, held.st_ctime_ns)
  entry_identity = (entry.st_dev, entry.st_ino, entry.st_ctime_ns)
  if held_identity != entry_identity:
    raise OmemoStorageUnavailableError(
      f"the OMEMO storage lock file {lock_path} was replaced while the storage holds its exclusive lock; "
      "a second storage instance may hold the replacement"
    )


def _fsync_directory(directory: Path) -> None:
  """fsync a directory so a preceding create, rename, or unlink inside it survives a power failure."""
  try:
    directory_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
  except OSError as exc:  # pragma: no cover - race-only: reached only through an out-of-band removal race
    raise OmemoStorageUnavailableError(
      f"cannot open the directory {directory} for its durability sync: {exc.strerror}"
    ) from exc
  try:
    os.fsync(directory_fd)
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"cannot flush the directory {directory} to stable storage: {exc.strerror}"
    ) from exc
  finally:
    os.close(directory_fd)


def _sweep_leftover_temp_files(state_dir: Path) -> None:
  """Remove ``.tmp-`` leftovers from interrupted stores; only called at open under the exclusive lock.

  ``open`` holds the exclusive lock while this runs, so no store can be in flight and the directory scan
  cannot race with a concurrent store (module docstring, "Durability contract"). A ``.tmp-`` entry that cannot
  be removed is unexpected state and fails the open loudly.
  """
  try:
    entries = list(state_dir.iterdir())
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"cannot scan the OMEMO state directory {state_dir} for leftover temporary files: {exc.strerror}"
    ) from exc
  for entry in entries:
    if not entry.name.startswith(_TEMP_FILE_PREFIX):
      continue
    try:
      # An external deletion between the scan and the unlink is not an error.
      with contextlib.suppress(FileNotFoundError):
        os.unlink(entry)
    except OSError as exc:
      raise OmemoStorageUnavailableError(
        f"cannot remove the leftover temporary state file {entry}: {exc.strerror}"
      ) from exc


def _load_sync(key: str, state_dir: Path, path: Path, lock_fd: int) -> Maybe[JSONType]:
  """Read and validate one committed value file; a missing file is a missing key, everything else is loud."""
  _verify_lock_ownership(lock_fd, state_dir)
  try:
    file_stat = os.stat(path)
  except FileNotFoundError as exc:
    # A missing value file is a missing key — unless the whole state directory vanished under the lock, which
    # must fail loudly like every other operation instead of reporting silent idempotent success. The
    # lock-ownership check above already fails loudly in that case; this branch only covers the window
    # between that check and the stat call, so it is race-only.
    if not state_dir.is_dir():  # pragma: no cover - race-only, see comment above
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
  except OSError as exc:  # pragma: no cover - race-only: reached only through an out-of-band race window
    raise OmemoStorageUnavailableError(f"cannot read the stored state file {path}: {exc.strerror}") from exc
  return Just(_parse_envelope(key, raw))


def _store_sync(key: str, state_dir: Path, path: Path, value: JSONType, lock_fd: int) -> None:
  """Durably write one value: temporary file, file fsync, atomic replace, directory fsync."""
  _verify_lock_ownership(lock_fd, state_dir)
  payload = _serialize_envelope(key, value)
  try:
    temp_fd, temp_name = tempfile.mkstemp(dir=state_dir, prefix=_TEMP_FILE_PREFIX, suffix=_VALUE_FILE_SUFFIX)
  except OSError as exc:
    raise OmemoStorageUnavailableError(
      f"cannot create a temporary file in the OMEMO state directory {state_dir}: {exc.strerror}"
    ) from exc
  temp_path = Path(temp_name)
  try:
    # mkstemp masks the file mode with the process umask; force the exact mode (module docstring, "Permissions").
    os.fchmod(temp_fd, _STATE_FILE_MODE)
    # os.fdopen takes ownership of the descriptor on success; on failure it must be closed here so nothing leaks.
    handle = os.fdopen(temp_fd, "wb")
  except OSError as exc:
    os.close(temp_fd)
    with contextlib.suppress(OSError):
      os.unlink(temp_path)
    raise OmemoStorageUnavailableError(
      f"cannot prepare the temporary state file in the OMEMO state directory {state_dir}: {exc.strerror}"
    ) from exc
  try:
    with handle:
      handle.write(payload)
      handle.flush()
      os.fsync(handle.fileno())
    os.replace(temp_path, path)
  except OSError as exc:
    with contextlib.suppress(OSError):
      os.unlink(temp_path)
    raise OmemoStorageUnavailableError(f"cannot store the state for key {key!r} at {path}: {exc.strerror}") from exc
  _fsync_directory(state_dir)


def _delete_sync(state_dir: Path, path: Path, lock_fd: int) -> None:
  """Durably remove one value file; deleting a missing key is idempotent success (library contract)."""
  _verify_lock_ownership(lock_fd, state_dir)
  try:
    os.unlink(path)
  except FileNotFoundError as exc:
    # A missing value file is a missing key — unless the whole state directory vanished under the lock, which
    # must fail loudly like every other operation instead of reporting silent idempotent success. The
    # lock-ownership check above already fails loudly in that case; this branch only covers the window
    # between that check and the unlink call, so it is race-only.
    if not state_dir.is_dir():  # pragma: no cover - race-only, see comment above
      raise OmemoStorageUnavailableError(
        f"the OMEMO state directory {state_dir} disappeared while the storage holds its exclusive lock"
      ) from exc
    return
  except OSError as exc:
    raise OmemoStorageUnavailableError(f"cannot delete the stored state file {path}: {exc.strerror}") from exc
  _fsync_directory(state_dir)


def _open_state(state_dir: Path) -> int:
  """Recover or create the state directory, take the mandatory exclusive lock, and sweep leftover temp files."""
  if _ensure_state_directory(state_dir):
    # A freshly created directory's own entry must be synced so a crash right after first startup cannot lose
    # the entire state directory (module docstring, "Durability contract").
    _fsync_directory(state_dir.parent)
  lock_fd = _acquire_lock(state_dir / _LOCK_FILE_NAME)
  try:
    # Re-verify ownership before the sweep touches directory entries (module docstring, "Exclusive lock").
    _verify_lock_ownership(lock_fd, state_dir)
    _sweep_leftover_temp_files(state_dir)
    # Sync the lock file's directory entry and the sweep's removals for the same reason.
    _fsync_directory(state_dir)
  except BaseException:
    # Same teardown rule as _acquire_lock: never mask the original failure with a release error.
    with contextlib.suppress(OSError):
      _release_lock(lock_fd)
    raise
  return lock_fd


async def _release_cancelled_open(thread_task: asyncio.Task[int]) -> None:
  """Collect a cancelled open's worker outcome and release the lock the worker acquired.

  The worker thread cannot be stopped (module docstring, Concurrency): it still creates and locks the state
  directory after the caller's cancellation, and the cancelled await discards its result, so the descriptor,
  and with it the exclusive lock, would stay held for the remaining process lifetime. The join absorbs further
  cancellations until the worker finishes (the same retry pattern as the supervision stop, xmpp/keepalive.py)
  and then releases the acquired lock; the unlock and the descriptor close are non-blocking syscalls, so they
  run inline. An open that failed on the worker already released its own lock (``_open_state``), and only its
  exception is collected (and logged) here; the caller re-raises its cancellation afterwards. A cancelled worker
  task (unreachable through ``open``'s own contract, guarded for robustness) has no collectible outcome and no
  releasable descriptor, so the case is logged loudly and the caller's cancellation is returned unchanged.
  """
  while not thread_task.done():
    try:
      await asyncio.shield(thread_task)
    except asyncio.CancelledError:
      # A further cancellation during the join is absorbed: the join must complete so the acquired lock is
      # released either way.
      pass
    except Exception:
      # The open failed on the worker while the cancellation was being handled; the outcome is collected
      # below through exception() instead of replacing the caller's cancellation.
      break
  # Defensive: the shield keeps the caller's cancellations away from the task and this helper holds
  # its only reference, so a cancelled worker task is unreachable today — but ``exception()`` would
  # raise CancelledError over the caller's own cancellation and skip the release below, so the case
  # is handled loudly instead (the codebase's bug-escape rule). A cancelled worker may have acquired
  # the lock on its thread; nobody holds the descriptor afterwards, so the loss is named in the log.
  if thread_task.cancelled():
    _LOGGER.error("the OMEMO storage open worker was cancelled; whether it acquired the lock is unknown")
    return
  error = thread_task.exception()
  if error is not None:
    _LOGGER.error("the OMEMO storage open failed while the open was being cancelled: %s", error)
    return
  with contextlib.suppress(OSError):
    _release_lock(thread_task.result())


class OmemoStorage(Storage):
  """Durable file-backed implementation of the library-declared ``omemo.storage.Storage`` interface.

  The instance holds the exclusive state-directory lock for its whole lifetime: ``open`` is the only
  constructor, ``close`` is the only release path, and using the storage after ``close`` raises
  ``OmemoStorageError``. All library-facing operations are durable before they return.
  """

  def __init__(self, state_dir: Path, lock_fd: int) -> None:
    """Internal constructor: callers must use ``open``, which has already created and locked the directory.

    The durability, locking, and permission guarantees hold only for instances that ``open`` produced; anything
    constructed by hand is unsupported. The library's value cache is disabled so every load re-verifies lock
    ownership (module docstring, "Exclusive lock").
    """
    super().__init__(disable_cache=True)
    self._state_dir = state_dir
    self._lock_fd: int | None = lock_fd

  @classmethod
  async def open(cls, config: StorageConfig) -> OmemoStorage:
    """Create or recover the state directory and take the mandatory exclusive lock (40-Health-Probe.md).

    Cancellation-safe (module docstring, Concurrency): the filesystem work runs on a worker thread the
    caller's cancellation cannot stop, so a cancelled open joins the worker and releases the lock the
    worker acquired (``_release_cancelled_open``) instead of leaking the descriptor and leaving the
    directory locked for the remaining process lifetime.
    """
    state_dir = Path(config.state_dir)
    thread_task = asyncio.create_task(asyncio.to_thread(_open_state, state_dir))
    try:
      lock_fd = await asyncio.shield(thread_task)
    except asyncio.CancelledError:
      await _release_cancelled_open(thread_task)
      raise
    _LOGGER.debug("OMEMO storage opened and locked at %s", state_dir)
    return cls(state_dir, lock_fd)

  async def close(self) -> None:
    """Release the exclusive lock and close the descriptor; idempotent, so cleanup paths may call it twice.

    The caller must drain all in-flight operations first: the release runs on a worker thread and can
    otherwise overlap a pending write.
    """
    if self._lock_fd is None:
      return
    lock_fd = self._lock_fd
    self._lock_fd = None
    await asyncio.to_thread(_release_lock, lock_fd)
    _LOGGER.debug("OMEMO storage lock released at %s", self._state_dir)

  def _ensure_open(self) -> int:
    """Reject use of a closed storage loudly and return the held lock descriptor for ownership checks."""
    if self._lock_fd is None:
      raise OmemoStorageError("the OMEMO storage is closed and cannot be used anymore")
    return self._lock_fd

  async def _load(self, key: str) -> Maybe[JSONType]:
    """Load one value; a missing key returns Nothing while corrupt or unsafe state raises loudly."""
    lock_fd = self._ensure_open()
    return await asyncio.to_thread(_load_sync, key, self._state_dir, self._state_dir / _value_file_name(key), lock_fd)

  async def _store(self, key: str, value: JSONType) -> None:
    """Durably store one value before returning (AGENTS.md, "OMEMO persistence")."""
    lock_fd = self._ensure_open()
    path = self._state_dir / _value_file_name(key)
    await asyncio.to_thread(_store_sync, key, self._state_dir, path, value, lock_fd)

  async def _delete(self, key: str) -> None:
    """Durably delete one value before returning; deleting a missing key is idempotent success."""
    lock_fd = self._ensure_open()
    path = self._state_dir / _value_file_name(key)
    await asyncio.to_thread(_delete_sync, self._state_dir, path, lock_fd)
