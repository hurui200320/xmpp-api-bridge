"""Unit tests for the durable OMEMO storage lifecycle (src/xmpp_api_bridge/omemo_storage/).

Every test drives the real implementation against its own private real temporary directory (AGENTS.md, "Test
isolation"); the filesystem is never replaced by a mock. Recording wrappers forward every call to the real
syscall so the real filesystem still performs all work, and fault-injection wrappers only simulate failures a
real filesystem cannot trigger hermetically (a failing rename, a failing fsync, a failing flock or chmod).
Both kinds of ``mock.patch`` below target OS-level calls outside the AGENTS.md mock allow-list; each patch site
carries its justification, and none of them replaces the real filesystem with a fake.

The storage disables the library's base-class cache, so every load reaches the disk. Tests that mutate state out
of band or assert persisted contents reopen the storage anyway, verifying that a fresh instance reads exactly the
committed state.
"""

import asyncio
import errno
import fcntl
import json
import os
import shutil
import stat
import tempfile
import threading
import unittest
from collections.abc import Callable
from pathlib import Path
from typing import cast
from unittest import mock

from omemo.storage import Maybe, StorageException
from omemo.types import JSONType

from xmpp_api_bridge.config import StorageConfig
from xmpp_api_bridge.omemo_storage import (
  OmemoStorage,
  OmemoStorageError,
  OmemoStorageStateError,
  OmemoStorageUnavailableError,
)

# White-box test module: these tests intentionally exercise internals of the module under test
# (AGENTS.md, "Module boundaries"), so importing its private names is deliberate here.
from xmpp_api_bridge.omemo_storage.storage import (  # pyright: ignore[reportPrivateUsage]
  _LOCK_FILE_NAME,  # pyright: ignore[reportPrivateUsage] - white-box test, see comment above
  _TEMP_FILE_PREFIX,  # pyright: ignore[reportPrivateUsage] - white-box test, see comment above
  _open_state,  # pyright: ignore[reportPrivateUsage] - white-box test, see comment above
  _release_cancelled_open,  # pyright: ignore[reportPrivateUsage] - white-box test, see comment above
  _value_file_name,  # pyright: ignore[reportPrivateUsage] - white-box test, see comment above
)


def _assert_just[ValueT](test: unittest.TestCase, loaded: Maybe[ValueT], expected: ValueT) -> None:
  test.assertTrue(loaded.is_just, f"expected a stored value, got {loaded!r}")
  test.assertEqual(loaded.from_just(), expected)


def _assert_nothing[ValueT](test: unittest.TestCase, loaded: Maybe[ValueT]) -> None:
  test.assertTrue(loaded.is_nothing, f"expected no stored value, got {loaded!r}")


class _OpenStorage:
  """Async context manager that opens one storage instance and always closes it afterwards."""

  def __init__(self, config: StorageConfig) -> None:
    self._config = config
    self._storage: OmemoStorage | None = None

  async def __aenter__(self) -> OmemoStorage:
    self._storage = await OmemoStorage.open(self._config)
    return self._storage

  async def __aexit__(self, exc_type: object, exc: object, tb: object) -> None:
    if self._storage is not None:
      await self._storage.close()
      self._storage = None


class _SyscallRecorder:
  """Recording wrapper around a real syscall: appends a label to a shared event list, then calls through."""

  def __init__(self, label: str, real: Callable[..., object], events: list[str]) -> None:
    self._label = label
    self._real = real
    self._events = events
    self.calls: list[tuple[object, ...]] = []

  def __call__(self, *args: object) -> object:
    self._events.append(self._label)
    self.calls.append(args)
    return self._real(*args)


class _StorageTestCase(unittest.IsolatedAsyncioTestCase):
  """Shared fixture: every test gets its own private temporary directory (AGENTS.md, "Test isolation")."""

  def setUp(self) -> None:
    self._temp = tempfile.TemporaryDirectory()
    self.addCleanup(self._temp.cleanup)
    self.state_dir = Path(self._temp.name) / "state"

  def _config(self) -> StorageConfig:
    return StorageConfig(state_dir=str(self.state_dir))


class ExceptionContractTest(unittest.TestCase):
  def test_every_storage_error_is_a_library_storage_exception(self) -> None:
    # The library contract permits StorageException subclasses only, so slixmpp-omemo can handle every
    # failure this implementation raises; check the MRO so the guard survives future refactors.
    for error_type in (OmemoStorageError, OmemoStorageStateError, OmemoStorageUnavailableError):
      self.assertIn(StorageException, error_type.__mro__, error_type.__name__)


class RoundTripTest(_StorageTestCase):
  async def test_json_value_round_trip(self) -> None:
    value: JSONType = {"nested": [1, 2.5, True, None, "text", {"deep": []}]}
    async with _OpenStorage(self._config()) as storage:
      await storage.store("round/trip/key", value)
      loaded = await storage.load("round/trip/key")
    _assert_just(self, loaded, value)

  async def test_bytes_round_trip(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store_bytes("bytes/key", b"\x00\x01\xffomemo")
      loaded = await storage.load_bytes("bytes/key")
    _assert_just(self, loaded, b"\x00\x01\xffomemo")

  async def test_primitive_and_collection_helpers(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("own_device_id", 42)
      device_id = await storage.load_primitive("own_device_id", int)
      await storage.store("devices/example.com/list", [1, 2, 3])
      devices = await storage.load_list("devices/example.com/list", int)
    _assert_just(self, device_id, 42)
    _assert_just(self, devices, [1, 2, 3])

  async def test_missing_key_returns_nothing(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      _assert_nothing(self, await storage.load("missing/key"))

  async def test_delete_removes_the_value_and_is_idempotent(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("gone/key", {"v": 1})
      await storage.delete("gone/key")
      _assert_nothing(self, await storage.load("gone/key"))
      # Deleting a missing key is idempotent success, for a key that existed before and one that never did.
      await storage.delete("gone/key")
      await storage.delete("never/existed")

  async def test_overwrite_replaces_the_committed_value(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("overwrite/key", {"v": 1})
      await storage.store("overwrite/key", {"v": 2})
    async with _OpenStorage(self._config()) as storage:
      _assert_just(self, await storage.load("overwrite/key"), {"v": 2})

  async def test_unicode_and_long_keys_round_trip(self) -> None:
    # Library keys are arbitrary strings: unicode JIDs, base64 blobs, newlines, an empty key, and keys far
    # beyond filename-length limits must all round trip through the digest encoding.
    keys = [
      "/trust/üñíçø∂é@例え.тест/dGVzdGtleQ==",
      "/devices/长@域名.example/1234/active\nwith newline",
      "/" + "x" * 2000,
      "",
    ]
    async with _OpenStorage(self._config()) as storage:
      for index, key in enumerate(keys):
        await storage.store(key, {"index": index})
    async with _OpenStorage(self._config()) as storage:
      for index, key in enumerate(keys):
        _assert_just(self, await storage.load(key), {"index": index})

  async def test_unencodable_key_fails_as_a_typed_error(self) -> None:
    # A key with lone surrogates cannot be UTF-8 encoded into a file name; the library contract requires
    # StorageException subclasses, so this must not escape as a raw UnicodeEncodeError.
    async with _OpenStorage(self._config()) as storage:
      with self.assertRaises(OmemoStorageError):
        await storage.store("\ud800", 1)
      with self.assertRaises(OmemoStorageError):
        await storage.load("\ud800")
      with self.assertRaises(OmemoStorageError):
        await storage.delete("\ud800")


class LayoutAndPermissionsTest(_StorageTestCase):
  async def test_state_directory_is_created_owner_only(self) -> None:
    async with _OpenStorage(self._config()):
      pass
    self.assertEqual(stat.S_IMODE(self.state_dir.stat().st_mode), 0o700)

  async def test_value_files_are_owner_only_regular_files(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", {"v": 1})
      file_stat = (self.state_dir / _value_file_name("k")).stat()
    self.assertTrue(stat.S_ISREG(file_stat.st_mode))
    self.assertEqual(stat.S_IMODE(file_stat.st_mode), 0o600)

  async def test_lock_file_records_the_holding_pid(self) -> None:
    async with _OpenStorage(self._config()):
      lock_content = (self.state_dir / _LOCK_FILE_NAME).read_bytes()
    # Diagnostic content only: ownership is kernel state (module docstring, "Exclusive lock").
    self.assertEqual(lock_content, f"{os.getpid()}\n".encode())

  async def test_stores_leave_no_temporary_files_behind(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("a", 1)
      await storage.store("b", 2)
    self.assertEqual(
      {entry.name for entry in self.state_dir.iterdir()},
      {_LOCK_FILE_NAME, _value_file_name("a"), _value_file_name("b")},
    )

  async def test_hostile_umask_cannot_weaken_the_created_modes(self) -> None:
    # mkdir, mkstemp, and os.open mask their mode arguments with the process umask, so a umask that strips
    # owner bits — unlike the common group/other-only umasks, which weaken nothing here — would leave every
    # created mode empty; the implementation must force the exact modes anyway. The process-wide umask is
    # restored before the test returns.
    old_umask = os.umask(0o707)
    try:
      async with _OpenStorage(self._config()) as storage:
        await storage.store("k", 1)
    finally:
      os.umask(old_umask)
    self.assertEqual(stat.S_IMODE(self.state_dir.stat().st_mode), 0o700)
    self.assertEqual(stat.S_IMODE((self.state_dir / _value_file_name("k")).stat().st_mode), 0o600)
    self.assertEqual(stat.S_IMODE((self.state_dir / _LOCK_FILE_NAME).stat().st_mode), 0o600)


class PermissionRejectionTest(_StorageTestCase):
  async def test_existing_directory_with_group_access_is_rejected(self) -> None:
    self.state_dir.mkdir(mode=0o700)
    os.chmod(self.state_dir, 0o750)
    with self.assertRaises(OmemoStorageStateError):
      await OmemoStorage.open(self._config())

  async def test_world_accessible_directory_is_rejected(self) -> None:
    self.state_dir.mkdir(mode=0o700)
    os.chmod(self.state_dir, 0o777)
    with self.assertRaises(OmemoStorageStateError):
      await OmemoStorage.open(self._config())

  async def test_state_path_that_is_a_regular_file_is_rejected(self) -> None:
    self.state_dir.write_bytes(b"not a directory")
    with self.assertRaises(OmemoStorageStateError):
      await OmemoStorage.open(self._config())

  async def test_missing_parent_directory_is_rejected(self) -> None:
    config = StorageConfig(state_dir=str(self.state_dir / "missing-parent" / "state"))
    with self.assertRaises(OmemoStorageUnavailableError):
      await OmemoStorage.open(config)

  @unittest.skipIf(os.geteuid() == 0, "the kernel does not enforce permission bits for the root user")
  async def test_unwritable_existing_state_directory_is_rejected_at_open(self) -> None:
    # A 0500 directory still has owner-only bits, so the mode check passes and opening the lock file fails
    # with EACCES; the lock-file open failure must surface as a typed unavailable error.
    self.state_dir.mkdir(mode=0o700)
    os.chmod(self.state_dir, 0o500)
    try:
      with self.assertRaises(OmemoStorageUnavailableError):
        await OmemoStorage.open(self._config())
    finally:
      os.chmod(self.state_dir, 0o700)
    # The failed open must leave no descriptor or lock behind: a writable directory opens cleanly afterwards.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  @unittest.skipIf(os.geteuid() == 0, "the kernel does not enforce permission bits for the root user")
  async def test_unreadable_existing_state_directory_is_rejected_at_open(self) -> None:
    # A 0300 directory lets the lock file be opened and locked but not scanned, so the leftover-temp sweep
    # fails loudly instead of continuing without having inspected the directory.
    self.state_dir.mkdir(mode=0o700)
    os.chmod(self.state_dir, 0o300)
    try:
      with self.assertRaises(OmemoStorageUnavailableError):
        await OmemoStorage.open(self._config())
    finally:
      os.chmod(self.state_dir, 0o700)
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  async def test_widened_value_file_permissions_are_rejected_on_load(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", {"v": 1})
    (self.state_dir / _value_file_name("k")).chmod(0o644)
    async with _OpenStorage(self._config()) as storage:
      with self.assertRaises(OmemoStorageStateError):
        await storage.load("k")

  async def test_value_file_replaced_by_a_directory_is_rejected_on_load(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", {"v": 1})
    value_path = self.state_dir / _value_file_name("k")
    value_path.unlink()
    value_path.mkdir()
    async with _OpenStorage(self._config()) as storage:
      with self.assertRaises(OmemoStorageStateError):
        await storage.load("k")

  async def test_uninspectable_value_file_fails_loudly(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      # A self-referencing symlink makes os.stat fail with ELOOP without any mock.
      value_path = self.state_dir / _value_file_name("k")
      value_path.symlink_to(value_path)
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.load("k")


class CorruptStateTest(_StorageTestCase):
  def _write_raw(self, key: str, payload: bytes) -> None:
    """Plant raw bytes at a key's committed path, bypassing the storage API (corruption fixtures)."""
    # The state directory must exist with acceptable permissions, or open() would reject the fixture itself.
    self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = self.state_dir / _value_file_name(key)
    path.write_bytes(payload)
    # 0600 so the load reaches the parse checks instead of tripping the permission check; this is what
    # makes the parse-branch tests meaningful rather than accidental permission rejections.
    os.chmod(path, 0o600)

  async def _assert_load_rejected(self, key: str) -> None:
    """Load a planted key through a fresh storage instance, verifying the corruption is what a fresh read sees."""
    async with _OpenStorage(self._config()) as storage:
      with self.assertRaises(OmemoStorageStateError):
        await storage.load(key)

  async def test_invalid_utf8_is_rejected(self) -> None:
    self._write_raw("k", b'{"format": 1, "key": "k", "value": "\xff\xfe"}')
    await self._assert_load_rejected("k")

  async def test_invalid_json_is_rejected(self) -> None:
    self._write_raw("k", b'{"format": 1, "key": "k", "value": ')
    await self._assert_load_rejected("k")

  async def test_non_object_envelope_is_rejected(self) -> None:
    self._write_raw("k", b"[1, 2, 3]")
    await self._assert_load_rejected("k")

  async def test_unknown_envelope_format_version_is_rejected(self) -> None:
    self._write_raw("k", json.dumps({"format": 999, "key": "k", "value": 1}).encode())
    await self._assert_load_rejected("k")

  async def test_boolean_envelope_format_is_rejected(self) -> None:
    # A JSON true/false is not the integer version 1 and must not pass the version check.
    self._write_raw("k", json.dumps({"format": True, "key": "k", "value": 1}).encode())
    await self._assert_load_rejected("k")

  async def test_nan_literal_in_a_planted_file_is_rejected(self) -> None:
    # json.loads accepts NaN/Infinity literals by default, but they are not JSON; a planted literal is
    # corrupt state, symmetric with the writer-side allow_nan=False rejection.
    self._write_raw("k", b'{"format": 1, "key": "k", "value": NaN}')
    await self._assert_load_rejected("k")

  async def test_overflowing_numeric_literal_in_a_planted_file_is_rejected(self) -> None:
    # parse_constant only catches the NaN/Infinity keywords; a valid JSON number literal like 1e999 parses to
    # infinity in Python, so loading must reject the overflow as well instead of returning a non-finite value.
    self._write_raw("k", b'{"format": 1, "key": "k", "value": 1e999}')
    await self._assert_load_rejected("k")
    self._write_raw("k", b'{"format": 1, "key": "k", "value": [1.5, {"deep": -1e999}]}')
    await self._assert_load_rejected("k")

  async def test_duplicate_object_keys_are_rejected(self) -> None:
    # json.loads collapses duplicate keys last-value-wins, so the exact-field-set and embedded-key checks
    # cannot see a doubled field; the parser hook rejects duplicates anywhere in the document instead.
    self._write_raw("k", b'{"format": 1, "key": "k", "value": 1, "format": 2}')
    await self._assert_load_rejected("k")
    self._write_raw("k", b'{"format": 1, "key": "k", "value": {"nested": {"a": 1, "a": 2}}}')
    await self._assert_load_rejected("k")

  async def test_missing_envelope_fields_are_rejected(self) -> None:
    self._write_raw("k", json.dumps({"format": 1, "key": "k"}).encode())
    await self._assert_load_rejected("k")

  async def test_extra_envelope_fields_are_rejected(self) -> None:
    self._write_raw("k", json.dumps({"format": 1, "key": "k", "value": 1, "extra": 2}).encode())
    await self._assert_load_rejected("k")

  async def test_embedded_key_mismatch_is_rejected(self) -> None:
    # A digest collision or a file moved to another name must never return another key's state.
    self._write_raw("k", json.dumps({"format": 1, "key": "other", "value": 1}).encode())
    await self._assert_load_rejected("k")

  async def test_unrepresentable_values_fail_without_writing_anything(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      with self.assertRaises(OmemoStorageError):
        await storage.store("nan/key", float("nan"))
      with self.assertRaises(OmemoStorageError):
        # A runtime value outside JSONType's declared domain is a caller bug; the cast is the test's lie.
        await storage.store("object/key", cast("JSONType", object()))
      for key in ("nan/key", "object/key"):
        _assert_nothing(self, await storage.load(key))
        self.assertFalse((self.state_dir / _value_file_name(key)).exists())


class LockLifecycleTest(_StorageTestCase):
  async def test_second_instance_conflicts_while_the_lock_is_held(self) -> None:
    # flock locks belong to the open file description, so a second instance in the same process conflicts
    # exactly like a second process (module docstring, "Exclusive lock").
    async with _OpenStorage(self._config()):
      with self.assertRaises(OmemoStorageUnavailableError):
        await OmemoStorage.open(self._config())
    reopened = await OmemoStorage.open(self._config())
    await reopened.close()

  async def test_reopening_after_close_preserves_the_committed_state(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("persist", {"v": 1})
    async with _OpenStorage(self._config()) as storage:
      _assert_just(self, await storage.load("persist"), {"v": 1})

  async def test_close_is_idempotent(self) -> None:
    storage = await OmemoStorage.open(self._config())
    await storage.close()
    await storage.close()

  async def test_use_after_close_is_rejected(self) -> None:
    storage = await OmemoStorage.open(self._config())
    await storage.close()
    with self.assertRaises(OmemoStorageError):
      await storage.load("k")
    with self.assertRaises(OmemoStorageError):
      await storage.store("k", 1)
    with self.assertRaises(OmemoStorageError):
      await storage.delete("k")

  async def test_distinct_state_directories_do_not_conflict(self) -> None:
    first = await OmemoStorage.open(self._config())
    second = await OmemoStorage.open(StorageConfig(state_dir=str(Path(self._temp.name) / "other-state")))
    try:
      await first.store("a", 1)
      await second.store("b", 2)
    finally:
      await first.close()
      await second.close()

  async def test_unexpected_lock_failure_is_reported_loudly(self) -> None:
    # Fault injection: a flock failure other than an existing lock (EAGAIN/EACCES) cannot be triggered on a
    # real filesystem hermetically; the real syscall is replaced only for the failing call.
    def failing_flock(fd: int, code: int) -> None:
      raise OSError(errno.EPERM, "simulated lock failure")

    with mock.patch("fcntl.flock", new=failing_flock):
      with self.assertRaises(OmemoStorageUnavailableError):
        await OmemoStorage.open(self._config())
    # The failed open must not leak its descriptor: normal opening and locking still work afterwards.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  async def test_removed_or_recreated_lock_file_fails_operations_loudly(self) -> None:
    # Deleting the lock file under a live holder would otherwise let a second instance lock a fresh inode and
    # run concurrently; every operation must re-verify that the held descriptor still refers to the directory
    # entry and fail loudly instead (module docstring, "Exclusive lock").
    lock_path = self.state_dir / _LOCK_FILE_NAME
    async with _OpenStorage(self._config()) as storage:
      await storage.store("stored", {"v": 1})
      lock_path.unlink()
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.store("stored", {"v": 2})
      with self.assertRaises(OmemoStorageUnavailableError):
        # The cache is disabled, so this previously stored key really reaches the filesystem again.
        await storage.load("stored")
      # A recreated lock file is a different inode: the held descriptor no longer matches the entry.
      lock_path.write_bytes(b"recreated by a second instance\n")
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.load("stored")
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.delete("stored")

  async def test_lock_replaced_during_acquisition_is_rejected(self) -> None:
    # Fault injection: replacing the lock file between open and flock cannot be triggered on a real
    # filesystem hermetically; the wrapper performs the real flock, then simulates the replacement.
    real_flock = fcntl.flock
    lock_path = self.state_dir / _LOCK_FILE_NAME

    def flock_then_replace(fd: int, code: int) -> None:
      real_flock(fd, code)
      lock_path.unlink()
      lock_path.write_bytes(b"replaced during acquisition\n")

    with mock.patch("fcntl.flock", new=flock_then_replace):
      with self.assertRaises(OmemoStorageUnavailableError):
        await OmemoStorage.open(self._config())
    # The failed open must leave a lockable state behind: normal opening and locking still work afterwards.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  async def test_failed_open_after_lock_acquisition_releases_the_lock(self) -> None:
    # Fault injection: a failing directory fsync after the lock was acquired cannot be triggered on a real
    # filesystem hermetically; the second fsync of an existing-directory open is the state-directory sync,
    # while the first one is the real lock-file data sync.
    self.state_dir.mkdir(mode=0o700)
    real_fsync = os.fsync
    fsync_calls = 0

    def fsync_failing_on_directory_sync(fd: int) -> None:
      nonlocal fsync_calls
      fsync_calls += 1
      if fsync_calls == 2:
        raise OSError(errno.EIO, "simulated directory fsync failure")
      real_fsync(fd)

    with mock.patch("os.fsync", new=fsync_failing_on_directory_sync):
      with self.assertRaises(OmemoStorageUnavailableError):
        await OmemoStorage.open(self._config())
    # The failed open must not leak its descriptor or keep the lock: normal opening still works afterwards.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  async def test_a_cancelled_open_releases_the_lock_it_acquired(self) -> None:
    """A cancelled open leaves a lockable directory and no leaked descriptor (module docstring, Concurrency).

    The worker thread cannot be stopped: after the caller's cancellation it still creates and locks the
    state directory, and the cancelled await discards its result. The gate below makes the window
    deterministic: only the worker's scheduling is controlled, while the real ``_open_state`` runs for real
    on the worker once the test releases it, so no filesystem behavior is substituted. The patch target is
    the executor seam (outside the AGENTS.md mock allow-list), justified here like the fault injections above.
    """
    entered = threading.Event()
    proceed = threading.Event()
    real_to_thread = asyncio.to_thread

    async def gated_to_thread(func: Callable[..., int], /, *args: Path) -> int:
      if func is _open_state:

        def gated_open(state_dir: Path) -> int:
          entered.set()
          assert proceed.wait(5.0), "the gated open was never released by the test"
          return func(state_dir)

        return await real_to_thread(gated_open, *args)
      return await real_to_thread(func, *args)

    with mock.patch("asyncio.to_thread", gated_to_thread):
      open_task = asyncio.create_task(OmemoStorage.open(self._config()))
      deadline = asyncio.get_running_loop().time() + 5.0
      while not entered.is_set():
        self.assertLess(asyncio.get_running_loop().time(), deadline, "the gated open never started")
        await asyncio.sleep(0.01)
      open_task.cancel()
      await asyncio.sleep(0)  # the cancellation handler starts and joins the gated worker
      open_task.cancel()  # a further cancellation during the join is absorbed (the join retry)
      proceed.set()
      with self.assertRaises(asyncio.CancelledError):
        await open_task
    # The lock was released: the directory can be opened and locked again, so the cancelled open left no
    # held flock and no leaked descriptor behind.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  async def test_a_cancelled_open_collects_the_failed_worker_outcome(self) -> None:
    """A worker failure during the cancelled open is collected and logged, not raised over the cancellation.

    The join in ``_release_cancelled_open`` must complete even when the worker's ``_open_state`` fails while
    the cancellation is being handled: the failure is collected through ``exception()`` and logged, and the
    caller still receives its own ``CancelledError`` instead of the worker's error. The pre-held lock makes
    the real ``_open_state`` fail for real (a second exclusive flock on the lock file is denied), and the
    gate makes the ordering deterministic: the cancellation handler is parked in the join before the worker
    is released. The patch target is the executor seam (outside the AGENTS.md mock allow-list), justified
    here like the fault injections above.
    """
    holder = await OmemoStorage.open(self._config())
    try:
      entered = threading.Event()
      proceed = threading.Event()
      real_to_thread = asyncio.to_thread

      async def gated_to_thread(func: Callable[..., int], /, *args: Path) -> int:
        if func is _open_state:

          def gated_open(state_dir: Path) -> int:
            entered.set()
            assert proceed.wait(5.0), "the gated open was never released by the test"
            return func(state_dir)

          return await real_to_thread(gated_open, *args)
        return await real_to_thread(func, *args)

      with (
        mock.patch("asyncio.to_thread", gated_to_thread),
        self.assertLogs("xmpp_api_bridge.omemo_storage.storage", level="ERROR") as captured,
      ):
        open_task = asyncio.create_task(OmemoStorage.open(self._config()))
        deadline = asyncio.get_running_loop().time() + 5.0
        while not entered.is_set():
          self.assertLess(asyncio.get_running_loop().time(), deadline, "the gated open never started")
          await asyncio.sleep(0.01)
        open_task.cancel()
        await asyncio.sleep(0)  # the cancellation handler starts and parks in the join of the gated worker
        proceed.set()
        with self.assertRaises(asyncio.CancelledError):
          await open_task
      # The worker's real failure (the holder's lock conflict) was collected into the log, not raised over
      # the caller's cancellation and not left unretrieved on the worker task.
      self.assertTrue(
        any("open failed while the open was being cancelled" in line for line in captured.output),
        captured.output,
      )
      self.assertTrue(any("already locked" in line for line in captured.output), captured.output)
      # The lock holder is untouched by the cancelled open: a further open still reports the documented
      # conflict.
      with self.assertRaises(OmemoStorageUnavailableError):
        await OmemoStorage.open(self._config())
    finally:
      await holder.close()
    # Closing the holder releases a lockable directory again.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  async def test_release_cancelled_open_tolerates_a_cancelled_worker_task(self) -> None:
    """A cancelled worker task has no collectible outcome and no releasable descriptor.

    Unreachable through ``open``'s own contract (the helper holds the worker task's only reference
    and shields it from the caller's cancellations), guarded for robustness: ``Task.exception()``
    on a cancelled task raises CancelledError over the caller's own cancellation and skips the
    release, so the case is handled loudly instead (the codebase's bug-escape rule). White-box:
    the helper is module-private and the scenario cannot be produced through ``open``.
    """

    async def never() -> int:
      raise AssertionError("unreachable: the task is cancelled before its body runs")

    task = asyncio.create_task(never())
    task.cancel()
    with self.assertLogs("xmpp_api_bridge.omemo_storage.storage", level="ERROR") as captured:
      await _release_cancelled_open(task)
    self.assertTrue(
      any("whether it acquired the lock is unknown" in line for line in captured.output),
      captured.output,
    )


class DurabilityAndAtomicityTest(_StorageTestCase):
  async def test_store_orders_file_sync_replace_then_directory_sync(self) -> None:
    # Recording wrappers call through to the real syscalls (see module docstring); they exist because fsync
    # and rename cannot be observed from user space in any other way.
    events: list[str] = []
    fsync = _SyscallRecorder("fsync", os.fsync, events)
    replace = _SyscallRecorder("replace", os.replace, events)
    async with _OpenStorage(self._config()) as storage:
      with mock.patch("os.fsync", new=fsync), mock.patch("os.replace", new=replace):
        await storage.store("k", {"v": 1})
    # The temporary file is fsynced before the atomic replace, and the parent directory after it.
    self.assertEqual(events, ["fsync", "replace", "fsync"])
    self.assertEqual(len(replace.calls), 1)
    source, target = replace.calls[0]
    self.assertTrue(Path(str(source)).name.startswith(_TEMP_FILE_PREFIX))
    self.assertEqual(Path(str(target)), self.state_dir / _value_file_name("k"))

  async def test_open_syncs_the_created_directory_entries(self) -> None:
    # Recording wrappers call through to the real syscalls (see module docstring); they exist because
    # directory-entry durability cannot be observed from user space in any other way.
    events: list[str] = []
    fsync = _SyscallRecorder("fsync", os.fsync, events)
    with mock.patch("os.fsync", new=fsync):
      storage = await OmemoStorage.open(self._config())
      await storage.close()
    # A fresh open syncs three entries: the new state directory into its parent, the lock file's data, and
    # the lock file's entry into the state directory (module docstring, "Durability contract").
    self.assertEqual(events, ["fsync", "fsync", "fsync"])

  async def test_failed_temp_file_preparation_cleans_up_and_leaks_no_descriptor(self) -> None:
    # Fault injection: an fdopen failure on a fresh mkstemp descriptor cannot be triggered on a real
    # filesystem hermetically; the real syscall is replaced only for the failing call.
    def failing_fdopen(fd: int, mode: str) -> object:
      raise OSError(errno.EIO, "simulated fdopen failure")

    with mock.patch("os.fdopen", new=failing_fdopen):
      async with _OpenStorage(self._config()) as storage:
        with self.assertRaises(OmemoStorageUnavailableError):
          await storage.store("k", {"v": 1})
        self.assertFalse(any(entry.name.startswith(_TEMP_FILE_PREFIX) for entry in self.state_dir.iterdir()))
    # The failed attempt leaked no descriptor or temp file: storing still works afterwards.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", {"v": 2})

  async def test_delete_unlinks_then_directory_syncs(self) -> None:
    events: list[str] = []
    fsync = _SyscallRecorder("fsync", os.fsync, events)
    unlink = _SyscallRecorder("unlink", os.unlink, events)
    replace = _SyscallRecorder("replace", os.replace, events)
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", {"v": 1})
      with (
        mock.patch("os.fsync", new=fsync),
        mock.patch("os.unlink", new=unlink),
        mock.patch("os.replace", new=replace),
      ):
        await storage.delete("k")
    # Deletion is an unlink followed by one directory fsync, and never a rename.
    self.assertEqual(events, ["unlink", "fsync"])
    self.assertEqual(replace.calls, [])
    self.assertEqual(Path(str(unlink.calls[0][0])), self.state_dir / _value_file_name("k"))
    self.assertFalse((self.state_dir / _value_file_name("k")).exists())

  async def test_failed_replace_keeps_the_committed_state_and_cleans_the_temp_file(self) -> None:
    # rename(2) over an existing directory fails for real (EISDIR), so the replace failure needs no mock.
    async with _OpenStorage(self._config()) as storage:
      await storage.store("intact", {"v": 1})
      (self.state_dir / _value_file_name("blocked")).mkdir()
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.store("blocked", {"v": 2})
      self.assertFalse(any(entry.name.startswith(_TEMP_FILE_PREFIX) for entry in self.state_dir.iterdir()))
      _assert_just(self, await storage.load("intact"), {"v": 1})
    async with _OpenStorage(self._config()) as storage:
      _assert_just(self, await storage.load("intact"), {"v": 1})

  async def test_failing_directory_sync_fails_the_store_loudly_after_the_commit(self) -> None:
    # Fault injection: a failing fsync cannot be triggered on a real filesystem hermetically; the second
    # fsync of a store is the parent-directory sync, while the first one is the real temp-file sync.
    real_fsync = os.fsync
    fsync_calls = 0

    def fsync_failing_on_directory_sync(fd: int) -> None:
      nonlocal fsync_calls
      fsync_calls += 1
      if fsync_calls == 2:
        raise OSError(errno.EIO, "simulated directory fsync failure")
      real_fsync(fd)

    async with _OpenStorage(self._config()) as storage:
      with mock.patch("os.fsync", new=fsync_failing_on_directory_sync):
        with self.assertRaises(OmemoStorageUnavailableError):
          await storage.store("k", {"v": 1})
    # The value was already atomically committed; the loud failure reports unproven durability, not loss.
    async with _OpenStorage(self._config()) as storage:
      _assert_just(self, await storage.load("k"), {"v": 1})

  @unittest.skipIf(os.geteuid() == 0, "the kernel does not enforce permission bits for the root user")
  async def test_unwritable_directory_fails_store_and_delete_loudly(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("keep", {"v": 1})
      os.chmod(self.state_dir, 0o500)
      try:
        with self.assertRaises(OmemoStorageUnavailableError):
          await storage.store("blocked", {"v": 2})
        with self.assertRaises(OmemoStorageUnavailableError):
          await storage.delete("keep")
      finally:
        os.chmod(self.state_dir, 0o700)
      # The storage remains usable once the directory is writable again.
      _assert_just(self, await storage.load("keep"), {"v": 1})

  async def test_vanished_state_directory_fails_every_operation_loudly(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", {"v": 1})
      shutil.rmtree(self.state_dir)
      with self.assertRaises(OmemoStorageUnavailableError):
        # The cache is disabled, so even this previously stored key reaches the missing directory.
        await storage.load("k")
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.load("never-stored")
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.store("k", {"v": 2})
      with self.assertRaises(OmemoStorageUnavailableError):
        await storage.delete("k")

  async def test_interrupted_temporary_write_does_not_touch_committed_state(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", {"v": 1})
    # Simulate a hard crash mid-write: a stray temporary file with garbage, never renamed into place.
    crashed_stray = self.state_dir / ".tmp-crashed.json"
    crashed_stray.write_bytes(b"garbage from a crashed write")
    async with _OpenStorage(self._config()) as storage:
      # open() swept the leftover before any operation ran; the committed value is untouched.
      self.assertFalse(crashed_stray.exists())
      _assert_just(self, await storage.load("k"), {"v": 1})
      await storage.store("k", {"v": 2})
      # A stray appearing while the storage is open is inert during runtime: loads read only the committed
      # digest-named file, and later stores leave it alone because scanning would race with concurrent stores.
      runtime_stray = self.state_dir / ".tmp-runtime.json"
      runtime_stray.write_bytes(b"runtime leftover")
      await storage.store("k", {"v": 3})
      self.assertTrue(runtime_stray.exists())
    # The next open sweeps the runtime stray as well.
    async with _OpenStorage(self._config()) as storage:
      self.assertFalse(runtime_stray.exists())
      _assert_just(self, await storage.load("k"), {"v": 3})

  async def test_unremovable_leftover_entry_fails_open_loudly(self) -> None:
    # A `.tmp-` entry that cannot be unlinked (a directory, which fails with EISDIR without any mock) is
    # unexpected state; the sweep must fail the open loudly instead of leaving it silently in place.
    self.state_dir.mkdir(mode=0o700)
    blocked = self.state_dir / ".tmp-blocked.json"
    blocked.mkdir()
    with self.assertRaises(OmemoStorageUnavailableError):
      await OmemoStorage.open(self._config())
    blocked.rmdir()
    async with _OpenStorage(self._config()) as storage:
      await storage.store("k", 1)

  async def test_concurrent_stores_of_many_keys_all_commit(self) -> None:
    async with _OpenStorage(self._config()) as storage:
      await asyncio.gather(*(storage.store(f"concurrent/{index}", {"index": index}) for index in range(8)))
    committed = [entry for entry in self.state_dir.iterdir() if entry.name != _LOCK_FILE_NAME]
    self.assertEqual(len(committed), 8)
    async with _OpenStorage(self._config()) as storage:
      for index in range(8):
        _assert_just(self, await storage.load(f"concurrent/{index}"), {"index": index})

  async def test_concurrent_stores_of_the_same_key_commit_one_full_value(self) -> None:
    # Concurrent stores of one key are each an atomic full-value replacement (module docstring, "Concurrency"):
    # the committed result is exactly one of the written values, never a torn mixture, and no temporary file
    # survives the completed stores.
    values = [{"index": index} for index in range(8)]
    async with _OpenStorage(self._config()) as storage:
      await asyncio.gather(*(storage.store("same/key", value) for value in values))
    self.assertFalse(any(entry.name.startswith(_TEMP_FILE_PREFIX) for entry in self.state_dir.iterdir()))
    async with _OpenStorage(self._config()) as storage:
      loaded = await storage.load("same/key")
    self.assertTrue(loaded.is_just, f"expected the committed value, got {loaded!r}")
    self.assertIn(loaded.from_just(), values)
