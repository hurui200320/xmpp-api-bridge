"""The OMEMO storage package: the bridge's single home for local OMEMO state files.

Every read, write, deletion, lock operation, and later recovery inspection of the local OMEMO state goes
through this package (AGENTS.md, "Single homes" and "Storage-gated OMEMO state"); the design decisions — key
encoding, envelope format, durability contract, exclusive lock, permission policy, and concurrency semantics —
live in the ``storage`` module docstring.

Package-public names: ``OmemoStorage``, ``OmemoStorageError``, ``OmemoStorageStateError``, and
``OmemoStorageUnavailableError``.
"""

from xmpp_api_bridge.omemo_storage.storage import (
  OmemoStorage,
  OmemoStorageError,
  OmemoStorageStateError,
  OmemoStorageUnavailableError,
)

__all__ = [
  "OmemoStorage",
  "OmemoStorageError",
  "OmemoStorageStateError",
  "OmemoStorageUnavailableError",
]
