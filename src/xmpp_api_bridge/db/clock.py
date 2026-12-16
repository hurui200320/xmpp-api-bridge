"""Wall-clock source for database timestamps.

Repositories accept a :data:`Clock` so tests can pin timestamps without
patching the time module.
"""

import time
from collections.abc import Callable

type Clock = Callable[[], int]


def now_ms() -> int:
  """Return the current Unix time in milliseconds."""
  return time.time_ns() // 1_000_000
