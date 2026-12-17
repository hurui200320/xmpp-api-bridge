"""Long-poll wakeup bus between the ingest path and the updates endpoint.

The write side (:meth:`UpdateNotifier.wake`) is called strictly after an
update row is committed; the read side (``GET /v1/updates``, HTTP wiring
step) snapshots :attr:`UpdateNotifier.generation` *before* reading the log and,
when that read is empty, awaits :meth:`UpdateNotifier.wait_for_change` with
the snapshot. Taking the snapshot before the read makes a wake racing the read
harmless: the generation changes, so the wait returns immediately and the
endpoint re-reads the log. One instance is shared by both sides through the
composition root.
"""

import asyncio


class UpdateNotifier:
  """Wakes long-poll waiters when new updates become visible in the log."""

  def __init__(self) -> None:
    self._condition = asyncio.Condition()
    self._generation = 0

  @property
  def generation(self) -> int:
    """Monotonic count of :meth:`wake` calls; snapshot it before reading the log."""
    return self._generation

  async def wake(self) -> None:
    """Wake every waiter; must run after the insert that produced the update committed."""
    async with self._condition:
      self._generation += 1
      self._condition.notify_all()

  async def wait_for_change(self, seen_generation: int, *, timeout_seconds: float) -> int:
    """Wait until :meth:`wake` ran since ``seen_generation`` or the timeout expires.

    Returns the current generation: a value other than ``seen_generation``
    means a wakeup happened and the caller re-reads the log; an equal value
    means the timeout expired without one. The generation is checked
    immediately and again under the lock after every wakeup and after the
    timeout, so a wakeup delivered before the deadline is never lost.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_seconds
    async with self._condition:
      while self._generation == seen_generation:
        remaining = deadline - loop.time()
        if remaining <= 0:
          return self._generation
        try:
          # A cancelled wait() re-acquires the lock before propagating, so
          # the generation re-check below always runs under the lock.
          await asyncio.wait_for(self._condition.wait(), remaining)
        except TimeoutError:
          return self._generation
      return self._generation
