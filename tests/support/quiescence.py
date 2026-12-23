"""The event-loop quiescence assertion shared by the XMPP lifecycle test suites.

Repeated connect/disconnect cycles must leak no task (issue #12); the unit and the integration
suites both assert that after every teardown, so the criterion lives here once.

Public API: ``assert_quiescent``.
"""

import asyncio
import unittest

_SETTLE_ROUNDS = 50
_ROUND_SECONDS = 0.1


async def assert_quiescent(test: unittest.TestCase) -> None:
  """Require that no task except the test's own remains: connect/disconnect cycles leak nothing."""
  for _ in range(_SETTLE_ROUNDS):
    tasks = {task for task in asyncio.all_tasks() if task is not asyncio.current_task()}
    if not tasks:
      return
    await asyncio.wait(tasks, timeout=_ROUND_SECONDS)
  remaining = sorted(task.get_name() for task in asyncio.all_tasks() if task is not asyncio.current_task())
  test.fail(f"background tasks remain after teardown: {remaining}")
