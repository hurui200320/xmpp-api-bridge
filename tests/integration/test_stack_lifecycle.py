"""End-to-end tests for the test-owned compose stack lifecycle (compose_stack.py).

These tests pin the lifecycle contract that every integration run depends on
(tests/xmpp_server/README.md, "Test-owned lifecycle"): a leftover stack of a
previous run is wiped before the services start, XMPP_TEST_KEEP=1 skips the
exit teardown, the next normal run wipes a kept stack, and a normal teardown
leaves no containers or volumes. They drive their own ComposeStack instances
instead of get_stack(), because the shared instance cannot represent the
scenario under test: "a previous run left a stack behind".

The scenarios repeatedly wipe and restart the stack the other integration
tests share. tearDownModule() resyncs the shared get_stack() instance when a
full-suite run reached this module, so the tests stay correct regardless of
the module order unittest discovery picks.

This module is self-contained test code; it exports no API for other modules.
"""

import os
import subprocess
import time
import unittest
from unittest import mock

from .compose_stack import STACK_DIR, ComposeStack, docker_compose_available, get_stack

_READY_TIMEOUT_SECONDS = 60.0
_POLL_INTERVAL_SECONDS = 0.5

_stack_was_shared: bool = False


def _running_services(stack: ComposeStack) -> set[str]:
  """Services of the compose project that currently have a running container."""
  result = stack.compose("ps", "--services", "--filter", "status=running")
  if result.returncode != 0:
    raise RuntimeError(f"compose ps failed: {result.stderr.decode(errors='replace').strip()}")
  return {line.strip() for line in result.stdout.decode().splitlines() if line.strip()}


def _container_ids(stack: ComposeStack) -> set[str]:
  """Container ids of the compose project's running containers."""
  result = stack.compose("ps", "-q")
  if result.returncode != 0:
    raise RuntimeError(f"compose ps failed: {result.stderr.decode(errors='replace').strip()}")
  return {line.strip() for line in result.stdout.decode().splitlines() if line.strip()}


def _volume_names(stack: ComposeStack) -> set[str]:
  """Data volume names the compose project currently owns."""
  result = stack.compose("volumes", "-q")
  if result.returncode != 0:
    raise RuntimeError(f"compose volumes failed: {result.stderr.decode(errors='replace').strip()}")
  return {line.strip() for line in result.stdout.decode().splitlines() if line.strip()}


def _await_running_services(stack: ComposeStack) -> set[str]:
  """Wait until both services have running containers; returns that service set."""
  deadline = time.monotonic() + _READY_TIMEOUT_SECONDS
  last: set[str] = set()
  while time.monotonic() < deadline:
    last = _running_services(stack)
    if last == {"prosody", "nats"}:
      return last
    time.sleep(_POLL_INTERVAL_SECONDS)
  raise TimeoutError(f"stack services did not both run within {_READY_TIMEOUT_SECONDS}s (last: {sorted(last)})")


def _start_leftover_stack() -> None:
  """Simulate a stack a previous run left behind: certificates, then a plain up."""
  subprocess.run([str(STACK_DIR / "generate-certs.sh")], check=True, timeout=60.0)
  stack = ComposeStack()
  up = stack.compose("up", "-d", "--quiet-pull", timeout=300.0)
  if up.returncode != 0:
    raise RuntimeError(f"arranging the leftover stack failed: {up.stderr.decode(errors='replace')}")


def setUpModule() -> None:
  """Record whether the shared stack instance already ran in this process."""
  global _stack_was_shared
  # White-box read, allowed for this module as the test owner of
  # compose_stack.py (AGENTS.md, "Module boundaries"); the flag tells a
  # full-suite run, where earlier modules started the shared stack, apart
  # from a standalone run of this module. There is no public accessor by
  # design: production callers never need the lifecycle bookkeeping state.
  _stack_was_shared = get_stack()._started  # pyright: ignore[reportPrivateUsage]


def tearDownModule() -> None:
  """Restore a coherent running stack for the shared instance after the scenarios.

  The tests leave the stack down (or kept). When a full-suite run reached
  this module, the shared get_stack() instance believes its stack is up;
  tearing down and starting again resyncs it, so any module discovered after
  this one still finds a working stack. A standalone run (shared instance
  never started) skips the restart; nothing runs after it in this process.
  """
  if not _stack_was_shared:
    return
  get_stack().teardown()
  get_stack().ensure_started()


@unittest.skipUnless(docker_compose_available(), "docker compose is not available")
class StackLifecycleTest(unittest.TestCase):
  """Lifecycle contract of the compose stack, driven against the real daemon."""

  def setUp(self) -> None:
    # Known-clean base state: remove whatever an earlier test or run left.
    wipe = ComposeStack().compose("down", "-v")
    self.assertEqual(wipe.returncode, 0, wipe.stderr.decode(errors="replace"))

  def test_leftover_stack_from_a_previous_run_is_wiped_at_start(self) -> None:
    stack = ComposeStack()
    _start_leftover_stack()
    leftover_ids = _container_ids(stack)
    self.assertEqual(_await_running_services(stack), {"prosody", "nats"})
    stack.ensure_started()
    self.assertEqual(_await_running_services(stack), {"prosody", "nats"})
    # The wipe replaced every container: none of the leftover ids survived.
    self.assertFalse(leftover_ids & _container_ids(stack))

  def test_fresh_start_brings_up_both_services(self) -> None:
    stack = ComposeStack()
    stack.ensure_started()
    self.assertEqual(_await_running_services(stack), {"prosody", "nats"})

  def test_keep_envvar_skips_the_exit_teardown(self) -> None:
    stack = ComposeStack()
    stack.ensure_started()
    self.assertEqual(_await_running_services(stack), {"prosody", "nats"})
    ids = _container_ids(stack)
    # Environment variables are an explicitly allowed patch target
    # (AGENTS.md, "Mock hygiene").
    with mock.patch.dict(os.environ, {"XMPP_TEST_KEEP": "1"}):
      stack.teardown()
    self.assertEqual(_container_ids(stack), ids)
    stack.compose("down", "-v")  # clean up for the next test

  def test_the_next_normal_run_wipes_a_kept_stack(self) -> None:
    kept = ComposeStack()
    kept.ensure_started()
    self.assertEqual(_await_running_services(kept), {"prosody", "nats"})
    with mock.patch.dict(os.environ, {"XMPP_TEST_KEEP": "1"}):
      kept.teardown()
    kept_ids = _container_ids(kept)
    runner = ComposeStack()  # the next, normal test run
    runner.ensure_started()
    self.assertEqual(_await_running_services(runner), {"prosody", "nats"})
    self.assertFalse(kept_ids & _container_ids(runner))
    runner.teardown()

  def test_exit_teardown_leaves_no_containers_or_volumes(self) -> None:
    stack = ComposeStack()
    stack.ensure_started()
    self.assertEqual(_await_running_services(stack), {"prosody", "nats"})
    self.assertTrue(_volume_names(stack))
    stack.teardown()
    self.assertEqual(_container_ids(stack), set())
    self.assertEqual(_volume_names(stack), set())
