"""Shared docker compose lifecycle for the integration-test stack (tests/xmpp_server/).

The compose project hosts the Prosody XMPP server and the JetStream-enabled
NATS server used by the integration tests, which own it exclusively (see
tests/xmpp_server/README.md for the lifecycle rules): the first fixture use in
a process wipes any leftover stack from an earlier run and starts both
services from the current files, and the process exit wipes the stack again.
This module owns the compose CLI invocation and that lifecycle; the
protocol-specific readiness probes and provisioning live in xmpp_server.py
and nats_server.py.

Public API: STACK_DIR, docker_compose_available, wait_tcp, generate_certs,
get_stack, ComposeStack. COMPOSE_FILE is module-internal: it parameterizes
this module's own compose invocations and no other module consumes it.
"""

import atexit
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

STACK_DIR = Path(__file__).resolve().parent.parent / "xmpp_server"
COMPOSE_FILE = STACK_DIR / "compose.yaml"


def docker_compose_available() -> bool:
  """Whether the docker compose CLI works and the daemon is reachable.

  `docker compose version` only proves the CLI is installed; a `ps` call
  requires daemon contact, so tests also skip when the CLI exists but the
  daemon is not running. The probe runs at test discovery (module import),
  so the timeout keeps a hung docker daemon from blocking the whole suite.
  """
  if shutil.which("docker") is None:
    return False
  try:
    probe = subprocess.run(
      ["docker", "compose", "-f", str(COMPOSE_FILE), "ps", "-q"],
      capture_output=True,
      check=False,
      stdin=subprocess.DEVNULL,
      timeout=15.0,
    )
  except subprocess.TimeoutExpired:
    return False
  return probe.returncode == 0


def wait_tcp(host: str, port: int, timeout: float = 60.0) -> None:
  """Wait until something accepts TCP connections on the given port."""
  deadline = time.monotonic() + timeout
  while time.monotonic() < deadline:
    with socket.socket() as sock:
      sock.settimeout(1.0)
      if sock.connect_ex((host, port)) == 0:
        return
    time.sleep(0.5)
  raise TimeoutError(f"nothing listening on {host}:{port} within {timeout}s")


def generate_certs() -> None:
  """Run the stack's generate-certs.sh (idempotent: existing certs are kept).

  The script's success note and openssl chatter stay out of the test output;
  on failure its own explanation from stderr is raised instead of a bare
  exit-status message.
  """
  try:
    subprocess.run(
      [str(STACK_DIR / "generate-certs.sh")],
      capture_output=True,
      check=True,
      timeout=60.0,
    )
  except subprocess.TimeoutExpired as exc:
    raise RuntimeError(f"certificate generation timed out after {exc.timeout}s") from exc
  except subprocess.CalledProcessError as exc:
    # CalledProcessError.stderr is str | bytes | None; capture_output ran
    # without text=True, so bytes is the real case and the rest is empty.
    stderr = exc.stderr if isinstance(exc.stderr, bytes) else b""
    raise RuntimeError(f"certificate generation failed: {stderr.decode(errors='replace').strip()}") from exc


class ComposeStack:
  """Single lifecycle owner of the compose stack within one test process.

  Obtained through get_stack(). The first ensure_started() call wipes any
  running stack of this compose project — it belongs to a previous run and
  holds only disposable test data — then starts both services from the
  current files. The stack stays up for the whole process and is wiped again
  at exit (teardown), unless XMPP_TEST_KEEP=1 keeps it for debugging.

  All lifecycle use in a process goes through the single get_stack()
  instance. Separately constructed instances exist for this module's own
  tests; they must never be used alongside the shared one, because their
  ensure_started() treats the running stack as a leftover and wipes it.
  """

  def __init__(self) -> None:
    self._started = False
    self._teardown_registered = False

  def compose(self, *args: str, timeout: float = 60.0) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
      ["docker", "compose", "-f", str(COMPOSE_FILE), *args],
      capture_output=True,
      check=False,
      # docker compose exec pipes stdin to the container process even with
      # -T; a devnull stdin keeps it from consuming the caller's input.
      stdin=subprocess.DEVNULL,
      timeout=timeout,
    )

  def _any_service_running(self) -> bool:
    result = self.compose("ps", "-q")
    return result.returncode == 0 and bool(result.stdout.strip())

  def _wipe(self, *, reason: str) -> None:
    """`compose down -v`; the volumes hold only disposable test data."""
    down = self.compose("down", "-v", timeout=120.0)
    if down.returncode != 0:
      raise RuntimeError(f"could not wipe the test stack ({reason}): {down.stderr.decode(errors='replace').strip()}")

  def ensure_started(self) -> None:
    """Start the whole compose stack (idempotent within one process).

    The first call brings both services up from a wiped state: a leftover
    stack of a previous run is removed first (see _wipe), the certificates
    are generated if missing (see generate_certs; they are part of the
    mounted configuration) and both services start together. Later calls
    return immediately while the stack is actually running; if it vanished
    underneath (an external `down`, a daemon restart, or the lifecycle
    tests' private ComposeStack instances), it is brought back with a plain
    up — the volumes survive that, so no data is destroyed. The teardown at
    process exit owns the cleanup.
    """
    running = self._any_service_running()
    if self._started and running:
      return
    if running:
      # Not started by this process: a leftover of an earlier run (for
      # example one kept with XMPP_TEST_KEEP). Wipe it so this run starts
      # from a known-fresh state instead of unknown leftovers.
      print("Wiping the leftover test stack from a previous run.", flush=True)
      self._wipe(reason="leftover stack of a previous run")
    generate_certs()
    up = self.compose("up", "-d", "--quiet-pull", timeout=300.0)
    if up.returncode != 0:
      # `up` may have started some services before failing; never leak them.
      message = f"docker compose up failed: {up.stderr.decode(errors='replace')}"
      try:
        self._wipe(reason="failed docker compose up")
      except RuntimeError as wipe_error:
        # Surface the original `up` error too: it is the more useful diagnostic.
        raise RuntimeError(f"{message}; wiping the partial stack also failed: {wipe_error}") from wipe_error
      raise RuntimeError(message)
    self._started = True
    if not self._teardown_registered:
      atexit.register(self.teardown)
      self._teardown_registered = True

  def teardown(self) -> None:
    if not self._started or os.environ.get("XMPP_TEST_KEEP") == "1":
      return
    self._started = False
    down = self.compose("down", "-v", timeout=120.0)
    if down.returncode != 0:
      # atexit output must go to stderr; a leaked stack should be visible.
      print(
        f"test stack teardown failed: {down.stderr.decode(errors='replace').strip()}",
        file=sys.stderr,
      )


_stack: ComposeStack | None = None


def get_stack() -> ComposeStack:
  """Shared stack instance for all integration tests in this process."""
  global _stack
  if _stack is None:
    _stack = ComposeStack()
  return _stack
