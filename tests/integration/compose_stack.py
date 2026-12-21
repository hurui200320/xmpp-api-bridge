"""Shared docker compose lifecycle for the local test stack (tests/xmpp_server/).

The compose project hosts the Prosody XMPP server and the JetStream-enabled
NATS server used by manual development and the integration tests (see
tests/xmpp_server/README.md for the reuse and teardown rules). This module owns
the pieces both fixtures need: the compose CLI invocation, the stack
fingerprint (`.stack-hash`) and the teardown of stacks a fixture started from
scratch. The protocol-specific readiness probes and provisioning live in
xmpp_server.py and nats_server.py.

Public API: STACK_DIR, COMPOSE_FILE, docker_compose_available, stack_hash,
wait_tcp, ComposeStack.
"""

import atexit
import hashlib
import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

STACK_DIR = Path(__file__).resolve().parent.parent / "xmpp_server"
COMPOSE_FILE = STACK_DIR / "compose.yaml"

# Inputs of the stack fingerprint: everything that determines how a running
# stack behaves. The byte order must match the sha256 recipe in
# tests/xmpp_server/up.sh, which writes the same file for manually started
# stacks.
_STACK_HASH_INPUTS = (
  STACK_DIR / "prosody.cfg.lua",
  COMPOSE_FILE,
  STACK_DIR / "nats.conf",
  STACK_DIR / "nats-accounts.conf",
  STACK_DIR / "certs" / "xmpp.test.crt",
  STACK_DIR / "certs" / "ca" / "ca.crt",
)
_STACK_HASH_FILE = STACK_DIR / ".stack-hash"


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


def stack_hash() -> str:
  """Fingerprint of everything that determines how a running stack behaves.

  Covers both service configs, the compose file and the certificate material
  the Prosody service loads at startup, so a reuse decision can detect any
  change that would make the running stack behave differently from the files
  on disk. The byte order must match the sha256 recipe in
  tests/xmpp_server/up.sh (see _STACK_HASH_INPUTS).
  """
  digest = hashlib.sha256()
  for path in _STACK_HASH_INPUTS:
    try:
      digest.update(path.read_bytes())
    except FileNotFoundError as exc:
      raise RuntimeError(
        f"stack fingerprint input {path} is missing; run {STACK_DIR / 'down.sh'} "
        "and start the stack again (./up.sh or rerun the tests)"
      ) from exc
  return digest.hexdigest()


class ComposeStack:
  """Shared lifecycle owner for the docker compose test stack.

  One instance per fixture: a fixture that brings the stack up from scratch
  owns it and tears it down at process exit; fixtures that find a running
  stack (started by up.sh or another fixture) reuse it and never tear it down.
  """

  def __init__(self) -> None:
    self._started_by_fixture = False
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

  def service_running(self, service: str) -> bool:
    result = self.compose("ps", "-q", service)
    if result.returncode != 0 or not result.stdout.strip():
      return False
    container_id = result.stdout.decode().strip().splitlines()[0]
    inspect = subprocess.run(
      ["docker", "inspect", "-f", "{{.State.Running}}", container_id],
      capture_output=True,
      check=False,
      stdin=subprocess.DEVNULL,
      timeout=30.0,
    )
    return inspect.stdout.decode().strip() == "true"

  def _any_service_running(self) -> bool:
    result = self.compose("ps", "-q")
    return result.returncode == 0 and bool(result.stdout.strip())

  def ensure_hash_compatible(self) -> None:
    """Refuse to reuse a running stack started from other config or certs.

    The fingerprint (.stack-hash) is written by whoever started the stack
    (up.sh or a fixture). A missing or mismatching fingerprint means the
    running stack cannot be trusted to match the files on disk, and the
    caller gets instructions to start a fresh one.
    """
    try:
      recorded = _STACK_HASH_FILE.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
      recorded = None
    current = stack_hash()
    if recorded is None or recorded != current:
      raise RuntimeError(
        "The running test stack was started from a different configuration "
        "or certificates (or its fingerprint is unknown); refusing to reuse "
        f"it. Run {STACK_DIR / 'down.sh'} and start the stack again "
        "(./up.sh or rerun the tests)."
      )

  def write_stack_hash(self) -> None:
    _STACK_HASH_FILE.write_text(stack_hash() + "\n", encoding="utf-8")

  def ensure_started(self, *services: str) -> None:
    """Ensure the given compose services are running (blocking).

    A fully stopped stack is created from scratch and becomes fixture-owned
    (torn down at process exit, unless XMPP_TEST_KEEP=1). Services missing
    from an already-running stack are topped up with `compose up -d` without
    claiming ownership, so an externally started stack is never torn down.
    Topping up reuses the running stack, so it is subject to the same
    fingerprint refusal as any other reuse (see ensure_hash_compatible).
    The certificates are (re)generated before a from-scratch start because
    they are part of the stack fingerprint (see stack_hash).
    """
    missing = [service for service in services if not self.service_running(service)]
    if not missing:
      return
    was_running = self._any_service_running()
    if was_running:
      # The missing service would start from the current files onto a stack
      # whose other services may be stale: refuse unless the fingerprint
      # proves the running stack matches what is on disk.
      self.ensure_hash_compatible()
    else:
      subprocess.run([str(STACK_DIR / "generate-certs.sh")], check=True, timeout=60.0)
    up = self.compose("up", "-d", "--quiet-pull", timeout=300.0)
    if up.returncode != 0:
      raise RuntimeError(f"docker compose up failed: {up.stderr.decode(errors='replace')}")
    if not was_running:
      self._started_by_fixture = True
      if not self._teardown_registered:
        atexit.register(self.teardown_if_owned)
        self._teardown_registered = True
      self.write_stack_hash()

  def teardown_if_owned(self) -> None:
    if not self._started_by_fixture or os.environ.get("XMPP_TEST_KEEP") == "1":
      return
    down = self.compose("down", "-v", timeout=120.0)
    if down.returncode != 0:
      # atexit output must go to stderr; a leaked stack should be visible.
      print(
        f"test stack teardown failed: {down.stderr.decode(errors='replace').strip()}",
        file=sys.stderr,
      )
