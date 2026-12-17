"""Lifecycle management for the local test XMPP server (tests/xmpp_server/).

The docker compose stack there is shared between manual development and these
integration tests (see tests/xmpp_server/README.md): a server that is already
running is reused, but only if it matches the current configuration and
certificates (see _ensure_not_stale). Otherwise a temporary one is started and
removed again when the test process exits. Set XMPP_TEST_KEEP=1 to keep a
temporary server for debugging a failure.
"""

import asyncio
import atexit
import contextlib
import hashlib
import os
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
import time
from pathlib import Path
from typing import cast

from slixmpp import ClientXMPP

STACK_DIR = Path(__file__).resolve().parent.parent / "xmpp_server"
COMPOSE_FILE = STACK_DIR / "compose.yaml"
PROSODY_CONFIG = STACK_DIR / "prosody.cfg.lua"
ACCOUNTS_FILE = STACK_DIR / "accounts.txt"
CA_CERT_PATH = STACK_DIR / "certs" / "ca" / "ca.crt"
SERVER_CERT_PATH = STACK_DIR / "certs" / "xmpp.test.crt"
STACK_HASH_FILE = STACK_DIR / ".stack-hash"

DOMAIN = "xmpp.test"
HOST = "127.0.0.1"
STARTTLS_PORT = 5222
DIRECT_TLS_PORT = 5223

LOGIN_TIMEOUT_SECONDS = 30.0
_DISCONNECT_TIMEOUT_SECONDS = 5.0
_PROBE_DEADLINE_SECONDS = 60.0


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


def load_accounts() -> list[tuple[str, str]]:
  """Parse accounts.txt, the single source of truth for test credentials."""
  accounts: list[tuple[str, str]] = []
  for raw_line in ACCOUNTS_FILE.read_text(encoding="utf-8").splitlines():
    line = raw_line.split("#", 1)[0].strip()
    if not line:
      continue
    parts = line.split()
    if len(parts) != 2:
      raise ValueError(f"Malformed line in {ACCOUNTS_FILE}: {raw_line!r}")
    accounts.append((parts[0], parts[1]))
  if not accounts:
    raise ValueError(f"No accounts defined in {ACCOUNTS_FILE}")
  return accounts


def build_ssl_context() -> ssl.SSLContext:
  """TLS context trusting the test server's local CA."""
  return ssl.create_default_context(cafile=str(CA_CERT_PATH))


def connect_client(client: ClientXMPP, port: int) -> None:
  """Connect to an explicit host and port (SRV lookup is skipped: no DNS for .test)."""
  # slixmpp 1.18 annotates connect()'s return as a bare Future, which strict
  # pyright reports; the future is not consumed here.
  client.connect(HOST, port)  # pyright: ignore[reportUnknownMemberType]


async def disconnect_and_wait(client: ClientXMPP) -> None:
  """Disconnect a client and wait until the stream is closed."""
  # slixmpp's disconnect() only cancels a pending connection attempt when a
  # transport already exists; for a client that never connected the retry
  # loop would keep running in the background, so cancel it here.
  if client.transport is None:
    client.cancel_connection_attempt()
  # slixmpp 1.18 leaves the return of disconnect() and the `disconnected`
  # attribute as bare (unparameterized) Futures; strict pyright cannot infer
  # their result types. Capture the future before disconnect(): the
  # no-transport branch resolves it and replaces the attribute immediately.
  disconnected = client.disconnected  # pyright: ignore[reportUnknownVariableType, reportUnknownMemberType]
  client.disconnect()  # pyright: ignore[reportUnknownMemberType]
  try:
    await asyncio.wait_for(
      disconnected,  # pyright: ignore[reportUnknownArgumentType]
      timeout=_DISCONNECT_TIMEOUT_SECONDS,
    )
  except TimeoutError:
    pass
  # slixmpp only cancels its outbound filter loop in XMLStream.__del__, which
  # leaves a pending task when the test loop closes; cancel it explicitly.
  out_filters = cast("asyncio.Future[object] | None", client._run_out_filters)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType]
  if out_filters is not None and not out_filters.done():
    out_filters.cancel()
    with contextlib.suppress(asyncio.CancelledError):
      await out_filters


async def probe_login(port: int, *, enable_starttls: bool) -> None:
  """Authenticate a throwaway client against the test server.

  Uses the first account from accounts.txt. Raises when no session is
  established in time, which is how readiness, TLS trust and account validity
  are verified in one step.
  """
  user, password = load_accounts()[0]
  client = ClientXMPP(f"{user}@{DOMAIN}", password, ssl_context=build_ssl_context())
  client.enable_starttls = enable_starttls
  client.enable_direct_tls = not enable_starttls
  ready = asyncio.Event()
  failures: list[str] = []

  def on_session_start(_event: object) -> None:
    ready.set()

  def on_auth_failed(_event: object) -> None:
    failures.append("authentication rejected")

  client.add_event_handler("session_start", on_session_start)
  client.add_event_handler("failed_auth", on_auth_failed)
  connect_client(client, port)
  try:
    await asyncio.wait_for(ready.wait(), timeout=LOGIN_TIMEOUT_SECONDS)
  except TimeoutError as exc:
    detail = ", ".join(failures) or "connection failed or TLS rejected"
    raise TimeoutError(f"no XMPP session on {HOST}:{port} within {LOGIN_TIMEOUT_SECONDS}s ({detail})") from exc
  finally:
    await disconnect_and_wait(client)


class TestXmppServer:
  """Starts or reuses the docker compose stack in tests/xmpp_server."""

  def __init__(self) -> None:
    self._started_by_fixture = False

  def _compose(self, *args: str, timeout: float = 60.0) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
      ["docker", "compose", "-f", str(COMPOSE_FILE), *args],
      capture_output=True,
      check=False,
      # docker compose exec pipes stdin to the container process even with
      # -T; a devnull stdin keeps it from consuming the caller's input.
      stdin=subprocess.DEVNULL,
      timeout=timeout,
    )

  def _service_running(self) -> bool:
    result = self._compose("ps", "-q", "prosody")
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

  def start(self) -> None:
    """Ensure the stack is running (blocking). Reuses an already-running one."""
    if self._service_running():
      self._ensure_not_stale()
      self._provision_accounts()
      return
    subprocess.run([str(STACK_DIR / "generate-certs.sh")], check=True, timeout=60.0)
    up = self._compose("up", "-d", "--quiet-pull", timeout=300.0)
    if up.returncode != 0:
      raise RuntimeError(f"docker compose up failed: {up.stderr.decode(errors='replace')}")
    self._started_by_fixture = True
    atexit.register(self._teardown)
    self._write_stack_hash()
    self._wait_tcp()
    self._provision_accounts()

  def _stack_hash(self) -> str:
    """Fingerprint of everything that determines how a running stack behaves.

    Covers the Prosody config, the compose file and the certificate material
    the server loads at startup, so a reuse decision can detect any change
    that would make the running server behave differently from the files on
    disk. The byte order must match the sha256 recipe in up.sh, which writes
    the same file for manually started stacks.
    """
    digest = hashlib.sha256()
    for path in (PROSODY_CONFIG, COMPOSE_FILE, SERVER_CERT_PATH, CA_CERT_PATH):
      digest.update(path.read_bytes())
    return digest.hexdigest()

  def _ensure_not_stale(self) -> None:
    """Refuse to reuse a running stack started from other config or certs.

    The fingerprint (.stack-hash) is written by whoever started the stack
    (up.sh or these tests). A missing or mismatching fingerprint means the
    running server cannot be trusted to match the files on disk, and the
    caller gets instructions to start a fresh one.
    """
    try:
      recorded = STACK_HASH_FILE.read_text(encoding="utf-8").strip()
      current = self._stack_hash()
    except FileNotFoundError:
      recorded, current = None, None
    if recorded is None or current is None or recorded != current:
      raise RuntimeError(
        "The running test server was started from a different configuration "
        "or certificates (or its fingerprint is unknown); refusing to reuse "
        f"it. Run {STACK_DIR / 'down.sh'} and start the server again "
        "(./up.sh or rerun the tests)."
      )

  def _write_stack_hash(self) -> None:
    STACK_HASH_FILE.write_text(self._stack_hash() + "\n", encoding="utf-8")

  async def ensure_ready(self) -> None:
    """Start the stack if needed, then wait until a real XMPP session succeeds."""
    # The subprocess calls block; keep them off the event loop.
    await asyncio.to_thread(self.start)
    deadline = time.monotonic() + _PROBE_DEADLINE_SECONDS
    last_error: Exception | None = None
    while time.monotonic() < deadline:
      try:
        await probe_login(STARTTLS_PORT, enable_starttls=True)
        return
      except (TimeoutError, OSError) as exc:
        last_error = exc
        await asyncio.sleep(2.0)
    raise TimeoutError(f"test server never became ready within {_PROBE_DEADLINE_SECONDS}s: {last_error}")

  def _wait_tcp(self, timeout: float = 60.0) -> None:
    """Wait until something accepts TCP connections on the c2s port."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
      with socket.socket() as sock:
        sock.settimeout(1.0)
        if sock.connect_ex((HOST, STARTTLS_PORT)) == 0:
          return
      time.sleep(0.5)
    raise TimeoutError(f"nothing listening on {HOST}:{STARTTLS_PORT} within {timeout}s")

  def _provision_accounts(self) -> None:
    """Register the accounts from accounts.txt; duplicates are tolerated."""
    for user, password in load_accounts():
      result = self._compose("exec", "-T", "prosody", "prosodyctl", "register", user, DOMAIN, password)
      # Re-registering an existing account fails; the login probe in
      # ensure_ready() verifies the accounts actually work, so non-zero exit
      # codes only surface as a warning here.
      if result.returncode != 0:
        output = (result.stderr + result.stdout).decode(errors="replace").strip()
        print(f"register {user}@{DOMAIN} exited {result.returncode}: {output}")

  async def register_ephemeral_account(self) -> tuple[str, str]:
    """Register a fresh account for one test and return (user, password).

    Username and password are random, so concurrent tests never share account
    state (see the test isolation rules in AGENTS.md); create any MUC rooms
    for this account with random names too. The account stays registered on
    the shared stack after the test ends — tests must depend only on state
    they create themselves, never on leftovers. The shared stack must already
    run (call ensure_ready() first, as the smoke-test template does). The
    subprocess call blocks and is kept off the event loop like in
    ensure_ready().
    """
    return await asyncio.to_thread(self._register_ephemeral_account)

  def _register_ephemeral_account(self) -> tuple[str, str]:
    user = f"eph-{secrets.token_hex(8)}"
    password = secrets.token_hex(16)
    result = self._compose("exec", "-T", "prosody", "prosodyctl", "register", user, DOMAIN, password)
    if result.returncode != 0:
      # Unlike _provision_accounts, a fresh random name cannot collide, so a
      # failure here is a real problem.
      output = (result.stderr + result.stdout).decode(errors="replace").strip()
      raise RuntimeError(f"registering {user}@{DOMAIN} failed: {output}")
    return user, password

  def _teardown(self) -> None:
    if not self._started_by_fixture or os.environ.get("XMPP_TEST_KEEP") == "1":
      return
    down = self._compose("down", "-v", timeout=120.0)
    if down.returncode != 0:
      # atexit output must go to stderr; a leaked stack should be visible.
      print(
        f"test server teardown failed: {down.stderr.decode(errors='replace').strip()}",
        file=sys.stderr,
      )


_server: TestXmppServer | None = None


def get_test_server() -> TestXmppServer:
  """Shared server instance for all integration tests in this process."""
  global _server
  if _server is None:
    _server = TestXmppServer()
  return _server
