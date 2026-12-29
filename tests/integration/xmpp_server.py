"""Lifecycle management for the local test XMPP server (tests/xmpp_server/).

The docker compose stack there is owned by the integration tests; the shared
compose lifecycle (fresh start per run, teardown at process exit) lives in
compose_stack.py. This module adds the XMPP-specific readiness probe and
account provisioning.

Public API: ACCOUNTS_FILE, CA_CERT_PATH, DOMAIN, HOST, STARTTLS_PORT,
DIRECT_TLS_PORT, LOGIN_TIMEOUT_SECONDS, smacks_hibernation_seconds,
load_accounts, build_ssl_context, connect_client, disconnect_and_wait,
settle_server_caps_verification, caps_verstring_for_current_jid, probe_login,
TestXmppServer, get_test_server.
"""

import asyncio
import contextlib
import re
import secrets
import ssl
import time
from typing import cast

from slixmpp import ClientXMPP

from xmpp_api_bridge.xmpp import XmppClient

from .compose_stack import STACK_DIR, get_stack, wait_tcp

ACCOUNTS_FILE = STACK_DIR / "accounts.txt"
CA_CERT_PATH = STACK_DIR / "certs" / "ca" / "ca.crt"

DOMAIN = "xmpp.test"
HOST = "127.0.0.1"
STARTTLS_PORT = 5222
DIRECT_TLS_PORT = 5223

_SMACKS_HIBERNATION_PATTERN = re.compile(r'^smacks_hibernation_time\s*=\s*"(\d+(?:\.\d+)?)s"', re.MULTILINE)


def smacks_hibernation_seconds() -> float:
  """The XEP-0198 hibernation window the shared stack configures (tests/xmpp_server/prosody.cfg.lua).

  The Lua config the server actually runs is the single source (AGENTS.md, "Single Source of
  Truth"): failed-resumption scenarios wait the hibernated session out, and the recovery scenarios
  must land their ``<resume>`` inside the window, so the tests read the value from the file instead
  of mirroring it in a constant that could drift.
  """
  match = _SMACKS_HIBERNATION_PATTERN.search((STACK_DIR / "prosody.cfg.lua").read_text(encoding="utf-8"))
  if match is None:
    raise RuntimeError("tests/xmpp_server/prosody.cfg.lua no longer configures smacks_hibernation_time")
  return float(match.group(1))


LOGIN_TIMEOUT_SECONDS = 30.0
_DISCONNECT_TIMEOUT_SECONDS = 5.0
_PROBE_DEADLINE_SECONDS = 60.0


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


async def settle_server_caps_verification(client: XmppClient, wait_seconds: float = 10.0) -> None:
  """Let the wrapper client's one-time server caps verification finish, then detach the handler.

  Prosody advertises its entity caps in the stream features, and slixmpp verifies them from an
  untracked event-handler coroutine whose disco query carries the library's fixed 120s default iq
  deadline (docs/99-TODO.md, upstream): a reply that can never arrive strands that coroutine past
  the quiescence window, and no wrapper-side handle can reach it. Tests that disconnect shortly
  after connecting (racing the query) or that impair the reply path therefore settle the
  verification first and detach the handler, so no later feature round can spawn another query.
  The detach relies on the first feature round having fired the caps event before connect()
  returned (slixmpp negotiates stream features before session_start), so the verification
  coroutine is already running and continues despite the detach. The wrapper's privately owned
  slixmpp client is the only seam exposing the handler and the verification state
  (AGENTS.md, "Underscore means internal").
  """
  loop = asyncio.get_running_loop()
  deadline = loop.time() + wait_seconds
  wrapper_client = client._client  # pyright: ignore[reportPrivateUsage]
  if wrapper_client is None:
    # A failed or torn-down connect never reached the stream features, so no caps verification was
    # started and there is nothing to settle.
    return
  caps = wrapper_client.plugin["xep_0115"]
  wrapper_client.del_event_handler("entity_caps", caps._process_caps)  # pyright: ignore[reportPrivateUsage]
  while True:
    verstring = cast("str | None", await caps.get_verstring(DOMAIN))  # pyright: ignore[reportUnknownMemberType]
    if verstring is not None:
      return
    if loop.time() >= deadline:
      raise TimeoutError("the server's caps verification coroutine never completed")
    await asyncio.sleep(0.01)


async def caps_verstring_for_current_jid(client: XmppClient) -> str | None:
  """The wrapper client's caps verification string assigned to its current bound JID.

  White-box read (AGENTS.md, "Underscore means internal"): the recovery tests use it to prove
  that the wrapper re-ran its discovery preparation for a server-assigned resource, which keys
  the library's verification-string store on the bound JID. None means the current bound JID
  has no verification string (or the client is torn down).
  """
  wrapper_client = client._client  # pyright: ignore[reportPrivateUsage]
  if wrapper_client is None:
    return None
  caps = wrapper_client.plugin["xep_0115"]  # pyright: ignore[reportPrivateUsage, reportUnknownVariableType, reportUnknownMemberType]
  return cast("str | None", await caps.get_verstring())  # pyright: ignore[reportUnknownMemberType]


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
  """XMPP-side fixture over the shared compose stack (lifecycle in compose_stack.py)."""

  def start(self) -> None:
    """Start the whole compose stack (idempotent) and register the accounts."""
    get_stack().ensure_started()
    wait_tcp(HOST, STARTTLS_PORT)
    self._provision_accounts()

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

  def _provision_accounts(self) -> None:
    """Register the accounts from accounts.txt; duplicates are tolerated."""
    for user, password in load_accounts():
      result = get_stack().compose("exec", "-T", "prosody", "prosodyctl", "register", user, DOMAIN, password)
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
    result = get_stack().compose("exec", "-T", "prosody", "prosodyctl", "register", user, DOMAIN, password)
    if result.returncode != 0:
      # Unlike _provision_accounts, a fresh random name cannot collide, so a
      # failure here is a real problem.
      output = (result.stderr + result.stdout).decode(errors="replace").strip()
      raise RuntimeError(f"registering {user}@{DOMAIN} failed: {output}")
    return user, password


_server: TestXmppServer | None = None


def get_test_server() -> TestXmppServer:
  """Shared server instance for all integration tests in this process."""
  global _server
  if _server is None:
    _server = TestXmppServer()
  return _server
