"""Lifecycle management for the JetStream-enabled NATS service of the test stack.

The NATS server is part of the docker compose stack in tests/xmpp_server/
(see that README for ports, credentials and the permission model). The
credentials and the static bridge scope live only in the server's
nats-accounts.conf: this module parses that file instead of repeating its
values in Python, so the server and the tests cannot drift apart. Shared
compose lifecycle (fresh start per run, teardown at process exit) lives in
compose_stack.py.

Public API: NATS_HOST, NATS_PORT, SERVER_URL, STATIC_BRIDGE_ID, STATIC_STREAM,
NatsAccount, nats_account, NatsAccountQuota, nats_account_quota,
ensure_static_stream, TestNatsServer, get_test_nats_server.
"""

import asyncio
import json
import time
from dataclasses import dataclass
from typing import Any, cast

import nats
from nats.errors import Error as NatsError
from nats.js import JetStreamContext
from nats.js.api import DiscardPolicy, RetentionPolicy, StorageType, StreamConfig
from nats.js.errors import NotFoundError

from .compose_stack import STACK_DIR, get_stack, wait_tcp

NATS_HOST = "127.0.0.1"
NATS_PORT = 4222
SERVER_URL = f"nats://{NATS_HOST}:{NATS_PORT}"

_ACCOUNTS_PATH = STACK_DIR / "nats-accounts.conf"
_PROBE_DEADLINE_SECONDS = 60.0
# Server version the bridge contract is written against (20-NATS-Producer.md,
# Retention Policy Selection): retention semantics are version-sensitive, so a
# different server must fail loudly instead of silently changing behavior.
_SERVER_VERSION = (2, 15)
# Bounds the growth of the shared static stream on long-lived stacks; with the
# explicit DiscardPolicy.OLD in ensure_static_stream, the oldest events are
# discarded once the limit is reached. Per-test streams use their own limits.
_STATIC_STREAM_MAX_BYTES = 16 * 1024 * 1024
# Duplicate window of the shared static stream (seconds), explicit so the
# Nats-Msg-Id deduplication the publication tests rely on is deterministic
# (20-NATS-Producer.md, Event Envelope and Identity).
_STATIC_STREAM_DUPLICATE_WINDOW_SECONDS = 120.0


@dataclass(frozen=True)
class NatsAccount:
  """One statically configured user and its grants.

  Several entries may share the deployment account (see _parse_accounts).
  """

  account: str
  user: str
  password: str
  publish_allow: tuple[str, ...]
  subscribe_allow: tuple[str, ...]


@dataclass(frozen=True)
class NatsAccountQuota:
  """The JetStream resource limits configured for one account."""

  max_memory: int
  max_file: int


def _parse_accounts() -> tuple[dict[str, NatsAccount], dict[str, NatsAccountQuota]]:
  """Parse nats-accounts.conf, the single source of truth for credentials.

  The file is authored as strict JSON (see the comment in nats.conf), so a
  json parse reads it exactly as the server does. Shape violations fail
  loudly here: a mistyped accounts file would otherwise surface as puzzling
  permission or authentication failures inside the tests. The result is
  indexed by user name; all application users share the one deployment
  account because JetStream streams and consumers are account-scoped (the
  bridge's publish, the downstream's consumers and the harness's fixtures
  must see the same stream).
  """
  document = cast("dict[str, Any]", json.loads(_ACCOUNTS_PATH.read_text(encoding="utf-8")))
  accounts = document.get("accounts")
  if not isinstance(accounts, dict):
    raise RuntimeError(f"{_ACCOUNTS_PATH} has no accounts object")

  def _allow_list(name: str, entry: dict[str, Any], key: str) -> tuple[str, ...]:
    permissions = entry.get("permissions")
    if permissions is None:
      return ()
    if not isinstance(permissions, dict):
      raise RuntimeError(f"{_ACCOUNTS_PATH}: account {name} has invalid permissions")
    # NATS shapes permissions as {publish: {allow: [...]}, subscribe: {allow: [...]}}.
    scoped = cast("dict[str, Any]", permissions).get(key)
    if scoped is None:
      return ()
    if not isinstance(scoped, dict):
      raise RuntimeError(f"{_ACCOUNTS_PATH}: account {name} has an invalid {key} permission")
    allow = cast("dict[str, Any]", scoped).get("allow")
    if allow is None:
      return ()
    if not isinstance(allow, list):
      raise RuntimeError(f"{_ACCOUNTS_PATH}: account {name} has an invalid {key} allow list")
    # The isinstance checks below validate the Any boundary; the casts replace
    # the list[Unknown] that strict pyright infers from it.
    if not all(isinstance(pattern, str) for pattern in cast("list[Any]", allow)):
      raise RuntimeError(f"{_ACCOUNTS_PATH}: account {name} has an invalid {key} allow list")
    return tuple(cast("list[str]", allow))

  parsed: dict[str, NatsAccount] = {}
  quotas: dict[str, NatsAccountQuota] = {}
  for account, config in cast("dict[str, Any]", accounts).items():
    if not isinstance(config, dict):
      raise RuntimeError(f"{_ACCOUNTS_PATH}: account {account} is not an object")
    # The isinstance check narrows the Any boundary to dict[Unknown, Unknown];
    # the cast restores the typed view for the field reads below.
    fields = cast("dict[str, Any]", config)
    users = fields.get("users")
    if not isinstance(users, list) or not users:
      raise RuntimeError(f"{_ACCOUNTS_PATH}: account {account} has no valid users list")
    for raw_entry in cast("list[Any]", users):
      if not isinstance(raw_entry, dict):
        raise RuntimeError(f"{_ACCOUNTS_PATH}: account {account} has an invalid user entry")
      entry = cast("dict[str, Any]", raw_entry)
      user, password = entry.get("user"), entry.get("password")
      if not isinstance(user, str) or not isinstance(password, str):
        raise RuntimeError(f"{_ACCOUNTS_PATH}: account {account} has an incomplete user entry")
      if user in parsed:
        raise RuntimeError(f"{_ACCOUNTS_PATH}: user {user} is declared twice")
      parsed[user] = NatsAccount(
        account=account,
        user=user,
        password=password,
        publish_allow=_allow_list(account, entry, "publish"),
        subscribe_allow=_allow_list(account, entry, "subscribe"),
      )
    jetstream_limits = fields.get("jetstream")
    if jetstream_limits is not None:
      if not isinstance(jetstream_limits, dict):
        raise RuntimeError(f"{_ACCOUNTS_PATH}: account {account} has an invalid jetstream block")
      limits = cast("dict[str, Any]", jetstream_limits)
      max_memory, max_file = limits.get("max_memory"), limits.get("max_file")
      if not isinstance(max_memory, int) or not isinstance(max_file, int):
        raise RuntimeError(f"{_ACCOUNTS_PATH}: account {account} has an invalid jetstream quota")
      quotas[account] = NatsAccountQuota(max_memory=max_memory, max_file=max_file)
  if not parsed:
    raise RuntimeError(f"{_ACCOUNTS_PATH} declares no accounts")
  return parsed, quotas


def _exact_pattern(patterns: tuple[str, ...], prefix: str, suffix: str) -> str:
  """Return the single pattern shaped `<prefix><middle><suffix>` and its middle."""
  matches = [p for p in patterns if p.startswith(prefix) and p.endswith(suffix)]
  if len(matches) != 1:
    raise RuntimeError(f"{_ACCOUNTS_PATH}: expected exactly one pattern {prefix}*{suffix}, found {matches}")
  middle = matches[0][len(prefix) : len(matches[0]) - len(suffix)]
  if not middle or "*" in middle or ">" in middle:
    raise RuntimeError(f"{_ACCOUNTS_PATH}: pattern {matches[0]} has an invalid subject token")
  return middle


def _derived_static_scope(accounts: dict[str, NatsAccount]) -> tuple[str, str]:
  """Derive the (bridgeId, stream) pair the static credentials are scoped to.

  Both values exist only inside the permission patterns of nats-accounts.conf;
  deriving them here keeps the conf file authoritative. The bridge and
  downstream patterns must agree, otherwise the ACL tests would exercise a
  scope the conf file does not actually define.
  """
  bridge_id = _exact_pattern(accounts["bridge"].publish_allow, "xmpp.v1.event.", ".>")
  stream = _exact_pattern(
    tuple(p for p in accounts["bridge"].publish_allow if not p.endswith(".subjects")),
    "$JS.API.STREAM.INFO.",
    "",
  )
  for required in (
    f"xmpp.v1.rpc.{bridge_id}.>",
    f"$JS.API.CONSUMER.CREATE.{stream}",
    f"$JS.API.CONSUMER.CREATE.{stream}.>",
    f"$JS.API.CONSUMER.INFO.{stream}.>",
    f"$JS.API.CONSUMER.MSG.NEXT.{stream}.>",
    f"$JS.ACK.{stream}.>",
  ):
    if required not in accounts["downstream"].publish_allow:
      raise RuntimeError(f"{_ACCOUNTS_PATH}: downstream permissions lack {required}")
  if f"xmpp.v1.event.{bridge_id}.>" not in accounts["downstream"].subscribe_allow:
    raise RuntimeError(f"{_ACCOUNTS_PATH}: downstream cannot consume the bridge's events")
  if f"xmpp.v1.rpc.{bridge_id}.>" not in accounts["bridge"].subscribe_allow:
    raise RuntimeError(f"{_ACCOUNTS_PATH}: bridge cannot serve the downstream's RPC")
  return bridge_id, stream


_ACCOUNTS, _QUOTAS = _parse_accounts()
STATIC_BRIDGE_ID, STATIC_STREAM = _derived_static_scope(_ACCOUNTS)


def nats_account(user: str) -> NatsAccount:
  """Credentials of a statically configured user (sys/admin/bridge/downstream)."""
  try:
    return _ACCOUNTS[user]
  except KeyError:
    raise RuntimeError(f"no test user named {user} in {_ACCOUNTS_PATH}") from None


def nats_account_quota(account: str) -> NatsAccountQuota:
  """JetStream resource limits of a statically configured account."""
  try:
    return _QUOTAS[account]
  except KeyError:
    raise RuntimeError(f"account {account} declares no JetStream quota in {_ACCOUNTS_PATH}") from None


async def ensure_static_stream(js: JetStreamContext) -> None:
  """Idempotently create the shared stream the static credentials point at.

  The BRIDGE account may only inspect this stream, so the positive ACL tests
  need it to exist. Like the Prosody accounts it is shared state: it is
  created if missing, never deleted by fixtures, and wiped by the test
  lifecycle at the next run (compose_stack.py). A surviving stream whose
  config drifted from the expected shape fails loudly instead of quietly
  skewing the ACL tests.
  """
  expected_subjects = [f"xmpp.v1.event.{STATIC_BRIDGE_ID}.>"]
  try:
    info = await js.stream_info(STATIC_STREAM)
  except NotFoundError:
    # nats-py's add_stream carries untyped **params, which strict pyright
    # cannot infer; this module is the fixture's thin seam over nats-py.
    await js.add_stream(  # pyright: ignore[reportUnknownMemberType]
      config=StreamConfig(
        name=STATIC_STREAM,
        subjects=expected_subjects,
        retention=RetentionPolicy.LIMITS,
        storage=StorageType.FILE,
        max_bytes=_STATIC_STREAM_MAX_BYTES,
        # Explicit instead of relying on the server default, so the drift
        # check below can pin the duplicate window too; the publication tests
        # retry a publish under the same Nats-Msg-Id and rely on the server
        # deduplicating it within this window (20-NATS-Producer.md, Event
        # Envelope and Identity).
        duplicate_window=_STATIC_STREAM_DUPLICATE_WINDOW_SECONDS,
        # Explicit instead of relying on the server default, so the drift
        # check below can pin the discard behavior too.
        discard=DiscardPolicy.OLD,
      )
    )
    return
  config = info.config
  mismatches: list[str] = []
  if sorted(config.subjects or []) != sorted(expected_subjects):
    mismatches.append(f"subjects={config.subjects}")
  if config.retention != RetentionPolicy.LIMITS:
    mismatches.append(f"retention={config.retention}")
  if config.storage != StorageType.FILE:
    mismatches.append(f"storage={config.storage}")
  if config.discard != DiscardPolicy.OLD:
    mismatches.append(f"discard={config.discard}")
  if config.max_bytes != _STATIC_STREAM_MAX_BYTES:
    mismatches.append(f"max_bytes={config.max_bytes}")
  if config.duplicate_window != _STATIC_STREAM_DUPLICATE_WINDOW_SECONDS:
    mismatches.append(f"duplicate_window={config.duplicate_window}")
  if mismatches:
    raise RuntimeError(
      f"stream {STATIC_STREAM} drifted from its expected config ({'; '.join(mismatches)}); "
      "every run starts from a wiped stack, so a fixture is modifying the shared stream"
    )


async def probe_nats() -> None:
  """Connect as ADMIN and verify version, JetStream and credentials in one step.

  Raises when the server is unreachable, rejects the credentials, runs a
  version other than 2.15.x, or has JetStream disabled. ensure_ready() retries
  the transport failures while the container is still starting; a version pin
  or stream drift violation is permanent and propagates immediately.
  """
  account = nats_account("admin")
  # nats.connect's **options parameter is untyped; this probe is the seam
  # where those calls stay (AGENTS.md thin-wrapper rule). Reconnection stays
  # off so a rejected handshake surfaces immediately.
  client = await nats.connect(  # pyright: ignore[reportUnknownMemberType]
    SERVER_URL,
    user=account.user,
    password=account.password,
    allow_reconnect=False,
    connect_timeout=10,
    max_reconnect_attempts=0,
  )
  try:
    version = client.connected_server_version
    if (version.major, version.minor) != _SERVER_VERSION:
      raise RuntimeError(
        f"NATS server version {version.major}.{version.minor} is not "
        f"{_SERVER_VERSION[0]}.{_SERVER_VERSION[1]}.x; pin the image in compose.yaml "
        "or update the contract documents deliberately"
      )
    js = client.jetstream()  # pyright: ignore[reportUnknownMemberType]
    # Fails when JetStream is disabled for the account.
    await js.account_info()
    await ensure_static_stream(js)
  finally:
    await client.drain()


class TestNatsServer:
  """NATS-side fixture over the shared compose stack (lifecycle in compose_stack.py)."""

  def start(self) -> None:
    """Start the whole compose stack (idempotent) and wait for the client port."""
    get_stack().ensure_started()
    wait_tcp(NATS_HOST, NATS_PORT)

  async def ensure_ready(self) -> None:
    """Start the service if needed, then wait until a real client succeeds.

    Transport failures (unreachable server, rejected handshake, JetStream not
    yet answering) are retried while the container is still starting. The
    permanent misconfigurations probe_nats detects — version pin violations
    and stream drift — propagate immediately instead of being retried into a
    timeout that would only repeat them.
    """
    # The subprocess calls block; keep them off the event loop.
    await asyncio.to_thread(self.start)
    deadline = time.monotonic() + _PROBE_DEADLINE_SECONDS
    last_error: Exception | None = None
    while time.monotonic() < deadline:
      try:
        await probe_nats()
        return
      except (NatsError, OSError, TimeoutError) as exc:
        last_error = exc
        await asyncio.sleep(2.0)
    raise TimeoutError(f"NATS server never became ready within {_PROBE_DEADLINE_SECONDS}s: {last_error}")


_server: TestNatsServer | None = None


def get_test_nats_server() -> TestNatsServer:
  """Shared NATS fixture instance for all integration tests in this process."""
  global _server
  if _server is None:
    _server = TestNatsServer()
  return _server
