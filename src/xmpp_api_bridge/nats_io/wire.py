"""The single seam between the nats_io package and the nats-py library.

Every nats-py import in the package lives in this module (AGENTS.md, "NATS access through the wrapper"),
and so does every call whose types strict pyright cannot infer (AGENTS.md, "Type checking"): the
``connection`` and ``validation`` modules see only the typed functions and plain value objects exported
here, and the one nats-py call that needs a suppression carries its justification at the single place the
call appears. nats-py error types never cross this seam: inspection failures raise ``InspectionError``.

Connection policy pinned here: the bridge reconnects for its whole process lifetime
(``allow_reconnect=True``, ``max_reconnect_attempts=-1``). docs/40-Health-Probe.md defines
NATS_UNAVAILABLE as a recoverable state whose recovery is reconnection plus fresh stream validation, and
its liveness rules must not depend on NATS, so a bounded client-side retry budget would wrongly turn a
long broker outage into a permanently dead connection inside a live process.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.nats_io``.

Public API: ``Client`` (nats-py's client type, re-exported for this package's own annotations),
``InspectionError``, ``connect``, ``inspect_stream``, ``drain``, and ``close``.
"""

import contextlib
from collections.abc import Awaitable, Callable

from nats.aio.client import Client
from nats.errors import Error as NatsError
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.errors import APIError, NotFoundError, ServiceUnavailableError

from xmpp_api_bridge.config import NatsConfig
from xmpp_api_bridge.nats_io.validation import StreamFacts, ValidationFailureReason

# The callback shapes nats-py expects (nats.aio.client.ErrorCallback / Callback), declared with plain
# typing so the nats-py type aliases stay inside this module.
ErrorCallback = Callable[[Exception], Awaitable[None]]
EventCallback = Callable[[], Awaitable[None]]


class InspectionError(Exception):
  """The expected stream could not be inspected at all; distinct from a missing stream.

  ``reason`` is ``INSPECTION_UNAUTHORIZED`` when the JetStream API request went unserved: nats-py
  reports a missing responder as ``ServiceUnavailableError`` and an unanswered request as a timeout,
  and the server reports the underlying publish denial as ``-ERR permissions violation`` on the error
  callback. For the bridge account, whose only stream grant is read-only information about its own
  stream, an unserved stream-info request is in practice a permission gap or an unserviceable JetStream
  API. Every other transport or API error becomes ``INSPECTION_FAILURE``. ``detail`` is log-safe text
  naming the stream and the symptom.
  """

  def __init__(self, reason: ValidationFailureReason, detail: str) -> None:
    super().__init__(detail)
    self.reason = reason
    self.detail = detail


async def connect(
  config: NatsConfig,
  *,
  error_cb: ErrorCallback,
  disconnected_cb: EventCallback,
  reconnected_cb: EventCallback,
  closed_cb: EventCallback,
) -> Client:
  """Connect to the configured servers with the bridge's reconnection policy and return the live client.

  Credential fields are passed to nats-py as-is: the NatsConfig validators already enforce the bridge's
  own rules (token excludes user/password, password requires user), and how nats-py interprets the
  combination is its documented behavior (see the NatsConfig docstring). Under the pinned policy nats-py
  2.17 retries a refused connection or a rejected handshake inside ``Client.connect()`` indefinitely (the
  errors go to ``error_cb``), so this function returns only once a server has accepted the connection:
  startup waits in the documented startup state (docs/40-Health-Probe.md) instead of failing fast. The
  client is constructed explicitly instead of through the untyped nats.connect factory so an aborted
  attempt can be cleaned up: on a non-retried handshake error or caller cancellation nats-py leaves the
  transport to the caller, and the leaked socket would surface only as a ResourceWarning after the
  caller's event loop is gone.
  """
  client = Client()
  try:
    await client.connect(
      list(config.servers),
      user=config.user,
      password=config.password.get_secret_value() if config.password is not None else None,
      token=config.token.get_secret_value() if config.token is not None else None,
      allow_reconnect=True,
      # Infinite reconnection for the process lifetime; the module docstring explains the policy.
      max_reconnect_attempts=-1,
      error_cb=error_cb,
      disconnected_cb=disconnected_cb,
      reconnected_cb=reconnected_cb,
      closed_cb=closed_cb,
    )
  except BaseException:
    # The connect error or cancellation is the authoritative outcome and is re-raised; a close-time
    # transport error must not mask it.
    with contextlib.suppress(Exception):
      await client.close()
    raise
  return client


def _jetstream(client: Client) -> JetStreamContext:
  """The client's JetStream context, confined here because nats-py's factory is untyped."""
  return client.jetstream()  # pyright: ignore[reportUnknownMemberType] -- nats-py's jetstream(**opts) factory is untyped


async def inspect_stream(client: Client, stream: str) -> StreamFacts | None:
  """Read one stream's configuration and project it to plain facts; None when the stream does not exist.

  Only stream information is requested: the bridge never creates or mutates streams, retention settings,
  or consumers during validation (docs/20-NATS-Producer.md, Configuration Ownership). The projection
  keeps the server's raw retention/storage wire values so an unknown value survives into
  validate_stream_facts instead of failing to parse (see StreamFacts).
  """
  js = _jetstream(client)
  try:
    info = await js.stream_info(stream)
  except NotFoundError:
    return None
  except (ServiceUnavailableError, NatsTimeoutError) as exc:
    # An unserved JetStream API request: nats-py reports a missing responder as ServiceUnavailableError,
    # while a denied request is reported as -ERR on the error callback and never answered, so it times out.
    raise InspectionError(
      ValidationFailureReason.INSPECTION_UNAUTHORIZED,
      f"the stream-info request for stream {stream!r} went unanswered; the account lacks the stream's "
      "info permission (see the error-callback report) or the JetStream API is unavailable",
    ) from exc
  except (APIError, NatsError) as exc:
    raise InspectionError(
      ValidationFailureReason.INSPECTION_FAILURE,
      f"the stream-info request for stream {stream!r} failed: {exc}",
    ) from exc
  config = info.config
  return StreamFacts(
    name=config.name if config.name is not None else stream,
    subjects=tuple(sorted(config.subjects)) if config.subjects is not None else (),
    retention=config.retention if config.retention is not None else "",
    storage=config.storage if config.storage is not None else "",
  )


async def drain(client: Client) -> None:
  """Drain the connection gracefully, flushing pending work; nats-py raises when it cannot drain."""
  await client.drain()


async def close(client: Client) -> None:
  """Close the connection immediately, cancelling nats-py's internal tasks; safe on a closed client."""
  await client.close()
