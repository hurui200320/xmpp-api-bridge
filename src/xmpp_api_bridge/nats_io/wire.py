"""The single seam between the nats_io package and the nats-py library.

Every nats-py import in the package lives in this module (AGENTS.md, "NATS access through the wrapper"),
and so does every call whose types strict pyright cannot infer (AGENTS.md, "Type checking"): the
``connection``, ``publish``, and ``validation`` modules see only the typed functions and plain value objects
exported here, and the nats-py calls that need a suppression carry their justification at the single place each
call appears. nats-py error types never cross this seam: publish attempts are classified into
``PublishAttempt`` outcomes and inspection failures raise ``InspectionError``.

Connection policy pinned here: the bridge reconnects for its whole process lifetime
(``allow_reconnect=True``, ``max_reconnect_attempts=-1``). docs/40-Health-Probe.md defines
NATS_UNAVAILABLE as a recoverable state whose recovery is reconnection plus fresh stream validation, and
its liveness rules must not depend on NATS, so a bounded client-side retry budget would wrongly turn a
long broker outage into a permanently dead connection inside a live process.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.nats_io``.

Public API: ``Client`` (nats-py's client type, re-exported for this package's own annotations),
``InspectionError``, ``NatsConnectError``, ``PublishAttemptOutcome``, ``PublishConfirmation``,
``PublishAttempt``, ``connect``, ``inspect_stream``, ``publish``, ``is_closed``, ``is_reconnecting``,
``drain``, and ``close``.
"""

import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum

from nats.aio.client import Client
from nats.errors import ConnectionClosedError, ConnectionReconnectingError
from nats.errors import Error as NatsError
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.api import Header
from nats.js.errors import APIError, NoStreamResponseError, NotFoundError, ServiceUnavailableError

from xmpp_api_bridge.config import NatsConfig
from xmpp_api_bridge.nats_io.validation import StreamFacts, ValidationFailureReason

# The callback shapes nats-py expects (nats.aio.client.ErrorCallback / Callback), declared with plain
# typing so the nats-py type aliases stay inside this module.
ErrorCallback = Callable[[Exception], Awaitable[None]]
EventCallback = Callable[[], Awaitable[None]]


class NatsConnectError(Exception):
  """The NATS connection could not be established: an operator-facing connect verdict.

  ``connect`` classifies the verdicts that escape nats-py's connect into this typed error, so no
  nats-py type crosses the seam (module docstring). Under the pinned reconnection policy the
  transport and handshake failures — ``nats.errors.Error`` and ``OSError`` subclasses: refused
  connections, rejected handshakes, TLS and timeout failures — are retried inside nats-py's
  connect and reported through the error callback, so they keep the documented startup state
  instead of leaving the call; the classification covers the escapes that remain, the verdicts
  nats-py re-raises instead of retrying (for example ``PermissionError``). Every other exception
  is not a transport verdict: it propagates unchanged as a bug escape instead of being mislabeled
  as an operator-facing outcome.
  """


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


class PublishAttemptOutcome(StrEnum):
  """The classified result of one JetStream publish attempt (docs/20-NATS-Producer.md, Publication
  Failure, Readiness, and Recovery). The retry budget semantics of each class are decided by the
  publication layer; this classification is only the seam's error mapping.

  ``CONFIRMED``: a PubAck arrived; ``confirmation`` carries the server's stream and sequence, and a
  ``duplicate`` flag means the server had already stored the event under the same Nats-Msg-Id within
  its duplicate window. Both variants prove the event is stored.

  ``TRANSIENT_UNCONFIRMED``: the attempt's result is indeterminate because no confirmation arrived in
  time (request timeout, including the permission-denied publish the server answers with ``-ERR`` and
  never with an ack), because nothing answered the publish at all (``NoStreamResponseError``, which
  also covers a stream that stopped capturing the subject), or because the server answered the publish
  with a temporary 5xx-class JetStream API error (a temporarily unserviceable API, not a verdict on
  the event). Retrying with the same identity is the only safe response, and these outcomes consume
  the configured retry budget.

  ``TRANSPORT_UNAVAILABLE``: the client could not transmit at all (disconnected, reconnecting, closed,
  or not yet connected). The event is still unconfirmed, but the condition is a recoverable
  NATS_UNAVAILABLE state, not a publication verdict, so these outcomes suspend the ordered path on the
  publication gate without consuming its retry budget (docs/40-Health-Probe.md, State Transitions).

  ``REJECTED``: the server definitively refused the event for the expected stream (a non-5xx JetStream
  ``APIError``, for example a size or expected-stream violation). Retrying cannot help; this is a
  definitive publication failure. 5xx-class server errors are ``TRANSIENT_UNCONFIRMED`` instead.
  """

  CONFIRMED = "CONFIRMED"
  TRANSIENT_UNCONFIRMED = "TRANSIENT_UNCONFIRMED"
  TRANSPORT_UNAVAILABLE = "TRANSPORT_UNAVAILABLE"
  REJECTED = "REJECTED"


@dataclass(frozen=True, slots=True)
class PublishConfirmation:
  """The server's PubAck projected to plain values; the event is durably stored."""

  stream: str
  sequence: int
  duplicate: bool


@dataclass(frozen=True, slots=True)
class PublishAttempt:
  """One classified publish attempt. ``confirmation`` is present exactly when the outcome is CONFIRMED."""

  outcome: PublishAttemptOutcome
  detail: str
  confirmation: PublishConfirmation | None = None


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
  caller's event loop is gone. The transport verdicts that do escape are classified into
  ``NatsConnectError``; under the pinned policy the refused-connection and rejected-handshake failures
  retry inside the library and never escape, so an operator-facing verdict here means a non-retried
  escape (see ``NatsConnectError``). Every other exception propagates unchanged as a bug escape.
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
  except (NatsError, OSError) as exc:
    # A transport or handshake verdict: nats.errors.Error subclasses and OSError subclasses are
    # operator-facing outcomes, classified into the seam's typed error so no nats-py type crosses
    # the seam (module docstring). Under the pinned reconnection policy nats-py retries these
    # classes inside connect() through the error callback, so the verdicts that reach this
    # handler are the ones nats-py re-raises instead of retrying (for example PermissionError);
    # the common misconfigurations keep retrying and never surface here (NatsConnectError
    # docstring).
    with contextlib.suppress(Exception):
      await client.close()
    raise NatsConnectError(f"the NATS connection could not be established: {exc}") from exc
  except BaseException:
    # The connect error or cancellation is the authoritative outcome and is re-raised; a close-time
    # transport error must not mask it. Exceptions outside the verdict classes above (a programming
    # defect surfacing from nats-py or this wrapper) propagate unchanged so they stay bug escapes.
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


async def publish(
  client: Client, *, subject: str, payload: bytes, stream: str, message_id: str, timeout: float
) -> PublishAttempt:
  """Perform one JetStream publish attempt and classify its outcome (see PublishAttemptOutcome).

  The publish always carries the event's identity in the ``Nats-Msg-Id`` header so retries within the
  stream's duplicate window deduplicate, and it always names the expected stream so the event cannot be
  stored by a different stream (docs/20-NATS-Producer.md, Subject and Stream Model, Event Envelope and
  Identity). The classification is this module's single home for mapping nats-py errors to the
  publication semantics; unexpected non-nats-py exceptions propagate, because they are bugs rather than
  broker answers.
  """
  js = _jetstream(client)
  try:
    ack = await js.publish(
      subject,
      payload,
      timeout=timeout,
      stream=stream,
      headers={Header.MSG_ID: message_id},
    )
  except APIError as exc:
    if isinstance(exc.code, int) and 500 <= exc.code <= 599:
      # A 5xx-class JetStream API error reports a temporarily unserviceable server (for example
      # JetStream not yet ready), not a verdict on this event: retrying with the same identity can
      # confirm it, so it stays indeterminate instead of latching a definitive publication failure.
      return PublishAttempt(
        PublishAttemptOutcome.TRANSIENT_UNCONFIRMED,
        f"the JetStream API answered with temporary server error {exc.code}; the result is indeterminate: {exc}",
      )
    return PublishAttempt(PublishAttemptOutcome.REJECTED, f"the server rejected the publish: {exc}", confirmation=None)
  except NatsTimeoutError as exc:
    return PublishAttempt(
      PublishAttemptOutcome.TRANSIENT_UNCONFIRMED,
      f"no PubAck within {timeout}s; the result is indeterminate: {exc}",
    )
  except NoStreamResponseError as exc:
    return PublishAttempt(
      PublishAttemptOutcome.TRANSIENT_UNCONFIRMED,
      f"no responder for the publish; the result is indeterminate: {exc}",
    )
  except (ConnectionReconnectingError, ConnectionClosedError) as exc:
    return PublishAttempt(
      PublishAttemptOutcome.TRANSPORT_UNAVAILABLE,
      f"the client cannot transmit right now: {exc}",
    )
  except NatsError as exc:
    # An unclassified nats-py error is kept indeterminate instead of transport-unavailable so a
    # permanent failure cannot suspend the ordered path forever: it consumes the retry budget and
    # thereby fails loudly (docs/20-NATS-Producer.md, Publication Failure, Readiness, and Recovery).
    return PublishAttempt(
      PublishAttemptOutcome.TRANSIENT_UNCONFIRMED,
      f"unclassified NATS error during publish; the result is indeterminate: {exc}",
    )
  return PublishAttempt(
    PublishAttemptOutcome.CONFIRMED,
    "",
    confirmation=PublishConfirmation(stream=ack.stream, sequence=ack.seq, duplicate=bool(ack.duplicate)),
  )


def is_closed(client: Client) -> bool:
  """Whether the client has reached its final closed state (the rebuild detection inputs)."""
  return client.is_closed


def is_reconnecting(client: Client) -> bool:
  """Whether the client is currently inside its reconnection loop (the rebuild detection inputs)."""
  return client.is_reconnecting


async def drain(client: Client) -> None:
  """Drain the connection gracefully, flushing pending work; nats-py raises when it cannot drain."""
  await client.drain()


async def close(client: Client) -> None:
  """Close the connection immediately, cancelling nats-py's internal tasks; safe on a closed client."""
  await client.close()
