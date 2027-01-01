"""Unit tests for the nats-py seam (nats_io.wire).

The seam translates between nats-py and the package's typed world: connection options, the
stream-info projection, and the error mapping. The nats-py client object is the declared mock seam for
nats_io wrapper tests (AGENTS.md, "Mock hygiene"), so these tests substitute spec'd mocks for it; the
real-client behavior of the same calls is covered by the integration tests.
"""

import asyncio
import unittest
from typing import cast
from unittest import mock
from unittest.mock import MagicMock, create_autospec

from nats.aio.client import Client
from nats.errors import Error as NatsError
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.api import StreamInfo
from nats.js.errors import NotFoundError, ServiceUnavailableError
from pydantic import SecretStr

from xmpp_api_bridge.config import NatsConfig
from xmpp_api_bridge.nats_io import wire
from xmpp_api_bridge.nats_io.validation import StreamFacts, ValidationFailureReason

_SERVERS = ("nats://localhost:4222",)


async def _error_cb(error: Exception) -> None:
  """Distinct awaitable stand-in for the error callback (identity-checked in the option assertions)."""


async def _event_cb() -> None:
  """Distinct awaitable stand-in for the zero-argument connection-event callbacks."""


def _config(
  *,
  user: str | None = None,
  password: SecretStr | None = None,
  token: SecretStr | None = None,
  expected_stream: str = "evt-x",
) -> NatsConfig:
  return NatsConfig(servers=_SERVERS, user=user, password=password, token=token, expected_stream=expected_stream)


async def _connect(config: NatsConfig) -> None:
  await wire.connect(
    config, error_cb=_error_cb, disconnected_cb=_event_cb, reconnected_cb=_event_cb, closed_cb=_event_cb
  )


def _specd_client() -> MagicMock:
  """A client mock spec'd to nats-py's Client (runtime signature checking; mock API through the mock view)."""
  return MagicMock(spec=Client)


def _mocked_inspection() -> tuple[Client, MagicMock]:
  """A client mock whose jetstream() returns a spec'd JetStream context.

  Returns the client in its Client view for passing into wire functions; the context stays in its mock
  view because the tests configure stream_info's return value and side effects on it.
  """
  client = _specd_client()
  js = MagicMock(spec=JetStreamContext)
  client.jetstream.return_value = js
  return cast("Client", client), js


def _stream_info(*, subjects: list[str], retention: str, storage: str, name: str = "evt-x") -> StreamInfo:
  """A StreamInfo shaped like the server's JSON response (nats-py fills its models without enum conversion)."""
  return StreamInfo.from_response(
    {
      "config": {"name": name, "subjects": subjects, "retention": retention, "storage": storage},
      "state": {"messages": 0, "bytes": 0, "first_seq": 1, "last_seq": 1, "consumer_count": 0},
    }
  )


class ConnectOptionsTest(unittest.IsolatedAsyncioTestCase):
  """The NatsConfig-to-nats-py option mapping and the pinned reconnection policy."""

  async def test_user_and_password_credentials_are_unwrapped(self) -> None:
    config = _config(user="u", password=SecretStr("p"))
    client = _specd_client()
    # The nats-py client class is the declared mock seam for nats_io wrapper tests (AGENTS.md); the class
    # mock is called with no arguments by wire.connect, so its spec comes from autospec on Client.
    client_cls = cast("MagicMock", create_autospec(Client))
    client_cls.return_value = client
    with mock.patch.object(wire, "Client", client_cls):
      await _connect(config)
    client.connect.assert_awaited_once_with(
      list(config.servers),
      user="u",
      password="p",
      token=None,
      allow_reconnect=True,
      max_reconnect_attempts=-1,
      error_cb=_error_cb,
      disconnected_cb=_event_cb,
      reconnected_cb=_event_cb,
      closed_cb=_event_cb,
    )

  async def test_token_credentials_exclude_user_and_password(self) -> None:
    client = _specd_client()
    client_cls = cast("MagicMock", create_autospec(Client))
    client_cls.return_value = client
    with mock.patch.object(wire, "Client", client_cls):
      await _connect(_config(token=SecretStr("t")))
    _, kwargs = client.connect.await_args
    self.assertEqual(kwargs["token"], "t")
    self.assertIsNone(kwargs["user"])
    self.assertIsNone(kwargs["password"])

  async def test_user_without_password_is_passed_through(self) -> None:
    client = _specd_client()
    client_cls = cast("MagicMock", create_autospec(Client))
    client_cls.return_value = client
    with mock.patch.object(wire, "Client", client_cls):
      await _connect(_config(user="u"))
    _, kwargs = client.connect.await_args
    self.assertEqual(kwargs["user"], "u")
    self.assertIsNone(kwargs["password"])
    self.assertIsNone(kwargs["token"])

  async def test_failed_handshake_closes_the_client_and_reraises(self) -> None:
    client = _specd_client()
    client.connect.side_effect = NatsError("handshake rejected")
    client_cls = cast("MagicMock", create_autospec(Client))
    client_cls.return_value = client
    with mock.patch.object(wire, "Client", client_cls):
      with self.assertRaises(wire.NatsConnectError) as caught:
        await _connect(_config())
    # A handshake error that aborts connect() leaves the transport to the caller; the seam must clean it up.
    client.close.assert_awaited_once_with()
    # The verdict is classified into the seam's typed error with the nats-py cause attached, so no
    # nats-py type crosses the seam and the original failure stays diagnosable.
    self.assertIs(caught.exception.__cause__, client.connect.side_effect)

  async def test_a_non_transport_connect_failure_propagates_unclassified(self) -> None:
    # An exception outside the transport-verdict classes (for example a programming defect surfacing
    # from nats-py) is not an operator-facing outcome: it propagates unchanged as a bug escape, with
    # the half-open transport still cleaned up.
    client = _specd_client()
    client.connect.side_effect = RuntimeError("nats-py API changed")
    client_cls = cast("MagicMock", create_autospec(Client))
    client_cls.return_value = client
    with mock.patch.object(wire, "Client", client_cls):
      with self.assertRaises(RuntimeError):
        await _connect(_config())
    client.close.assert_awaited_once_with()

  async def test_a_non_retried_oserror_handshake_is_classified(self) -> None:
    # The classification covers the whole transport-verdict family: nats-py re-raises some OSError
    # verdicts (a handshake PermissionError in nats-py 2.17) instead of retrying them, and the
    # seam maps those onto the typed error exactly like nats.errors.Error.
    client = _specd_client()
    client.connect.side_effect = PermissionError("authentication failed")
    client_cls = cast("MagicMock", create_autospec(Client))
    client_cls.return_value = client
    with mock.patch.object(wire, "Client", client_cls):
      with self.assertRaises(wire.NatsConnectError) as caught:
        await _connect(_config())
    client.close.assert_awaited_once_with()
    self.assertIs(caught.exception.__cause__, client.connect.side_effect)

  async def test_a_cancelled_connect_closes_the_client_and_reraises(self) -> None:
    # Under the pinned policy nats-py's connect() retries inside the library; a caller abandoning startup
    # cancels it, and the half-open transport must be closed before the cancellation propagates.
    started = asyncio.Event()

    async def hanging_connect(*args: object, **kwargs: object) -> None:
      started.set()
      await asyncio.Event().wait()

    client = _specd_client()
    client.connect.side_effect = hanging_connect
    client_cls = cast("MagicMock", create_autospec(Client))
    client_cls.return_value = client
    with mock.patch.object(wire, "Client", client_cls):
      task = asyncio.create_task(_connect(_config()))
      await started.wait()
      task.cancel()
      with self.assertRaises(asyncio.CancelledError):
        await task
    client.close.assert_awaited_once_with()


class InspectStreamTest(unittest.IsolatedAsyncioTestCase):
  async def test_projects_the_server_configuration_to_plain_facts(self) -> None:
    client, js = _mocked_inspection()
    js.stream_info.return_value = _stream_info(subjects=["b.second", "a.first"], retention="limits", storage="file")
    facts = await wire.inspect_stream(client, "evt-x")
    js.stream_info.assert_awaited_once_with("evt-x")
    assert facts is not None
    self.assertEqual(
      facts, StreamFacts(name="evt-x", subjects=("a.first", "b.second"), retention="limits", storage="file")
    )

  async def test_a_stream_without_subjects_projects_an_empty_tuple(self) -> None:
    client, js = _mocked_inspection()
    js.stream_info.return_value = _stream_info(subjects=[], retention="limits", storage="file")
    facts = await wire.inspect_stream(client, "evt-x")
    assert facts is not None
    self.assertEqual(facts.subjects, ())

  async def test_a_missing_stream_is_none_not_an_error(self) -> None:
    client, js = _mocked_inspection()
    js.stream_info.side_effect = NotFoundError()
    self.assertIsNone(await wire.inspect_stream(client, "evt-x"))

  async def test_an_unanswered_request_is_an_unauthorized_inspection(self) -> None:
    # nats-py reports a missing responder as ServiceUnavailableError and a denied, never-answered request
    # as a timeout; both mean the account could not have the stream inspected.
    for exc in (ServiceUnavailableError(), NatsTimeoutError("nats: timeout")):
      with self.subTest(exc=exc):
        client, js = _mocked_inspection()
        js.stream_info.side_effect = exc
        with self.assertRaises(wire.InspectionError) as caught:
          await wire.inspect_stream(client, "evt-x")
        self.assertEqual(caught.exception.reason, ValidationFailureReason.INSPECTION_UNAUTHORIZED)
        self.assertIn("evt-x", caught.exception.detail)

  async def test_transport_errors_are_inspection_failures(self) -> None:
    for exc in (NatsError("connection closed"), NatsError("server error")):
      with self.subTest(exc=exc):
        client, js = _mocked_inspection()
        js.stream_info.side_effect = exc
        with self.assertRaises(wire.InspectionError) as caught:
          await wire.inspect_stream(client, "evt-x")
        self.assertEqual(caught.exception.reason, ValidationFailureReason.INSPECTION_FAILURE)
        self.assertIn(str(exc), caught.exception.detail)


class LifecycleDelegationTest(unittest.IsolatedAsyncioTestCase):
  async def test_drain_and_close_delegate_to_the_client(self) -> None:
    client = _specd_client()
    await wire.drain(cast("Client", client))
    client.drain.assert_awaited_once_with()
    await wire.close(cast("Client", client))
    client.close.assert_awaited_once_with()


if __name__ == "__main__":
  unittest.main()
