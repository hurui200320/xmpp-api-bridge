"""Unit tests for the wire seam's publish classification (xmpp_api_bridge.nats_io.wire).

``wire`` is the package's single nats-py seam, so these tests substitute the nats-py client object
itself (AGENTS.md, mock hygiene: the nats-py client is a declared dependency of the thin wrapper),
with its JetStream context autospec'd so a nats-py signature drift fails loudly at call time. The
tests pin the exception-to-outcome mapping at its single home, including the JetStream API call
shape (expected stream, ``Nats-Msg-Id`` header, timeout pass-through), so a nats-py
exception-hierarchy change cannot silently reclassify an outcome. The real-broker behavior of the
same classification is covered by the integration suite (tests/integration/test_nats_publish.py).
"""

import unittest
from typing import cast
from unittest.mock import MagicMock, create_autospec

from nats.aio.client import Client
from nats.errors import ConnectionClosedError, ConnectionReconnectingError
from nats.errors import Error as NatsError
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js import JetStreamContext
from nats.js.api import Header, PubAck
from nats.js.errors import APIError, NoStreamResponseError

from xmpp_api_bridge.nats_io import wire


def _client(raises: BaseException | None = None, *, returns: PubAck | None = None) -> tuple[MagicMock, MagicMock]:
  """A spec'd nats-py client whose JetStream publish raises ``raises`` or returns ``returns``."""
  client = MagicMock(spec=Client)
  js = cast("MagicMock", create_autospec(JetStreamContext, instance=True, spec_set=True))
  if raises is not None:
    js.publish.side_effect = raises
  else:
    js.publish.return_value = returns
  client.jetstream.return_value = js
  return client, js


async def _attempt(client: MagicMock) -> wire.PublishAttempt:
  """Publish one fixed event through the real seam function on the mocked client."""
  return await wire.publish(
    cast("Client", client),
    subject="s",
    payload=b"p",
    stream="st",
    message_id="m",
    timeout=0.5,
  )


class PublishClassificationTest(unittest.IsolatedAsyncioTestCase):
  """Every nats-py publish outcome maps to its documented classification (wire.PublishAttemptOutcome)."""

  async def test_a_puback_confirms_with_the_server_values(self) -> None:
    client, _ = _client(returns=PubAck(stream="st", seq=7, duplicate=True))
    attempt = await _attempt(client)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.CONFIRMED)
    assert attempt.confirmation is not None
    self.assertEqual(attempt.confirmation.stream, "st")
    self.assertEqual(attempt.confirmation.sequence, 7)
    self.assertTrue(attempt.confirmation.duplicate)

  async def test_the_publish_carries_the_identity_header_and_expected_stream(self) -> None:
    client, js = _client(returns=PubAck(stream="st", seq=1))
    await _attempt(client)
    js.publish.assert_awaited_once_with("s", b"p", timeout=0.5, stream="st", headers={Header.MSG_ID: "m"})

  async def test_a_server_api_error_is_a_definitive_rejection(self) -> None:
    client, _ = _client(raises=APIError(code=400, description="wrong expected stream"))
    attempt = await _attempt(client)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.REJECTED)
    self.assertIn("wrong expected stream", attempt.detail)

  async def test_a_temporary_server_error_is_transient_unconfirmed(self) -> None:
    # A 5xx-class JetStream API error reports a temporarily unserviceable server, not a verdict on
    # the event: retrying with the same identity can confirm it, so it must not latch a definitive
    # publication failure (wire.PublishAttemptOutcome).
    client, _ = _client(raises=APIError(code=503, description="JetStream not currently available"))
    attempt = await _attempt(client)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.TRANSIENT_UNCONFIRMED)
    self.assertIn("temporary", attempt.detail)

  async def test_a_server_error_without_a_classifiable_code_is_a_definitive_rejection(self) -> None:
    # The 5xx rule reads the server's numeric code; an APIError without one keeps the definitive
    # classification instead of guessing.
    client, _ = _client(raises=APIError(description="malformed"))
    attempt = await _attempt(client)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.REJECTED)

  async def test_a_timeout_is_transient_unconfirmed(self) -> None:
    client, _ = _client(raises=NatsTimeoutError())
    attempt = await _attempt(client)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.TRANSIENT_UNCONFIRMED)
    self.assertIn("indeterminate", attempt.detail)

  async def test_a_missing_responder_is_transient_unconfirmed(self) -> None:
    client, _ = _client(raises=NoStreamResponseError())
    attempt = await _attempt(client)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.TRANSIENT_UNCONFIRMED)
    self.assertIn("indeterminate", attempt.detail)

  async def test_a_dead_transport_is_transport_unavailable(self) -> None:
    for exc in (ConnectionReconnectingError(), ConnectionClosedError()):
      with self.subTest(exc=type(exc).__name__):
        client, _ = _client(raises=exc)
        attempt = await _attempt(client)
        self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.TRANSPORT_UNAVAILABLE)

  async def test_an_unclassified_nats_error_stays_transient(self) -> None:
    client, _ = _client(raises=NatsError("unexpected broker answer"))
    attempt = await _attempt(client)
    self.assertIs(attempt.outcome, wire.PublishAttemptOutcome.TRANSIENT_UNCONFIRMED)
    self.assertIn("unclassified", attempt.detail)

  async def test_a_non_nats_error_propagates_as_a_bug(self) -> None:
    client, _ = _client(raises=ValueError("bug"))
    with self.assertRaises(ValueError):
      await _attempt(client)


if __name__ == "__main__":
  unittest.main()
