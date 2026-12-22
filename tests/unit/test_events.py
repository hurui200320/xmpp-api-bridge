"""Unit tests for the event value objects (xmpp_api_bridge.events).

The schema gate in test_nats_schema.py only checks the schema document itself; here every
ConnectionState's serialized payload is validated against the real ConnectionEvent definition of
docs/nats-schema.yaml with format checking enabled (date-time via rfc3339-validator, uuid natively),
which is the "validate against the schema" guarantee for what the publication path sends. The
construction-time rejections are tested alongside, since the publication path must never have to
reject an invalid event before publishing (issue #11).
"""

import json
import unittest
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from pydantic import ValidationError

from xmpp_api_bridge.events import ConnectionEvent, ConnectionProjection, ConnectionState

_SCHEMA_PATH = Path(__file__).resolve().parent.parent.parent / "docs" / "nats-schema.yaml"
_ALL_STATES = (
  ConnectionState.CONNECTED,
  ConnectionState.RESUMED,
  ConnectionState.RECONNECTED_FRESH,
  ConnectionState.DISCONNECTED,
)

_EPOCH = "3f7d2c1a-9b4e-4f6a-8c2d-1e5f7a9b3c4d"
_EVENT_ID = "6f1c0e2a-4b8d-4e7a-9c3f-2b6d8e0a1c5b"
_MOMENT = datetime(2026, 12, 22, 12, 34, 56, 789012, tzinfo=UTC)


def _make(state: ConnectionState, reason: str | None = "test reason") -> ConnectionEvent:
  return ConnectionEvent(
    event_id=_EVENT_ID,
    stream_epoch=_EPOCH,
    received_at=_MOMENT,
    connection=ConnectionProjection(state=state, reason=reason),
  )


def _connection_event_validator() -> Draft202012Validator:
  """A validator rooted at the schema's ConnectionEvent definition, format checking enabled.

  The $defs are embedded alongside the $ref so every internal pointer resolves inside this test's
  self-contained schema document, mirroring the integrity rules of test_nats_schema.py.
  """
  loaded: Any = yaml.safe_load(_SCHEMA_PATH.read_text(encoding="utf-8"))
  defs = cast("dict[str, Any]", loaded["$defs"])
  schema = {"$ref": "#/$defs/ConnectionEvent", "$defs": defs}
  return Draft202012Validator(schema, format_checker=FormatChecker())


def _schema_errors(validator: Draft202012Validator, payload: Any) -> list[Any]:
  """One list of every schema violation of the payload (empty exactly when schema-valid)."""
  # jsonschema's iter_errors overloads are not fully typed; the payload here is parsed JSON
  # (the Any-at-the-JSON-boundary exception in AGENTS.md).
  return list(validator.iter_errors(payload))  # pyright: ignore[reportUnknownMemberType]


class SerializationSchemaTest(unittest.TestCase):
  """Every ConnectionState payload validates against the real ConnectionEvent schema."""

  def setUp(self) -> None:
    self.validator = _connection_event_validator()

  def test_every_state_serializes_to_a_schema_valid_payload(self) -> None:
    for state in _ALL_STATES:
      with self.subTest(state=state):
        payload = json.loads(_make(state).to_json_bytes())
        self.assertEqual(_schema_errors(self.validator, payload), [])

  def test_a_null_reason_is_schema_valid(self) -> None:
    payload = json.loads(_make(ConnectionState.DISCONNECTED, reason=None).to_json_bytes())
    self.assertEqual(_schema_errors(self.validator, payload), [])


class ShapeTest(unittest.TestCase):
  """The serialized envelope matches the documented shape, byte-stable for Nats-Msg-Id retries."""

  def test_the_payload_carries_the_documented_envelope(self) -> None:
    payload = json.loads(_make(ConnectionState.RESUMED).to_json_bytes())
    self.assertEqual(
      sorted(payload),
      ["connection", "eventId", "kind", "rawXml", "receivedAt", "streamEpoch"],
    )
    self.assertIsNone(payload["rawXml"])
    self.assertEqual(payload["kind"], "CONNECTION")
    self.assertEqual(payload["connection"], {"state": "RESUMED", "reason": "test reason"})
    # Pydantic serializes a UTC datetime with the RFC 3339 "Z" designator, not isoformat's +00:00.
    self.assertEqual(payload["receivedAt"], "2026-12-22T12:34:56.789012Z")

  def test_the_payload_is_compact_utf8_json(self) -> None:
    raw = _make(ConnectionState.CONNECTED).to_json_bytes()
    text = raw.decode()
    self.assertNotIn(", ", text)
    self.assertNotIn(": ", text)

  def test_a_non_ascii_reason_survives_serialization(self) -> None:
    event = ConnectionEvent(
      event_id=_EVENT_ID,
      stream_epoch=_EPOCH,
      received_at=_MOMENT,
      connection=ConnectionProjection(state=ConnectionState.DISCONNECTED, reason="concurrence serveur"),
    )
    payload = json.loads(event.to_json_bytes())
    self.assertEqual(payload["connection"]["reason"], "concurrence serveur")


class ConstructionRejectionTest(unittest.TestCase):
  """Invalid event values cannot be built: the publication path never has to reject one."""

  def _assert_invalid(self, **overrides: Any) -> None:
    kwargs: dict[str, Any] = {
      "event_id": _EVENT_ID,
      "stream_epoch": _EPOCH,
      "received_at": _MOMENT,
      "connection": ConnectionProjection(state=ConnectionState.CONNECTED, reason=None),
    }
    kwargs.update(overrides)
    with self.assertRaises(ValidationError):
      ConnectionEvent(**kwargs)

  def test_an_empty_event_id_is_rejected(self) -> None:
    self._assert_invalid(event_id="")

  def test_a_non_uuid_stream_epoch_is_rejected(self) -> None:
    self._assert_invalid(stream_epoch="not-a-uuid")

  def test_a_non_canonical_stream_epoch_is_rejected(self) -> None:
    self._assert_invalid(stream_epoch=_EPOCH.upper())

  def test_a_naive_received_at_is_rejected(self) -> None:
    self._assert_invalid(received_at=datetime(2026, 12, 22, 12, 34, 56))

  def test_a_non_null_raw_xml_is_rejected(self) -> None:
    self._assert_invalid(raw_xml="<message/>")

  def test_unknown_keys_are_rejected(self) -> None:
    self._assert_invalid(unexpected="value")

  def test_an_unknown_state_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      ConnectionProjection(state=cast("Any", "PAUSED"), reason=None)

  def test_a_non_null_reason_type_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      ConnectionProjection(state=ConnectionState.RESUMED, reason=cast("Any", 42))


class FactoryTest(unittest.TestCase):
  def test_create_assigns_a_fresh_event_id_and_an_utc_time(self) -> None:
    first = ConnectionEvent.create(stream_epoch=_EPOCH, state=ConnectionState.CONNECTED)
    second = ConnectionEvent.create(stream_epoch=_EPOCH, state=ConnectionState.RESUMED)
    self.assertNotEqual(first.event_id, second.event_id)
    # Canonical uuid4 string, so every retry of the event reuses one stable Nats-Msg-Id.
    self.assertEqual(first.event_id, str(uuid.UUID(first.event_id)))
    self.assertEqual(first.received_at.utcoffset(), timedelta(0))
    self.assertIsNotNone(first.received_at.tzinfo)

  def test_create_carries_the_caller_owned_projection(self) -> None:
    event = ConnectionEvent.create(stream_epoch=_EPOCH, state=ConnectionState.RECONNECTED_FRESH, reason="fresh stream")
    self.assertEqual(event.stream_epoch, _EPOCH)
    self.assertEqual(event.connection.state, ConnectionState.RECONNECTED_FRESH)
    self.assertEqual(event.connection.reason, "fresh stream")


class BoundaryTest(unittest.TestCase):
  def test_the_three_opening_states_are_boundaries(self) -> None:
    for state in (ConnectionState.CONNECTED, ConnectionState.RESUMED, ConnectionState.RECONNECTED_FRESH):
      self.assertTrue(_make(state).is_stream_boundary, state)

  def test_a_disconnection_is_not_a_boundary(self) -> None:
    self.assertFalse(_make(ConnectionState.DISCONNECTED).is_stream_boundary)


if __name__ == "__main__":
  unittest.main()
