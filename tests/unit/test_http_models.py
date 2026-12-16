"""Model-level constraint and discriminated-union tests the route stubs never trigger."""

import datetime
import json
import unittest
from typing import Any

from pydantic import TypeAdapter, ValidationError

from xmpp_api_bridge.http.models import (
  Chat,
  DecryptionErrorPayload,
  DecryptionErrorUpdate,
  EncryptionInfo,
  IqRequest,
  MediaSegment,
  MessagePayload,
  MessageUpdate,
  MucMemberPayload,
  MucMemberUpdate,
  OmemoActionRequest,
  OmemoActionResult,
  OmemoDevicePayload,
  OmemoDeviceUpdate,
  PurgeOwnDevicesRequest,
  PurgeOwnDevicesResult,
  RawStanzaPayload,
  RawStanzaUpdate,
  ReactionPayload,
  ReactionUpdate,
  RecipientError,
  ResetSessionRequest,
  ResetSessionResult,
  RetractionPayload,
  RetractionUpdate,
  Sender,
  SendMessageMediaRequest,
  SendMessageRequest,
  SubscriptionPayload,
  SubscriptionUpdate,
  TextSegment,
  TrustLevel,
  TrustRequest,
  UpdatesResponse,
)

_TIMESTAMP = datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)


class RecipientErrorConstraintTest(unittest.TestCase):
  def test_undecided_trust_requires_fingerprint(self) -> None:
    with self.assertRaises(ValidationError):
      RecipientError(
        jid="stub@example.com", device_id=None, fingerprint=None, error_code="UNDECIDED_TRUST", detail=None
      )

  def test_distrusted_device_requires_fingerprint(self) -> None:
    with self.assertRaises(ValidationError):
      RecipientError(jid="stub@example.com", device_id=1, fingerprint=None, error_code="DISTRUSTED_DEVICE", detail=None)

  def test_valid_recipient_errors_are_accepted(self) -> None:
    trust_error = RecipientError(
      jid="stub@example.com", device_id=1, fingerprint="a" * 64, error_code="UNDECIDED_TRUST", detail=None
    )
    self.assertEqual(trust_error.fingerprint, "a" * 64)
    # Other error codes are recipient- or room-level: device_id and fingerprint stay null.
    room_level_error = RecipientError(
      jid="stub@example.com", device_id=None, fingerprint=None, error_code="NO_DEVICES", detail=None
    )
    self.assertIsNone(room_level_error.fingerprint)


class SendMessageRequestConstraintTest(unittest.TestCase):
  """Request-shape constraints of schema SendMessageRequest the stub routes never receive."""

  _BASE: dict[str, Any] = {"chat": {"type": "direct", "jid": "peer@example.com"}, "encryption": ["plaintext"]}

  def test_empty_encryption_allow_list_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      SendMessageRequest.model_validate({**self._BASE, "encryption": [], "text": "stub body"})

  def test_extensions_scalar_value_is_rejected(self) -> None:
    # Schema: extensions values are objects (additionalProperties: {type: object}).
    with self.assertRaises(ValidationError):
      SendMessageRequest.model_validate({**self._BASE, "extensions": {"urn:example": "not-an-object"}})

  def test_extensions_object_value_is_accepted(self) -> None:
    request = SendMessageRequest.model_validate({**self._BASE, "extensions": {"urn:example": {}}})
    self.assertEqual(request.extensions, {"urn:example": {}})

  def test_raw_children_xml_rejects_empty_string_items(self) -> None:
    with self.assertRaises(ValidationError):
      SendMessageRequest.model_validate({**self._BASE, "raw_children_xml": [""]})

  def test_non_empty_raw_children_are_accepted(self) -> None:
    request = SendMessageRequest.model_validate({**self._BASE, "raw_children_xml": ["<x/>"]})
    self.assertEqual(request.raw_children_xml, ["<x/>"])


class SendMessageMediaRequestConstraintTest(unittest.TestCase):
  """Request-shape constraints of schema SendMessageMediaRequest."""

  _BASE: dict[str, Any] = {"chat": {"type": "direct", "jid": "peer@example.com"}, "encryption": ["plaintext"]}

  def test_empty_filename_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      SendMessageMediaRequest.model_validate({**self._BASE, "filename": ""})

  def test_empty_mime_type_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      SendMessageMediaRequest.model_validate({**self._BASE, "mime_type": ""})

  def test_null_metadata_fields_are_accepted(self) -> None:
    request = SendMessageMediaRequest.model_validate(self._BASE)
    self.assertIsNone(request.filename)
    self.assertIsNone(request.mime_type)


class IqRequestConstraintTest(unittest.TestCase):
  """Request-shape constraints of schema IqRequest."""

  def test_timeout_seconds_outside_bounds_is_rejected(self) -> None:
    for out_of_range in (0, 61):
      with self.assertRaises(ValidationError):
        IqRequest(xml="<iq type='get'/>", timeout_seconds=out_of_range)

  def test_boundary_timeouts_are_accepted(self) -> None:
    for boundary in (1, 60):
      request = IqRequest(xml="<iq type='get'/>", timeout_seconds=boundary)
      self.assertEqual(request.timeout_seconds, boundary)

  def test_omitted_timeout_stays_null(self) -> None:
    # The schema default (15 seconds) is applied by the iq handler, not by this model.
    request = IqRequest(xml="<iq type='get'/>")
    self.assertIsNone(request.timeout_seconds)


class TrustRequestConstraintTest(unittest.TestCase):
  """Request-shape constraints of schema TrustRequest."""

  def test_fingerprint_length_is_enforced(self) -> None:
    for wrong_length in ("a" * 63, "a" * 65):
      with self.assertRaises(ValidationError):
        TrustRequest.model_validate({"jid": "peer@example.com", "fingerprint": wrong_length, "trust_level": "trusted"})

  def test_non_hex_fingerprint_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      TrustRequest.model_validate({"jid": "peer@example.com", "fingerprint": "g" * 64, "trust_level": "trusted"})

  def test_blindly_trusted_is_not_a_valid_decision(self) -> None:
    # The schema enum lists only trusted, distrusted and undecided; the current
    # level of a device is reported by the inventory endpoints instead.
    with self.assertRaises(ValidationError):
      TrustRequest.model_validate(
        {"jid": "peer@example.com", "fingerprint": "a" * 64, "trust_level": "blindly_trusted"}
      )

  def test_mixed_case_fingerprint_is_accepted(self) -> None:
    # Trust input is case-insensitive; normalization to lowercase is the route's job.
    request = TrustRequest.model_validate(
      {"jid": "peer@example.com", "fingerprint": "DEADbeef" * 8, "trust_level": "trusted"}
    )
    self.assertEqual(request.fingerprint, "DEADbeef" * 8)


def _message_update() -> MessageUpdate:
  return MessageUpdate(
    type="message",
    event_id="event-message",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    chat=Chat(type="direct", jid="peer@example.com"),
    sender=Sender(jid="peer@example.com", resource=None, nick=None, occupant_id=None),
    extensions={},
    encryption=EncryptionInfo(mechanism="plaintext", sender_device_id=None, fingerprint=None, trust_level=None),
    payload=MessagePayload(
      message_id="m-1",
      stanza_id=None,
      stanza_id_by=None,
      origin_id="m-1",
      reply_to=None,
      segments=[
        TextSegment(type="text", text="stub body"),
        MediaSegment(type="media", media_id="m_1", filename=None, mime_type=None, encrypted_transfer=False),
      ],
    ),
  )


def _retraction_update() -> RetractionUpdate:
  return RetractionUpdate(
    type="retraction",
    event_id="event-retraction",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    chat=Chat(type="direct", jid="peer@example.com"),
    sender=Sender(jid="peer@example.com", resource=None, nick=None, occupant_id=None),
    extensions={},
    encryption=EncryptionInfo(mechanism="plaintext", sender_device_id=None, fingerprint=None, trust_level=None),
    payload=RetractionPayload(message_id="r-1", retracted_id="m-1"),
  )


def _reaction_update() -> ReactionUpdate:
  return ReactionUpdate(
    type="reaction",
    event_id="event-reaction",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    chat=Chat(type="direct", jid="peer@example.com"),
    sender=Sender(jid="peer@example.com", resource=None, nick=None, occupant_id=None),
    extensions={},
    encryption=EncryptionInfo(mechanism="plaintext", sender_device_id=None, fingerprint=None, trust_level=None),
    payload=ReactionPayload(message_id="rc-1", reactions_to="m-1", emojis=["👍"]),
  )


def _muc_member_update() -> MucMemberUpdate:
  return MucMemberUpdate(
    type="muc_member",
    event_id="event-muc",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    payload=MucMemberPayload(
      room_jid="room@conference.example.com",
      nick="stub-nick",
      real_jid=None,
      change="joined",
      is_self=True,
      affiliation="member",
      role="participant",
      reason=None,
    ),
  )


def _subscription_update() -> SubscriptionUpdate:
  return SubscriptionUpdate(
    type="subscription",
    event_id="event-subscription",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    payload=SubscriptionPayload(jid="peer@example.com", presence_type="subscribe"),
  )


def _omemo_device_update() -> OmemoDeviceUpdate:
  return OmemoDeviceUpdate(
    type="omemo_device",
    event_id="event-omemo",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    payload=OmemoDevicePayload(
      jid="peer@example.com",
      device_id=1,
      fingerprint="a" * 64,
      namespaces=["eu.siacs.conversations.axolotl"],
      trust_level=TrustLevel.UNDECIDED,
    ),
  )


def _raw_stanza_update() -> RawStanzaUpdate:
  return RawStanzaUpdate(
    type="raw_stanza",
    event_id="event-raw",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    payload=RawStanzaPayload(xml='<presence xmlns="jabber:client"/>'),
  )


def _decryption_error_update() -> DecryptionErrorUpdate:
  return DecryptionErrorUpdate(
    type="decryption_error",
    event_id="event-decryption",
    timestamp=_TIMESTAMP,
    raw_xml=None,
    chat=Chat(type="direct", jid="peer@example.com"),
    sender=None,
    extensions={},
    payload=DecryptionErrorPayload(
      mechanism="eu.siacs.conversations.axolotl",
      sender_device_id=None,
      fingerprint=None,
      error_code="NO_SESSION",
      detail=None,
    ),
  )


class DiscriminatedUnionRoundTripTest(unittest.TestCase):
  """The JSON contract relies on tag discrimination, not smart-union fallback."""

  def test_updates_response_round_trips_every_update_type(self) -> None:
    # Every member of the Update discriminated union: ChatUpdateBase (message,
    # retraction, reaction), UpdateBase (muc_member, subscription, omemo_device,
    # raw_stanza) and ChatContextBase (decryption_error, without an encryption
    # object).
    batch = UpdatesResponse(
      cursor_status="ok",
      next_cursor="stub-cursor",
      has_more=False,
      updates=[
        _message_update(),
        _retraction_update(),
        _reaction_update(),
        _muc_member_update(),
        _subscription_update(),
        _omemo_device_update(),
        _raw_stanza_update(),
        _decryption_error_update(),
      ],
    )
    parsed = UpdatesResponse.model_validate_json(batch.model_dump_json())
    self.assertIsInstance(parsed.updates[0], MessageUpdate)
    message = parsed.updates[0]
    assert isinstance(message, MessageUpdate)
    self.assertIsInstance(message.payload.segments[0], TextSegment)
    self.assertIsInstance(message.payload.segments[1], MediaSegment)
    self.assertIsInstance(parsed.updates[1], RetractionUpdate)
    self.assertIsInstance(parsed.updates[2], ReactionUpdate)
    self.assertIsInstance(parsed.updates[3], MucMemberUpdate)
    self.assertIsInstance(parsed.updates[4], SubscriptionUpdate)
    self.assertIsInstance(parsed.updates[5], OmemoDeviceUpdate)
    self.assertIsInstance(parsed.updates[6], RawStanzaUpdate)
    self.assertIsInstance(parsed.updates[7], DecryptionErrorUpdate)

  def test_omemo_action_request_discriminates_by_action(self) -> None:
    adapter = TypeAdapter(OmemoActionRequest)
    reset = adapter.validate_json('{"action": "reset_session", "jid": "peer@example.com"}')
    self.assertIsInstance(reset, ResetSessionRequest)
    purge = adapter.validate_json('{"action": "purge_own_stale_devices"}')
    self.assertIsInstance(purge, PurgeOwnDevicesRequest)

  def test_omemo_action_result_discriminates_by_action(self) -> None:
    adapter = TypeAdapter(OmemoActionResult)
    reset = ResetSessionResult(action="reset_session", jid="peer@example.com", reset_device_ids=[1], failures=[])
    self.assertIsInstance(adapter.validate_json(reset.model_dump_json()), ResetSessionResult)
    purge = PurgeOwnDevicesResult(action="purge_own_stale_devices", purged_device_ids=[1, 2])
    self.assertIsInstance(adapter.validate_json(purge.model_dump_json()), PurgeOwnDevicesResult)


class DiscriminatedUnionUnknownTagTest(unittest.TestCase):
  """Unknown discriminator tags must fail validation, not smart-union match."""

  def test_unknown_update_type_is_rejected(self) -> None:
    update = json.loads(_message_update().model_dump_json())
    update["type"] = "bogus"
    batch = {"cursor_status": "ok", "next_cursor": "stub-cursor", "has_more": False, "updates": [update]}
    with self.assertRaises(ValidationError):
      UpdatesResponse.model_validate(batch)

  def test_unknown_segment_type_is_rejected(self) -> None:
    update = json.loads(_message_update().model_dump_json())
    update["payload"]["segments"][0]["type"] = "bogus"
    batch = {"cursor_status": "ok", "next_cursor": "stub-cursor", "has_more": False, "updates": [update]}
    with self.assertRaises(ValidationError):
      UpdatesResponse.model_validate(batch)

  def test_unknown_omemo_action_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      TypeAdapter(OmemoActionRequest).validate_json('{"action": "bogus"}')
