"""Outbound message contracts plus the message-content types shared with the update stream.

Mirrors docs/api/openapi.yaml (schemas Chat, Sender, EncryptionInfo, ReplyReference,
SendMessageRequest, SendMessageMediaRequest, RecipientError, MechanismResult,
SendMessageResponse, MediaSendResponse, RetractRequest, ReactRequest and
MessageActionResponse).
"""

from typing import Annotated, Any, Literal

from pydantic import Field, field_validator, model_validator

from .base import ApiModel
from .primitives import DEVICE_ID_MAX, DEVICE_ID_MIN, FINGERPRINT_PATTERN, NonEmptyString, TrustLevel


def _validate_encryption_allow_list(value: list[str]) -> list[str]:
  """``encryption`` constraints: uniqueItems, and ``plaintext`` must be the only entry."""
  if len(set(value)) != len(value):
    raise ValueError("encryption entries must be unique")
  if "plaintext" in value and len(value) > 1:
    raise ValueError("plaintext must be the only entry when present")
  return value


class Chat(ApiModel):
  """Chat a message belongs to (schema Chat)."""

  type: Literal["direct", "group"]
  jid: str


class Sender(ApiModel):
  """Sender identity of an inbound message (schema Sender)."""

  jid: str | None
  resource: str | None
  nick: str | None
  occupant_id: str | None


class EncryptionInfo(ApiModel):
  """How an inbound message was protected (schema EncryptionInfo)."""

  mechanism: str
  sender_device_id: int | None = Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)
  fingerprint: str | None = Field(pattern=FINGERPRINT_PATTERN)
  trust_level: TrustLevel | None


class ReplyReference(ApiModel):
  """Reply target of a message (XEP-0461; schema ReplyReference)."""

  message_id: str
  to: str | None


class SendMessageRequest(ApiModel):
  """One outgoing text message (schema SendMessageRequest)."""

  chat: Chat
  encryption: Annotated[list[str], Field(min_length=1)]
  reply_to: ReplyReference | None = None
  text: NonEmptyString | None = None
  extensions: dict[str, dict[str, Any]] | None = Field(default=None, min_length=1)
  raw_children_xml: list[NonEmptyString] | None = Field(default=None, min_length=1)

  @field_validator("encryption")
  @classmethod
  def _encryption_allow_list(cls, value: list[str]) -> list[str]:
    return _validate_encryption_allow_list(value)

  @model_validator(mode="after")
  def _carries_content(self) -> SendMessageRequest:
    """``anyOf`` of the schema: at least one content field must carry a value."""
    if self.text is None and self.extensions is None and self.raw_children_xml is None:
      raise ValueError("at least one of text, extensions or raw_children_xml must be set")
    return self


class SendMessageMediaRequest(ApiModel):
  """JSON metadata part of a media send (schema SendMessageMediaRequest)."""

  chat: Chat
  encryption: Annotated[list[str], Field(min_length=1)]
  reply_to: ReplyReference | None = None
  extensions: dict[str, dict[str, Any]] | None = Field(default=None, min_length=1)
  raw_children_xml: list[NonEmptyString] | None = Field(default=None, min_length=1)
  filename: NonEmptyString | None = None
  mime_type: NonEmptyString | None = None

  @field_validator("encryption")
  @classmethod
  def _encryption_allow_list(cls, value: list[str]) -> list[str]:
    return _validate_encryption_allow_list(value)


class RecipientError(ApiModel):
  """Why one recipient device was excluded from a send (schema RecipientError)."""

  jid: str
  device_id: int | None = Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)
  fingerprint: str | None = Field(pattern=FINGERPRINT_PATTERN)
  error_code: str
  detail: str | None

  @model_validator(mode="after")
  def _trust_errors_carry_fingerprint(self) -> RecipientError:
    """``if/then`` of the schema: trust-level errors always identify the device."""
    if self.error_code in ("UNDECIDED_TRUST", "DISTRUSTED_DEVICE") and self.fingerprint is None:
      raise ValueError("fingerprint is required for UNDECIDED_TRUST and DISTRUSTED_DEVICE")
    return self


class MechanismResult(ApiModel):
  """Per-mechanism outcome of a send (schema MechanismResult)."""

  mechanism: str
  status: Literal["succeeded", "skipped", "unsupported_by_bridge", "failed"]
  encrypted_device_count: int
  recipient_errors: list[RecipientError]


class SendMessageResponse(ApiModel):
  """Outcome of ``POST /v1/messages`` (schema SendMessageResponse)."""

  sent: bool
  message_id: str | None
  results: list[MechanismResult]
  warnings: list[str]


class MediaSendResponse(ApiModel):
  """Outcome of ``POST /v1/messages/media`` (schema MediaSendResponse)."""

  sent: bool
  message_id: str | None
  url: str | None
  results: list[MechanismResult]
  warnings: list[str]


class RetractRequest(ApiModel):
  """Retraction target (XEP-0424; schema RetractRequest)."""

  chat: Chat
  target_message_id: str


class ReactRequest(ApiModel):
  """Replacement set of reaction emojis (XEP-0444; schema ReactRequest)."""

  chat: Chat
  target_message_id: str
  emojis: list[str]


class MessageActionResponse(ApiModel):
  """Id of the retraction or reaction stanza (schema MessageActionResponse)."""

  message_id: str
