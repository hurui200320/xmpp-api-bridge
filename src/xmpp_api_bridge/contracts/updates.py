"""Inbound update stream contracts (the Updates tag of docs/api/openapi.yaml).

Mirrors the segment, payload, update and batch schemas: TextSegment, MediaSegment,
Segment, MessagePayload, RetractionPayload, ReactionPayload, MucMemberPayload,
SubscriptionPayload, OmemoDevicePayload, DecryptionErrorPayload, RawStanzaPayload,
UpdateBase, ChatContextBase, ChatUpdateBase, the eight update types, Update and
UpdatesResponse.
"""

import datetime
from typing import Annotated, Any, Literal

from pydantic import Field

from .base import ApiModel
from .messages import Chat, EncryptionInfo, ReplyReference, Sender
from .primitives import DEVICE_ID_MAX, DEVICE_ID_MIN, FINGERPRINT_PATTERN, TrustLevel


class TextSegment(ApiModel):
  """One text body part (schema TextSegment)."""

  type: Literal["text"]
  text: str


class MediaSegment(ApiModel):
  """One media body part (schema MediaSegment)."""

  type: Literal["media"]
  media_id: str
  filename: str | None
  mime_type: str | None
  encrypted_transfer: bool


type Segment = Annotated[TextSegment | MediaSegment, Field(discriminator="type")]


class MessagePayload(ApiModel):
  """Typed content of a message update (schema MessagePayload)."""

  message_id: str
  stanza_id: str | None
  stanza_id_by: str | None
  origin_id: str | None
  reply_to: ReplyReference | None
  segments: list[Segment]


class RetractionPayload(ApiModel):
  """A retraction notification (XEP-0424; schema RetractionPayload)."""

  message_id: str
  retracted_id: str


class ReactionPayload(ApiModel):
  """A reaction update (XEP-0444; schema ReactionPayload)."""

  message_id: str
  reactions_to: str
  emojis: list[str]


class MucMemberPayload(ApiModel):
  """A MUC occupant membership change (schema MucMemberPayload)."""

  room_jid: str
  nick: str
  real_jid: str | None
  change: Literal["joined", "left", "kicked", "banned"]
  is_self: bool
  affiliation: Literal["owner", "admin", "member", "outcast", "none"]
  role: Literal["moderator", "participant", "visitor", "none"]
  reason: str | None


class SubscriptionPayload(ApiModel):
  """A presence subscription event (schema SubscriptionPayload)."""

  jid: str
  presence_type: Literal["subscribe", "subscribed", "unsubscribe", "unsubscribed"]


class OmemoDevicePayload(ApiModel):
  """A newly discovered OMEMO device (schema OmemoDevicePayload)."""

  jid: str
  device_id: int = Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)
  fingerprint: str | None = Field(pattern=FINGERPRINT_PATTERN)
  namespaces: list[str]
  trust_level: TrustLevel


class DecryptionErrorPayload(ApiModel):
  """A failed inbound OMEMO decryption (schema DecryptionErrorPayload)."""

  mechanism: str
  sender_device_id: int | None = Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)
  fingerprint: str | None = Field(pattern=FINGERPRINT_PATTERN)
  error_code: str
  detail: str | None


class RawStanzaPayload(ApiModel):
  """An unclassifiable stanza (schema RawStanzaPayload)."""

  xml: str


class UpdateBase(ApiModel):
  """Fields every update carries (schema UpdateBase)."""

  event_id: str
  timestamp: datetime.datetime
  raw_xml: str | None


class ChatContextBase(UpdateBase):
  """Update fields for events tied to a chat (schema ChatContextBase)."""

  chat: Chat
  sender: Sender | None
  extensions: dict[str, dict[str, Any]]


class ChatUpdateBase(ChatContextBase):
  """Chat updates that also carry encryption info (schema ChatUpdateBase)."""

  encryption: EncryptionInfo


class MessageUpdate(ChatUpdateBase):
  type: Literal["message"]
  payload: MessagePayload


class RetractionUpdate(ChatUpdateBase):
  type: Literal["retraction"]
  payload: RetractionPayload


class ReactionUpdate(ChatUpdateBase):
  type: Literal["reaction"]
  payload: ReactionPayload


class MucMemberUpdate(UpdateBase):
  type: Literal["muc_member"]
  payload: MucMemberPayload


class SubscriptionUpdate(UpdateBase):
  type: Literal["subscription"]
  payload: SubscriptionPayload


class OmemoDeviceUpdate(UpdateBase):
  type: Literal["omemo_device"]
  payload: OmemoDevicePayload


class DecryptionErrorUpdate(ChatContextBase):
  type: Literal["decryption_error"]
  payload: DecryptionErrorPayload


class RawStanzaUpdate(UpdateBase):
  type: Literal["raw_stanza"]
  payload: RawStanzaPayload


type Update = Annotated[
  MessageUpdate
  | RetractionUpdate
  | ReactionUpdate
  | MucMemberUpdate
  | SubscriptionUpdate
  | OmemoDeviceUpdate
  | DecryptionErrorUpdate
  | RawStanzaUpdate,
  Field(discriminator="type"),
]


class UpdatesResponse(ApiModel):
  """One polled batch of updates (schema UpdatesResponse)."""

  cursor_status: Literal["ok", "epoch_reset", "truncated"]
  next_cursor: str
  has_more: bool
  updates: list[Update]
