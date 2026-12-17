"""``GET /v1/updates`` stub: always returns one fake plaintext direct-message update."""

import datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query

from ...contracts import (
  Chat,
  EncryptionInfo,
  MessagePayload,
  MessageUpdate,
  Sender,
  TextSegment,
  Update,
  UpdatesResponse,
)
from ..auth import require_auth
from ..errors import RESPONSES_BAD_REQUEST, RESPONSES_INTERNAL, RESPONSES_UNAUTHORIZED, ApiError

router = APIRouter(tags=["Updates"])

_STUB_TIMESTAMP = datetime.datetime(2000, 1, 1, tzinfo=datetime.UTC)

_STUB_UPDATE: Update = MessageUpdate(
  type="message",
  event_id="stub-event-0001",
  timestamp=_STUB_TIMESTAMP,
  raw_xml=None,
  chat=Chat(type="direct", jid="stub-sender@example.com"),
  sender=Sender(jid="stub-sender@example.com", resource="stub-resource", nick=None, occupant_id=None),
  extensions={},
  encryption=EncryptionInfo(mechanism="plaintext", sender_device_id=None, fingerprint=None, trust_level=None),
  payload=MessagePayload(
    message_id="stub-message-0001",
    stanza_id=None,
    stanza_id_by=None,
    origin_id="stub-message-0001",
    reply_to=None,
    segments=[TextSegment(type="text", text="stub body")],
  ),
)

_STUB_BATCH = UpdatesResponse(
  cursor_status="ok",
  next_cursor="stub-next-cursor-0001",
  has_more=False,
  updates=[_STUB_UPDATE],
)


@router.get(
  "/v1/updates",
  operation_id="getUpdates",
  responses=RESPONSES_BAD_REQUEST | RESPONSES_UNAUTHORIZED | RESPONSES_INTERNAL,
  dependencies=[Depends(require_auth)],
)
async def get_updates(
  cursor: Annotated[str | None, Query()] = None,
  start: Annotated[Literal["earliest", "latest"] | None, Query()] = None,
  limit: Annotated[int, Query(ge=1, le=500)] = 100,
  # Renamed locally for ASYNC109; the wire name stays `timeout` per the schema.
  poll_timeout: Annotated[int, Query(alias="timeout", ge=0, le=60)] = 0,
  include_raw: Annotated[bool, Query()] = False,
) -> UpdatesResponse:
  """Stub: only the cursor/start shape rule below runs; the real polling semantics land later."""
  # Schema rule of GET /v1/updates: exactly one of cursor or start must be
  # provided; passing both, or neither, is a 400 BAD_REQUEST (validation-only,
  # so it is enforced already at stub stage).
  if (cursor is None) == (start is None):
    raise ApiError(status_code=400, code="BAD_REQUEST", message="exactly one of cursor or start must be provided")
  return _STUB_BATCH
