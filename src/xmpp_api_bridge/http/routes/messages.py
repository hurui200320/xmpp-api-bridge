"""Outbound message stubs: send, media send, retract and react."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Form, Header, UploadFile
from pydantic import ValidationError

from ...contracts import (
  ErrorResponse,
  MechanismResult,
  MediaSendResponse,
  MessageActionResponse,
  ReactRequest,
  RetractRequest,
  SendMessageMediaRequest,
  SendMessageRequest,
  SendMessageResponse,
)
from ..auth import require_auth
from ..errors import (
  RESPONSES_BAD_REQUEST,
  RESPONSES_CONFLICT,
  RESPONSES_INTERNAL,
  RESPONSES_TOO_LARGE,
  RESPONSES_UNAUTHORIZED,
  RESPONSES_UNAVAILABLE,
  RESPONSES_UPSTREAM,
  ApiError,
  validation_error_details,
)

router = APIRouter(tags=["Messages"])

_STUB_PLAINTEXT_RESULT = MechanismResult(
  mechanism="plaintext", status="succeeded", encrypted_device_count=0, recipient_errors=[]
)
# Only the send endpoints accept an Idempotency-Key (docs/api/openapi.yaml,
# per-path 409 responses); retract and react use RESPONSES_CONFLICT instead.
_RESPONSE_409_IDEMPOTENCY: dict[int | str, dict[str, Any]] = {
  409: {
    "model": ErrorResponse,
    "description": "Idempotency-Key conflict, or the target MUC room has not been joined.",
  }
}
_RESPONSE_422_TEXT: dict[int | str, dict[str, Any]] = {
  422: {
    "model": SendMessageResponse,
    "description": "No stanza was sent; the body reports the per-mechanism and per-device outcome.",
  }
}
_RESPONSE_422_MEDIA: dict[int | str, dict[str, Any]] = {
  422: {
    "model": MediaSendResponse,
    "description": "Nothing was uploaded or sent; the body reports the per-mechanism and per-device outcome.",
  }
}


@router.post(
  "/v1/messages",
  operation_id="sendMessage",
  responses=(
    RESPONSES_BAD_REQUEST
    | RESPONSES_UNAUTHORIZED
    | _RESPONSE_409_IDEMPOTENCY
    | _RESPONSE_422_TEXT
    | RESPONSES_INTERNAL
    | RESPONSES_UPSTREAM
    | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def send_message(
  request: SendMessageRequest,
  idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", min_length=1, max_length=255)] = None,
) -> SendMessageResponse:
  """Stub: returns a fake successful plaintext send; encryption dispatch lands later."""
  return SendMessageResponse(sent=True, message_id="stub-message-0001", results=[_STUB_PLAINTEXT_RESULT], warnings=[])


@router.post(
  "/v1/messages/media",
  operation_id="sendMedia",
  responses=(
    RESPONSES_BAD_REQUEST
    | RESPONSES_UNAUTHORIZED
    | _RESPONSE_409_IDEMPOTENCY
    | RESPONSES_TOO_LARGE
    | _RESPONSE_422_MEDIA
    | RESPONSES_INTERNAL
    | RESPONSES_UPSTREAM
    | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def send_media(
  payload: Annotated[str | UploadFile, Form(description="JSON-encoded SendMessageMediaRequest")],
  file: UploadFile,
  idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", min_length=1, max_length=255)] = None,
) -> MediaSendResponse:
  """Stub: validates the payload JSON shape, then returns a fake successful media send."""
  # No upload size cap here yet: the 413 limit is checked first in the real
  # media flow (docs/api/openapi.yaml, POST /v1/messages/media description,
  # step 1); until that logic lands, file parts of any size are accepted.
  # python-multipart turns any form part carrying a filename into an UploadFile,
  # so a payload part sent as a file arrives as an upload object rather than a
  # string (AGENTS.md, POST /v1/messages/media). The union annotation lets such
  # a request reach this handler; anything that is not the JSON string part is
  # rejected explicitly. A missing part still fails framework validation (400).
  if not isinstance(payload, str):
    raise ApiError(
      status_code=400,
      code="BAD_REQUEST",
      message="the payload form part must be a plain JSON string without a filename",
    )
  try:
    SendMessageMediaRequest.model_validate_json(payload)
  except ValidationError as exc:
    raise ApiError(
      status_code=400, code="BAD_REQUEST", message="invalid payload JSON", details=validation_error_details(exc)
    ) from exc
  return MediaSendResponse(
    sent=True,
    message_id="stub-media-message-0001",
    url="https://upload.stub.example/stub/stub.bin",
    results=[_STUB_PLAINTEXT_RESULT],
    warnings=[],
  )


@router.post(
  "/v1/messages/retract",
  operation_id="retractMessage",
  responses=(
    RESPONSES_BAD_REQUEST
    | RESPONSES_UNAUTHORIZED
    | RESPONSES_CONFLICT
    | RESPONSES_INTERNAL
    | RESPONSES_UPSTREAM
    | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def retract_message(request: RetractRequest) -> MessageActionResponse:
  """Stub: returns a fake retraction stanza id; XEP-0424 handling lands later."""
  return MessageActionResponse(message_id="stub-retraction-0001")


@router.post(
  "/v1/messages/react",
  operation_id="reactToMessage",
  responses=(
    RESPONSES_BAD_REQUEST
    | RESPONSES_UNAUTHORIZED
    | RESPONSES_CONFLICT
    | RESPONSES_INTERNAL
    | RESPONSES_UPSTREAM
    | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def react_to_message(request: ReactRequest) -> MessageActionResponse:
  """Stub: returns a fake reaction stanza id; XEP-0444 handling lands later."""
  return MessageActionResponse(message_id="stub-reaction-0001")
