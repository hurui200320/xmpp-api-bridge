"""``GET /v1/media/{media_id}`` stub: returns fake bytes without touching the network."""

from typing import Any

from fastapi import APIRouter, Depends
from fastapi.responses import Response

from ..auth import require_auth
from ..errors import (
  RESPONSES_INTERNAL,
  RESPONSES_NOT_FOUND,
  RESPONSES_TOO_LARGE,
  RESPONSES_UNAUTHORIZED,
  RESPONSES_UPSTREAM,
)

router = APIRouter(tags=["Media"])

_MEDIA_OK: dict[int | str, dict[str, Any]] = {
  200: {
    "description": "The decrypted (or plaintext) file content.",
    "content": {"*/*": {"schema": {"type": "string", "format": "binary"}}},
    "headers": {
      "Content-Disposition": {
        "description": "Attachment header carrying the original filename when known.",
        "schema": {"type": "string"},
      },
      "Content-Length": {
        "description": "Always set: the plaintext size is known before the response begins.",
        "required": True,
        "schema": {"type": "integer", "format": "int64"},
      },
    },
  }
}


@router.get(
  "/v1/media/{media_id}",
  operation_id="downloadMedia",
  responses=(
    _MEDIA_OK
    | RESPONSES_UNAUTHORIZED
    | RESPONSES_NOT_FOUND
    | RESPONSES_TOO_LARGE
    | RESPONSES_INTERNAL
    | RESPONSES_UPSTREAM
  ),
  dependencies=[Depends(require_auth)],
)
async def download_media(media_id: str) -> Response:
  """Stub: the real proxy download, decryption and SSRF policy land later."""
  return Response(
    content=b"stub media bytes",
    media_type="application/octet-stream",
    headers={"Content-Disposition": 'attachment; filename="stub.bin"'},
  )
