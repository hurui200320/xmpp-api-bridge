"""``GET /v1/health`` stub: the only unauthenticated route."""

from fastapi import APIRouter

from ...contracts import HealthResponse
from ..errors import RESPONSES_INTERNAL

router = APIRouter(tags=["Ops"])

_STUB_HEALTH = HealthResponse(
  xmpp_connected=False,
  omemo_ready=False,
  omemo_enabled=True,
  supported_encryptions=["eu.siacs.conversations.axolotl", "plaintext"],
  max_upload_bytes=None,
  capabilities=[],
)


@router.get("/v1/health", operation_id="getHealth", responses=RESPONSES_INTERNAL)
async def get_health() -> HealthResponse:
  """Stub: the real connection and capability reporting lands later."""
  return _STUB_HEALTH
