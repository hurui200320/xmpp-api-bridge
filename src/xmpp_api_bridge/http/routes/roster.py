"""``POST /v1/roster/subscription`` stub."""

from fastapi import APIRouter, Depends

from ...contracts import SubscriptionRequest
from ..auth import require_auth
from ..errors import (
  RESPONSES_BAD_REQUEST,
  RESPONSES_INTERNAL,
  RESPONSES_UNAUTHORIZED,
  RESPONSES_UNAVAILABLE,
  RESPONSES_UPSTREAM,
)

router = APIRouter(tags=["Roster"])


@router.post(
  "/v1/roster/subscription",
  operation_id="handleSubscription",
  status_code=204,
  responses=(
    RESPONSES_BAD_REQUEST | RESPONSES_UNAUTHORIZED | RESPONSES_INTERNAL | RESPONSES_UPSTREAM | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def handle_subscription(request: SubscriptionRequest) -> None:
  """Stub: the real roster presence handling lands later."""
  return None
