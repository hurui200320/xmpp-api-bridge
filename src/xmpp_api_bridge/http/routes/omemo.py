"""OMEMO inspection, trust and maintenance stubs."""

from typing import Annotated

from fastapi import APIRouter, Depends, Query

from ...contracts import (
  OmemoActionRequest,
  OmemoActionResult,
  OmemoContact,
  OmemoDevice,
  OmemoDevicesResponse,
  OwnOmemoDevice,
  PurgeOwnDevicesResult,
  ResetSessionRequest,
  ResetSessionResult,
  TrustLevel,
  TrustRequest,
  TrustResult,
)
from ..auth import require_auth
from ..errors import (
  RESPONSES_BAD_REQUEST,
  RESPONSES_INTERNAL,
  RESPONSES_NOT_FOUND,
  RESPONSES_UNAUTHORIZED,
  RESPONSES_UNAVAILABLE,
  RESPONSES_UPSTREAM,
  ApiError,
)

router = APIRouter(tags=["OMEMO"])

_STUB_FINGERPRINT = "deadbeef" * 8

_STUB_DEVICES = OmemoDevicesResponse(
  own=OwnOmemoDevice(
    jid="stub-bot@example.com",
    device_id=1,
    fingerprint=_STUB_FINGERPRINT,
    namespaces=["eu.siacs.conversations.axolotl"],
  ),
  contacts=[
    OmemoContact(
      jid="stub-peer@example.com",
      devices=[
        OmemoDevice(
          device_id=4242,
          fingerprint=_STUB_FINGERPRINT,
          namespaces=["eu.siacs.conversations.axolotl"],
          active_namespaces=["eu.siacs.conversations.axolotl"],
          trust_level=TrustLevel.BLINDLY_TRUSTED,
        )
      ],
    )
  ],
)


@router.get(
  "/v1/omemo/devices",
  operation_id="listOmemoDevices",
  responses=(
    RESPONSES_BAD_REQUEST | RESPONSES_UNAUTHORIZED | RESPONSES_INTERNAL | RESPONSES_UPSTREAM | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def list_omemo_devices(
  jid: Annotated[str | None, Query()] = None, refresh: Annotated[bool, Query()] = False
) -> OmemoDevicesResponse:
  """Stub: the real device inventory and PEP refresh land later."""
  # Schema rule of GET /v1/omemo/devices: refresh fetches device lists and
  # bundles for one contact and therefore requires jid (validation-only, so it
  # is enforced already at stub stage).
  if refresh and jid is None:
    raise ApiError(status_code=400, code="BAD_REQUEST", message="the refresh parameter requires jid")
  return _STUB_DEVICES


@router.put(
  "/v1/omemo/devices/trust",
  operation_id="setDeviceTrust",
  responses=(
    RESPONSES_BAD_REQUEST | RESPONSES_UNAUTHORIZED | RESPONSES_NOT_FOUND | RESPONSES_INTERNAL | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def set_device_trust(request: TrustRequest) -> TrustResult:
  """Stub: echoes the normalized decision; the real trust storage lands later."""
  return TrustResult(
    jid=request.jid, fingerprint=request.fingerprint.lower(), trust_level=TrustLevel(request.trust_level)
  )


@router.post(
  "/v1/omemo/actions",
  operation_id="performOmemoAction",
  responses=(
    RESPONSES_BAD_REQUEST
    | RESPONSES_UNAUTHORIZED
    | RESPONSES_NOT_FOUND
    | RESPONSES_INTERNAL
    | RESPONSES_UPSTREAM
    | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def perform_omemo_action(request: OmemoActionRequest) -> OmemoActionResult:
  """Stub: returns a fake successful action; the real OMEMO maintenance lands later."""
  if isinstance(request, ResetSessionRequest):
    return ResetSessionResult(action="reset_session", jid=request.jid, reset_device_ids=[4242], failures=[])
  return PurgeOwnDevicesResult(action="purge_own_stale_devices", purged_device_ids=[4242])
