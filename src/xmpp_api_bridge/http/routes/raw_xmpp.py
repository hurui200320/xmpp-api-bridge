"""Raw stanza escape-hatch stubs."""

from fastapi import APIRouter, Depends

from ...contracts import IqRequest, IqResponse, RawStanzaRequest
from ..auth import require_auth
from ..errors import (
  RESPONSES_BAD_REQUEST,
  RESPONSES_INTERNAL,
  RESPONSES_IQ_TIMEOUT,
  RESPONSES_UNAUTHORIZED,
  RESPONSES_UNAVAILABLE,
  RESPONSES_UPSTREAM,
)

router = APIRouter(tags=["Raw XMPP"])


@router.post(
  "/v1/xmpp/stanza",
  operation_id="sendRawStanza",
  status_code=204,
  responses=(
    RESPONSES_BAD_REQUEST | RESPONSES_UNAUTHORIZED | RESPONSES_INTERNAL | RESPONSES_UPSTREAM | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def send_raw_stanza(request: RawStanzaRequest) -> None:
  """Stub: the real stanza validation and sending lands later."""
  return None


@router.post(
  "/v1/xmpp/iq",
  operation_id="sendRawIq",
  responses=(
    RESPONSES_BAD_REQUEST
    | RESPONSES_UNAUTHORIZED
    | RESPONSES_INTERNAL
    | RESPONSES_UPSTREAM
    | RESPONSES_UNAVAILABLE
    | RESPONSES_IQ_TIMEOUT
  ),
  dependencies=[Depends(require_auth)],
)
async def send_raw_iq(request: IqRequest) -> IqResponse:
  """Stub: returns a fake result stanza; the real iq correlation lands later."""
  return IqResponse(
    response_xml='<iq xmlns="jabber:client" type="result" id="stub-iq-0001" from="stub-peer@example.com">'
    '<query xmlns="stub:query"/></iq>'
  )
