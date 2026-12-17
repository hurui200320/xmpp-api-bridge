"""MUC room stubs: list, join and leave."""

from fastapi import APIRouter, Depends

from ...contracts import JoinRoomRequest, LeaveRoomRequest, RoomsResponse, RoomStatus
from ..auth import require_auth
from ..errors import (
  RESPONSES_BAD_REQUEST,
  RESPONSES_INTERNAL,
  RESPONSES_UNAUTHORIZED,
  RESPONSES_UNAVAILABLE,
  RESPONSES_UPSTREAM,
)

router = APIRouter(tags=["Rooms"])

_STUB_ROOMS = RoomsResponse(
  rooms=[
    RoomStatus(
      room_jid="stub-room@conference.example.com",
      nick="stub-nick",
      online=False,
      anonymity="unknown",
      occupant_count=None,
      omemo_supported=None,
    )
  ]
)


@router.get(
  "/v1/rooms",
  operation_id="listRooms",
  responses=RESPONSES_UNAUTHORIZED | RESPONSES_INTERNAL,
  dependencies=[Depends(require_auth)],
)
async def list_rooms() -> RoomsResponse:
  """Stub: the persistence-backed listing lands later."""
  return _STUB_ROOMS


@router.post(
  "/v1/rooms/join",
  operation_id="joinRoom",
  responses=(
    RESPONSES_BAD_REQUEST | RESPONSES_UNAUTHORIZED | RESPONSES_INTERNAL | RESPONSES_UPSTREAM | RESPONSES_UNAVAILABLE
  ),
  dependencies=[Depends(require_auth)],
)
async def join_room(request: JoinRoomRequest) -> RoomStatus:
  """Stub: echoes the request as a fake joined room; MUC joining lands later."""
  return RoomStatus(
    room_jid=request.room_jid,
    nick=request.nick,
    online=True,
    anonymity="non_anonymous",
    occupant_count=1,
    omemo_supported=True,
  )


@router.post(
  "/v1/rooms/leave",
  operation_id="leaveRoom",
  status_code=204,
  responses=RESPONSES_BAD_REQUEST | RESPONSES_UNAUTHORIZED | RESPONSES_INTERNAL,
  dependencies=[Depends(require_auth)],
)
async def leave_room(request: LeaveRoomRequest) -> None:
  """Stub: the persistence removal and leave presence land later."""
  return None
