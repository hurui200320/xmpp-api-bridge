"""MUC membership contracts (the Rooms tag of docs/api/openapi.yaml)."""

from typing import Literal

from .base import ApiModel


class RoomStatus(ApiModel):
  """One persisted room with its live state (schema RoomStatus)."""

  room_jid: str
  nick: str
  online: bool
  anonymity: Literal["non_anonymous", "semi_anonymous", "unknown"]
  occupant_count: int | None
  omemo_supported: bool | None


class RoomsResponse(ApiModel):
  """All persisted rooms (schema RoomsResponse)."""

  rooms: list[RoomStatus]


class JoinRoomRequest(ApiModel):
  """Join request (schema JoinRoomRequest)."""

  room_jid: str
  nick: str
  password: str | None = None


class LeaveRoomRequest(ApiModel):
  """Leave request (schema LeaveRoomRequest)."""

  room_jid: str
