"""OMEMO inspection, trust and maintenance contracts (the OMEMO tag of docs/api/openapi.yaml)."""

from typing import Annotated, Literal

from pydantic import Field

from .base import ApiModel
from .primitives import DEVICE_ID_MAX, DEVICE_ID_MIN, FINGERPRINT_INPUT_PATTERN, FINGERPRINT_PATTERN, TrustLevel


class OwnOmemoDevice(ApiModel):
  """The bridge's own device (schema OwnOmemoDevice)."""

  jid: str
  device_id: int = Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)
  fingerprint: str = Field(pattern=FINGERPRINT_PATTERN)
  namespaces: list[str]


class OmemoDevice(ApiModel):
  """One physical contact device (schema OmemoDevice)."""

  device_id: int = Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)
  fingerprint: str | None = Field(pattern=FINGERPRINT_PATTERN)
  namespaces: list[str]
  active_namespaces: list[str]
  trust_level: TrustLevel


class OmemoContact(ApiModel):
  """All known OMEMO devices of one contact (schema OmemoContact)."""

  jid: str
  devices: list[OmemoDevice]


class OmemoDevicesResponse(ApiModel):
  """Device inventory answer (schema OmemoDevicesResponse)."""

  own: OwnOmemoDevice
  contacts: list[OmemoContact]


class TrustRequest(ApiModel):
  """Trust decision for one device (schema TrustRequest)."""

  jid: str
  fingerprint: str = Field(pattern=FINGERPRINT_INPUT_PATTERN)
  trust_level: Literal["trusted", "distrusted", "undecided"]


class TrustResult(ApiModel):
  """Applied trust decision (schema TrustResult)."""

  jid: str
  fingerprint: str = Field(pattern=FINGERPRINT_PATTERN)
  trust_level: TrustLevel


class ResetSessionRequest(ApiModel):
  """Rebuild the ratchet sessions with one contact (schema ResetSessionRequest)."""

  action: Literal["reset_session"]
  jid: str
  device_id: int | None = Field(default=None, ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)


class PurgeOwnDevicesRequest(ApiModel):
  """Overwrite the account's published device lists (schema PurgeOwnDevicesRequest)."""

  action: Literal["purge_own_stale_devices"]


type OmemoActionRequest = Annotated[
  ResetSessionRequest | PurgeOwnDevicesRequest,
  Field(discriminator="action"),
]


class SessionResetFailure(ApiModel):
  """One per-namespace session replacement failure (schema SessionResetFailure)."""

  namespace: str
  device_id: int = Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)
  detail: str


class ResetSessionResult(ApiModel):
  """Session replacement outcome (schema ResetSessionResult)."""

  action: Literal["reset_session"]
  jid: str
  reset_device_ids: list[Annotated[int, Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)]]
  failures: list[SessionResetFailure]


class PurgeOwnDevicesResult(ApiModel):
  """Device list purge outcome (schema PurgeOwnDevicesResult)."""

  action: Literal["purge_own_stale_devices"]
  purged_device_ids: list[Annotated[int, Field(ge=DEVICE_ID_MIN, le=DEVICE_ID_MAX)]]


type OmemoActionResult = Annotated[
  ResetSessionResult | PurgeOwnDevicesResult,
  Field(discriminator="action"),
]
