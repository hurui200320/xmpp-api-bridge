"""Health and capability reporting contract (the Ops tag of docs/api/openapi.yaml)."""

from pydantic import Field

from .base import ApiModel


class HealthResponse(ApiModel):
  """Bridge status snapshot (schema HealthResponse)."""

  xmpp_connected: bool
  omemo_ready: bool
  omemo_enabled: bool
  supported_encryptions: list[str]
  max_upload_bytes: int | None = Field(ge=0)
  capabilities: list[str]
