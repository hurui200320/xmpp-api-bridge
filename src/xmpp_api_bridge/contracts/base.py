"""Base class for the shared API contract models.

All request and response bodies mirror docs/api/openapi.yaml, which is the
single source of truth for shape and constraints. Models are frozen value
objects; unknown JSON properties are ignored because the contract does not
set ``additionalProperties: false``. The package is neutral so the XMPP
wrapper can exchange contract value objects without importing the HTTP layer.
"""

from pydantic import BaseModel, ConfigDict


class ApiModel(BaseModel):
  """Frozen pydantic model shared by every API request and response type."""

  model_config = ConfigDict(frozen=True)
