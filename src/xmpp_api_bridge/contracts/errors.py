"""The standard error envelope (schemas Error and ErrorResponse)."""

from typing import Any

from .base import ApiModel


class Error(ApiModel):
  """Machine-readable failure report (schema Error)."""

  code: str
  message: str
  details: dict[str, Any]


class ErrorResponse(ApiModel):
  """The single error body shape shared by all endpoints (schema ErrorResponse)."""

  error: Error
