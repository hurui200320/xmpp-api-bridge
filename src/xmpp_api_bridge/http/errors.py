"""Standard error envelope production plus the shared OpenAPI error-response metadata.

Every failure surfaces as ``{"error": {"code", "message", "details"}}``
(docs/api/openapi.yaml, schema ErrorResponse). Framework-level request
validation failures are answered with ``400 BAD_REQUEST``, never FastAPI's
default 422 (see AGENTS.md, HTTP layer). Routing-level failures that never
reach a route (unknown path, wrong method) also use the envelope; their codes
are not in the schema's per-path responses because those situations are
outside the documented contract (the schema allows new codes at any time).

The ``RESPONSES_*`` constants mirror the shared response entries of
docs/api/openapi.yaml (``components.responses`` plus the per-path error
entries); the schema stays the source of truth for the prose. Route modules
combine them with ``|`` and pass the result as ``responses=``.
"""

from collections.abc import Mapping
from typing import Any, cast

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.types import ExceptionHandler

from ..contracts import Error, ErrorResponse


class ApiError(Exception):
  """A failure that maps directly onto the standard error envelope.

  The one exception is the business 422 of the send endpoints: per the schema
  conventions it carries a SendMessageResponse / MediaSendResponse body with
  ``sent: false`` (see the ``_RESPONSE_422_*`` metadata in routes/messages.py),
  so that outcome must be returned as a typed response and never raised as an
  ApiError.
  """

  def __init__(
    self,
    *,
    status_code: int,
    code: str,
    message: str,
    details: dict[str, Any] | None = None,
    headers: Mapping[str, str] | None = None,
  ) -> None:
    super().__init__(message)
    self.status_code = status_code
    self.code = code
    self.message = message
    self.details: dict[str, Any] = details if details is not None else {}
    self.headers: Mapping[str, str] = headers if headers is not None else {}


RESPONSES_BAD_REQUEST: dict[int | str, dict[str, Any]] = {
  400: {"model": ErrorResponse, "description": "Malformed request."}
}
RESPONSES_UNAUTHORIZED: dict[int | str, dict[str, Any]] = {
  401: {"model": ErrorResponse, "description": "Missing, malformed or wrong bearer token."}
}
RESPONSES_NOT_FOUND: dict[int | str, dict[str, Any]] = {
  404: {"model": ErrorResponse, "description": "Unknown or expired reference."}
}
RESPONSES_CONFLICT: dict[int | str, dict[str, Any]] = {
  409: {"model": ErrorResponse, "description": "The target MUC room has not been joined."}
}
RESPONSES_TOO_LARGE: dict[int | str, dict[str, Any]] = {
  413: {"model": ErrorResponse, "description": "Payload exceeds the configured size limit."}
}
RESPONSES_INTERNAL: dict[int | str, dict[str, Any]] = {
  500: {"model": ErrorResponse, "description": "Unexpected bridge-side failure (INTERNAL)."}
}
RESPONSES_UPSTREAM: dict[int | str, dict[str, Any]] = {
  502: {
    "model": ErrorResponse,
    "description": "The XMPP server or an upstream service rejected or failed the operation.",
  }
}
RESPONSES_UNAVAILABLE: dict[int | str, dict[str, Any]] = {
  503: {
    "model": ErrorResponse,
    "description": "No usable XMPP session, or the OMEMO plugin is not ready or disabled.",
  }
}
RESPONSES_IQ_TIMEOUT: dict[int | str, dict[str, Any]] = {
  504: {"model": ErrorResponse, "description": "No response arrived within the timeout (IQ_TIMEOUT)."}
}

# Codes for routing-level HTTPExceptions (unknown path, wrong method, ...).
# NOT_FOUND and METHOD_NOT_ALLOWED sit outside the schema's documented code
# list, which is fine for situations outside the documented contract (the
# schema's Error.code allows new codes at any time).
_HTTP_ERROR_CODES: dict[int, str] = {
  400: "BAD_REQUEST",
  401: "UNAUTHORIZED",
  403: "FORBIDDEN",
  404: "NOT_FOUND",
  405: "METHOD_NOT_ALLOWED",
}


def _http_error_code(status_code: int) -> str:
  """Map a routing-level status onto an error-envelope code."""
  if code := _HTTP_ERROR_CODES.get(status_code):
    return code
  # The bridge never raises a routing-level 5xx itself, so unlisted 5xx (e.g.
  # an edge proxy answering 503) keep the generic INTERNAL code for now; give
  # them XMPP-specific codes when the first real raiser appears.
  return "INTERNAL" if status_code >= 500 else "BAD_REQUEST"


def _envelope_response(error: Error, status_code: int, headers: Mapping[str, str] | None = None) -> JSONResponse:
  # mode="json" keeps envelope production total when a handler embeds values
  # like datetime or bytes into details; python mode would crash JSONResponse
  # and silently replace the intended status and code with a 500 INTERNAL.
  return JSONResponse(
    status_code=status_code, content=ErrorResponse(error=error).model_dump(mode="json"), headers=headers
  )


def validation_error_details(exc: RequestValidationError | ValidationError) -> dict[str, Any]:
  """JSON-safe ``details`` payload listing where request validation failed."""
  return {
    "errors": [{"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]} for error in exc.errors()],
  }


async def handle_api_error(request: Request, exc: ApiError) -> JSONResponse:
  """Answer an ApiError with its own status code and envelope."""
  return _envelope_response(
    Error(code=exc.code, message=exc.message, details=exc.details), exc.status_code, exc.headers
  )


async def handle_request_validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
  """Map framework-level validation failures onto the 400 BAD_REQUEST envelope."""
  error = Error(code="BAD_REQUEST", message="request validation failed", details=validation_error_details(exc))
  return _envelope_response(error, 400)


async def handle_http_exception(request: Request, exc: StarletteHTTPException) -> JSONResponse:
  """Map routing-level failures (unknown path, wrong method) onto the envelope.

  Registering for Starlette's HTTPException also covers ``fastapi.HTTPException``
  (a subclass), so no handler can bypass the envelope.
  """
  # The detail is typed Any; coercing keeps envelope production total when a
  # route raises a non-string detail (otherwise validation of the envelope
  # model would fail inside this handler and lose the intended status/code).
  return _envelope_response(
    Error(code=_http_error_code(exc.status_code), message=str(exc.detail), details={}), exc.status_code, exc.headers
  )


async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
  """Map any unhandled failure onto the 500 INTERNAL envelope.

  Logging is delegated to the server: Starlette's ServerErrorMiddleware re-raises
  the exception after this handler, so uvicorn records the traceback; embedded
  ASGI callers (e.g. test transports) stay silent instead.
  """
  return _envelope_response(Error(code="INTERNAL", message="unexpected bridge failure", details={}), 500)


def register_exception_handlers(app: FastAPI) -> None:
  # FastAPI only ever invokes a handler with the exception class it was
  # registered for, so the narrower parameter types of the module-level
  # handlers are sound; the declared protocol wants the broad Exception.
  app.add_exception_handler(ApiError, cast("ExceptionHandler", handle_api_error))
  app.add_exception_handler(RequestValidationError, cast("ExceptionHandler", handle_request_validation_error))
  app.add_exception_handler(StarletteHTTPException, cast("ExceptionHandler", handle_http_exception))
  app.add_exception_handler(Exception, cast("ExceptionHandler", handle_unexpected_error))
