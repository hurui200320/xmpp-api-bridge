"""Bearer-token authentication for the HTTP API (security scheme bearerAuth)."""

import secrets
from typing import Annotated, cast

from fastapi import Request, Security
from fastapi.openapi.models import HTTPBearer as HTTPBearerScheme
from fastapi.security.base import SecurityBase

from ..config import HttpConfig
from .errors import ApiError

_UNAUTHORIZED_MESSAGE = "missing, malformed or wrong bearer token"
# RFC 9110 section 11.2: the auth-scheme token is case-insensitive.
_BEARER_SCHEME = "bearer"
# RFC 6750 section 3: a 401 answer carries the challenge for the used scheme.
_WWW_AUTHENTICATE = {"WWW-Authenticate": "Bearer"}


class _BearerTokenHeader(SecurityBase):
  """OpenAPI declaration of ``bearerAuth`` plus raw Authorization-header extraction.

  Subclassing SecurityBase makes the generated OpenAPI carry the scheme exactly
  as docs/api/openapi.yaml declares it (components.securitySchemes.bearerAuth)
  and marks every route using this dependency with ``security``; the token
  comparison itself stays in require_auth.
  """

  def __init__(self) -> None:
    self.model = HTTPBearerScheme(
      description="Static API token configured on the bridge (`Authorization: Bearer <token>`)."
    )
    self.scheme_name = "bearerAuth"

  def __call__(self, request: Request) -> str | None:
    return request.headers.get("Authorization")


_BEARER_TOKEN_HEADER = _BearerTokenHeader()


def _extract_bearer_token(authorization: str | None) -> str | None:
  """Token of an ``Authorization`` header using the bearer scheme, else None.

  RFC 9110 section 11.2 makes the auth-scheme case-insensitive and section
  11.6.1 allows one or more SP between the scheme and the token; both are
  accepted. Whitespace inside the token itself stays malformed (token68
  cannot contain spaces) and fails the comparison below.
  """
  if authorization is None:
    return None
  scheme, separator, token = authorization.partition(" ")
  if scheme.lower() != _BEARER_SCHEME or not separator:
    return None
  return token.lstrip(" ") or None


def require_auth(request: Request, authorization: Annotated[str | None, Security(_BEARER_TOKEN_HEADER)]) -> None:
  """FastAPI dependency attached to every route except ``GET /v1/health``."""
  config = cast("HttpConfig", request.scope["app"].state.http_config)
  # Starlette decodes header bytes as latin-1; re-encoding with latin-1 recovers
  # the raw wire bytes. Comparing bytes keeps compare_digest well-defined: on str
  # it raises for non-ASCII, which would turn a malformed credential into a 500.
  # The configured token is ASCII-only (HttpConfig.api_token), so any credential
  # carrying non-ASCII bytes simply fails the comparison below.
  expected = config.api_token.get_secret_value().encode("ascii")
  token = _extract_bearer_token(authorization)
  if token is None or not secrets.compare_digest(token.encode("latin-1"), expected):
    raise ApiError(status_code=401, code="UNAUTHORIZED", message=_UNAUTHORIZED_MESSAGE, headers=_WWW_AUTHENTICATE)
