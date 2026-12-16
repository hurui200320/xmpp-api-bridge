"""FastAPI application factory.

Stub stage: every route returns hardcoded fake data and no collaborator (XMPP
wrapper, repositories) exists yet. Later stages extend this factory following
the startup order in AGENTS.md (SQLite init, slixmpp connect, uvicorn serve).

Known cosmetic drift of the generated schema at this stage: FastAPI documents
its automatic validation-422 on endpoints whose ``responses`` do not declare a
422 (the send endpoints override it with the business-outcome 422), while the
contract maps validation failures to 400; the contract test only compares
(path, method) sets, so this is accepted for now.
"""

import importlib.metadata

from fastapi import FastAPI

from ..config import HttpConfig
from .errors import register_exception_handlers
from .routes import media, messages, omemo, ops, raw_xmpp, rooms, roster, updates

_APP_TITLE = "xmpp-api-bridge HTTP API"
# The distribution name in pyproject.toml. Its project.version is the single
# home of the version; importlib.metadata reads the copy the installer placed
# into the package metadata, so the file itself is never parsed at runtime
# (wheels do not ship it).
_DISTRIBUTION_NAME = "xmpp-api-bridge"

_ALL_ROUTERS = (
  updates.router,
  messages.router,
  media.router,
  rooms.router,
  roster.router,
  raw_xmpp.router,
  omemo.router,
  ops.router,
)


def create_app(http_config: HttpConfig) -> FastAPI:
  """Build the HTTP API app; the config section feeds authentication only."""
  app = FastAPI(
    title=_APP_TITLE,
    version=importlib.metadata.version(_DISTRIBUTION_NAME),
    # The HTTP surface is exactly the documented contract: FastAPI's generated
    # schema and documentation UIs are disabled, and SDK authors build from
    # docs/api/openapi.yaml (the generated schema drifts from it, e.g. the
    # multipart body of POST /v1/messages/media and validation-422 entries).
    openapi_url=None,
    docs_url=None,
    redoc_url=None,
  )
  app.state.http_config = http_config
  register_exception_handlers(app)
  for router in _ALL_ROUTERS:
    app.include_router(router)
  return app
