"""Contract gates for the HTTP API (see AGENTS.md).

Covers the (path, method) alignment between the FastAPI app and
docs/api/openapi.yaml in both directions, the static auth-coverage assertion
(every route except ``GET /v1/health`` carries the auth dependency), and the
validation-envelope rule (framework-level validation failures are answered
with 400 BAD_REQUEST, never 422).
"""

import datetime
import functools
import json
import tomllib
import unittest
from pathlib import Path
from typing import Any, cast

import httpx
import yaml
from fastapi import Request
from fastapi.routing import APIRoute
from pydantic import SecretStr
from starlette import routing as starlette_routing
from starlette.exceptions import HTTPException as StarletteHTTPException

from xmpp_api_bridge.config import HttpConfig
from xmpp_api_bridge.http import create_app
from xmpp_api_bridge.http.auth import require_auth
from xmpp_api_bridge.http.errors import ApiError, handle_api_error, handle_http_exception, handle_unexpected_error

_SCHEMA_PATH = Path(__file__).resolve().parents[2] / "docs" / "api" / "openapi.yaml"
_PYPROJECT_PATH = Path(__file__).resolve().parents[2] / "pyproject.toml"
_HTTP_METHODS = frozenset({"get", "put", "post", "delete", "options", "head", "patch", "trace"})
_TEST_CONFIG = HttpConfig(api_token=SecretStr("contract-token"))


# The schema file never changes during a test run; caching keeps the five
# assertions that read it from re-parsing the full YAML every time.
@functools.cache
def _load_schema() -> dict[str, Any]:
  with _SCHEMA_PATH.open(encoding="utf-8") as schema_file:
    return cast("dict[str, Any]", yaml.safe_load(schema_file))


@functools.cache
def _load_schema_operations() -> set[tuple[str, str]]:
  schema = _load_schema()
  operations: set[tuple[str, str]] = set()
  for path, path_item in schema["paths"].items():
    for method in path_item:
      if method in _HTTP_METHODS:
        operations.add((path, method.upper()))
  return operations


@functools.cache
def _implemented_operations() -> set[tuple[str, str]]:
  generated = create_app(_TEST_CONFIG).openapi()
  operations: set[tuple[str, str]] = set()
  for path, path_item in generated["paths"].items():
    for method in path_item:
      if method in _HTTP_METHODS:
        operations.add((path, method.upper()))
  return operations


class ContractAlignmentTest(unittest.TestCase):
  def test_every_documented_route_is_implemented(self) -> None:
    missing = _load_schema_operations() - _implemented_operations()
    self.assertEqual(missing, set(), f"documented but not implemented: {sorted(missing)}")

  def test_no_undocumented_route_is_implemented(self) -> None:
    extra = _implemented_operations() - _load_schema_operations()
    self.assertEqual(extra, set(), f"implemented but not documented: {sorted(extra)}")

  def test_no_framework_docs_routes_are_exposed(self) -> None:
    # create_app disables FastAPI's generated-document and documentation-UI
    # routes so the HTTP surface is exactly the documented contract; SDK
    # authors build from docs/api/openapi.yaml.
    # APIRoute subclasses starlette Route, so plain routes, API routes and
    # mounts all carry `.path`; only the unused WebSocketRoute/Host variants
    # are filtered out.
    paths = {
      route.path
      for route in create_app(_TEST_CONFIG).routes
      if isinstance(route, (starlette_routing.Route, starlette_routing.Mount))
    }
    for framework_path in ("/openapi.json", "/docs", "/redoc", "/docs/oauth2-redirect"):
      self.assertNotIn(framework_path, paths)

  def test_openapi_version_matches_pyproject(self) -> None:
    # pyproject.toml is the single home of the version; the app reads the
    # installed package metadata that the build derives from it.
    with _PYPROJECT_PATH.open("rb") as pyproject_file:
      pyproject = tomllib.load(pyproject_file)
    version = create_app(_TEST_CONFIG).openapi()["info"]["version"]
    self.assertEqual(version, pyproject["project"]["version"])

  def test_schema_version_matches_pyproject(self) -> None:
    # The published contract carries its own copy of the version; this gate
    # keeps docs/api/openapi.yaml in sync with pyproject.toml.
    with _PYPROJECT_PATH.open("rb") as pyproject_file:
      pyproject = tomllib.load(pyproject_file)
    self.assertEqual(_load_schema()["info"]["version"], pyproject["project"]["version"])

  def test_every_route_except_health_requires_auth(self) -> None:
    app = create_app(_TEST_CONFIG)
    for route in app.routes:
      if not isinstance(route, APIRoute):
        continue
      has_auth = any(dependant.call is require_auth for dependant in route.dependant.dependencies)
      if route.path == "/v1/health":
        self.assertFalse(has_auth, f"{route.path} must stay public")
      else:
        self.assertTrue(has_auth, f"{route.path} is missing the auth dependency")

  def test_openapi_declares_bearer_auth_like_the_contract(self) -> None:
    # docs/api/openapi.yaml declares the bearerAuth scheme and a security
    # requirement on every operation except GET /v1/health (security: []).
    generated = create_app(_TEST_CONFIG).openapi()
    scheme = generated["components"]["securitySchemes"]["bearerAuth"]
    self.assertEqual(scheme["type"], "http")
    self.assertEqual(scheme["scheme"], "bearer")
    for path, path_item in generated["paths"].items():
      for method in path_item:
        if method not in _HTTP_METHODS:
          continue
        operation = path_item[method]
        if path == "/v1/health":
          self.assertNotIn("security", operation, f"{method.upper()} {path} must stay public")
        else:
          self.assertEqual(operation.get("security"), [{"bearerAuth": []}], f"{method.upper()} {path}")


class RoutingErrorEnvelopeTest(unittest.IsolatedAsyncioTestCase):
  """Routing-level failures (unknown path, wrong method) also use the envelope."""

  def _client(self) -> httpx.AsyncClient:
    app = create_app(_TEST_CONFIG)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://bridge.test")

  async def test_unknown_path_returns_envelope_404(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/nope", headers={"Authorization": "Bearer contract-token"})
    self.assertEqual(response.status_code, 404)
    error = response.json()["error"]
    self.assertEqual(error["code"], "NOT_FOUND")

  async def test_wrong_method_returns_envelope_405(self) -> None:
    async with self._client() as client:
      response = await client.post("/v1/updates", headers={"Authorization": "Bearer contract-token"})
    self.assertEqual(response.status_code, 405)
    error = response.json()["error"]
    self.assertEqual(error["code"], "METHOD_NOT_ALLOWED")


class ValidationEnvelopeTest(unittest.IsolatedAsyncioTestCase):
  async def test_malformed_json_body_is_answered_with_400_envelope(self) -> None:
    app = create_app(_TEST_CONFIG)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://bridge.test") as client:
      response = await client.post(
        "/v1/messages",
        content="{ not json",
        headers={"Authorization": "Bearer contract-token", "Content-Type": "application/json"},
      )
    self.assertEqual(response.status_code, 400)
    self.assertNotEqual(response.status_code, 422)
    error = response.json()["error"]
    self.assertEqual(error["code"], "BAD_REQUEST")
    self.assertIn("errors", error["details"])


class ApiErrorEnvelopeTest(unittest.IsolatedAsyncioTestCase):
  """An ApiError keeps its status and code even when details need JSON conversion."""

  async def test_non_json_details_are_converted_not_swallowed(self) -> None:
    request = Request({"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b""})
    response = await handle_api_error(
      request,
      ApiError(
        status_code=409,
        code="MUC_NOT_JOINED",
        message="not joined",
        details={"at": datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC), "raw": b"cond"},
      ),
    )
    self.assertEqual(response.status_code, 409)
    body = json.loads(bytes(response.body))
    self.assertEqual(body["error"]["code"], "MUC_NOT_JOINED")
    self.assertEqual(body["error"]["details"]["at"], "2026-01-01T00:00:00Z")
    self.assertEqual(body["error"]["details"]["raw"], "cond")


class UnexpectedErrorHandlerTest(unittest.IsolatedAsyncioTestCase):
  async def test_unexpected_failure_is_answered_with_500_envelope(self) -> None:
    request = Request({"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b""})
    response = await handle_unexpected_error(request, RuntimeError("boom"))
    self.assertEqual(response.status_code, 500)
    error = json.loads(bytes(response.body))["error"]
    self.assertEqual(error["code"], "INTERNAL")


class HttpExceptionDetailCoercionTest(unittest.IsolatedAsyncioTestCase):
  """A non-string HTTPException detail must not break envelope production."""

  async def test_non_string_detail_is_coerced_into_the_message(self) -> None:
    request = Request({"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b""})
    # Starlette annotates detail as str | None, but any value flows through at
    # runtime; the str() coercion in the handler exists for exactly this case.
    response = await handle_http_exception(
      request, StarletteHTTPException(status_code=404, detail=cast("Any", {"gone": True}))
    )
    self.assertEqual(response.status_code, 404)
    body = json.loads(bytes(response.body))
    self.assertEqual(body["error"]["code"], "NOT_FOUND")
    self.assertIn("gone", body["error"]["message"])


class HttpErrorCodeFallbackTest(unittest.IsolatedAsyncioTestCase):
  """Routing statuses without a dedicated code fall back by status range."""

  async def test_unmapped_status_codes_fall_back_by_range(self) -> None:
    request = Request({"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b""})
    response = await handle_http_exception(request, StarletteHTTPException(status_code=429))
    self.assertEqual(response.status_code, 429)
    self.assertEqual(json.loads(bytes(response.body))["error"]["code"], "BAD_REQUEST")
    response = await handle_http_exception(request, StarletteHTTPException(status_code=503))
    self.assertEqual(json.loads(bytes(response.body))["error"]["code"], "INTERNAL")
