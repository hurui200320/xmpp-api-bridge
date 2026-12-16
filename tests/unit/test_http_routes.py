"""Stub route behavior: hardcoded fake responses, auth and request-shape validation."""

import json
import unittest

import httpx
from pydantic import SecretStr

from xmpp_api_bridge.config import HttpConfig
from xmpp_api_bridge.http import create_app

_TOKEN = "route-test-token"
_AUTH_HEADERS = {"Authorization": f"Bearer {_TOKEN}"}
_TEST_CONFIG = HttpConfig(api_token=SecretStr(_TOKEN))


class HttpStubRouteTest(unittest.IsolatedAsyncioTestCase):
  def _client(self) -> httpx.AsyncClient:
    app = create_app(_TEST_CONFIG)
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://bridge.test")

  async def test_get_updates_returns_stub_batch(self) -> None:
    async with self._client() as client:
      response = await client.get(
        "/v1/updates", params={"start": "earliest", "limit": 5, "timeout": 0}, headers=_AUTH_HEADERS
      )
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertEqual(body["cursor_status"], "ok")
    self.assertTrue(body["next_cursor"])
    self.assertFalse(body["has_more"])
    self.assertEqual(body["updates"][0]["type"], "message")
    self.assertEqual(body["updates"][0]["payload"]["segments"][0]["type"], "text")

  async def test_get_updates_rejects_cursor_and_start_together(self) -> None:
    async with self._client() as client:
      response = await client.get(
        "/v1/updates", params={"cursor": "stub-cursor", "start": "latest"}, headers=_AUTH_HEADERS
      )
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_get_updates_rejects_missing_cursor_and_start(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/updates", headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_get_updates_rejects_out_of_range_limit(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/updates", params={"start": "latest", "limit": 0}, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_get_updates_rejects_out_of_range_timeout(self) -> None:
    for out_of_range in (-1, 61):
      async with self._client() as client:
        response = await client.get(
          "/v1/updates", params={"start": "latest", "timeout": out_of_range}, headers=_AUTH_HEADERS
        )
      self.assertEqual(response.status_code, 400)
      self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_get_updates_rejects_unknown_start_value(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/updates", params={"start": "middle"}, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_missing_token_is_unauthorized(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/updates")
    self.assertEqual(response.status_code, 401)
    self.assertEqual(response.json()["error"]["code"], "UNAUTHORIZED")
    # RFC 6750 section 3: the 401 answer carries the authentication challenge.
    self.assertEqual(response.headers["www-authenticate"], "Bearer")

  async def test_wrong_token_is_unauthorized(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/updates", headers={"Authorization": "Bearer wrong-token"})
    self.assertEqual(response.status_code, 401)

  async def test_case_insensitive_scheme_is_accepted(self) -> None:
    # RFC 9110 section 11.2: the auth-scheme token is case-insensitive.
    async with self._client() as client:
      for scheme in ("bearer", "BEARER", "BeArEr"):
        response = await client.get("/v1/rooms", headers={"Authorization": f"{scheme} {_TOKEN}"})
        self.assertEqual(response.status_code, 200, scheme)

  async def test_repeated_spaces_between_scheme_and_token_are_accepted(self) -> None:
    # RFC 9110 section 11.6.1: one or more SP may separate scheme and token.
    async with self._client() as client:
      response = await client.get("/v1/rooms", headers={"Authorization": f"Bearer   {_TOKEN}"})
    self.assertEqual(response.status_code, 200)

  async def test_scheme_without_token_is_unauthorized(self) -> None:
    async with self._client() as client:
      for value in ("Bearer", "Bearer "):
        response = await client.get("/v1/updates", headers={"Authorization": value})
        self.assertEqual(response.status_code, 401)

  async def test_non_ascii_token_is_unauthorized(self) -> None:
    # Header bytes reach the app latin-1-decoded; a non-ASCII credential must
    # answer 401 instead of crashing the comparison into a 500.
    async with self._client() as client:
      response = await client.get("/v1/updates", headers=[(b"authorization", b"Bearer f\xf6\xf6")])
    self.assertEqual(response.status_code, 401)
    self.assertEqual(response.json()["error"]["code"], "UNAUTHORIZED")

  async def test_send_message_returns_stub_response(self) -> None:
    payload = {
      "chat": {"type": "direct", "jid": "stub-peer@example.com"},
      "encryption": ["plaintext"],
      "text": "stub body",
      # Unknown properties are permitted by the contract and must be ignored.
      "totally_unknown": 1,
    }
    async with self._client() as client:
      response = await client.post("/v1/messages", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertTrue(body["sent"])
    self.assertTrue(body["message_id"].startswith("stub-"))
    self.assertEqual(body["results"][0]["mechanism"], "plaintext")
    self.assertEqual(body["warnings"], [])

  async def test_send_message_rejects_duplicate_mechanisms(self) -> None:
    payload = {
      "chat": {"type": "direct", "jid": "stub-peer@example.com"},
      "encryption": ["plaintext", "plaintext"],
      "text": "stub body",
    }
    async with self._client() as client:
      response = await client.post("/v1/messages", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_message_rejects_plaintext_mixed_with_other_mechanisms(self) -> None:
    payload = {
      "chat": {"type": "direct", "jid": "stub-peer@example.com"},
      "encryption": ["plaintext", "eu.siacs.conversations.axolotl"],
      "text": "stub body",
    }
    async with self._client() as client:
      response = await client.post("/v1/messages", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_message_rejects_request_without_content(self) -> None:
    payload = {
      "chat": {"type": "direct", "jid": "stub-peer@example.com"},
      "encryption": ["plaintext"],
    }
    async with self._client() as client:
      response = await client.post("/v1/messages", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_message_rejects_all_null_content_fields(self) -> None:
    # An explicit null counts as absent (schema conventions), so a body whose
    # content fields are all null carries no content and is rejected.
    payload = {
      "chat": {"type": "direct", "jid": "stub-peer@example.com"},
      "encryption": ["plaintext"],
      "text": None,
      "extensions": None,
      "raw_children_xml": None,
    }
    async with self._client() as client:
      response = await client.post("/v1/messages", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_media_returns_stub_response(self) -> None:
    data = {
      "payload": json.dumps(
        {"chat": {"type": "group", "jid": "stub-room@conference.example.com"}, "encryption": ["plaintext"]}
      )
    }
    files = {"file": ("stub.bin", b"stub-bytes", "application/octet-stream")}
    async with self._client() as client:
      response = await client.post("/v1/messages/media", data=data, files=files, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertTrue(body["sent"])
    self.assertTrue(body["url"].startswith("https://"))

  async def test_send_media_rejects_payload_part_with_filename(self) -> None:
    files = {
      "payload": ("payload.json", b"{}", "application/json"),
      "file": ("stub.bin", b"stub-bytes", "application/octet-stream"),
    }
    async with self._client() as client:
      response = await client.post("/v1/messages/media", files=files, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")
    self.assertIn("payload", response.json()["error"]["message"])

  async def test_send_media_rejects_missing_payload_part(self) -> None:
    files = {"file": ("stub.bin", b"stub-bytes", "application/octet-stream")}
    async with self._client() as client:
      response = await client.post("/v1/messages/media", files=files, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_media_rejects_missing_file_part(self) -> None:
    data = {
      "payload": json.dumps(
        {"chat": {"type": "group", "jid": "stub-room@conference.example.com"}, "encryption": ["plaintext"]}
      )
    }
    async with self._client() as client:
      response = await client.post("/v1/messages/media", data=data, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_media_rejects_malformed_payload_json(self) -> None:
    data = {"payload": "{ not json"}
    files = {"file": ("stub.bin", b"stub-bytes", "application/octet-stream")}
    async with self._client() as client:
      response = await client.post("/v1/messages/media", data=data, files=files, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_media_rejects_plaintext_mixed_with_other_mechanisms(self) -> None:
    data = {
      "payload": json.dumps(
        {
          "chat": {"type": "group", "jid": "stub-room@conference.example.com"},
          "encryption": ["plaintext", "eu.siacs.conversations.axolotl"],
        }
      )
    }
    files = {"file": ("stub.bin", b"stub-bytes", "application/octet-stream")}
    async with self._client() as client:
      response = await client.post("/v1/messages/media", data=data, files=files, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_send_endpoints_reject_out_of_bounds_idempotency_key(self) -> None:
    # Schema: the Idempotency-Key header carries minLength 1 / maxLength 255; a
    # violation is a request validation failure and must be a 400 envelope,
    # never FastAPI's default 422.
    text_body = {
      "chat": {"type": "direct", "jid": "stub-peer@example.com"},
      "encryption": ["plaintext"],
      "text": "stub body",
    }
    data = {
      "payload": json.dumps(
        {"chat": {"type": "group", "jid": "stub-room@conference.example.com"}, "encryption": ["plaintext"]}
      )
    }
    files = {"file": ("stub.bin", b"stub-bytes", "application/octet-stream")}
    for key in ("", "x" * 256):
      async with self._client() as client:
        response = await client.post("/v1/messages", json=text_body, headers={**_AUTH_HEADERS, "Idempotency-Key": key})
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")
        response = await client.post(
          "/v1/messages/media", data=data, files=files, headers={**_AUTH_HEADERS, "Idempotency-Key": key}
        )
        self.assertEqual(response.status_code, 400)
        self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_retract_returns_stub_id(self) -> None:
    payload = {"chat": {"type": "direct", "jid": "stub-peer@example.com"}, "target_message_id": "stub-message-0001"}
    async with self._client() as client:
      response = await client.post("/v1/messages/retract", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    self.assertTrue(response.json()["message_id"].startswith("stub-"))

  async def test_react_returns_stub_id(self) -> None:
    payload = {
      "chat": {"type": "direct", "jid": "stub-peer@example.com"},
      "target_message_id": "stub-message-0001",
      "emojis": ["👍"],
    }
    async with self._client() as client:
      response = await client.post("/v1/messages/react", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    self.assertTrue(response.json()["message_id"].startswith("stub-"))

  async def test_download_media_returns_stub_bytes(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/media/stub-media-id", headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.content, b"stub media bytes")
    # The schema documents the response Content-Type as the source file type;
    # pin the stub's constant so a later default change surfaces here.
    self.assertEqual(response.headers["content-type"], "application/octet-stream")
    self.assertTrue(response.headers["content-disposition"].startswith("attachment"))
    self.assertEqual(response.headers["content-length"], str(len(b"stub media bytes")))

  async def test_list_rooms_returns_stub_rooms(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/rooms", headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertEqual(body["rooms"][0]["room_jid"], "stub-room@conference.example.com")
    self.assertFalse(body["rooms"][0]["online"])

  async def test_join_room_echoes_request_as_joined(self) -> None:
    payload = {"room_jid": "stub-room@conference.example.com", "nick": "stub-nick"}
    async with self._client() as client:
      response = await client.post("/v1/rooms/join", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertTrue(body["online"])
    self.assertEqual(body["nick"], "stub-nick")

  async def test_leave_room_returns_204_without_body(self) -> None:
    payload = {"room_jid": "stub-room@conference.example.com"}
    async with self._client() as client:
      response = await client.post("/v1/rooms/leave", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 204)
    self.assertEqual(response.content, b"")

  async def test_subscription_action_returns_204(self) -> None:
    payload = {"jid": "stub-peer@example.com", "action": "approve"}
    async with self._client() as client:
      response = await client.post("/v1/roster/subscription", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 204)

  async def test_raw_stanza_returns_204(self) -> None:
    payload = {
      "xml": '<message xmlns="jabber:client" type="chat" to="stub-peer@example.com"><body>stub</body></message>'
    }
    async with self._client() as client:
      response = await client.post("/v1/xmpp/stanza", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 204)

  async def test_raw_iq_returns_stub_response_xml(self) -> None:
    payload = {
      "xml": '<iq xmlns="jabber:client" type="get" to="stub-peer@example.com"><query xmlns="stub:query"/></iq>'
    }
    async with self._client() as client:
      response = await client.post("/v1/xmpp/iq", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    self.assertIn('type="result"', response.json()["response_xml"])

  async def test_list_omemo_devices_returns_stub_inventory(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/omemo/devices", headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertEqual(len(body["own"]["fingerprint"]), 64)
    self.assertEqual(body["contacts"][0]["devices"][0]["trust_level"], "blindly_trusted")

  async def test_list_omemo_devices_rejects_refresh_without_jid(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/omemo/devices", params={"refresh": "true"}, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 400)
    self.assertEqual(response.json()["error"]["code"], "BAD_REQUEST")

  async def test_trust_normalizes_fingerprint_to_lowercase(self) -> None:
    payload = {"jid": "stub-peer@example.com", "fingerprint": ("DEADBEEF" * 8), "trust_level": "trusted"}
    async with self._client() as client:
      response = await client.put("/v1/omemo/devices/trust", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertEqual(body["fingerprint"], "deadbeef" * 8)
    self.assertEqual(body["trust_level"], "trusted")

  async def test_omemo_action_reset_session_returns_stub_result(self) -> None:
    payload = {"action": "reset_session", "jid": "stub-peer@example.com"}
    async with self._client() as client:
      response = await client.post("/v1/omemo/actions", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.json()["action"], "reset_session")

  async def test_omemo_action_purge_own_devices_returns_stub_result(self) -> None:
    payload = {"action": "purge_own_stale_devices"}
    async with self._client() as client:
      response = await client.post("/v1/omemo/actions", json=payload, headers=_AUTH_HEADERS)
    self.assertEqual(response.status_code, 200)
    self.assertEqual(response.json()["action"], "purge_own_stale_devices")

  async def test_health_is_public_and_returns_stub_status(self) -> None:
    async with self._client() as client:
      response = await client.get("/v1/health")
    self.assertEqual(response.status_code, 200)
    body = response.json()
    self.assertIn("xmpp_connected", body)
    self.assertIn("supported_encryptions", body)
    self.assertIn("capabilities", body)
