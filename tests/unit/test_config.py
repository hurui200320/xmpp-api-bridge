"""Unit tests for the configuration boundary (src/xmpp_api_bridge/config.py).

Every test is hermetic: the loader receives an explicit environment mapping, and TOML files are written into the
test's own temporary directory, so neither the real environment nor a shared filesystem path can influence a
result. The ``os.environ`` default path is exercised once through ``mock.patch.dict`` (an allowed seam per
AGENTS.md, "Mock hygiene"). Assertions on failure messages double as leak checks: secret values must never
appear in parser output.
"""

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pydantic import SecretStr, ValidationError

from xmpp_api_bridge.config import (
  BridgeConfig,
  ConfigurationError,
  DiscoConfig,
  InitialPresenceMode,
  KeepaliveConfig,
  SaslMechanism,
  StorageConfig,
  TlsMode,
  XmppConfig,
  load_config,
)

_MINIMAL_TOML = """\
bridge_id = "bridge-1"
initial_presence_mode = "BRIDGE"

[xmpp]
jid = "bot@example.com"
password = "${XAB_TEST_PASSWORD}"

[nats]
servers = ["nats://127.0.0.1:4222"]
expected_stream = "XMPP_EVENTS"

[storage]
state_dir = "/var/lib/xmpp-api-bridge/state"

[probe]
listen_address = "127.0.0.1"
listen_port = 8080
"""

_FULL_TOML = """\
bridge_id = "bridge-1"
initial_presence_mode = "CLIENT"

[xmpp]
jid = "bot@example.com/bridge"
password = "${XAB_TEST_PASSWORD}"
tls_mode = "DIRECT_TLS"

[xmpp.keepalive]
enabled = false
interval_seconds = 120.0
timeout_seconds = 10.0

[nats]
servers = ["nats://127.0.0.1:4222", "${XAB_TEST_SERVER}"]
user = "bridge"
password = "${XAB_TEST_NATS_PASSWORD}"
expected_stream = "XMPP_EVENTS"

[storage]
state_dir = "/var/lib/xmpp-api-bridge/state"

[probe]
listen_address = "127.0.0.1"
listen_port = "${XAB_TEST_PORT}"
max_request_bytes = 4096
max_header_count = 32
read_timeout_seconds = 2.5
max_pending_connections = 16

[publication]
max_attempts = 3
timeout_seconds = 1.5

[xml.inbound]
max_stanza_bytes = 1024
max_depth = 8
max_attributes = 16
max_extensions = 16

[xml.outbound]
max_request_bytes = 2048
max_xml_bytes = 1024
max_depth = 8
max_attributes = 16
max_extensions = 16
"""

_FULL_ENV = {
  "XAB_TEST_PASSWORD": "xmpp-secret",
  "XAB_TEST_SERVER": "tls://nats2.example.test:4222",
  "XAB_TEST_NATS_PASSWORD": "nats-secret",
  "XAB_TEST_PORT": "8080",
}

_SECRET_MARKERS = ("xmpp-secret", "nats-secret")
# Parser messages must not echo any substituted environment value; repr only masks the secret-bearing fields.
_ENV_VALUE_MARKERS = (*_SECRET_MARKERS, "tls://nats2.example.test:4222")


class ConfigTestCase(unittest.TestCase):
  """Shared fixture: one temporary directory per test plus TOML/environment helpers."""

  def setUp(self) -> None:
    self._temporary = tempfile.TemporaryDirectory()
    self.addCleanup(self._temporary.cleanup)

  def write_config(self, text: str) -> dict[str, str]:
    """Write a configuration file into this test's temporary directory and return a matching environment."""
    path = Path(self._temporary.name) / "config.toml"
    path.write_text(text, encoding="utf-8")
    return {"XAB_CONFIG": str(path), **_FULL_ENV}

  def load_failure(self, environ: dict[str, str]) -> str:
    """Load a configuration that must fail and return the ConfigurationError message."""
    with self.assertRaises(ConfigurationError) as caught:
      load_config(environ)
    return str(caught.exception)


class ValidConfigTest(ConfigTestCase):
  def test_full_config_parses_every_section(self) -> None:
    config = load_config(self.write_config(_FULL_TOML))
    self.assertIsInstance(config, BridgeConfig)
    self.assertEqual(config.bridge_id, "bridge-1")
    self.assertIs(config.initial_presence_mode, InitialPresenceMode.CLIENT)
    self.assertEqual(config.xmpp.jid, "bot@example.com/bridge")
    self.assertIsInstance(config.xmpp.password, SecretStr)
    self.assertEqual(config.xmpp.password.get_secret_value(), "xmpp-secret")
    self.assertIs(config.xmpp.tls_mode, TlsMode.DIRECT_TLS)
    self.assertEqual(
      config.xmpp.keepalive, KeepaliveConfig(enabled=False, interval_seconds=120.0, timeout_seconds=10.0)
    )
    self.assertEqual(config.nats.servers, ("nats://127.0.0.1:4222", "tls://nats2.example.test:4222"))
    self.assertEqual(config.nats.user, "bridge")
    nats_password = config.nats.password
    assert nats_password is not None  # narrows the optional field for the secret-value assertion below
    self.assertEqual(nats_password.get_secret_value(), "nats-secret")
    self.assertEqual(config.nats.expected_stream, "XMPP_EVENTS")
    self.assertEqual(config.storage.state_dir, "/var/lib/xmpp-api-bridge/state")
    self.assertEqual(config.probe.listen_address, "127.0.0.1")
    self.assertEqual(config.probe.listen_port, 8080)
    self.assertEqual(config.probe.max_request_bytes, 4096)
    self.assertEqual(config.probe.max_header_count, 32)
    self.assertEqual(config.probe.read_timeout_seconds, 2.5)
    self.assertEqual(config.probe.max_pending_connections, 16)
    self.assertEqual(config.publication.max_attempts, 3)
    self.assertEqual(config.publication.timeout_seconds, 1.5)
    self.assertEqual(config.xml.inbound.max_stanza_bytes, 1024)
    self.assertEqual(config.xml.inbound.max_depth, 8)
    self.assertEqual(config.xml.outbound.max_request_bytes, 2048)
    self.assertEqual(config.xml.outbound.max_xml_bytes, 1024)

  def test_minimal_config_applies_documented_defaults(self) -> None:
    config = load_config(self.write_config(_MINIMAL_TOML))
    self.assertIs(config.initial_presence_mode, InitialPresenceMode.BRIDGE)
    self.assertIs(config.xmpp.tls_mode, TlsMode.STARTTLS)
    self.assertIsNone(config.xmpp.resource)
    self.assertIsNone(config.xmpp.tls_ca_file)
    self.assertIsNone(config.xmpp.host)
    self.assertIsNone(config.xmpp.port)
    self.assertIsNone(config.xmpp.sasl_mechanism)
    self.assertEqual(config.xmpp.keepalive, KeepaliveConfig())
    self.assertEqual(config.probe.max_request_bytes, 8192)
    self.assertEqual(config.probe.max_header_count, 64)
    self.assertEqual(config.probe.read_timeout_seconds, 5.0)
    self.assertEqual(config.probe.max_pending_connections, 64)
    self.assertEqual(config.publication.max_attempts, 10)
    self.assertEqual(config.publication.timeout_seconds, 5.0)
    self.assertEqual(config.xml.inbound.max_stanza_bytes, 262_144)
    self.assertEqual(config.xml.inbound.max_depth, 32)
    self.assertEqual(config.xml.inbound.max_attributes, 128)
    self.assertEqual(config.xml.inbound.max_extensions, 128)
    self.assertEqual(config.xml.outbound.max_request_bytes, 524_288)
    self.assertEqual(config.xml.outbound.max_xml_bytes, 262_144)


class XabConfigHandlingTest(ConfigTestCase):
  def test_unset_variable_fails(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    del environ["XAB_CONFIG"]
    self.assertIn("XAB_CONFIG", self.load_failure(environ))

  def test_empty_variable_fails(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    environ["XAB_CONFIG"] = ""
    self.assertIn("XAB_CONFIG", self.load_failure(environ))

  def test_missing_file_fails(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    absent = str(Path(self._temporary.name) / "absent.toml")
    environ["XAB_CONFIG"] = absent
    message = self.load_failure(environ)
    self.assertIn("not found", message)
    self.assertIn(absent, message)

  def test_directory_path_fails(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    environ["XAB_CONFIG"] = self._temporary.name
    self.assertIn("Is a directory", self.load_failure(environ))

  def test_nul_byte_path_fails_as_configuration_error(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    environ["XAB_CONFIG"] = f"{environ['XAB_CONFIG']}\0suffix"
    self.assertIn("path is not usable", self.load_failure(environ))

  def test_invalid_toml_fails_without_echoing_content(self) -> None:
    message = self.load_failure(self.write_config('bridge_id = "unclosed'))
    self.assertIn("not valid TOML", message)
    self.assertNotIn("unclosed", message)

  def test_non_utf8_file_fails(self) -> None:
    path = Path(self._temporary.name) / "config.toml"
    path.write_bytes(b'bridge_id = "\xff\xfe"\n')
    message = self.load_failure({"XAB_CONFIG": str(path), **_FULL_ENV})
    self.assertIn("not valid UTF-8", message)


class MalformedValuesTest(ConfigTestCase):
  def assert_rejected(self, old: str, new: str, needle: str) -> None:
    message = self.load_failure(self.write_config(_MINIMAL_TOML.replace(old, new)))
    self.assertIn(needle, message)

  def test_jid_rejects_nul_bytes(self) -> None:
    # The only jid check at configuration load: hygiene, not grammar (module docstring, "Validation layering").
    self.assert_rejected('jid = "bot@example.com"', 'jid = "a\\u0000b@example.com"', "must not contain NUL bytes")

  def test_xmpp_password_rejects_nul_bytes(self) -> None:
    # SASLprep refuses NUL in credentials, so slixmpp would disconnect silently on such a value
    # (docs/99-TODO.md); rejecting it at load keeps the failure typed and actionable.
    self.assert_rejected('password = "${XAB_TEST_PASSWORD}"', 'password = "a\\u0000b"', "must not contain NUL bytes")

  def test_expected_stream_charset(self) -> None:
    self.assert_rejected(
      'expected_stream = "XMPP_EVENTS"',
      'expected_stream = "E.V"',
      "expected_stream must match",
    )

  def test_empty_server_list(self) -> None:
    self.assert_rejected('servers = ["nats://127.0.0.1:4222"]', "servers = []", "at least one")

  def test_server_url_with_whitespace(self) -> None:
    self.assert_rejected(
      'servers = ["nats://127.0.0.1:4222"]',
      'servers = ["nats://my host"]',
      "must not contain whitespace",
    )

  def test_server_url_rejects_nul_bytes(self) -> None:
    # Uniform NUL-byte hygiene (module docstring); the message omits the URL because a NUL would
    # render into the redacted host text.
    self.assert_rejected(
      'servers = ["nats://127.0.0.1:4222"]',
      'servers = ["nats://a\\u0000b:4222"]',
      "must not contain NUL bytes",
    )

  def test_nats_credentials_reject_nul_bytes(self) -> None:
    # Uniform NUL-byte hygiene (module docstring): a NUL is never meaningful in a credential.
    for field in ("user", "password", "token"):
      with self.subTest(field=field):
        self.assert_rejected(
          'expected_stream = "XMPP_EVENTS"',
          f'expected_stream = "XMPP_EVENTS"\n{field} = "a\\u0000b"',
          "must not contain NUL bytes",
        )

  def test_server_url_with_unknown_scheme(self) -> None:
    self.assert_rejected(
      'servers = ["nats://127.0.0.1:4222"]',
      'servers = ["http://host:4222"]',
      "must use nats:// or tls://",
    )

  def test_server_url_without_host(self) -> None:
    self.assert_rejected(
      'servers = ["nats://127.0.0.1:4222"]',
      'servers = ["nats://"]',
      "must use nats:// or tls://",
    )

  def test_server_url_with_invalid_port(self) -> None:
    self.assert_rejected(
      'servers = ["nats://127.0.0.1:4222"]',
      'servers = ["nats://host:99999"]',
      "invalid port",
    )

  def test_server_url_error_redacts_embedded_credentials(self) -> None:
    message = self.load_failure(
      self.write_config(_MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["http://u:p@host"]'))
    )
    self.assertIn("must use nats:// or tls://", message)
    self.assertIn("http://host", message)
    self.assertNotIn("u:p", message)

  def test_server_url_with_query_or_fragment(self) -> None:
    for url in ("nats://host?token=sekret", "nats://host#fragment"):
      with self.subTest(url=url):
        self.assert_rejected('servers = ["nats://127.0.0.1:4222"]', f'servers = ["{url}"]', "query or fragment")

  def test_server_url_query_rejection_redacts_url(self) -> None:
    toml = _MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats://host?password=sekret"]')
    message = self.load_failure(self.write_config(toml))
    self.assertIn("must not contain a query or fragment", message)
    self.assertIn("nats://host", message)
    self.assertNotIn("sekret", message)

  def test_server_url_error_masks_query_content(self) -> None:
    toml = _MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats://my host?password=sekret"]')
    message = self.load_failure(self.write_config(toml))
    self.assertIn("must not contain whitespace", message)
    self.assertNotIn("sekret", message)

  def test_server_url_error_redacts_userinfo_containing_slash(self) -> None:
    message = self.load_failure(
      self.write_config(
        _MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats://u:p/ass@host:99999"]')
      )
    )
    self.assertIn("invalid port", message)
    self.assertNotIn("p/ass", message)

  def test_server_url_error_redacts_password_containing_at(self) -> None:
    message = self.load_failure(
      self.write_config(
        _MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats://u:p@ss@host:99999"]')
      )
    )
    self.assertIn("invalid port", message)
    self.assertIn("nats://host:<invalid>", message)
    self.assertNotIn("p@ss", message)

  def test_server_url_error_brackets_ipv6_host(self) -> None:
    message = self.load_failure(
      self.write_config(
        _MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats://[::1]:99999"]')
      )
    )
    self.assertIn("invalid port", message)
    self.assertIn("nats://[::1]:<invalid>", message)

  def test_server_url_with_unbalanced_bracket_fails_actionably(self) -> None:
    message = self.load_failure(
      self.write_config(_MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats://[::1"]'))
    )
    self.assertIn("cannot be parsed", message)
    self.assertIn("nats://<unparseable>", message)
    self.assertNotIn("[::1", message)

  def test_server_url_error_withholds_non_scheme_prefix(self) -> None:
    message = self.load_failure(
      self.write_config(_MINIMAL_TOML.replace('servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats sec://x"]'))
    )
    self.assertIn("must not contain whitespace", message)
    self.assertIn("<server URL withheld>", message)

  def test_nats_password_without_user(self) -> None:
    message = self.load_failure(
      self.write_config(
        _MINIMAL_TOML.replace(
          'expected_stream = "XMPP_EVENTS"',
          'expected_stream = "XMPP_EVENTS"\npassword = "${XAB_TEST_NATS_PASSWORD}"',
        )
      )
    )
    self.assertIn("password requires user", message)

  def test_nats_token_with_user(self) -> None:
    message = self.load_failure(
      self.write_config(_MINIMAL_TOML.replace("[storage]", 'user = "bridge"\ntoken = "t"\n[storage]'))
    )
    self.assertIn("excludes", message)

  def test_empty_password_reference(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    environ["XAB_TEST_PASSWORD"] = ""
    message = self.load_failure(environ)
    self.assertIn("xmpp.password", message)

  def test_state_dir_must_be_absolute(self) -> None:
    self.assert_rejected(
      'state_dir = "/var/lib/xmpp-api-bridge/state"',
      'state_dir = "relative/state"',
      "absolute",
    )

  def test_state_dir_must_not_be_empty(self) -> None:
    self.assert_rejected('state_dir = "/var/lib/xmpp-api-bridge/state"', 'state_dir = ""', "must not be empty")

  def test_listen_address_rejects_hostnames(self) -> None:
    self.assert_rejected('listen_address = "127.0.0.1"', 'listen_address = "localhost"', "IP address literal")

  def test_invalid_initial_presence_mode(self) -> None:
    self.assert_rejected(
      'initial_presence_mode = "BRIDGE"',
      'initial_presence_mode = "SOMETIMES"',
      "initial_presence_mode",
    )

  def test_tls_mode_rejects_unknown_value(self) -> None:
    self.assert_rejected(
      'jid = "bot@example.com"',
      'jid = "bot@example.com"\ntls_mode = "PLAINTEXT"',
      "tls_mode",
    )

  def test_unknown_top_level_key_fails(self) -> None:
    self.assert_rejected('bridge_id = "bridge-1"', 'bridge_id = "bridge-1"\nunknown_top = 1', "unknown_top")

  def test_unknown_section_key_fails(self) -> None:
    self.assert_rejected(
      "listen_port = 8080",
      "listen_port = 8080\nunknown_probe_key = 1",
      "probe.unknown_probe_key",
    )

  def test_missing_required_key_names_field_path(self) -> None:
    for old, new, needle in (
      ('initial_presence_mode = "BRIDGE"\n', "", "initial_presence_mode"),
      ('[storage]\nstate_dir = "/var/lib/xmpp-api-bridge/state"\n\n[probe]', "[probe]", "storage"),
    ):
      with self.subTest(needle=needle):
        message = self.load_failure(self.write_config(_MINIMAL_TOML.replace(old, new)))
        self.assertIn(needle, message)
        self.assertIn("required", message)


class NatsCredentialCombinationTest(ConfigTestCase):
  """Valid credential combinations parse; beyond the bridge's own rules, combinations are nats-py's as-is domain."""

  def test_token_alone_is_accepted(self) -> None:
    toml = _MINIMAL_TOML.replace(
      'expected_stream = "XMPP_EVENTS"',
      'expected_stream = "XMPP_EVENTS"\ntoken = "${XAB_TEST_TOKEN}"',
    )
    environ = self.write_config(toml)
    environ["XAB_TEST_TOKEN"] = "token-secret"
    config = load_config(environ)
    self.assertIsNone(config.nats.user)
    self.assertIsNone(config.nats.password)
    token = config.nats.token
    assert token is not None  # narrows the optional field for the secret-value assertion below
    self.assertEqual(token.get_secret_value(), "token-secret")

  def test_user_without_password_is_accepted_as_is(self) -> None:
    # NatsConfig passes the [nats] section to nats-py as-is and enforces only the token exclusion
    # and the password-requires-user rule, so this combination is not a configuration failure.
    toml = _MINIMAL_TOML.replace('expected_stream = "XMPP_EVENTS"', 'expected_stream = "XMPP_EVENTS"\nuser = "bridge"')
    config = load_config(self.write_config(toml))
    self.assertEqual(config.nats.user, "bridge")
    self.assertIsNone(config.nats.password)
    self.assertIsNone(config.nats.token)


class NumericBoundsTest(ConfigTestCase):
  def assert_rejected(self, insertion: str, needle: str) -> None:
    message = self.load_failure(self.write_config(_MINIMAL_TOML.replace("listen_port = 8080", insertion)))
    self.assertIn(needle, message)

  def test_listen_port_bounds(self) -> None:
    for value, valid in (("1", True), ("65535", True), ("0", False), ("65536", False), ("-1", False)):
      with self.subTest(value=value):
        toml = _MINIMAL_TOML.replace("listen_port = 8080", f"listen_port = {value}")
        if valid:
          self.assertEqual(load_config(self.write_config(toml)).probe.listen_port, int(value))
        else:
          self.assertIn("listen_port", self.load_failure(self.write_config(toml)))

  def test_publication_bounds(self) -> None:
    for insertion, needle in (
      ("\n[publication]\nmax_attempts = 0", "max_attempts"),
      ("\n[publication]\nmax_attempts = 101", "max_attempts"),
      ("\n[publication]\ntimeout_seconds = 0", "timeout_seconds"),
      ("\n[publication]\ntimeout_seconds = 601", "timeout_seconds"),
    ):
      with self.subTest(insertion=insertion):
        self.assert_rejected(insertion, needle)

  def test_publication_upper_bound_is_accepted(self) -> None:
    toml = _MINIMAL_TOML.replace("listen_port = 8080", "listen_port = 8080\n\n[publication]\nmax_attempts = 100")
    self.assertEqual(load_config(self.write_config(toml)).publication.max_attempts, 100)

  def test_probe_bounds(self) -> None:
    for insertion, needle in (
      ("\nmax_request_bytes = 0", "max_request_bytes"),
      # Below the floor the CRLFCRLF terminator cannot fit inside the head-read stream limit, so every
      # probe would be answered 400 (config.py, _MIN_PROBE_REQUEST_BYTES).
      ("\nmax_request_bytes = 63", "max_request_bytes"),
      ("\nmax_header_count = 0", "max_header_count"),
      ("\nread_timeout_seconds = 0", "read_timeout_seconds"),
      ("\nread_timeout_seconds = 3601", "read_timeout_seconds"),
      ("\nmax_pending_connections = 0", "max_pending_connections"),
    ):
      with self.subTest(insertion=insertion):
        self.assert_rejected(insertion, needle)

  def test_probe_request_bytes_floor_is_accepted(self) -> None:
    toml = _MINIMAL_TOML.replace("listen_port = 8080", "listen_port = 8080\nmax_request_bytes = 64")
    self.assertEqual(load_config(self.write_config(toml)).probe.max_request_bytes, 64)

  def test_xml_budget_bounds(self) -> None:
    for insertion, needle in (
      ("\n[xml.inbound]\nmax_stanza_bytes = 0", "max_stanza_bytes"),
      ("\n[xml.inbound]\nmax_depth = 0", "max_depth"),
      ("\n[xml.inbound]\nmax_attributes = 0", "max_attributes"),
      ("\n[xml.inbound]\nmax_extensions = 0", "max_extensions"),
      ("\n[xml.outbound]\nmax_xml_bytes = 0", "max_xml_bytes"),
      ("\n[xml.outbound]\nmax_request_bytes = 67108865", "max_request_bytes"),
    ):
      with self.subTest(insertion=insertion):
        self.assert_rejected(insertion, needle)


class BridgeIdTest(ConfigTestCase):
  def test_valid_bridge_ids(self) -> None:
    for bridge_id in ("a", "A-b_9", "bridge_1-X"):
      with self.subTest(bridge_id=bridge_id):
        toml = _MINIMAL_TOML.replace('bridge_id = "bridge-1"', f'bridge_id = "{bridge_id}"')
        self.assertEqual(load_config(self.write_config(toml)).bridge_id, bridge_id)

  def test_invalid_bridge_ids(self) -> None:
    for bridge_id in ("", "has space", "dot.name", "größer", "subj>ect", "slash/ed"):
      with self.subTest(bridge_id=bridge_id):
        toml = _MINIMAL_TOML.replace('bridge_id = "bridge-1"', f'bridge_id = "{bridge_id}"')
        self.assertIn("bridge_id must match", self.load_failure(self.write_config(toml)))


class InterpolationTest(ConfigTestCase):
  def test_reference_in_array_element_is_expanded(self) -> None:
    config = load_config(self.write_config(_FULL_TOML))
    self.assertEqual(config.nats.servers[1], "tls://nats2.example.test:4222")

  def test_numeric_field_coerces_from_expanded_string(self) -> None:
    config = load_config(self.write_config(_FULL_TOML))
    self.assertEqual(config.probe.listen_port, 8080)
    self.assertIsInstance(config.probe.listen_port, int)

  def test_unset_reference_names_variable_and_key_path(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    del environ["XAB_TEST_PASSWORD"]
    message = self.load_failure(environ)
    self.assertIn("XAB_TEST_PASSWORD", message)
    self.assertIn("xmpp.password", message)

  def test_unset_reference_does_not_echo_other_values(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    del environ["XAB_TEST_PASSWORD"]
    message = self.load_failure(environ)
    for marker in _ENV_VALUE_MARKERS:
      self.assertNotIn(marker, message)

  def test_double_dollar_escape_yields_literal(self) -> None:
    toml = _MINIMAL_TOML.replace("bot@example.com", "$${LIT}@example.com")
    self.assertEqual(load_config(self.write_config(toml)).xmpp.jid, "${LIT}@example.com")

  def test_lone_dollar_is_literal(self) -> None:
    toml = _MINIMAL_TOML.replace("bot@example.com", "u$ser@example.com")
    self.assertEqual(load_config(self.write_config(toml)).xmpp.jid, "u$ser@example.com")

  def test_expansion_is_non_recursive(self) -> None:
    environ = self.write_config(_MINIMAL_TOML.replace("bot@example.com", "${XAB_TEST_JID}"))
    environ["XAB_TEST_JID"] = "${XAB_TEST_OTHER}@example.com"
    environ["XAB_TEST_OTHER"] = "bot"
    self.assertEqual(load_config(environ).xmpp.jid, "${XAB_TEST_OTHER}@example.com")

  def test_unterminated_reference_fails(self) -> None:
    message = self.load_failure(self.write_config(_MINIMAL_TOML.replace("bot@example.com", "bot@example${OOPS")))
    self.assertIn("unterminated", message)
    self.assertIn("xmpp.jid", message)

  def test_invalid_reference_name_fails(self) -> None:
    message = self.load_failure(self.write_config(_MINIMAL_TOML.replace("bot@example.com", "${2BAD}@example.com")))
    self.assertIn("invalid environment variable reference", message)
    self.assertIn("xmpp.jid", message)
    self.assertNotIn("2BAD", message)


class ImmutabilityTest(ConfigTestCase):
  def setUp(self) -> None:
    super().setUp()
    self.config = load_config(self.write_config(_MINIMAL_TOML))

  def test_top_level_assignment_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      self.config.bridge_id = "other"

  def test_section_assignment_is_rejected(self) -> None:
    with self.assertRaises(ValidationError):
      self.config.xmpp.tls_mode = TlsMode.DISABLED

  def test_sequence_fields_are_tuples(self) -> None:
    self.assertIsInstance(self.config.nats.servers, tuple)


class RepeatedCallsTest(ConfigTestCase):
  def test_repeated_calls_are_equal_but_independent(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    first = load_config(environ)
    second = load_config(environ)
    self.assertEqual(first, second)
    self.assertIsNot(first, second)
    self.assertIsNot(first.xmpp, second.xmpp)
    self.assertIsNot(first.nats, second.nats)

  def test_changed_environment_changes_result(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    self.assertEqual(load_config(environ).xmpp.password.get_secret_value(), "xmpp-secret")
    changed = load_config({**environ, "XAB_TEST_PASSWORD": "other-secret"})
    self.assertEqual(changed.xmpp.password.get_secret_value(), "other-secret")


class SecretHandlingTest(ConfigTestCase):
  def test_repr_and_str_mask_secrets(self) -> None:
    config = load_config(self.write_config(_FULL_TOML))
    for rendered in (repr(config), str(config), repr(config.xmpp), repr(config.nats)):
      for marker in _SECRET_MARKERS:
        self.assertNotIn(marker, rendered)
    self.assertIn("**********", repr(config.xmpp))

  def test_repr_redacts_userinfo_in_server_urls(self) -> None:
    toml = _MINIMAL_TOML.replace(
      'servers = ["nats://127.0.0.1:4222"]', 'servers = ["nats://bridge:sekret@127.0.0.1:4222"]'
    )
    config = load_config(self.write_config(toml))
    # The stored value keeps the userinfo for nats-py; every repr renders the URL through _redact_url instead.
    self.assertEqual(config.nats.servers, ("nats://bridge:sekret@127.0.0.1:4222",))
    for rendered in (repr(config), str(config), repr(config.nats), repr(config.nats.servers)):
      self.assertIn("nats://127.0.0.1:4222", rendered)
      self.assertNotIn("bridge:sekret", rendered)

  def test_validation_failure_does_not_echo_secrets(self) -> None:
    toml = _FULL_TOML.replace('bridge_id = "bridge-1"', 'bridge_id = "bad id"')
    message = self.load_failure(self.write_config(toml))
    for marker in _SECRET_MARKERS:
      self.assertNotIn(marker, message)

  def test_validation_error_chain_is_suppressed(self) -> None:
    toml = _FULL_TOML.replace('bridge_id = "bridge-1"', 'bridge_id = "bad id"')
    with self.assertRaises(ConfigurationError) as caught:
      load_config(self.write_config(toml))
    # The pydantic exception repr echoes input values, so the chain must stay hidden from tracebacks.
    self.assertIsNone(caught.exception.__cause__)
    self.assertTrue(caught.exception.__suppress_context__)


class TlsPolicyTest(ConfigTestCase):
  def test_disabled_mode_warns(self) -> None:
    toml = _MINIMAL_TOML.replace('jid = "bot@example.com"', 'jid = "bot@example.com"\ntls_mode = "DISABLED"')
    with self.assertLogs("xmpp_api_bridge.config", level="WARNING") as logs:
      config = load_config(self.write_config(toml))
    self.assertIs(config.xmpp.tls_mode, TlsMode.DISABLED)
    self.assertIn("DISABLED", logs.output[0])

  def test_default_starttls_does_not_warn(self) -> None:
    with self.assertNoLogs("xmpp_api_bridge.config", level="WARNING"):
      config = load_config(self.write_config(_MINIMAL_TOML))
    self.assertIs(config.xmpp.tls_mode, TlsMode.STARTTLS)

  def test_direct_tls_does_not_warn(self) -> None:
    toml = _MINIMAL_TOML.replace('jid = "bot@example.com"', 'jid = "bot@example.com"\ntls_mode = "DIRECT_TLS"')
    with self.assertNoLogs("xmpp_api_bridge.config", level="WARNING"):
      config = load_config(self.write_config(toml))
    self.assertIs(config.xmpp.tls_mode, TlsMode.DIRECT_TLS)


class OsEnvironDefaultTest(ConfigTestCase):
  def test_load_config_reads_os_environ_by_default(self) -> None:
    environ = self.write_config(_MINIMAL_TOML)
    with mock.patch.dict(os.environ, environ, clear=True):
      config = load_config()
    self.assertEqual(config.bridge_id, "bridge-1")
    self.assertEqual(config.xmpp.password.get_secret_value(), "xmpp-secret")


class DirectModelTest(ConfigTestCase):
  """Section models are public API: components construct them directly, so validators must hold there too."""

  def test_state_dir_rejects_nul_bytes(self) -> None:
    with self.assertRaises(ValidationError):
      StorageConfig(state_dir="a\0b")

  def test_state_dir_accepts_absolute_path(self) -> None:
    self.assertEqual(StorageConfig(state_dir="/var/lib/state").state_dir, "/var/lib/state")


class XmppConnectSettingsTest(ConfigTestCase):
  """resource, tls_ca_file, host/port, and sasl_mechanism connect settings (issue #12)."""

  def _with_xmpp_line(self, line: str) -> str:
    return _MINIMAL_TOML.replace('password = "${XAB_TEST_PASSWORD}"', f'password = "${{XAB_TEST_PASSWORD}}"\n{line}')

  def assert_xmpp_rejected(self, line: str, needle: str) -> None:
    message = self.load_failure(self.write_config(self._with_xmpp_line(line)))
    self.assertIn(needle, message)

  def test_resource_is_accepted(self) -> None:
    config = load_config(self.write_config(self._with_xmpp_line('resource = "bridge"')))
    self.assertEqual(config.xmpp.resource, "bridge")

  def test_resource_is_passed_through_unvalidated(self) -> None:
    # The resourcepart grammar is slixmpp's (module docstring, "Validation layering"); configuration
    # round-trips the value as-is, and a value the parser rejects surfaces at connect time instead.
    for resource in ("has space", "re@source", "re/source"):
      with self.subTest(resource=resource):
        config = load_config(self.write_config(self._with_xmpp_line(f'resource = "{resource}"')))
        self.assertEqual(config.xmpp.resource, resource)

  def test_resource_conflicts_with_jid_resource(self) -> None:
    toml = self._with_xmpp_line('resource = "bridge"').replace(
      'jid = "bot@example.com"', 'jid = "bot@example.com/bridge"'
    )
    self.assertIn("either jid's resource or resource", self.load_failure(self.write_config(toml)))

  def test_resource_rejects_nul_bytes(self) -> None:
    self.assert_xmpp_rejected('resource = "a\\u0000b"', "must not contain NUL bytes")

  def test_tls_ca_file_requires_absolute_path(self) -> None:
    self.assert_xmpp_rejected('tls_ca_file = "ca.pem"', "must be an absolute path")

  def test_tls_ca_file_rejects_nul_bytes(self) -> None:
    self.assert_xmpp_rejected('tls_ca_file = "a\\u0000b"', "must not contain NUL bytes")

  def test_tls_ca_file_conflicts_with_disabled_tls(self) -> None:
    toml = self._with_xmpp_line('tls_ca_file = "/etc/ca.pem"\ntls_mode = "DISABLED"')
    self.assertIn("no effect with tls_mode DISABLED", self.load_failure(self.write_config(toml)))

  def test_host_without_port_is_rejected(self) -> None:
    self.assert_xmpp_rejected('host = "xmpp.example.com"', "set together")

  def test_port_without_host_is_rejected(self) -> None:
    self.assert_xmpp_rejected("port = 5222", "set together")

  def test_host_and_port_are_accepted(self) -> None:
    toml = self._with_xmpp_line('host = "xmpp.example.com"\nport = 5222')
    config = load_config(self.write_config(toml))
    self.assertEqual(config.xmpp.host, "xmpp.example.com")
    self.assertEqual(config.xmpp.port, 5222)

  def test_host_rejects_nul_bytes(self) -> None:
    self.assert_xmpp_rejected('host = "a\\u0000b"', "must not contain NUL bytes")

  def test_host_is_passed_through_to_the_resolver(self) -> None:
    # The endpoint grammar is the platform resolver's (module docstring, "Validation layering"):
    # configuration round-trips the value as-is, including spellings a home-grown hostname grammar
    # would reject, and an unusable value surfaces as a connect-time timeout naming the endpoint.
    for host in (
      "localhost",
      "xmpp.example.com",
      "127.0.0.1",
      "::1",
      "2001:db8::1",
      "1.2.3",
      "xmpp_server.example.com",
    ):
      with self.subTest(host=host):
        config = load_config(self.write_config(self._with_xmpp_line(f'host = "{host}"\nport = 5222')))
        self.assertEqual(config.xmpp.host, host)

  def test_port_bounds(self) -> None:
    self.assert_xmpp_rejected("port = 0", "port")
    self.assert_xmpp_rejected("port = 65536", "port")

  def test_sasl_mechanism_is_accepted(self) -> None:
    config = load_config(self.write_config(self._with_xmpp_line('sasl_mechanism = "SCRAM-SHA-256"')))
    self.assertIs(config.xmpp.sasl_mechanism, SaslMechanism.SCRAM_SHA_256)

  def test_explicit_none_connect_settings_are_accepted(self) -> None:
    # An explicit None is the documented "unset" spelling: the Optional-field validators run on a
    # provided None like any other value (components construct the models directly), so the unset
    # branch of each validator must hold.
    config = XmppConfig(
      jid="bot@example.com",
      password=SecretStr("secret"),
      resource=None,
      tls_ca_file=None,
      host=None,
      port=None,
      sasl_mechanism=None,
    )
    self.assertIsNone(config.resource)
    self.assertIsNone(config.tls_ca_file)
    self.assertIsNone(config.host)
    self.assertIsNone(config.port)
    self.assertIsNone(config.sasl_mechanism)

  def test_sasl_mechanism_outside_allowlist_is_rejected(self) -> None:
    self.assert_xmpp_rejected('sasl_mechanism = "OAUTHBEARER"', "SCRAM-SHA-256")

  def test_scram_mechanism_with_disabled_tls_is_rejected(self) -> None:
    # SCRAM is TLS-only in every mode (SaslMechanism): the contradiction is rejected at
    # configuration load instead of surfacing as a connect-time authentication failure.
    for mechanism in ("SCRAM-SHA-256", "SCRAM-SHA-1"):
      with self.subTest(mechanism=mechanism):
        toml = self._with_xmpp_line(f'sasl_mechanism = "{mechanism}"\ntls_mode = "DISABLED"')
        self.assertIn("require transport TLS", self.load_failure(self.write_config(toml)))


class KeepaliveSettingsTest(ConfigTestCase):
  """The [xmpp.keepalive] probe cadence section (issue #15)."""

  def test_section_defaults_when_omitted(self) -> None:
    config = load_config(self.write_config(_MINIMAL_TOML))
    self.assertEqual(config.xmpp.keepalive, KeepaliveConfig())

  def test_section_is_accepted(self) -> None:
    toml = _MINIMAL_TOML + ("\n[xmpp.keepalive]\nenabled = false\ninterval_seconds = 120.0\ntimeout_seconds = 10.0\n")
    config = load_config(self.write_config(toml))
    self.assertEqual(
      config.xmpp.keepalive, KeepaliveConfig(enabled=False, interval_seconds=120.0, timeout_seconds=10.0)
    )

  def test_unknown_keys_fail_validation(self) -> None:
    toml = _MINIMAL_TOML + "\n[xmpp.keepalive]\nretries = 3\n"
    self.assertIn("retries", self.load_failure(self.write_config(toml)))

  def test_times_must_be_positive(self) -> None:
    for field in ("interval_seconds", "timeout_seconds"):
      for value in (0.0, -1.0):
        with self.subTest(field=field, value=value):
          with self.assertRaises(ValidationError):
            if field == "interval_seconds":
              KeepaliveConfig(interval_seconds=value)
            else:
              KeepaliveConfig(timeout_seconds=value)

  def test_time_ceilings_bound_operator_error(self) -> None:
    # The ceilings (config.py) reject values that are almost certainly mistakes; the exact
    # boundary stays usable.
    with self.assertRaises(ValidationError):
      KeepaliveConfig(interval_seconds=86_400.0, timeout_seconds=7_200.0 + 1.0)
    with self.assertRaises(ValidationError):
      KeepaliveConfig(interval_seconds=7_200.0, timeout_seconds=3_600.0 + 1.0)
    accepted = KeepaliveConfig(interval_seconds=86_400.0, timeout_seconds=3_600.0)
    self.assertEqual(accepted.interval_seconds, 86_400.0)
    self.assertEqual(accepted.timeout_seconds, 3_600.0)

  def test_non_finite_times_are_rejected(self) -> None:
    for value in (float("inf"), float("-inf"), float("nan")):
      with self.subTest(value=value):
        with self.assertRaises(ValidationError):
          KeepaliveConfig(interval_seconds=value)
      with self.subTest(value=value):
        with self.assertRaises(ValidationError):
          KeepaliveConfig(timeout_seconds=value)

  def test_timeout_must_stay_below_interval(self) -> None:
    # The bridge's own probe-loop rule (KeepaliveConfig): probes must never overlap, so an equal
    # or larger deadline is a configuration contradiction, not a runtime surprise.
    for interval, timeout in ((30.0, 30.0), (30.0, 60.0)):
      with self.subTest(interval=interval, timeout=timeout):
        with self.assertRaises(ValidationError) as caught:
          KeepaliveConfig(interval_seconds=interval, timeout_seconds=timeout)
        self.assertIn("below interval_seconds", str(caught.exception))

  def test_default_factory_on_xmpp_config(self) -> None:
    config = XmppConfig(jid="bot@example.com", password=SecretStr("secret"))
    self.assertEqual(config.keepalive, KeepaliveConfig())


class DiscoSettingsTest(ConfigTestCase):
  """The [xmpp.disco] discovery advertisement section (issue #14)."""

  def test_section_defaults_when_omitted(self) -> None:
    config = load_config(self.write_config(_MINIMAL_TOML))
    self.assertEqual(config.xmpp.disco, DiscoConfig())

  def test_section_is_accepted(self) -> None:
    toml = _MINIMAL_TOML + (
      "\n[xmpp.disco]\n"
      'identity_category = "client"\n'
      'identity_type = "bot"\n'
      'identity_name = "deployment-bridge"\n'
      'caps_node = "https://xmpp.example.com/bridge"\n'
    )
    config = load_config(self.write_config(toml))
    self.assertEqual(
      config.xmpp.disco,
      DiscoConfig(
        identity_category="client",
        identity_type="bot",
        identity_name="deployment-bridge",
        caps_node="https://xmpp.example.com/bridge",
      ),
    )

  def test_unknown_keys_fail_validation(self) -> None:
    toml = _MINIMAL_TOML + '\n[xmpp.disco]\nfeature = "urn:example:not-a-thing"\n'
    self.assertIn("feature", self.load_failure(self.write_config(toml)))

  def test_empty_values_are_rejected(self) -> None:
    for field in ("identity_category", "identity_type", "identity_name", "caps_node"):
      with self.subTest(field=field):
        with self.assertRaises(ValidationError):
          DiscoConfig(**{field: ""})

  def test_nul_bytes_are_rejected(self) -> None:
    for field in ("identity_category", "identity_type", "identity_name", "caps_node"):
      with self.subTest(field=field):
        with self.assertRaises(ValidationError) as caught:
          DiscoConfig(**{field: "a\0b"})
        # The message names the offending field, like every other config validator's message.
        self.assertIn(f"{field} must not contain NUL bytes", str(caught.exception))

  def test_caps_node_rejects_the_ver_separator(self) -> None:
    # The wire node is composed as node#ver (XEP-0115); a '#' in the configured node would make the
    # composed node ambiguous for peers, so the contradiction is rejected at load.
    with self.assertRaises(ValidationError) as caught:
      DiscoConfig(caps_node="https://example.com/caps#extra")
    self.assertIn("must not contain '#'", str(caught.exception))


if __name__ == "__main__":
  unittest.main()
