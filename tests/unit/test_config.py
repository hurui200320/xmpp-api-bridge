import contextlib
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pydantic import ValidationError

from xmpp_api_bridge.config import (
  CONFIG_PATH_ENV_VAR,
  BridgeConfig,
  ConfigError,
  ContactRequestsMode,
  TrustMode,
  interpolate_toml,
  load_config,
)

MINIMAL_CONFIG = """
[xmpp]
jid = "bot@example.com"
password = "secret-password"

[http]
api_token = "secret-token"
"""

FULL_CONFIG = """
[xmpp]
jid = "bridge@example.com"
password = "${XMPP_PASSWORD}"
resource = "custom-resource"
host = "xmpp.example.com"
port = 5223
mam_catchup = false
mam_initial_lookback_seconds = 120
mam_max_messages_per_archive = 100
mam_max_age_hours = 48
auto_answer_receipts = false
contact_requests_mode = "accept"

[omemo]
enabled = false
trust_mode = "manual"
purge_stale_devices_on_boot = false
fallback_body = "Encrypted fallback"

[http]
host = "127.0.0.1"
port = 9090
api_token = "${BRIDGE_API_TOKEN}"

[storage]
sqlite_path = "/var/lib/bridge/bridge.db"
update_ttl_hours = 24
idempotency_ttl_seconds = 300
store_raw_xml = false

[media]
temp_dir = "/var/tmp/bridge-media"
max_download_bytes = 1000
max_upload_bytes = 2000
download_timeout_seconds = 15
allow_private_ip_download = true
"""


class ConfigLoadingTest(unittest.TestCase):
  def setUp(self) -> None:
    self._tmp: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)

  def _write_config(self, content: str, name: str = "config.toml") -> Path:
    path = self.tmp_path / name
    path.write_text(content, encoding="utf-8")
    return path

  def _load_error(self, content: str, env: dict[str, str] | None = None) -> str:
    config_file = self._write_config(content)
    with mock.patch.dict(os.environ, env or {}, clear=True):
      with self.assertRaises(ConfigError) as ctx:
        load_config(config_file)
    return str(ctx.exception)

  def test_full_config_maps_every_field(self) -> None:
    config_file = self._write_config(FULL_CONFIG)
    env = {"XMPP_PASSWORD": "full-password", "BRIDGE_API_TOKEN": "full-token"}
    with mock.patch.dict(os.environ, env, clear=True):
      config = load_config(config_file)

    self.assertEqual(config.xmpp.jid, "bridge@example.com")
    self.assertEqual(config.xmpp.password.get_secret_value(), "full-password")
    self.assertEqual(config.xmpp.resource, "custom-resource")
    self.assertEqual(config.xmpp.host, "xmpp.example.com")
    self.assertEqual(config.xmpp.port, 5223)
    self.assertFalse(config.xmpp.mam_catchup)
    self.assertEqual(config.xmpp.mam_initial_lookback_seconds, 120)
    self.assertEqual(config.xmpp.mam_max_messages_per_archive, 100)
    self.assertEqual(config.xmpp.mam_max_age_hours, 48)
    self.assertFalse(config.xmpp.auto_answer_receipts)
    self.assertEqual(config.xmpp.contact_requests_mode, ContactRequestsMode.ACCEPT)

    self.assertFalse(config.omemo.enabled)
    self.assertEqual(config.omemo.trust_mode, TrustMode.MANUAL)
    self.assertFalse(config.omemo.purge_stale_devices_on_boot)
    self.assertEqual(config.omemo.fallback_body, "Encrypted fallback")

    self.assertEqual(config.http.host, "127.0.0.1")
    self.assertEqual(config.http.port, 9090)
    self.assertEqual(config.http.api_token.get_secret_value(), "full-token")

    self.assertEqual(config.storage.sqlite_path, Path("/var/lib/bridge/bridge.db"))
    self.assertEqual(config.storage.update_ttl_hours, 24)
    self.assertEqual(config.storage.idempotency_ttl_seconds, 300)
    self.assertFalse(config.storage.store_raw_xml)

    self.assertEqual(config.media.temp_dir, Path("/var/tmp/bridge-media"))
    self.assertEqual(config.media.max_download_bytes, 1000)
    self.assertEqual(config.media.max_upload_bytes, 2000)
    self.assertEqual(config.media.download_timeout_seconds, 15)
    self.assertTrue(config.media.allow_private_ip_download)

  def test_minimal_config_uses_documented_defaults(self) -> None:
    config_file = self._write_config(MINIMAL_CONFIG)
    with mock.patch.dict(os.environ, {}, clear=True):
      config = load_config(config_file)

    self.assertEqual(config.xmpp.jid, "bot@example.com")
    self.assertEqual(config.xmpp.password.get_secret_value(), "secret-password")
    self.assertEqual(config.xmpp.resource, "api-bridge")
    self.assertIsNone(config.xmpp.host)
    self.assertIsNone(config.xmpp.port)
    self.assertTrue(config.xmpp.mam_catchup)
    self.assertEqual(config.xmpp.mam_initial_lookback_seconds, 0)
    self.assertEqual(config.xmpp.mam_max_messages_per_archive, 500)
    self.assertEqual(config.xmpp.mam_max_age_hours, 72)
    self.assertTrue(config.xmpp.auto_answer_receipts)
    self.assertEqual(config.xmpp.contact_requests_mode, ContactRequestsMode.REPORT)

    self.assertTrue(config.omemo.enabled)
    self.assertEqual(config.omemo.trust_mode, TrustMode.AUTO_ALL)
    self.assertTrue(config.omemo.purge_stale_devices_on_boot)
    self.assertEqual(config.omemo.fallback_body, "This message is OMEMO encrypted.")

    self.assertEqual(config.http.host, "0.0.0.0")
    self.assertEqual(config.http.port, 8080)
    self.assertEqual(config.http.api_token.get_secret_value(), "secret-token")

    self.assertEqual(config.storage.sqlite_path, Path("bridge.db"))
    self.assertEqual(config.storage.update_ttl_hours, 72)
    self.assertEqual(config.storage.idempotency_ttl_seconds, 600)
    self.assertTrue(config.storage.store_raw_xml)

    self.assertEqual(config.media.temp_dir, Path("/tmp/xmpp-bridge-media"))
    self.assertEqual(config.media.max_download_bytes, 104857600)
    self.assertEqual(config.media.max_upload_bytes, 104857600)
    self.assertEqual(config.media.download_timeout_seconds, 60)
    self.assertFalse(config.media.allow_private_ip_download)

  def test_partial_section_keeps_defaults_for_omitted_keys(self) -> None:
    content = MINIMAL_CONFIG + "\n[storage]\nupdate_ttl_hours = 12\n"
    config_file = self._write_config(content)
    with mock.patch.dict(os.environ, {}, clear=True):
      config = load_config(config_file)

    self.assertEqual(config.storage.update_ttl_hours, 12)
    self.assertEqual(config.storage.sqlite_path, Path("bridge.db"))
    self.assertEqual(config.storage.idempotency_ttl_seconds, 600)
    self.assertTrue(config.storage.store_raw_xml)

  def test_placeholder_interpolation(self) -> None:
    content = """
[xmpp]
jid = "bot@example.com"
password = "secret-password"
resource = "$PLAIN and ${bad-name}"
host = "xmpp.example.com"
port = "${HTTP_PORT}"

[omemo]
fallback_body = "$${NOT_A_VAR} and ${TEXT}"

[http]
api_token = "secret-token"
port = "${HTTP_PORT}"

[storage]
sqlite_path = "/data/${DATA_DIR}/bridge.db"
"""
    config_file = self._write_config(content)
    env = {"DATA_DIR": "alpha", "HTTP_PORT": "9999", "TEXT": "world"}
    with mock.patch.dict(os.environ, env, clear=True):
      config = load_config(config_file)

    self.assertEqual(config.storage.sqlite_path, Path("/data/alpha/bridge.db"))
    self.assertEqual(config.xmpp.port, 9999)
    self.assertEqual(config.http.port, 9999)
    self.assertEqual(config.xmpp.resource, "$PLAIN and ${bad-name}")
    self.assertEqual(config.omemo.fallback_body, "${NOT_A_VAR} and world")

  def test_interpolation_recurses_into_lists(self) -> None:
    with mock.patch.dict(os.environ, {"A": "alpha"}, clear=True):
      result = interpolate_toml(["${A}", "literal", "$PLAIN"], source=Path("config.toml"))
    self.assertEqual(result, ["alpha", "literal", "$PLAIN"])

  def test_empty_env_var_substitutes_empty_string(self) -> None:
    content = MINIMAL_CONFIG.replace("secret-password", "${EMPTY_PASSWORD}")
    message = self._load_error(content, env={"EMPTY_PASSWORD": ""})
    self.assertIn("xmpp.password", message)

  def test_unset_placeholder_is_fatal(self) -> None:
    content = """
[xmpp]
jid = "bot@example.com"
password = "${MISSING_SECRET}"

[http]
api_token = "secret-token"
"""
    message = self._load_error(content, env={})
    self.assertIn("MISSING_SECRET", message)
    self.assertIn("xmpp.password", message)

  def test_unset_placeholder_error_names_the_config_key(self) -> None:
    content = """
[xmpp]
jid = "bot@example.com"
password = "secret-password"

[http]
api_token = "${MISSING_TOKEN}"
"""
    message = self._load_error(content, env={})
    self.assertIn("MISSING_TOKEN", message)
    self.assertIn("http.api_token", message)

  def test_explicit_path_wins_over_env_var(self) -> None:
    explicit = self._write_config(MINIMAL_CONFIG, name="explicit.toml")
    other = self._write_config(
      MINIMAL_CONFIG.replace("bot@example.com", "other@example.com"),
      name="other.toml",
    )
    with mock.patch.dict(os.environ, {CONFIG_PATH_ENV_VAR: str(other)}, clear=True):
      config = load_config(explicit)
    self.assertEqual(config.xmpp.jid, "bot@example.com")

  def test_env_var_path_used_without_argument(self) -> None:
    env_config = self._write_config(
      MINIMAL_CONFIG.replace("bot@example.com", "env@example.com"),
      name="env.toml",
    )
    with mock.patch.dict(os.environ, {CONFIG_PATH_ENV_VAR: str(env_config)}, clear=True):
      config = load_config()
    self.assertEqual(config.xmpp.jid, "env@example.com")

  def test_default_path_in_cwd(self) -> None:
    self._write_config(MINIMAL_CONFIG)
    with mock.patch.dict(os.environ, {}, clear=True), contextlib.chdir(self.tmp_path):
      config = load_config()
    self.assertEqual(config.xmpp.jid, "bot@example.com")

  def test_missing_file_raises_config_error(self) -> None:
    with mock.patch.dict(os.environ, {}, clear=True):
      with self.assertRaises(ConfigError) as ctx:
        load_config(self.tmp_path / "absent.toml")
    self.assertIn("absent.toml", str(ctx.exception))

  def test_env_var_path_expands_tilde(self) -> None:
    self._write_config(MINIMAL_CONFIG)
    env = {"HOME": str(self.tmp_path), CONFIG_PATH_ENV_VAR: "~/config.toml"}
    with mock.patch.dict(os.environ, env, clear=True):
      config = load_config()
    self.assertEqual(config.xmpp.jid, "bot@example.com")

  def test_unresolvable_path_raises_config_error(self) -> None:
    # Outside the mock allow-list (see AGENTS.md, "Mock hygiene"): expanduser only raises RuntimeError when no
    # home directory can be determined, which no hermetic environment or filesystem state can trigger.
    with mock.patch("pathlib.Path.expanduser", side_effect=RuntimeError("no home directory")):
      with self.assertRaises(ConfigError) as ctx:
        load_config("~/config.toml")
    self.assertIn("cannot resolve config path", str(ctx.exception))

  def test_inaccessible_parent_directory_raises_config_error(self) -> None:
    if os.geteuid() == 0:
      self.skipTest("root can access files regardless of mode")
    locked_dir = self.tmp_path / "locked"
    locked_dir.mkdir()
    config_file = locked_dir / "config.toml"
    config_file.write_text(MINIMAL_CONFIG, encoding="utf-8")
    locked_dir.chmod(0)
    self.addCleanup(locked_dir.chmod, 0o700)
    with mock.patch.dict(os.environ, {}, clear=True):
      with self.assertRaises(ConfigError) as ctx:
        load_config(config_file)
    self.assertIn("cannot access config file", str(ctx.exception))

  def test_directory_config_path_rejected(self) -> None:
    with mock.patch.dict(os.environ, {}, clear=True):
      with self.assertRaises(ConfigError) as ctx:
        load_config(self.tmp_path)
    self.assertIn("not a regular file", str(ctx.exception))

  def test_unreadable_file_raises_config_error(self) -> None:
    if os.geteuid() == 0:
      self.skipTest("root can read files regardless of mode")
    config_file = self._write_config(MINIMAL_CONFIG)
    config_file.chmod(0)
    self.addCleanup(config_file.chmod, 0o600)
    with mock.patch.dict(os.environ, {}, clear=True):
      with self.assertRaises(ConfigError) as ctx:
        load_config(config_file)
    self.assertIn("cannot read config file", str(ctx.exception))

  def test_unknown_root_key_rejected(self) -> None:
    message = self._load_error(MINIMAL_CONFIG + "\nunknown = 1\n")
    self.assertIn("unknown", message)

  def test_unknown_section_key_rejected(self) -> None:
    content = MINIMAL_CONFIG + "[storage]\ntypo = 1\n"
    message = self._load_error(content)
    self.assertIn("storage.typo", message)

  def test_invalid_enum_rejected(self) -> None:
    content = MINIMAL_CONFIG + '[omemo]\ntrust_mode = "bogus"\n'
    message = self._load_error(content)
    self.assertIn("omemo.trust_mode", message)

  def test_out_of_range_port_rejected(self) -> None:
    content = MINIMAL_CONFIG.replace('api_token = "secret-token"', 'api_token = "secret-token"\nport = 70000')
    message = self._load_error(content)
    self.assertIn("http.port", message)

  def test_xmpp_port_without_host_rejected(self) -> None:
    content = MINIMAL_CONFIG.replace('jid = "bot@example.com"', 'jid = "bot@example.com"\nport = 5222')
    message = self._load_error(content)
    self.assertIn("xmpp.port", message)
    self.assertIn("port requires host to be set", message)

  def test_non_ascii_api_token_rejected(self) -> None:
    content = MINIMAL_CONFIG.replace("secret-token", "töken")
    message = self._load_error(content)
    self.assertIn("http.api_token", message)
    self.assertIn("ASCII", message)

  def test_non_positive_ttl_rejected(self) -> None:
    content = MINIMAL_CONFIG + "[storage]\nupdate_ttl_hours = 0\n"
    message = self._load_error(content)
    self.assertIn("storage.update_ttl_hours", message)

  def test_missing_jid_rejected(self) -> None:
    content = MINIMAL_CONFIG.replace('jid = "bot@example.com"\n', "")
    message = self._load_error(content)
    self.assertIn("xmpp.jid", message)

  def test_missing_http_section_rejected(self) -> None:
    content = """
[xmpp]
jid = "bot@example.com"
password = "secret-password"
"""
    message = self._load_error(content)
    self.assertIn("http", message)

  def test_empty_password_rejected(self) -> None:
    content = MINIMAL_CONFIG.replace("secret-password", "")
    message = self._load_error(content)
    self.assertIn("xmpp.password", message)

  def test_malformed_toml_rejected(self) -> None:
    message = self._load_error("[xmpp\n")
    self.assertIn("invalid TOML", message)

  def test_non_utf8_file_raises_config_error(self) -> None:
    config_file = self.tmp_path / "config.toml"
    config_file.write_bytes(b'[xmpp]\njid = "bot@example.com"\npassword = "bad\xff"\n[http]\napi_token = "t"\n')
    with mock.patch.dict(os.environ, {}, clear=True):
      with self.assertRaises(ConfigError) as ctx:
        load_config(config_file)
    self.assertIn("not valid UTF-8", str(ctx.exception))

  def test_secrets_are_redacted(self) -> None:
    config_file = self._write_config(MINIMAL_CONFIG)
    with mock.patch.dict(os.environ, {}, clear=True):
      config = load_config(config_file)
    text = repr(config) + str(config) + repr(config.xmpp) + repr(config.http)
    self.assertNotIn("secret-password", text)
    self.assertNotIn("secret-token", text)

  def test_config_is_immutable(self) -> None:
    config_file = self._write_config(MINIMAL_CONFIG)
    with mock.patch.dict(os.environ, {}, clear=True):
      config = load_config(config_file)
    self.assertIsInstance(config, BridgeConfig)
    with self.assertRaises(ValidationError):
      config.http.port = 1234
    with self.assertRaises(ValidationError):
      config.xmpp.resource = "changed"


class ExampleConfigTest(unittest.TestCase):
  def test_repo_example_config_loads(self) -> None:
    example = Path(__file__).resolve().parents[2] / "config.example.toml"
    env = {"XMPP_PASSWORD": "example-password", "BRIDGE_API_TOKEN": "example-token"}
    with mock.patch.dict(os.environ, env, clear=True):
      config = load_config(example)
    self.assertEqual(config.xmpp.jid, "bot@example.com")
    self.assertEqual(config.xmpp.password.get_secret_value(), "example-password")
    self.assertEqual(config.http.api_token.get_secret_value(), "example-token")
    self.assertEqual(config.omemo.trust_mode, TrustMode.AUTO_ALL)
    self.assertEqual(config.http.port, 8080)


class ConfigCliTest(unittest.TestCase):
  def test_valid_config_with_flag_exits_zero(self) -> None:
    with tempfile.TemporaryDirectory() as tmp:
      path = Path(tmp) / "config.toml"
      path.write_text(MINIMAL_CONFIG, encoding="utf-8")
      result = subprocess.run(
        [sys.executable, "-m", "xmpp_api_bridge.main", "--config", str(path)],
        capture_output=True,
        text=True,
        check=False,
      )
    self.assertEqual(result.returncode, 0, result.stderr)
    self.assertIn("bot@example.com", result.stdout)
    self.assertNotIn("secret-password", result.stdout + result.stderr)
    self.assertEqual(result.stderr, "")

  def test_env_var_path_exits_zero(self) -> None:
    with tempfile.TemporaryDirectory() as tmp:
      path = Path(tmp) / "config.toml"
      path.write_text(MINIMAL_CONFIG, encoding="utf-8")
      env = {**os.environ, CONFIG_PATH_ENV_VAR: str(path)}
      result = subprocess.run(
        [sys.executable, "-m", "xmpp_api_bridge.main"],
        capture_output=True,
        text=True,
        check=False,
        env=env,
        cwd=tmp,
      )
    self.assertEqual(result.returncode, 0, result.stderr)
    self.assertIn("bot@example.com", result.stdout)

  def test_missing_config_exits_nonzero(self) -> None:
    with tempfile.TemporaryDirectory() as tmp:
      missing = Path(tmp) / "nope.toml"
      result = subprocess.run(
        [sys.executable, "-m", "xmpp_api_bridge.main", "--config", str(missing)],
        capture_output=True,
        text=True,
        check=False,
      )
    self.assertNotEqual(result.returncode, 0)
    self.assertIn("config file not found", result.stderr)
