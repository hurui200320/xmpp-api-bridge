"""Runtime configuration: TOML file parsing, ${VAR} interpolation and validation.

Single home for all runtime configuration. The module's only explicit
environment accesses are the two ``os.environ`` reads in this file: the
``XMPP_API_BRIDGE_CONFIG`` fallback for locating the config file, and the
``${VAR}`` placeholder interpolation inside TOML string values. ``~`` path
expansion additionally consults ``HOME`` indirectly through
``Path.expanduser()``. No other module may read environment variables.

The config file path is resolved as: explicit argument > ``XMPP_API_BRIDGE_CONFIG``
> ``./config.toml``. Unknown TOML keys are rejected at validation time.
"""

import datetime
import os
import re
import stat
import tomllib
from enum import StrEnum
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any, cast

from pydantic import BaseModel, ConfigDict, Field, SecretStr, ValidationError, ValidationInfo, field_validator
from pydantic_settings import (
  BaseSettings,
  PydanticBaseSettingsSource,
  SettingsConfigDict,
  TomlConfigSettingsSource,
)

CONFIG_PATH_ENV_VAR = "XMPP_API_BRIDGE_CONFIG"
DEFAULT_CONFIG_PATH = Path("config.toml")

# ``$$`` escapes a literal dollar sign; ``${NAME}`` interpolates an environment
# variable. Anything else (``$NAME``, ``${bad-name}``) passes through untouched.
_PLACEHOLDER_RE = re.compile(r"\$\$|\$\{([A-Za-z_][A-Za-z0-9_]*)\}")

type _TomlScalar = str | int | float | bool | datetime.datetime | datetime.date | datetime.time
type _TomlValue = _TomlScalar | list[_TomlValue] | dict[str, _TomlValue]


class ConfigError(Exception):
  """Raised when the configuration file cannot be located, parsed or validated."""


class TrustMode(StrEnum):
  """OMEMO trust policy for newly discovered devices."""

  AUTO_ALL = "auto_all"
  BTBV = "btbv"
  MANUAL = "manual"


class ContactRequestsMode(StrEnum):
  """How inbound presence subscriptions are handled."""

  REPORT = "report"
  ACCEPT = "accept"
  REJECT = "reject"


class XmppConfig(BaseModel):
  """``[xmpp]`` section: bot account credentials, connection and MAM catch-up."""

  model_config = ConfigDict(extra="forbid", frozen=True)

  jid: str = Field(min_length=1)
  password: SecretStr = Field(min_length=1)
  resource: str = Field(default="api-bridge", min_length=1)
  # When host/port are omitted, SRV records of the JID's domain are used.
  host: str | None = Field(default=None, min_length=1)
  port: int | None = Field(default=None, ge=1, le=65535)
  mam_catchup: bool = True
  mam_initial_lookback_seconds: int = Field(default=0, ge=0)
  mam_max_messages_per_archive: int = Field(default=500, gt=0)
  mam_max_age_hours: int = Field(default=72, gt=0)
  auto_answer_receipts: bool = True
  contact_requests_mode: ContactRequestsMode = ContactRequestsMode.REPORT

  @field_validator("port")
  @classmethod
  def _port_requires_host(cls, value: int | None, info: ValidationInfo) -> int | None:
    # A configured port without a host is unreachable: without an explicit
    # host, SRV discovery of the JID's domain selects both (see
    # _open_connection() in xmpp_api_bridge.xmpp.client).
    if value is not None and info.data.get("host") is None:
      raise ValueError("port requires host to be set")
    return value


class OmemoConfig(BaseModel):
  """``[omemo]`` section: encryption toggle, trust policy and device-list cleanup."""

  model_config = ConfigDict(extra="forbid", frozen=True)

  enabled: bool = True
  trust_mode: TrustMode = TrustMode.AUTO_ALL
  purge_stale_devices_on_boot: bool = True
  fallback_body: str = "This message is OMEMO encrypted."


class HttpConfig(BaseModel):
  """``[http]`` section: listen address and static Bearer token for the HTTP API."""

  model_config = ConfigDict(extra="forbid", frozen=True)

  host: str = Field(default="0.0.0.0", min_length=1)
  port: int = Field(default=8080, ge=1, le=65535)
  # ASCII-only (enforced by _ascii_api_token): the auth comparison matches the
  # token's bytes against the raw wire bytes (see xmpp_api_bridge.http.auth),
  # and HTTP clients disagree on how to encode non-ASCII header values.
  api_token: SecretStr = Field(min_length=1)

  @field_validator("api_token")
  @classmethod
  def _ascii_api_token(cls, value: SecretStr) -> SecretStr:
    if not value.get_secret_value().isascii():
      raise ValueError("must contain only ASCII characters")
    return value


class StorageConfig(BaseModel):
  """``[storage]`` section: SQLite location and retention windows."""

  model_config = ConfigDict(extra="forbid", frozen=True)

  sqlite_path: Path = Path("bridge.db")
  update_ttl_hours: int = Field(default=72, gt=0)
  idempotency_ttl_seconds: int = Field(default=600, gt=0)
  store_raw_xml: bool = True


class MediaConfig(BaseModel):
  """``[media]`` section: temporary storage and download/upload limits."""

  model_config = ConfigDict(extra="forbid", frozen=True)

  temp_dir: Path = Path("/tmp/xmpp-bridge-media")
  max_download_bytes: int = Field(default=104857600, gt=0)
  max_upload_bytes: int = Field(default=104857600, gt=0)
  download_timeout_seconds: int = Field(default=60, gt=0)
  allow_private_ip_download: bool = False


class BridgeConfig(BaseSettings):
  """Root settings model, one nested model per TOML section.

  Process environment variables never act as settings overrides directly; they
  only feed ``${VAR}`` interpolation (see ``load_config``). The env, dotenv and
  secrets sources are therefore disabled.
  """

  model_config = SettingsConfigDict(extra="forbid", frozen=True)

  xmpp: XmppConfig
  omemo: OmemoConfig = OmemoConfig()
  http: HttpConfig
  storage: StorageConfig = StorageConfig()
  media: MediaConfig = MediaConfig()

  @classmethod
  def settings_customise_sources(
    cls,
    settings_cls: type[BaseSettings],
    init_settings: PydanticBaseSettingsSource,
    env_settings: PydanticBaseSettingsSource,
    dotenv_settings: PydanticBaseSettingsSource,
    file_secret_settings: PydanticBaseSettingsSource,
  ) -> tuple[PydanticBaseSettingsSource, ...]:
    return (init_settings,)


def _substitute(match: re.Match[str], *, source: Path | Traversable, key_path: tuple[str, ...]) -> str:
  name = match.group(1)
  if name is None:
    # ``$$`` escape: yields one literal dollar sign.
    return "$"
  value = os.environ.get(name)
  if value is None:
    detail = f" (used by {'.'.join(key_path)})" if key_path else ""
    raise ConfigError(f"{source}: environment variable for ${{{name}}} is not set{detail}")
  return value


def interpolate_toml(value: _TomlValue, *, source: Path | Traversable, key_path: tuple[str, ...] = ()) -> _TomlValue:
  """Recursively apply ``${VAR}`` placeholder interpolation to parsed TOML values.

  ``key_path`` tracks the dotted TOML key currently being interpolated so a
  failing placeholder can be reported with its location.
  """
  if isinstance(value, str):
    return _PLACEHOLDER_RE.sub(lambda match: _substitute(match, source=source, key_path=key_path), value)
  if isinstance(value, list):
    return [interpolate_toml(item, source=source, key_path=key_path) for item in value]
  if isinstance(value, dict):
    return {key: interpolate_toml(item, source=source, key_path=(*key_path, key)) for key, item in value.items()}
  return value


class _InterpolatingTomlSource(TomlConfigSettingsSource):
  """TOML settings source that interpolates ``${VAR}`` placeholders in string values."""

  def _read_file(self, file_path: Path | Traversable) -> dict[str, Any]:
    raw = cast("dict[str, _TomlValue]", super()._read_file(file_path))
    interpolated = interpolate_toml(raw, source=file_path)
    return cast("dict[str, Any]", interpolated)


def _format_validation_error(exc: ValidationError) -> str:
  lines: list[str] = []
  for error in exc.errors():
    location = ".".join(str(part) for part in error["loc"])
    lines.append(f"  {location}: {error['msg']}")
  return "\n".join(lines)


def resolve_config_path(path: str | Path | None = None) -> Path:
  """Resolve the config file path: explicit argument > env var > ``./config.toml``.

  Raises:
    ConfigError: ``~`` expansion fails (for example when the home directory cannot be determined).
  """
  if path is not None:
    candidate = Path(path)
  else:
    env_path = os.environ.get(CONFIG_PATH_ENV_VAR)
    candidate = Path(env_path) if env_path else DEFAULT_CONFIG_PATH
  try:
    return candidate.expanduser()
  except RuntimeError as exc:
    raise ConfigError(f"cannot resolve config path {candidate}: {exc}") from exc


def load_config(path: str | Path | None = None) -> BridgeConfig:
  """Load, interpolate and validate the configuration file.

  Raises:
    ConfigError: The file cannot be resolved or accessed, is missing or not a
      regular file, contains invalid TOML or non-UTF-8 bytes, references an
      unset environment variable placeholder, or fails schema validation.
  """
  config_path = resolve_config_path(path)
  try:
    file_mode = config_path.stat().st_mode
  except FileNotFoundError as exc:
    raise ConfigError(
      f"config file not found: {config_path} "
      f"(pass --config, set {CONFIG_PATH_ENV_VAR}, or create ./{DEFAULT_CONFIG_PATH})"
    ) from exc
  except OSError as exc:
    raise ConfigError(f"cannot access config file {config_path}: {exc}") from exc
  if not stat.S_ISREG(file_mode):
    raise ConfigError(f"config path is not a regular file: {config_path}")
  try:
    source = _InterpolatingTomlSource(BridgeConfig, toml_file=config_path)
  except tomllib.TOMLDecodeError as exc:
    raise ConfigError(f"invalid TOML in {config_path}: {exc}") from exc
  except UnicodeDecodeError as exc:
    raise ConfigError(f"config file {config_path} is not valid UTF-8: {exc}") from exc
  except OSError as exc:
    raise ConfigError(f"cannot read config file {config_path}: {exc}") from exc
  try:
    return BridgeConfig(**source.toml_data)
  except ValidationError as exc:
    raise ConfigError(f"invalid configuration in {config_path}:\n{_format_validation_error(exc)}") from exc
