"""Process configuration: the single environment-access boundary.

Environment-access policy
=========================

This module is the only production module that reads environment variables (AGENTS.md, "Single homes"). It reads:

- ``XAB_CONFIG``: the filesystem path of the TOML configuration file. The variable is required and has no fallback
  path; an unset variable, a missing file, an unreadable file, or a file that is not valid UTF-8 fails startup.
- every variable that the configuration file references as ``${NAME}`` (see "Variable references").

No other module reads ``os.environ``; components receive frozen configuration sections through constructor
parameters.

Variable references
===================

Every string value in the file, including string elements inside arrays, may contain ``${NAME}`` references to
environment variables. Expansion is single-pass and non-recursive: a substituted value is never scanned again, so a
variable whose value contains ``${OTHER}`` keeps that text literally. ``$${NAME}`` escapes a literal ``${NAME}``, a
lone ``$`` is literal, and an unterminated ``${`` is a configuration error. Scanning is strictly left to right and
the ``$${`` escape is tested before the ``${`` reference, so ``$$${NAME}`` renders as the literal text
``$${NAME}``. A reference to a variable that is not set fails startup naming the variable and the TOML key path.
Parser errors never echo substituted values or other file content, so no secret value can leak into a message.

TOML types and coercion
=======================

Keys mirror the Python field names of the frozen value objects below. Non-string TOML leaves (integer, float,
boolean, datetime) are taken literally; string leaves are expanded first and then coerced by pydantic's regular
rules, so ``listen_port = "${PROBE_PORT}"`` with ``PROBE_PORT=8080`` parses as the integer ``8080``.

Validation layering
===================

Configuration validates only the bridge's own rules: cross-field consistency (field pairing, conflicts,
allowlist combinations) and surface semantics (absolute paths, port bounds, credential presence), plus a
uniform NUL-byte hygiene rule for string values. It never re-implements the grammar of the executing layer:
the JID and resourcepart grammar belongs to slixmpp's parser, which enforces it at connect time through the
typed errors of the ``xmpp`` wrapper; a connect-endpoint ``host`` string is used as-is against the platform
resolver, whose accepted grammar is platform-dependent; and TLS trust material is validated by the TLS stack
when the connect builds its context. An operator mistake such as a typo therefore fails at connect with a
typed error instead of at configuration load, and the bridge only guarantees that its own logic never
misinterprets a configuration value. Duplicating an executing layer's grammar at this boundary would create
a second authority that drifts from the first, rejecting values the layer accepts and accepting values it
rejects.

Configuration surface
=====================

- top level: ``bridge_id`` (required, must match ``[A-Za-z0-9_-]+``) and ``initial_presence_mode`` (required,
  ``BRIDGE`` or ``CLIENT`` per 30-NATS-RPC.md);
- ``[xmpp]``: ``jid`` (required), ``password`` (required), ``tls_mode`` (``STARTTLS`` default, ``DIRECT_TLS``,
  or ``DISABLED``), ``resource`` (optional resourcepart for resource binding; conflicts with a resource embedded in
  ``jid``), ``tls_ca_file`` (optional absolute path of a PEM CA bundle that replaces the system trust store; rejected
  together with ``tls_mode = "DISABLED"``), ``host`` and ``port`` (optional explicit connect endpoint, both or
  neither; ``host`` is used as-is against the platform resolver, per "Validation layering"; when unset, address
  selection delegates to slixmpp's SRV discovery per the ``xmpp`` package docstring), and ``sasl_mechanism``
  (optional pinned SASL mechanism, ``SaslMechanism``; SCRAM mechanisms are rejected together with
  ``tls_mode = "DISABLED"``);
- ``[xmpp.disco]``: the optional discovery advertisement section (``DiscoConfig``): ``identity_category``,
  ``identity_type``, ``identity_name``, and ``caps_node`` with stable defaults. The capability verification string is
  derived from the advertised disco#info and is never configured (docs/00-Intro.md);
- ``[xmpp.keepalive]``: the XEP-0199 server-probe cadence and deadline (``KeepaliveConfig``); the behavior contract
  lives in docs/10-XMPP-Roadmap.md (Phase 0);
- ``[nats]``: ``servers`` (required list of ``nats://`` or ``tls://`` URLs without query or fragment),
  ``expected_stream`` (required, must match ``[A-Za-z0-9_-]+``), optional ``user``, ``password``, and ``token``
  (a token excludes user/password authentication; a password requires a user). The section is passed to nats-py
  as-is (see ``NatsConfig``);
- ``[storage]``: ``state_dir`` (required absolute path of the OMEMO state directory);
- ``[probe]``: ``listen_address`` (required IP literal, hostnames rejected to avoid a startup DNS dependency),
  ``listen_port`` (required, 1..65535), ``max_request_bytes`` (default 8192), ``max_header_count`` (default 64),
  ``read_timeout_seconds`` (default 5.0), ``max_pending_connections`` (default 64);
- ``[publication]``: ``max_attempts`` (default 10) and ``timeout_seconds`` (default 5.0). The defaults are
  provisional first-deployment values and must stay compatible with the stream duplicate-window guidance in
  20-NATS-Producer.md;
- ``[xml.inbound]``: ``max_stanza_bytes`` (default 262144), ``max_depth`` (32), ``max_attributes`` (128),
  ``max_extensions`` (128);
- ``[xml.outbound]``: ``max_request_bytes`` (default 524288), ``max_xml_bytes`` (262144), ``max_depth`` (32),
  ``max_attributes`` (128), ``max_extensions`` (128).

``[xmpp.disco]``, ``[xmpp.keepalive]``, ``[publication]``, ``[xml.inbound]``, and ``[xml.outbound]`` are optional
sections: an omitted section uses its documented defaults, and unknown keys at any level fail validation (there are
no ignored keys).
``config.example.toml`` at the repository root lists every key with placeholders or recommended values.

Secret handling
===============

``xmpp.password``, ``nats.password``, and ``nats.token`` are ``SecretStr`` values: their repr is masked and parser
errors never contain input values. Server URLs may carry credentials as ``user:password`` userinfo for nats-py;
stored URLs are ``str`` values whose repr renders through ``_redact_url``, so embedded credentials never appear in
any repr. Prefer ``${NAME}`` references over literal secrets in the file.

Public API: ``TlsMode``, ``InitialPresenceMode``, ``SaslMechanism``, ``DiscoConfig``, ``KeepaliveConfig``,
``XmppConfig``, ``NatsConfig``,
``StorageConfig``, ``ProbeConfig``, ``PublicationRetryConfig``, ``InboundXmlBudgets``, ``OutboundXmlBudgets``,
``XmlBudgets``, ``BridgeConfig``, ``ConfigurationError``, ``load_config``, and ``BRIDGE_ID_PATTERN`` (the subject-token
charset of 20-NATS-Producer.md, shared with ``nats_io.validation``).
"""

import ipaddress
import logging
import os
import re
import tomllib
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit

from pydantic import (
  BaseModel,
  ConfigDict,
  Field,
  SecretStr,
  ValidationError,
  ValidationInfo,
  field_validator,
  model_validator,
)

_ENV_FILE_VARIABLE = "XAB_CONFIG"

# Subject-token charset from 20-NATS-Producer.md: a bridgeId occupies exactly one NATS subject token. This is
# the charset's single home: nats_io.validation imports it for the same documented rule at subject-pattern
# construction time (a top-level import in the other direction is impossible: nats_io's package init imports
# this module through its connection module).
BRIDGE_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]+")
# The expected stream name is an opaque identifier; the bridge deliberately reuses the same conservative charset.
_STREAM_NAME_PATTERN = re.compile(r"[A-Za-z0-9_-]+")
_REFERENCE_NAME_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_WHITESPACE_PATTERN = re.compile(r"\s")
# Scheme-shaped guard for _redact_url's degraded display; the full URL rules live in NatsConfig.
_SCHEME_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*")

# Budget ceilings. Byte ceilings bound operator error only: a value at a ceiling can exceed a NATS or JetStream
# payload limit, so startup stream validation (20-NATS-Producer.md) is the enforcement point for that compatibility.
# Depth ceilings guard parser recursion; count ceilings keep pathological configurations out while staying generous.
# The keepalive time ceilings bound operator error the same way: a probe interval of a day is almost certainly a
# mistake, not an intent (docs/10-XMPP-Roadmap.md, Phase 0).
_MAX_XML_BYTES = 65_536 * 1024
_MAX_XML_DEPTH = 1024
_MAX_XML_COUNT = 65_536
_MAX_KEEPALIVE_INTERVAL_SECONDS = 86_400.0
_MAX_KEEPALIVE_TIMEOUT_SECONDS = 3_600.0
# The probe listener reads the request head with the stream limit set to max_request_bytes, so the floor must
# still fit the CRLFCRLF terminator and the smallest request line ("GET /health HTTP/1.1\r\n\r\n", 26 bytes);
# below it every probe would be answered 400 (40-Health-Probe.md, Minimal HTTP Contract).
_MIN_PROBE_REQUEST_BYTES = 64
_MAX_PROBE_REQUEST_BYTES = 1_048_576
_MAX_PROBE_HEADER_COUNT = 512
_MAX_PROBE_PENDING_CONNECTIONS = 65_535
_MAX_PROBE_READ_TIMEOUT_SECONDS = 3600.0
_MAX_PUBLICATION_ATTEMPTS = 100
_MAX_PUBLICATION_TIMEOUT_SECONDS = 600.0

_LOGGER = logging.getLogger(__name__)


class ConfigurationError(Exception):
  """Configuration cannot be parsed or validated; messages never echo secret-bearing input values."""


class TlsMode(StrEnum):
  """XMPP transport TLS selection. DISABLED is an explicit operator opt-out that startup warns about loudly."""

  STARTTLS = "STARTTLS"
  DIRECT_TLS = "DIRECT_TLS"
  DISABLED = "DISABLED"


class SaslMechanism(StrEnum):
  """SASL mechanisms the bridge can pin. The allowlist keeps operator intent predictable: SCRAM
  mechanisms avoid sending reusable credentials (RFC 7590) and are TLS-only in every mode — XmppConfig
  rejects a SCRAM pin together with ``tls_mode = "DISABLED"`` at load, and slixmpp's plaintext security
  policy remains the runtime backstop; PLAIN is the universal fallback and the only mechanism permitted
  on a plaintext stream (docs/00-Intro.md, transport-TLS opt-out)."""

  SCRAM_SHA_256 = "SCRAM-SHA-256"
  SCRAM_SHA_1 = "SCRAM-SHA-1"
  PLAIN = "PLAIN"


# SCRAM mechanisms refuse plaintext streams inside slixmpp's SASL security policy (see SaslMechanism), so
# pinning one with tls_mode DISABLED is a configuration contradiction rejected at load time instead of
# surfacing as a connect-time authentication failure.
_SCRAM_MECHANISMS = frozenset((SaslMechanism.SCRAM_SHA_256, SaslMechanism.SCRAM_SHA_1))


class InitialPresenceMode(StrEnum):
  """Who sends the first available presence after each fresh, non-resumed XMPP stream (30-NATS-RPC.md)."""

  BRIDGE = "BRIDGE"
  CLIENT = "CLIENT"


class _FrozenModel(BaseModel):
  """Base class of every configuration value object: instances never mutate and unknown keys never pass."""

  model_config = ConfigDict(frozen=True, extra="forbid")


class DiscoConfig(_FrozenModel):
  """The operator-configurable discovery surface: one identity and the XEP-0115 caps node (docs/00-Intro.md).

  The capability verification string is never configured: the ``xmpp`` wrapper derives it from the actually
  advertised disco#info with the slixmpp library's hash (docs/99-TODO.md records the algorithm limitation), and
  the advertised feature set is not configurable either: it is the library's session-bind feature set (the
  ``xmpp`` package docstring lists it), not an operator choice. ``caps_node`` must not contain ``#`` because the
  wire node is composed as ``caps_node#ver``; every other value choice is the operator's.
  """

  identity_category: str = Field(default="client", min_length=1)
  identity_type: str = Field(default="bot", min_length=1)
  identity_name: str = Field(default="xmpp-api-bridge", min_length=1)
  caps_node: str = Field(default="https://github.com/hurui200320/xmpp-api-bridge", min_length=1)

  @field_validator("identity_category", "identity_type", "identity_name", "caps_node")
  @classmethod
  def _reject_nul(cls, value: str, info: ValidationInfo) -> str:
    if "\0" in value:
      # One validator enforces the section's uniform NUL rule; the message names the offending field
      # like every other validator's message in this module does.
      raise ValueError(f"{info.field_name} must not contain NUL bytes")
    return value

  @field_validator("caps_node")
  @classmethod
  def _reject_fragment_separator(cls, value: str) -> str:
    # The caps node travels as `node#ver` on the wire (XEP-0115): a '#' inside the configured node would make
    # the composed node ambiguous for peers, so it is rejected at load instead of surfacing as wrong disco
    # answers at runtime.
    if "#" in value:
      raise ValueError("caps_node must not contain '#'; the verification string is appended as node#ver")
    return value


class KeepaliveConfig(_FrozenModel):
  """XEP-0199 server-probe cadence and deadline (docs/10-XMPP-Roadmap.md, Phase 0).

  The wrapper probes the server every ``interval_seconds`` and treats a missing reply within ``timeout_seconds``
  as a dead stream worth re-establishing; ``timeout_seconds`` must therefore stay below ``interval_seconds``,
  which the model validator enforces (probes must never overlap). Every other choice — aggressiveness, or
  disabling the probes with ``enabled = False`` — is the operator's; disabling keepalive leaves inbound pings,
  manual pings, and transport-loss recovery in place (docs/00-Intro.md).
  """

  enabled: bool = True
  interval_seconds: float = Field(default=300.0, gt=0, le=_MAX_KEEPALIVE_INTERVAL_SECONDS, allow_inf_nan=False)
  timeout_seconds: float = Field(default=30.0, gt=0, le=_MAX_KEEPALIVE_TIMEOUT_SECONDS, allow_inf_nan=False)

  @model_validator(mode="after")
  def _validate_deadline_below_interval(self) -> KeepaliveConfig:
    if self.timeout_seconds >= self.interval_seconds:
      raise ValueError("timeout_seconds must stay below interval_seconds so probes never overlap")
    return self


class XmppConfig(_FrozenModel):
  """XMPP account authentication, transport security, connect addressing, and keepalive session settings.

  Value validity is delegated to the executing layer (module docstring, "Validation layering"): the JID and
  resourcepart grammar is slixmpp's, enforced at connect time through the typed errors of the ``xmpp``
  wrapper, and the ``host`` endpoint string is used as-is against the platform resolver. This model validates
  only the bridge's own rules: the combinations below (resource versus a JID-embedded resourcepart,
  ``host``/``port`` pairing, ``tls_ca_file`` and SCRAM pins versus ``tls_mode = "DISABLED"``), the
  absolute-path requirement for ``tls_ca_file``, and the NUL-byte hygiene rule.

  ``resource`` and the JID-embedded resourcepart are mutually exclusive spellings of the same protocol value,
  so a configuration may carry either but not both. ``host``/``port`` override address selection as a pair; the
  unset pair delegates to slixmpp's SRV discovery (see the ``xmpp`` package docstring).
  """

  jid: str
  password: SecretStr = Field(min_length=1)
  tls_mode: TlsMode = TlsMode.STARTTLS
  resource: str | None = Field(default=None, min_length=1)
  tls_ca_file: str | None = Field(default=None, min_length=1)
  host: str | None = Field(default=None, min_length=1)
  port: int | None = Field(default=None, ge=1, le=65535)
  sasl_mechanism: SaslMechanism | None = None
  # The discovery advertisement surface ([xmpp.disco]); the whole section is optional with stable defaults.
  disco: DiscoConfig = Field(default_factory=DiscoConfig)
  # The keepalive probe surface ([xmpp.keepalive]); the whole section is optional with stable defaults.
  keepalive: KeepaliveConfig = Field(default_factory=KeepaliveConfig)

  @field_validator("jid")
  @classmethod
  def _validate_jid(cls, value: str) -> str:
    # Hygiene only (module docstring, "Validation layering"): the JID grammar is slixmpp's, and an unusable
    # value surfaces at connect time as XmppClientError through the xmpp wrapper's InvalidJID mapping.
    if "\0" in value:
      raise ValueError("jid must not contain NUL bytes")
    return value

  @field_validator("password")
  @classmethod
  def _validate_password(cls, value: SecretStr) -> SecretStr:
    # SASLprep refuses NUL in credentials, so slixmpp disconnects silently on such a value (the
    # classified-as-connection-error gap in docs/99-TODO.md); a NUL-bearing password can never
    # authenticate, so it is rejected here at load instead.
    if "\0" in value.get_secret_value():
      raise ValueError("password must not contain NUL bytes")
    return value

  @field_validator("resource")
  @classmethod
  def _validate_resource(cls, value: str | None) -> str | None:
    if value is None:
      return None
    # Hygiene only (module docstring, "Validation layering"); the resourcepart grammar is slixmpp's.
    if "\0" in value:
      raise ValueError("resource must not contain NUL bytes")
    return value

  @field_validator("tls_ca_file")
  @classmethod
  def _validate_tls_ca_file(cls, value: str | None) -> str | None:
    if value is None:
      return None
    if "\0" in value:
      raise ValueError("tls_ca_file must not contain NUL bytes")
    # Surface semantics, not value validation (module docstring, "Validation layering"): a daemon's working
    # directory is indeterminate, so only an absolute path has a deployment-independent meaning. Readability
    # and content are the TLS stack's to judge when the connect builds its context (XmppTlsError).
    if not Path(value).is_absolute():
      raise ValueError("tls_ca_file must be an absolute path")
    return value

  @field_validator("host")
  @classmethod
  def _validate_host(cls, value: str | None) -> str | None:
    if value is None:
      return None
    # Hygiene only (module docstring, "Validation layering"); the endpoint string is used as-is against the
    # platform resolver, whose accepted grammar is platform-dependent and therefore not re-implemented here.
    # A connect timeout names the configured endpoint (xmpp/client.py), so an unusable value stays traceable.
    if "\0" in value:
      raise ValueError("host must not contain NUL bytes")
    return value

  @model_validator(mode="after")
  def _validate_combinations(self) -> XmppConfig:
    _, _, remainder = self.jid.partition("@")
    _, _, jid_resource = remainder.partition("/")
    if jid_resource and self.resource is not None:
      raise ValueError("jid already carries a resourcepart; set either jid's resource or resource, not both")
    if (self.host is None) != (self.port is None):
      raise ValueError("host and port must be set together as an explicit connect endpoint, or both unset")
    if self.tls_ca_file is not None and self.tls_mode is TlsMode.DISABLED:
      raise ValueError("tls_ca_file has no effect with tls_mode DISABLED; remove it or re-enable transport TLS")
    if self.tls_mode is TlsMode.DISABLED and self.sasl_mechanism in _SCRAM_MECHANISMS:
      raise ValueError("SCRAM mechanisms require transport TLS; pin PLAIN or re-enable transport TLS")
    return self


class NatsConfig(_FrozenModel):
  """NATS connection, credentials, and the expected event stream.

  The section is passed to nats-py as-is: the validators below enforce only the bridge's own rules
  (URL scheme, whitespace, token-versus-user/password exclusion, stream name charset), and the
  bridge never replicates nats-py's connection semantics. The operator is responsible for a
  setting combination that nats-py honors; see the nats-py documentation for how it interprets
  server URLs and credential combinations.

  Stored server URLs redact their own repr; see the module docstring's "Secret handling" section.
  """

  servers: tuple[str, ...]
  user: str | None = Field(default=None, min_length=1)
  password: SecretStr | None = Field(default=None, min_length=1)
  token: SecretStr | None = Field(default=None, min_length=1)
  expected_stream: str

  @field_validator("servers")
  @classmethod
  def _validate_servers(cls, value: tuple[str, ...]) -> tuple[str, ...]:
    if not value:
      raise ValueError("at least one NATS server URL is required")
    for url in value:
      if "\0" in url:
        # Uniform NUL-byte hygiene (module docstring): a NUL would also render into the redacted
        # host text below, so this message omits the URL detail to keep diagnostics printable.
        raise ValueError("NATS server URL must not contain NUL bytes")
      if _WHITESPACE_PATTERN.search(url):
        raise ValueError(f"NATS server URL must not contain whitespace: {_redact_url(url)}")
      try:
        parts = urlsplit(url)
      except ValueError:
        # urlsplit refuses some malformed URLs wholesale (for example an unbalanced bracketed IPv6
        # host); _redact_url then degrades to the scheme plus a placeholder.
        raise ValueError(f"NATS server URL cannot be parsed: {_redact_url(url)}") from None
      if parts.scheme not in ("nats", "tls") or not parts.hostname:
        raise ValueError(f"NATS server URL must use nats:// or tls:// with a host: {_redact_url(url)}")
      if parts.query or parts.fragment:
        # nats-py gives query and fragment components no meaning; _redact_url drops them from the
        # message, so the rejected component's content cannot leak through it.
        raise ValueError(f"NATS server URL must not contain a query or fragment: {_redact_url(url)}")
      try:
        # Accessing .port parses and range-checks it; the property raises ValueError for an invalid port.
        _ = parts.port
      except ValueError:
        raise ValueError(f"NATS server URL has an invalid port: {_redact_url(url)}") from None
    # Wrap the validated URLs so every repr of the configuration stays credential-free (see _RedactedServerUrl).
    return tuple(_RedactedServerUrl(url) for url in value)

  @field_validator("user", "password", "token")
  @classmethod
  def _validate_credential_nul(cls, value: str | SecretStr | None) -> str | SecretStr | None:
    # Uniform NUL-byte hygiene (module docstring): a NUL is never meaningful in a credential and
    # could corrupt downstream log and protocol renderings, so no NATS credential carries one.
    if value is None:
      return None
    text = value.get_secret_value() if isinstance(value, SecretStr) else value
    if "\0" in text:
      raise ValueError("NATS credential must not contain NUL bytes")
    return value

  @field_validator("expected_stream")
  @classmethod
  def _validate_expected_stream(cls, value: str) -> str:
    if _STREAM_NAME_PATTERN.fullmatch(value) is None:
      raise ValueError("expected_stream must match [A-Za-z0-9_-]+")
    return value

  @model_validator(mode="after")
  def _validate_credential_combination(self) -> NatsConfig:
    if self.token is not None and (self.user is not None or self.password is not None):
      raise ValueError("nats token authentication excludes user/password authentication")
    if self.password is not None and self.user is None:
      raise ValueError("nats password requires user")
    return self


class StorageConfig(_FrozenModel):
  """Local persistent OMEMO state location."""

  state_dir: str

  @field_validator("state_dir")
  @classmethod
  def _validate_state_dir(cls, value: str) -> str:
    if not value:
      raise ValueError("state_dir must not be empty")
    if "\0" in value:
      raise ValueError("state_dir must not contain NUL bytes")
    if not Path(value).is_absolute():
      raise ValueError("state_dir must be an absolute path")
    return value


class ProbeConfig(_FrozenModel):
  """Minimal HTTP probe listener address and bounded-request settings (40-Health-Probe.md)."""

  listen_address: str
  listen_port: int = Field(ge=1, le=65535)
  max_request_bytes: int = Field(default=8192, ge=_MIN_PROBE_REQUEST_BYTES, le=_MAX_PROBE_REQUEST_BYTES)
  max_header_count: int = Field(default=64, ge=1, le=_MAX_PROBE_HEADER_COUNT)
  read_timeout_seconds: float = Field(default=5.0, gt=0, le=_MAX_PROBE_READ_TIMEOUT_SECONDS)
  max_pending_connections: int = Field(default=64, ge=1, le=_MAX_PROBE_PENDING_CONNECTIONS)

  @field_validator("listen_address")
  @classmethod
  def _validate_listen_address(cls, value: str) -> str:
    try:
      ipaddress.ip_address(value)
    except ValueError:
      raise ValueError("listen_address must be an IP address literal (IPv4 or IPv6), not a hostname") from None
    return value


class PublicationRetryConfig(_FrozenModel):
  """Bounded JetStream publish retry budget; every retry reuses the event's Nats-Msg-Id (20-NATS-Producer.md)."""

  max_attempts: int = Field(default=10, ge=1, le=_MAX_PUBLICATION_ATTEMPTS)
  timeout_seconds: float = Field(default=5.0, gt=0, le=_MAX_PUBLICATION_TIMEOUT_SECONDS)


class InboundXmlBudgets(_FrozenModel):
  """Per-stanza inbound admission limits (20-NATS-Producer.md, Inbound XML Admission)."""

  max_stanza_bytes: int = Field(default=262_144, ge=1, le=_MAX_XML_BYTES)
  max_depth: int = Field(default=32, ge=1, le=_MAX_XML_DEPTH)
  max_attributes: int = Field(default=128, ge=1, le=_MAX_XML_COUNT)
  max_extensions: int = Field(default=128, ge=1, le=_MAX_XML_COUNT)


class OutboundXmlBudgets(_FrozenModel):
  """Per-request outbound XML limits (30-NATS-RPC.md, Shared Raw XML Validation and Security)."""

  max_request_bytes: int = Field(default=524_288, ge=1, le=_MAX_XML_BYTES)
  max_xml_bytes: int = Field(default=262_144, ge=1, le=_MAX_XML_BYTES)
  max_depth: int = Field(default=32, ge=1, le=_MAX_XML_DEPTH)
  max_attributes: int = Field(default=128, ge=1, le=_MAX_XML_COUNT)
  max_extensions: int = Field(default=128, ge=1, le=_MAX_XML_COUNT)


class XmlBudgets(_FrozenModel):
  """Inbound and outbound XML budgets."""

  inbound: InboundXmlBudgets = Field(default_factory=InboundXmlBudgets)
  outbound: OutboundXmlBudgets = Field(default_factory=OutboundXmlBudgets)


class BridgeConfig(_FrozenModel):
  """Complete process configuration. Components receive the per-component sections, never this object."""

  bridge_id: str
  initial_presence_mode: InitialPresenceMode
  xmpp: XmppConfig
  nats: NatsConfig
  storage: StorageConfig
  probe: ProbeConfig
  publication: PublicationRetryConfig = Field(default_factory=PublicationRetryConfig)
  xml: XmlBudgets = Field(default_factory=XmlBudgets)

  @field_validator("bridge_id")
  @classmethod
  def _validate_bridge_id(cls, value: str) -> str:
    if BRIDGE_ID_PATTERN.fullmatch(value) is None:
      raise ValueError("bridge_id must match [A-Za-z0-9_-]+")
    return value


def _redact_url(url: str) -> str:
  """Render a server URL for diagnostic output from its routing components only.

  Used by NatsConfig validation errors and by the repr of the stored `_RedactedServerUrl` values. The URL is
  parsed into components and rebuilt from scheme, host, and port, so userinfo, path,
  query, and fragment content never reach a diagnostic message or a repr whatever they contain. A routing
  component that fails to parse (for example a non-numeric or out-of-range port) degrades to a
  placeholder instead of echoing its raw text, and a URL that cannot be parsed at all degrades to
  its scheme plus a placeholder.
  """
  scheme, _, _ = url.partition(":")
  if _SCHEME_PATTERN.fullmatch(scheme) is None:
    return "<server URL withheld>"
  try:
    parts = urlsplit(url)
  except ValueError:
    return f"{scheme}://<unparseable>"
  raw_host = parts.hostname or ""
  try:
    address = ipaddress.ip_address(raw_host)
  except ValueError:
    host_text = raw_host
  else:
    host_text = f"[{address.compressed}]" if address.version == 6 else address.compressed
  try:
    port = parts.port
  except ValueError:
    return f"{scheme}://{host_text}:<invalid>"
  port_text = "" if port is None else f":{port}"
  return f"{scheme}://{host_text}{port_text}"


class _RedactedServerUrl(str):
  """Stored server URL whose repr renders through _redact_url, keeping embedded credentials out of reprs."""

  __slots__ = ()

  def __repr__(self) -> str:
    return _redact_url(str(self))


def _format_validation_errors(exc: ValidationError) -> str:
  """Render validation failures as field paths plus reasons; deliberately omits offending input values."""
  lines: list[str] = []
  for error in exc.errors():
    # Model-level errors (for example the NATS credential combination) carry an empty loc and name their section
    # inside the reason text, so they render without a path instead of a broken "- : reason" line.
    loc = ".".join(str(part) for part in error["loc"])
    lines.append(f"- {loc}: {error['msg']}" if loc else f"- {error['msg']}")
  return "configuration validation failed:\n" + "\n".join(lines)


def _load_toml(path: Path) -> dict[str, Any]:
  """Read the TOML file; every failure becomes a ConfigurationError that never echoes file content."""
  try:
    with path.open("rb") as handle:
      return tomllib.load(handle)
  except FileNotFoundError as exc:
    raise ConfigurationError(f"configuration file not found: {path}") from exc
  except tomllib.TOMLDecodeError as exc:
    raise ConfigurationError(f"configuration file is not valid TOML: {path}: {exc}") from exc
  except UnicodeDecodeError as exc:
    # tomllib decodes the file itself, so a non-UTF-8 file (for example saved as UTF-16) would otherwise escape as
    # a raw UnicodeDecodeError; the codec message names only a byte offset, never file content.
    raise ConfigurationError(f"configuration file is not valid UTF-8: {path}: {exc}") from exc
  except ValueError as exc:
    # A path with embedded NUL bytes (or other path-syntax violations) raises ValueError instead of OSError;
    # os.environ values can never contain NUL, so this only guards direct callers of load_config. The codec and
    # TOML errors above are ValueError subclasses and are matched by their earlier clauses.
    raise ConfigurationError(f"configuration file path is not usable: {path}") from exc
  except OSError as exc:
    raise ConfigurationError(f"configuration file cannot be read: {path}: {exc.strerror}") from exc


def _join_path(prefix: str, key: str) -> str:
  """Build a dotted TOML key path for error messages; an empty prefix means a top-level key."""
  return f"{prefix}.{key}" if prefix else key


def _expand_string(text: str, env: Mapping[str, str], path: str) -> str:
  """Expand ${NAME} references in one string value; the module docstring defines the exact rules."""
  pieces: list[str] = []
  index = 0
  while index < len(text):
    dollar = text.find("$", index)
    if dollar == -1:
      pieces.append(text[index:])
      break
    pieces.append(text[index:dollar])
    if text.startswith("$${", dollar):
      pieces.append("${")
      index = dollar + 3
    elif text.startswith("${", dollar):
      end = text.find("}", dollar + 2)
      if end == -1:
        raise ConfigurationError(f"unterminated ${{NAME}} reference in configuration value at {path}")
      name = text[dollar + 2 : end]
      if _REFERENCE_NAME_PATTERN.fullmatch(name) is None:
        # The key path already locates the value in the file, so the malformed text itself is not echoed.
        raise ConfigurationError(f"invalid environment variable reference at {path}")
      if name not in env:
        raise ConfigurationError(f"environment variable {name} referenced at {path} is not set")
      # The substituted value is appended as-is and never rescanned: expansion stays single-pass.
      pieces.append(env[name])
      index = end + 1
    else:
      pieces.append("$")
      index = dollar + 1
  return "".join(pieces)


def _expand_value(node: Any, env: Mapping[str, str], path: str) -> Any:
  """Recursively expand references in every string leaf, tracking the TOML key path for errors."""
  if isinstance(node, str):
    return _expand_string(node, env, path)
  if isinstance(node, dict):
    entries = cast("dict[Any, Any]", node)
    return {str(key): _expand_value(item, env, _join_path(path, str(key))) for key, item in entries.items()}
  if isinstance(node, list):
    items = cast("list[Any]", node)
    return [_expand_value(item, env, f"{path}[{index}]") for index, item in enumerate(items)]
  return node


def load_config(environ: Mapping[str, str] | None = None) -> BridgeConfig:
  """Parse the process configuration and return the frozen value objects.

  Reads ``XAB_CONFIG`` from ``os.environ`` (or the given mapping, which tests use for hermetic runs) pointing at
  the TOML file, expands ``${NAME}`` references against the same mapping, and validates the result. Raises
  ``ConfigurationError`` with actionable, value-free messages on any failure.
  """
  env = os.environ if environ is None else environ
  file_path = env.get(_ENV_FILE_VARIABLE)
  if not file_path:
    raise ConfigurationError(f"{_ENV_FILE_VARIABLE} must be set to the path of the TOML configuration file")
  raw = _load_toml(Path(file_path))
  expanded = _expand_value(raw, env, "")
  try:
    config = BridgeConfig.model_validate(expanded)
  except ValidationError as exc:
    # from None keeps pydantic's original exception out of any traceback: its repr echoes input values, which
    # would leak secrets when the ConfigurationError goes unhandled. The message below already carries every
    # error's field path and reason, so chaining adds nothing for the operator.
    raise ConfigurationError(_format_validation_errors(exc)) from None
  if config.xmpp.tls_mode is TlsMode.DISABLED:
    _LOGGER.warning(
      "XMPP transport TLS is DISABLED by configuration: credentials and stanza plaintext cross the network "
      "unencrypted. This mode is for isolated deployments only and is strongly discouraged (see docs/00-Intro.md)."
    )
  return config
