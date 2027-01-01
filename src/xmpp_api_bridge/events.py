"""Typed event values: the bridge-side single home of the NATS event payload vocabulary.

The wire contract lives in docs/nats-schema.yaml (``EventBase``, ``ConnectionState``,
``ConnectionEvent``) and the identity and ordering rules in docs/20-NATS-Producer.md (Event
Envelope and Identity, Unified Ingestion and Publication Order); this module implements the
bridge-side value objects for them. The XMPP layer builds events, the nats_io publication layer
serializes and publishes them; neither decodes or re-validates payloads by hand elsewhere.

Validity is enforced at construction, so an invalid event value cannot exist and the publication
path never rejects one (issue #11, "reject invalid event values before publish"). Whether the
serialized shape matches the schema is proven by the test suites, which validate every state's
payload against the real schema document with format checking enabled; the runtime path
deliberately does not re-validate against the YAML file.

``eventId`` is assigned by the factory at observation time and never changes afterwards, which is
what makes publication retries reuse one ``Nats-Msg-Id`` (docs/20-NATS-Producer.md, Event Envelope
and Identity). ``streamEpoch`` and the connection projection are caller-owned; the publisher never
allocates a fresh epoch (issue #11 non-goal).

MessageEvent and PresenceEvent values arrive with their own slices; this module owns the
ConnectionEvent family only.

Public API: ``ConnectionState``, ``ConnectionProjection``, and ``ConnectionEvent``.
"""

import uuid
from datetime import UTC, datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ConnectionState(StrEnum):
  """The XMPP logical-stream states of a ConnectionEvent (docs/nats-schema.yaml, ConnectionState)."""

  CONNECTED = "CONNECTED"
  RESUMED = "RESUMED"
  RECONNECTED_FRESH = "RECONNECTED_FRESH"
  DISCONNECTED = "DISCONNECTED"


class _FrozenModel(BaseModel):
  """Base class of the event value objects: instances never mutate and unknown keys never pass."""

  model_config = ConfigDict(frozen=True, extra="forbid")


class ConnectionProjection(_FrozenModel):
  """The typed connection projection of a ConnectionEvent (docs/nats-schema.yaml, ConnectionEvent.connection)."""

  state: ConnectionState
  reason: str | None = None


class ConnectionEvent(_FrozenModel):
  """One immutable XMPP logical-stream observation in the documented envelope shape.

  ``raw_xml`` is typed ``None`` because a connection event has no synthetic XMPP stanza
  (docs/nats-schema.yaml, ConnectionEvent); message and presence events will carry their
  complete accepted stanza there. ``kind`` is fixed so only connection events can be built.
  """

  event_id: str = Field(min_length=1, serialization_alias="eventId")
  stream_epoch: str = Field(serialization_alias="streamEpoch")
  received_at: datetime = Field(serialization_alias="receivedAt")
  raw_xml: None = Field(default=None, serialization_alias="rawXml")
  kind: Literal["CONNECTION"] = "CONNECTION"
  connection: ConnectionProjection

  @field_validator("stream_epoch")
  @classmethod
  def _validate_stream_epoch(cls, value: str) -> str:
    # The schema pins format uuid; enforcing the canonical hyphenated form keeps every
    # serialized event byte-stable across retries, which the Nats-Msg-Id dedup relies on.
    try:
      parsed = uuid.UUID(value)
    except ValueError:
      raise ValueError("stream_epoch must be a canonical UUID string") from None
    if str(parsed) != value:
      raise ValueError("stream_epoch must be a canonical UUID string")
    return value

  @field_validator("received_at")
  @classmethod
  def _validate_received_at(cls, value: datetime) -> datetime:
    # The schema pins format date-time (RFC 3339), which requires an explicit offset.
    if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
      raise ValueError("received_at must be timezone-aware")
    return value

  @classmethod
  def create(
    cls,
    *,
    stream_epoch: str,
    state: ConnectionState,
    reason: str | None = None,
    received_at: datetime | None = None,
  ) -> ConnectionEvent:
    """Build one event with a freshly assigned eventId and the bridge-local observation time.

    ``streamEpoch`` and the projection fields are the caller's; ``eventId`` is bridge-assigned
    here exactly once (module docstring). ``receivedAt`` is the observation time: the current
    bridge-local time by default, or the caller-recorded moment when the observation itself was
    timestamped earlier — the application coordinator records it when the XMPP wrapper reports
    the transition, so an event published after a suspension on the ordered path still carries
    the moment the transition was observed.
    """
    return cls(
      event_id=str(uuid.uuid4()),
      stream_epoch=stream_epoch,
      received_at=received_at if received_at is not None else datetime.now(UTC),
      connection=ConnectionProjection(state=state, reason=reason),
    )

  @property
  def is_stream_boundary(self) -> bool:
    """True for the states that open or re-open the logical stream.

    DISCONNECTED records a loss of transport continuity and selects no new epoch
    (docs/20-NATS-Producer.md, Client-Built Presence State), so only the other three states
    mark the boundary whose first PubAck ends the startup phase (docs/40-Health-Probe.md,
    Readiness Conditions).
    """
    return self.connection.state is not ConnectionState.DISCONNECTED

  def to_json_bytes(self) -> bytes:
    """Serialize to the schema's exact ConnectionEvent shape as compact UTF-8 JSON.

    The serialization aliases above are the single home of the wire field-name mapping
    (docs/nats-schema.yaml), so the model definition is the only place a payload field can drift from
    the value objects; this method only fixes the encoding (compact UTF-8 JSON, by-alias key order =
    declaration order). Pydantic serializes a UTC ``received_at`` with the RFC 3339 "Z" designator.
    """
    return self.model_dump_json(by_alias=True).encode()
