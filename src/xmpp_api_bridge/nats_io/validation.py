"""Expected-stream validation rules for the bridge's event stream.

The behavioral contract lives in docs/20-NATS-Producer.md (Subject and Stream Model, Retention Policy
Selection); this module implements the rule evaluation over plain value objects (AGENTS.md, "Value objects
over transport payloads") so the rules are unit-testable without a broker or mocks.

The bridge validates the expected stream read-only: it only inspects stream information and never creates,
mutates, or deletes streams, retention settings, or consumers (docs/20-NATS-Producer.md, Configuration
Ownership). Which connection a validation result belongs to, and when it may be reported, is decided by the
``connection`` module.

MISSING versus inspection failures: an account without the JetStream stream-info permission for a stream
cannot distinguish "the stream does not exist" from "the account may not inspect it"; both surface as
inspection failures (see ``InspectionError`` in the ``wire`` module). ``MISSING`` is only reported when the
inspection itself succeeded and no stream carries the expected name.

Package-internal module: other packages import the public names from ``xmpp_api_bridge.nats_io``.

Public API: ``StreamFacts``, ``ValidationFailureReason``, ``StreamValidationOutcome``,
``validate_stream_facts``, ``event_subject``, and ``expected_event_subject_pattern``.
"""

from dataclasses import dataclass
from enum import StrEnum

from xmpp_api_bridge.config import BRIDGE_ID_PATTERN

# docs/20-NATS-Producer.md, Subject and Stream Model: bridgeId must occupy exactly one subject token. The
# compiled charset lives at its single home in config.py (BRIDGE_ID_PATTERN), next to the bridge_id rule that
# first enforces it at parse time; this module applies the same rule when it builds the event subjects and the
# subject pattern.

# Raw JetStream wire values of StreamFacts.retention and StreamFacts.storage, kept as plain strings so an
# unknown server-reported value flows through the projection and fails validation loudly with the server's
# own value in the detail, instead of failing to parse into an enum. Only Limits and WorkQueue retention
# are supported (docs/20-NATS-Producer.md, Retention Policy Selection); Interest is forbidden there because
# a message on a subject with no matching consumer can be removed immediately. File storage is required so
# events survive broker restarts (docs/20-NATS-Producer.md, Subject and Stream Model).
_SUPPORTED_RETENTIONS = frozenset({"limits", "workqueue"})
_SUPPORTED_STORAGE = frozenset({"file"})


class ValidationFailureReason(StrEnum):
  """Why the inspected stream is not the documented event stream; absent (None) on success.

  ``INSPECTION_UNAUTHORIZED`` covers both a missing stream-info permission and a JetStream API that could
  not serve the request at all; nats-py reports both as an unanswered request (see ``wire.InspectionError``).
  It is therefore not proof of a permission gap, and a consumer MUST NOT treat it as a terminal
  configuration verdict.

  ``NOT_CONNECTED`` is not a stream deviation: it reports that no inspection ran because the wrapper had no
  live connection (``NatsConnection.validate_expected_stream``), so nothing was validated for any connection.
  """

  MISSING = "MISSING"
  SUBJECT_MISMATCH = "SUBJECT_MISMATCH"
  UNSUPPORTED_RETENTION = "UNSUPPORTED_RETENTION"
  UNSUPPORTED_STORAGE = "UNSUPPORTED_STORAGE"
  INSPECTION_UNAUTHORIZED = "INSPECTION_UNAUTHORIZED"
  INSPECTION_FAILURE = "INSPECTION_FAILURE"
  NOT_CONNECTED = "NOT_CONNECTED"


def _require_subject_token(value: str, name: str) -> None:
  """Reject a subject component outside the documented one-token charset (docs/20-NATS-Producer.md)."""
  if BRIDGE_ID_PATTERN.fullmatch(value) is None:
    raise ValueError(f"{name} must match [A-Za-z0-9_-]+ so it occupies one subject token: {value!r}")


def _bridge_subject_prefix(bridge_id: str) -> str:
  """The event hierarchy's bridge-scoped prefix; this helper is the single home of its literal shape.

  ``bridge_id`` must occupy exactly one subject token (docs/20-NATS-Producer.md, Subject and Stream
  Model); a value outside the documented charset is rejected instead of building subjects for the
  wrong subject hierarchy.
  """
  _require_subject_token(bridge_id, "bridgeId")
  return f"xmpp.v1.event.{bridge_id}."


def event_subject(bridge_id: str, kind: str) -> str:
  """The exact event subject of one event kind for one bridge (docs/20-NATS-Producer.md, Subject and Stream Model).

  Both components must occupy exactly one subject token each. The publisher passes its literal kind
  ("connection" in this slice), so a malformed kind is a programming bug and is rejected instead of
  producing a subject the events could not be consumed under.
  """
  _require_subject_token(kind, "the event kind")
  return f"{_bridge_subject_prefix(bridge_id)}{kind}"


def expected_event_subject_pattern(bridge_id: str) -> str:
  """The exact subject pattern the expected stream must capture (docs/20-NATS-Producer.md).

  Built from the same prefix as ``event_subject``, so the pattern captures every event kind of the
  bridge and cannot drift from the concrete event subjects.
  """
  return f"{_bridge_subject_prefix(bridge_id)}>"


@dataclass(frozen=True, slots=True)
class StreamFacts:
  """Plain-value projection of one inspected stream's configuration.

  ``retention`` and ``storage`` carry the raw JetStream wire values ("limits", "file", ...): nats-py
  fills its API models straight from the server's JSON without enum conversion, so the raw values are
  also what the projection sees.
  """

  name: str
  subjects: tuple[str, ...]
  retention: str
  storage: str


@dataclass(frozen=True, slots=True)
class StreamValidationOutcome:
  """Result of one stream validation.

  ``reason`` is None exactly when ``ok``; ``detail`` is human-readable, log-safe text naming the stream
  and the deviation, or the empty string on success.
  """

  ok: bool
  reason: ValidationFailureReason | None
  detail: str

  @classmethod
  def valid(cls) -> StreamValidationOutcome:
    """The inspected stream is the documented event stream."""
    return cls(ok=True, reason=None, detail="")

  @classmethod
  def invalid(cls, reason: ValidationFailureReason, detail: str) -> StreamValidationOutcome:
    """The inspected stream is unusable for the given reason; detail names it for the operator."""
    return cls(ok=False, reason=reason, detail=detail)


def validate_stream_facts(facts: StreamFacts, *, expected_stream: str, subject_pattern: str) -> StreamValidationOutcome:
  """Evaluate one inspected stream against the documented event-stream shape.

  The checks run in the order subjects, retention, storage, so a stream with several deviations reports
  the most bridge-specific one. ``expected_stream`` exists for complete failure details; the facts were
  looked up by that name, so the name itself needs no rule.
  """
  if facts.subjects != (subject_pattern,):
    return StreamValidationOutcome.invalid(
      ValidationFailureReason.SUBJECT_MISMATCH,
      f"stream {facts.name!r} must capture exactly {subject_pattern!r} but captures {list(facts.subjects)!r}",
    )
  if facts.retention not in _SUPPORTED_RETENTIONS:
    return StreamValidationOutcome.invalid(
      ValidationFailureReason.UNSUPPORTED_RETENTION,
      f"stream {facts.name!r} uses retention {facts.retention!r}; only 'limits' and 'workqueue' are "
      "supported (docs/20-NATS-Producer.md, Retention Policy Selection)",
    )
  if facts.storage not in _SUPPORTED_STORAGE:
    return StreamValidationOutcome.invalid(
      ValidationFailureReason.UNSUPPORTED_STORAGE,
      f"stream {facts.name!r} uses storage {facts.storage!r}; only 'file' storage survives broker restarts",
    )
  return StreamValidationOutcome.valid()
