"""Unit tests for the expected-stream validation rules (nats_io.validation).

The rules are pure functions over plain value objects, so these tests need neither a broker nor mocks;
the broker-facing behavior of the validator is covered by the integration tests, and the wrapper wiring
around the rules by test_nats_connection.py.
"""

import unittest

from xmpp_api_bridge.nats_io.validation import (
  StreamFacts,
  StreamValidationOutcome,
  ValidationFailureReason,
  expected_event_subject_pattern,
  validate_stream_facts,
)

_BRIDGE_ID = "bridge-test"
_PATTERN = "xmpp.v1.event.bridge-test.>"
_STREAM = "bridge-test-events"


def _facts(
  *,
  name: str = _STREAM,
  subjects: tuple[str, ...] = (_PATTERN,),
  retention: str = "limits",
  storage: str = "file",
) -> StreamFacts:
  """One valid event stream (File storage, Limits retention, exact capture pattern) with per-field overrides."""
  return StreamFacts(name=name, subjects=subjects, retention=retention, storage=storage)


def _validate(facts: StreamFacts) -> StreamValidationOutcome:
  return validate_stream_facts(facts, expected_stream=_STREAM, subject_pattern=_PATTERN)


class SubjectPatternTest(unittest.TestCase):
  def test_pattern_is_the_bridge_scoped_capture_wildcard(self) -> None:
    self.assertEqual(expected_event_subject_pattern(_BRIDGE_ID), _PATTERN)

  def test_pattern_occupies_exactly_one_subject_token(self) -> None:
    # A bridgeId with the documented charset never introduces wildcard or separator tokens of its own.
    self.assertEqual(expected_event_subject_pattern("a-b_c1"), "xmpp.v1.event.a-b_c1.>")

  def test_pattern_rejects_a_bridge_id_outside_the_documented_token_charset(self) -> None:
    for bridge_id in ("", "has.dot", "has space", "star*", "greater>", "slash/", "tab\t"):
      with self.subTest(bridge_id=bridge_id):
        with self.assertRaises(ValueError):
          expected_event_subject_pattern(bridge_id)


class ValidStreamTest(unittest.TestCase):
  def test_limits_retention_with_file_storage_is_valid(self) -> None:
    outcome = _validate(_facts())
    self.assertTrue(outcome.ok)
    self.assertIsNone(outcome.reason)
    self.assertEqual(outcome.detail, "")

  def test_workqueue_retention_with_file_storage_is_valid(self) -> None:
    outcome = _validate(_facts(retention="workqueue"))
    self.assertTrue(outcome.ok)
    self.assertIsNone(outcome.reason)


class RejectedStreamTest(unittest.TestCase):
  def test_subject_mismatch_when_the_pattern_is_missing(self) -> None:
    outcome = _validate(_facts(subjects=()))
    self.assertFalse(outcome.ok)
    self.assertEqual(outcome.reason, ValidationFailureReason.SUBJECT_MISMATCH)
    self.assertIn(_PATTERN, outcome.detail)

  def test_subject_mismatch_when_an_extra_subject_is_captured(self) -> None:
    outcome = _validate(_facts(subjects=(_PATTERN, "unrelated.hierarchy.>")))
    self.assertEqual(outcome.reason, ValidationFailureReason.SUBJECT_MISMATCH)
    self.assertIn("unrelated.hierarchy.>", outcome.detail)

  def test_subject_mismatch_when_the_wildcard_is_not_terminal(self) -> None:
    outcome = _validate(_facts(subjects=("xmpp.v1.event.bridge-test.*",)))
    self.assertEqual(outcome.reason, ValidationFailureReason.SUBJECT_MISMATCH)

  def test_subject_mismatch_when_the_pattern_only_prefixes_the_subject(self) -> None:
    # The stream must capture exactly the pattern, not a token-wise narrower or wider hierarchy.
    outcome = _validate(_facts(subjects=(f"{_PATTERN}extra",)))
    self.assertEqual(outcome.reason, ValidationFailureReason.SUBJECT_MISMATCH)

  def test_interest_retention_is_rejected(self) -> None:
    # Interest retention is forbidden outright: a message with no matching consumer can be removed
    # immediately (docs/20-NATS-Producer.md, Retention Policy Selection).
    outcome = _validate(_facts(retention="interest"))
    self.assertEqual(outcome.reason, ValidationFailureReason.UNSUPPORTED_RETENTION)
    self.assertIn("interest", outcome.detail)

  def test_unknown_retention_is_rejected_with_the_server_value(self) -> None:
    outcome = _validate(_facts(retention="fancy"))
    self.assertEqual(outcome.reason, ValidationFailureReason.UNSUPPORTED_RETENTION)
    self.assertIn("fancy", outcome.detail)

  def test_memory_storage_is_rejected(self) -> None:
    outcome = _validate(_facts(storage="memory"))
    self.assertEqual(outcome.reason, ValidationFailureReason.UNSUPPORTED_STORAGE)
    self.assertIn("memory", outcome.detail)

  def test_unknown_storage_is_rejected(self) -> None:
    outcome = _validate(_facts(storage="ssd"))
    self.assertEqual(outcome.reason, ValidationFailureReason.UNSUPPORTED_STORAGE)
    self.assertIn("ssd", outcome.detail)

  def test_the_most_bridge_specific_reason_wins_when_several_deviations_exist(self) -> None:
    outcome = _validate(_facts(subjects=(), retention="interest", storage="memory"))
    self.assertEqual(outcome.reason, ValidationFailureReason.SUBJECT_MISMATCH)

  def test_retention_is_reported_before_storage_when_both_are_unsupported(self) -> None:
    outcome = _validate(_facts(retention="interest", storage="memory"))
    self.assertEqual(outcome.reason, ValidationFailureReason.UNSUPPORTED_RETENTION)


class StreamValidationOutcomeTest(unittest.TestCase):
  def test_invalid_always_carries_a_reason_and_detail(self) -> None:
    for reason in ValidationFailureReason:
      outcome = StreamValidationOutcome.invalid(reason, "detail text")
      self.assertFalse(outcome.ok)
      self.assertEqual(outcome.reason, reason)
      self.assertEqual(outcome.detail, "detail text")


if __name__ == "__main__":
  unittest.main()
