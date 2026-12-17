"""Shared constrained primitives for the API models.

The device id bounds and the fingerprint patterns are repeated across several
schemas in docs/api/openapi.yaml; the constants here keep each of them defined
exactly once.
"""

from enum import StrEnum
from typing import Annotated

from pydantic import Field

DEVICE_ID_MIN = 1
DEVICE_ID_MAX = 4294967295

# Curve25519 fingerprint as returned by the API: 64 lowercase hex characters.
FINGERPRINT_PATTERN = r"^[0-9a-f]{64}$"
# Trust input accepts either case and is normalized before storage (schema TrustRequest).
FINGERPRINT_INPUT_PATTERN = r"^[0-9a-fA-F]{64}$"

type NonEmptyString = Annotated[str, Field(min_length=1)]


class TrustLevel(StrEnum):
  """Trust state of an OMEMO device (schema TrustLevel)."""

  BLINDLY_TRUSTED = "blindly_trusted"
  TRUSTED = "trusted"
  DISTRUSTED = "distrusted"
  UNDECIDED = "undecided"
