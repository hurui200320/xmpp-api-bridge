"""JSON encoding for SQLite TEXT columns.

Single home for the compact serialization convention shared by the OMEMO
key/value storage and the JSON-bearing tables of the bridge.
"""

import json
from typing import cast

type JsonValue = None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]


def dumps_json(value: object) -> str:
  """Serialize a JSON-compatible value compactly (no whitespace) for storage.

  ``allow_nan=False`` keeps stored text strictly valid JSON; ``NaN``/``Infinity``
  fail at write time instead of producing values external JSON consumers
  cannot read back.
  """
  return json.dumps(value, separators=(",", ":"), allow_nan=False)


def loads_json(raw: str) -> JsonValue:
  """Decode a JSON column value.

  ``json.loads`` returns ``Any``; this cast marks the JSON boundary where the
  dynamic result becomes the recursive :data:`JsonValue` type.
  """
  return cast("JsonValue", json.loads(raw))
