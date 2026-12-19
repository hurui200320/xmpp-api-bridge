"""Schema gate for docs/nats-schema.yaml (see AGENTS.md, "Testing").

The schema is part of the design source of truth, so CI runs this module as its own discovery step before lint and
typecheck: an invalid schema must fail first. Two properties are enforced:

1. The document declares JSON Schema 2020-12 and passes metaschema validation.
2. Every `$ref` and `$dynamicRef` in the document resolves inside the same document.

Property 2 is a full document walk instead of instance validation, because `jsonschema` resolves references lazily
while validating: a probe instance that never descends into a branch (a failing `anyOf` branch, an absent `properties`
key) leaves a dangling reference in that branch undetected. Resolution follows RFC 6901 JSON Pointer including the
`~0`/`~1` unescaping. External (non-fragment) references are rejected so the wire contract stays one self-contained
file. Schema values stay `Any` at the YAML/JSON boundary, mirroring the JSON-boundary exception in AGENTS.md.
"""

import unittest
from pathlib import Path
from typing import Any, cast

import yaml
from jsonschema import Draft202012Validator

_SCHEMA_PATH = Path(__file__).resolve().parent.parent / "docs" / "nats-schema.yaml"
_REQUIRED_DIALECT = "https://json-schema.org/draft/2020-12/schema"
# Keywords carrying a reference URI. A non-string value there is the metaschema check's job.
_REFERENCE_KEYS = frozenset({"$ref", "$dynamicRef"})


def _load_schema() -> dict[str, Any]:
  """Load the schema document, failing on a non-mapping root."""
  loaded: Any = yaml.safe_load(_SCHEMA_PATH.read_text(encoding="utf-8"))
  if not isinstance(loaded, dict):
    raise AssertionError(f"{_SCHEMA_PATH} must contain a top-level YAML mapping")
  return cast("dict[str, Any]", loaded)


def _collect_references(node: Any) -> list[str]:
  """Return every reference string anywhere in the schema document, in document order."""
  found: list[str] = []
  if isinstance(node, dict):
    # isinstance narrows Any to dict[Unknown, Unknown]; cast back so Unknown cannot leak (see AGENTS.md).
    for key, value in cast("dict[Any, Any]", node).items():
      if key in _REFERENCE_KEYS and isinstance(value, str):
        found.append(value)
      else:
        found.extend(_collect_references(value))
  elif isinstance(node, list):
    for item in cast("list[Any]", node):
      found.extend(_collect_references(item))
  return found


def _resolve_pointer(document: Any, pointer: str) -> Any:
  """Resolve an RFC 6901 JSON Pointer (the fragment without its leading '#').

  Raises KeyError when the pointer leaves the document, names a missing key or index, or is not a fragment pointer.
  """
  current: Any = document
  if pointer == "":
    return current
  if not pointer.startswith("/"):
    raise KeyError(f"unsupported JSON Pointer {pointer!r}")
  for raw_token in pointer[1:].split("/"):
    token = raw_token.replace("~1", "/").replace("~0", "~")
    if isinstance(current, dict):
      # isinstance narrows Any to dict[Unknown, Unknown]; cast back so Unknown cannot leak (see AGENTS.md).
      mapping = cast("dict[Any, Any]", current)
      if token not in mapping:
        raise KeyError(f"JSON Pointer {pointer!r}: key {token!r} not found")
      current = mapping[token]
    elif isinstance(current, list):
      # isinstance narrows Any to list[Unknown]; cast back so Unknown cannot leak (see AGENTS.md).
      items = cast("list[Any]", current)
      # RFC 6901 array indices are base-ten without leading zeros; '-' names an unresolvable virtual position.
      index_is_valid = token.isascii() and token.isdigit() and (token == "0" or not token.startswith("0"))
      if not index_is_valid:
        raise KeyError(f"JSON Pointer {pointer!r}: invalid array index {token!r}")
      index = int(token)
      if index >= len(items):
        raise KeyError(f"JSON Pointer {pointer!r}: index {index} out of range")
      current = items[index]
    else:
      raise KeyError(f"JSON Pointer {pointer!r} cannot descend into {type(current).__name__}")
  return current


class NatsSchemaGateTest(unittest.TestCase):
  def test_schema_is_valid_and_self_contained(self) -> None:
    schema = _load_schema()
    self.assertEqual(schema.get("$schema"), _REQUIRED_DIALECT, "the gate pins the declared schema dialect")
    self.assertIsInstance(schema.get("$defs"), dict)
    self.assertTrue(schema["$defs"], "$defs must not be empty")
    Draft202012Validator.check_schema(schema)
    references = _collect_references(schema)
    # The gate must never pass vacuously: the wire contract references its $defs today.
    self.assertTrue(references, "no $ref/$dynamicRef found; the walk no longer covers this schema")
    broken: list[str] = []
    for reference in sorted(set(references)):
      if not reference.startswith("#"):
        broken.append(f"{reference}: external references are forbidden; keep the schema one self-contained file")
        continue
      try:
        _resolve_pointer(schema, reference[1:])
      except KeyError as error:
        broken.append(str(error))
    self.assertEqual(broken, [], "\n" + "\n".join(broken))


class PointerResolutionTest(unittest.TestCase):
  def test_empty_pointer_returns_root(self) -> None:
    document: dict[str, Any] = {"x": 1}
    self.assertEqual(_resolve_pointer(document, ""), document)

  def test_unescapes_pointer_tokens(self) -> None:
    document: dict[str, Any] = {"a/b": {"c~d": 1}}
    self.assertEqual(_resolve_pointer(document, "/a~1b/c~0d"), 1)

  def test_missing_key_raises(self) -> None:
    with self.assertRaises(KeyError):
      _resolve_pointer({"a": {}}, "/a/b")

  def test_non_pointer_fragment_raises(self) -> None:
    with self.assertRaises(KeyError):
      _resolve_pointer({"a": 1}, "a")

  def test_indexes_arrays(self) -> None:
    document: dict[str, Any] = {"a": [10, 20]}
    self.assertEqual(_resolve_pointer(document, "/a/1"), 20)

  def test_invalid_array_indices_raise(self) -> None:
    for pointer in ("/a/x", "/a/01", "/a/2", "/a/-"):
      with self.assertRaises(KeyError, msg=f"pointer {pointer!r} must not resolve"):
        _resolve_pointer({"a": [10, 20]}, pointer)


class ReferenceCollectionTest(unittest.TestCase):
  def test_finds_nested_references(self) -> None:
    document: dict[str, Any] = {
      "properties": {"a": {"$ref": "#/$defs/A"}},
      "items": [{"allOf": [{"$ref": "#/$defs/B"}]}],
    }
    self.assertEqual(_collect_references(document), ["#/$defs/A", "#/$defs/B"])

  def test_skips_non_string_reference_values(self) -> None:
    # A non-string $ref fails the metaschema check; the walk itself must not crash on it.
    document: dict[str, Any] = {"$ref": 5, "x": {"$ref": "#/$defs/A"}}
    self.assertEqual(_collect_references(document), ["#/$defs/A"])


if __name__ == "__main__":
  unittest.main()
