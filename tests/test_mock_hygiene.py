"""Static gate for the mock hygiene rules (see AGENTS.md, "Mock hygiene").

Scans every Python file under tests/ (all suites, helper modules and this gate
itself) with the AST: direct mock constructor calls (the unittest.mock
constructor family, see `_MOCK_CONSTRUCTORS`) must pin a spec (keyword or
first positional argument, not a literal `None`), and calls into the
mock.patch family must not carry a truthy `create=` constant, because that
lets patched names invent attributes that do not exist on the real object.

Import resolution is purely lexical: a bare name that matches a known
unittest.mock symbol counts as that symbol even when no matching import is
visible, while a dotted name only counts when its head resolves to the
unittest.mock module (directly or through an alias) or to a from-imported
unittest.mock symbol (so `patch.object` after `from unittest.mock import patch`
resolves to `patch.object`).
"""

import ast
import unittest
from pathlib import Path

# The unittest.mock constructor family. PropertyMock inherits Mock.__init__, so
# its first positional argument is the spec; there is no NonCallableAsyncMock.
_MOCK_CONSTRUCTORS = frozenset(
  {
    "AsyncMock",
    "MagicMock",
    "Mock",
    "NonCallableMagicMock",
    "NonCallableMock",
    "PropertyMock",
  }
)
_SPEC_KEYWORDS = frozenset({"spec", "spec_set"})
# The mock.patch family; any call into it with a truthy create= is rejected.
_PATCH_SYMBOLS = frozenset({"patch", "patch.object", "patch.dict", "patch.multiple"})


def _dotted_name(node: ast.expr) -> str | None:
  parts: list[str] = []
  current = node
  while isinstance(current, ast.Attribute):
    parts.append(current.attr)
    current = current.value
  if not isinstance(current, ast.Name):
    return None
  parts.append(current.id)
  return ".".join(reversed(parts))


def _collect_aliases(tree: ast.Module) -> tuple[dict[str, str], dict[str, str]]:
  """Return (symbol aliases, module aliases) for unittest.mock imports."""
  from_aliases: dict[str, str] = {}
  module_aliases: dict[str, str] = {}
  for node in ast.walk(tree):
    if isinstance(node, ast.ImportFrom):
      for alias in node.names:
        local = alias.asname or alias.name
        if node.module == "unittest.mock":
          from_aliases[local] = alias.name
        elif node.module == "unittest" and alias.name == "mock":
          module_aliases[local] = "unittest.mock"
    elif isinstance(node, ast.Import):
      for alias in node.names:
        if alias.name == "unittest.mock" and alias.asname is not None:
          module_aliases[alias.asname] = "unittest.mock"
  return from_aliases, module_aliases


def _mock_symbol(node: ast.expr, from_aliases: dict[str, str], module_aliases: dict[str, str]) -> str | None:
  """Resolve a call target to a candidate unittest.mock symbol name.

  Returns the symbol's canonical name (for example "MagicMock" or
  "patch.object"); callers decide membership. Bare names resolve to
  themselves (lexical optimism, see the module docstring); a dotted name
  resolves through its head: a from-imported unittest.mock symbol used as a
  namespace, or a module inside unittest.mock (directly or through an alias).
  """
  dotted = _dotted_name(node)
  if dotted is None:
    return None
  head, _, rest = dotted.partition(".")
  if not rest:
    return from_aliases.get(head, head)
  if head in from_aliases:
    # A from-imported symbol used as a namespace, e.g. `patch.object` after
    # `from unittest.mock import patch`: the alias already names a
    # unittest.mock symbol, so resolve against it directly.
    return f"{from_aliases[head]}.{rest}"
  module = module_aliases.get(head, head)
  full = f"{module}.{rest}"
  prefix = "unittest.mock."
  if not full.startswith(prefix):
    return None
  return full[len(prefix) :]


def _is_none_literal(node: ast.expr) -> bool:
  return isinstance(node, ast.Constant) and node.value is None


def _pins_spec(node: ast.Call) -> bool:
  for keyword in node.keywords:
    if keyword.arg in _SPEC_KEYWORDS and not _is_none_literal(keyword.value):
      return True
  return bool(node.args) and not _is_none_literal(node.args[0])


def _has_truthy_create(node: ast.Call) -> bool:
  return any(
    keyword.arg == "create" and isinstance(keyword.value, ast.Constant) and bool(keyword.value.value)
    for keyword in node.keywords
  )


def _violations(source: str, filename: str = "<string>") -> list[str]:
  tree = ast.parse(source, filename)
  from_aliases, module_aliases = _collect_aliases(tree)
  violations: list[str] = []
  for node in ast.walk(tree):
    if not isinstance(node, ast.Call):
      continue
    symbol = _mock_symbol(node.func, from_aliases, module_aliases)
    if symbol is None:
      continue
    if symbol in _MOCK_CONSTRUCTORS and not _pins_spec(node):
      violations.append(f"{filename}:{node.lineno}: {symbol}() requires spec= or spec_set=")
    if symbol in _PATCH_SYMBOLS and _has_truthy_create(node):
      violations.append(f"{filename}:{node.lineno}: {symbol}(): truthy create= is forbidden")
  return violations


class MockHygieneGateTest(unittest.TestCase):
  def test_all_tests_follow_mock_hygiene(self) -> None:
    tests_root = Path(__file__).resolve().parent
    paths = sorted(tests_root.rglob("*.py"))
    # The gate must never pass vacuously: the scan covers the whole tests/
    # tree, and this gate file itself must be part of it (guards against the
    # root computation drifting after a move).
    self.assertTrue(paths, f"no Python files found under {tests_root}")
    self.assertIn(Path(__file__).resolve(), {path.resolve() for path in paths})
    violations: list[str] = []
    for path in paths:
      violations.extend(_violations(path.read_text(encoding="utf-8"), str(path)))
    self.assertEqual(violations, [], "\n" + "\n".join(violations))


class MockHygieneCheckerTest(unittest.TestCase):
  def test_flags_create_true_on_patch_object(self) -> None:
    source = 'from unittest import mock\nmock.patch.object(object, "x", create=True)\n'
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("patch.object()", violations[0])
    self.assertIn("create=", violations[0])

  def test_flags_create_true_on_patch_object_via_from_import(self) -> None:
    # `patch` imported directly: the dotted head is a from-imported symbol,
    # not a module alias, so this exercises the other resolution branch.
    source = 'from unittest.mock import patch\npatch.object(object, "x", create=True)\n'
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("patch.object()", violations[0])
    self.assertIn("create=", violations[0])

  def test_flags_truthy_create_constant(self) -> None:
    source = 'from unittest import mock\nmock.patch.object(object, "x", create=1)\n'
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("truthy create=", violations[0])

  def test_flags_create_true_on_bare_patch_import(self) -> None:
    source = 'from unittest.mock import patch\npatch("pkg.mod.fn", create=True)\n'
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("patch()", violations[0])

  def test_flags_create_true_on_patch_multiple(self) -> None:
    source = 'from unittest import mock\nmock.patch.multiple("pkg.mod", create=True)\n'
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("patch.multiple()", violations[0])

  def test_allows_create_on_unrelated_functions(self) -> None:
    source = (
      "from unittest import mock\n"
      "some_helper(path, create=True)\n"
      "custom.Writer(path, create=True)\n"
      "mock.MagicMock(spec=dict, create=True)\n"
    )
    self.assertEqual(_violations(source), [])

  def test_flags_unspecd_constructor_via_from_import(self) -> None:
    source = "from unittest.mock import MagicMock\nMagicMock()\n"
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("MagicMock()", violations[0])

  def test_flags_unspecd_constructor_via_module_alias(self) -> None:
    source = "import unittest.mock as m\nm.AsyncMock()\n"
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("AsyncMock()", violations[0])

  def test_flags_unspecd_constructor_via_dotted_attribute(self) -> None:
    source = "import unittest.mock\nunittest.mock.Mock()\n"
    violations = _violations(source)
    self.assertEqual(len(violations), 1)
    self.assertIn("Mock()", violations[0])

  def test_flags_unspecd_noncallable_mocks(self) -> None:
    source = "import unittest.mock as m\nm.NonCallableMock()\nm.NonCallableMagicMock()\n"
    violations = _violations(source)
    self.assertEqual(len(violations), 2)

  def test_flags_unspecd_property_mock(self) -> None:
    source = "from unittest.mock import PropertyMock\nPropertyMock()\nPropertyMock(None)\n"
    violations = _violations(source)
    self.assertEqual(len(violations), 2)

  def test_flags_none_spec(self) -> None:
    source = "from unittest.mock import MagicMock\nMagicMock(spec=None)\nMagicMock(None)\n"
    violations = _violations(source)
    self.assertEqual(len(violations), 2)

  def test_allows_specd_constructors_and_plain_patch(self) -> None:
    source = (
      "from unittest import mock\n"
      "mock.MagicMock(spec=dict)\n"
      "mock.AsyncMock(spec_set=object)\n"
      "mock.Mock(dict)\n"
      "mock.NonCallableMock(dict)\n"
      "mock.NonCallableMagicMock(spec_set=object)\n"
      "mock.PropertyMock(int)\n"
      "mock.PropertyMock(spec=int)\n"
      "mock.patch('pkg.mod.fn')\n"
      "mock.patch('pkg.mod.fn', create=False)\n"
      "mock.patch.dict({})\n"
    )
    self.assertEqual(_violations(source), [])
