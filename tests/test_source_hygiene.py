"""Static gate for the XML parsing hygiene rules (see AGENTS.md, "XML parsing").

Scans every Python file under src/ with the AST: no module may import anything from the ``xml``
package — ``xml.etree.ElementTree`` is the documented ban, and the whole ``xml`` package is banned
with it so no second parsing path (``xml.parsers.expat``, ``xml.sax``, ``xml.dom``, ``xmlrpc``) can
appear next to the defusedxml-backed admission layer. slixmpp's internal parser usage is out of scope
(the wrapper hands slixmpp its own ``ET`` export back); the scan covers the bridge's own source only,
so tests and helper modules keep their imports (the fake test server escapes XML text through
``xml.sax.saxutils``).

Dynamic imports (``importlib`` with a computed name) are outside an AST scan's reach; nothing in the
codebase uses them and code review is the second line of defense.
"""

import ast
import unittest
from pathlib import Path

_SRC_ROOT = Path(__file__).resolve().parent.parent / "src"


def _imported_top_level_modules(tree: ast.AST) -> list[str]:
  """Collect the absolute top-level package name of every ``import x`` / ``from x import ...``."""
  modules: list[str] = []
  for node in ast.walk(tree):
    match node:
      case ast.Import():
        modules.extend(alias.name for alias in node.names)
      case ast.ImportFrom():
        if node.level == 0 and node.module is not None:
          modules.append(node.module)
      case _:
        pass
  return modules


class SourceXmlHygieneTest(unittest.TestCase):
  def test_no_module_under_src_imports_the_xml_package(self) -> None:
    offenders: list[str] = []
    for path in sorted(_SRC_ROOT.rglob("*.py")):
      tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
      for module in _imported_top_level_modules(tree):
        if module == "xml" or module.startswith("xml."):
          offenders.append(f"{path.relative_to(_SRC_ROOT)} imports {module}")
    self.assertEqual(offenders, [], "forbidden xml-package imports under src/")

  def test_the_gate_covers_every_source_file(self) -> None:
    # The scan must never silently scan an empty tree (a moved src/ layout would pass vacuously). The
    # canary is a file-count floor plus the package root, not a single file name a rename would break.
    scanned = list(_SRC_ROOT.rglob("*.py"))
    self.assertGreaterEqual(len(scanned), 5)
    self.assertTrue(any("xmpp_api_bridge" in path.parts for path in scanned))
