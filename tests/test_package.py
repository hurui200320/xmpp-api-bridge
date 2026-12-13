import unittest
from importlib import import_module, metadata


class PackageSmokeTest(unittest.TestCase):
  """Proves the project installs and imports correctly before real tests exist."""

  def test_package_installs_and_imports(self) -> None:
    import_module("xmpp_api_bridge")
    self.assertEqual(metadata.metadata("xmpp-api-bridge")["Name"], "xmpp-api-bridge")
    self.assertTrue(metadata.version("xmpp-api-bridge"))
