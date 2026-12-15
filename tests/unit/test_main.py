"""In-process tests for the CLI entry point.

The coverage gate measures the test process only, so `main()` must be called
in-process here; the subprocess-driven tests in test_config.py validate the
real entry point end to end but never feed coverage (see AGENTS.md,
"Coverage rules for tests").
"""

import contextlib
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from xmpp_api_bridge.config import CONFIG_PATH_ENV_VAR
from xmpp_api_bridge.main import main

MINIMAL_CONFIG = """
[xmpp]
jid = "bot@example.com"
password = "secret-password"

[http]
api_token = "secret-token"
"""


class MainInProcessTest(unittest.TestCase):
  def setUp(self) -> None:
    self._tmp: tempfile.TemporaryDirectory[str] = tempfile.TemporaryDirectory()
    self.addCleanup(self._tmp.cleanup)
    self.tmp_path = Path(self._tmp.name)

  def _write_config(self, content: str = MINIMAL_CONFIG) -> Path:
    path = self.tmp_path / "config.toml"
    path.write_text(content, encoding="utf-8")
    return path

  def _run_main(self, argv: list[str], env: dict[str, str] | None = None) -> tuple[str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with mock.patch.dict(os.environ, env or {}, clear=True):
      with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        main(argv)
    return stdout.getvalue(), stderr.getvalue()

  def test_config_flag_prints_summary(self) -> None:
    path = self._write_config()
    stdout, stderr = self._run_main(["--config", str(path)])
    self.assertEqual(stdout, "configuration loaded: jid=bot@example.com http=0.0.0.0:8080\n")
    self.assertEqual(stderr, "")

  def test_env_var_path_used_without_flag(self) -> None:
    path = self._write_config()
    stdout, stderr = self._run_main([], env={CONFIG_PATH_ENV_VAR: str(path)})
    self.assertEqual(stdout, "configuration loaded: jid=bot@example.com http=0.0.0.0:8080\n")
    self.assertEqual(stderr, "")

  def test_config_error_exits_with_code_two(self) -> None:
    missing = self.tmp_path / "nope.toml"
    stdout = io.StringIO()
    stderr = io.StringIO()
    with mock.patch.dict(os.environ, {}, clear=True):
      with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        with self.assertRaises(SystemExit) as ctx:
          main(["--config", str(missing)])
    self.assertEqual(ctx.exception.code, 2)
    self.assertEqual(stdout.getvalue(), "")
    self.assertIn("config file not found", stderr.getvalue())
