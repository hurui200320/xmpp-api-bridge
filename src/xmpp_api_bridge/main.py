"""Process entry point.

Placeholder until the real startup orchestration lands (single asyncio loop:
SQLite init, XMPP session, background TTL jobs, then uvicorn — see the design
chat, section 2.2). For now only the config file is located and validated.
"""

import argparse
import sys
from pathlib import Path
from typing import cast

from .config import CONFIG_PATH_ENV_VAR, ConfigError, load_config


def _build_parser() -> argparse.ArgumentParser:
  parser = argparse.ArgumentParser(
    prog="xmpp-api-bridge",
    description="HTTP API bridge for XMPP.",
  )
  parser.add_argument(
    "--config",
    type=Path,
    default=None,
    metavar="PATH",
    help=(f"path to the TOML config file (overrides {CONFIG_PATH_ENV_VAR}; default: ./config.toml)"),
  )
  return parser


def main(argv: list[str] | None = None) -> None:
  args = _build_parser().parse_args(argv)
  config_path = cast("Path | None", args.config)
  try:
    config = load_config(config_path)
  except ConfigError as exc:
    print(f"error: {exc}", file=sys.stderr)
    raise SystemExit(2) from exc
  print(f"configuration loaded: jid={config.xmpp.jid} http={config.http.host}:{config.http.port}")


if __name__ == "__main__":
  main()
