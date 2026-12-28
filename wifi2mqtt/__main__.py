"""CLI entry point: python -m wifi2mqtt --config config.yaml."""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from .config import ConfigError, load_config
from .service import Wifi2Mqtt


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wifi2mqtt")
    parser.add_argument("-c", "--config", default="config.yaml")
    parser.add_argument(
        "--check-config", action="store_true", help="validate config and exit"
    )
    parser.add_argument("--log-level", default=None)
    args = parser.parse_args(argv)

    try:
        cfg = load_config(args.config)
    except (OSError, ConfigError) as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    level = (args.log_level or cfg.log_level or "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if args.check_config:
        print(f"ok: {len(cfg.devices)} device(s)")
        return 0

    try:
        asyncio.run(Wifi2Mqtt(cfg, config_path=args.config).run())
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
