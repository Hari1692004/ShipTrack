"""Command line entry point. Handlers stay thin and call library functions."""

import argparse
import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict

from shiptrack import __version__
from shiptrack.config import ConfigError, Settings, load_settings
from shiptrack.logs import configure_logging

Handler = Callable[[argparse.Namespace, Settings], int]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="shiptrack", description="ShipTrack lakehouse")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    config = commands.add_parser("config", help="print the resolved settings as JSON")
    config.set_defaults(handler=show_config)
    return parser


def show_config(_args: argparse.Namespace, settings: Settings) -> int:
    print(json.dumps(asdict(settings), indent=2))
    return 0


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        settings = load_settings(os.environ if env is None else env)
    except ConfigError as error:
        print(f"shiptrack: {error}", file=sys.stderr)
        return 2
    configure_logging(settings.log_level)
    handler: Handler = args.handler
    return handler(args, settings)
