"""Command line entry point. Handlers stay thin and call library functions."""

import argparse
import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from datetime import date
from uuid import uuid4

from shiptrack import __version__
from shiptrack.config import ConfigError, Environment, Settings, load_settings
from shiptrack.generator.reference import PROFILES
from shiptrack.generator.run import GenerateError, Request, generate
from shiptrack.logs import configure_logging

Handler = Callable[[argparse.Namespace, Settings], int]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="shiptrack", description="ShipTrack lakehouse")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    config = commands.add_parser("config", help="print the resolved settings as JSON")
    config.set_defaults(handler=show_config)

    create = commands.add_parser("generate", help="create synthetic raw files and manifests")
    create.add_argument("--start", type=date.fromisoformat, required=True, metavar="YYYY-MM-DD")
    create.add_argument("--days", type=int, default=1)
    create.add_argument("--profile", choices=PROFILES, default="tiny")
    create.add_argument("--seed", type=int, default=42)
    create.add_argument("--workers", type=int, default=min(4, os.cpu_count() or 1))
    create.set_defaults(handler=run_generate)

    check = commands.add_parser("check", help="validate one arrival date; loads nothing")
    check.add_argument("--date", type=date.fromisoformat, required=True, metavar="YYYY-MM-DD")
    check.set_defaults(handler=run_check)

    load = commands.add_parser("load", help="load arrival dates into the silver tables")
    load.add_argument("--date", type=date.fromisoformat, required=True, metavar="YYYY-MM-DD")
    load.add_argument("--days", type=int, default=1, help="load this many days, in date order")
    load.add_argument("--run-id", default=None, help="name of this run; a retry may reuse it")
    load.set_defaults(handler=run_load)

    verify = commands.add_parser("verify", help="compare the silver tables with the truth files")
    verify.set_defaults(handler=run_verify)

    score = commands.add_parser("score", help="compare rejected events with the truth files")
    score.add_argument("--start", type=date.fromisoformat, required=True, metavar="YYYY-MM-DD")
    score.add_argument("--days", type=int, default=1)
    score.set_defaults(handler=run_score)
    return parser


def show_config(_args: argparse.Namespace, settings: Settings) -> int:
    print(json.dumps(asdict(settings), indent=2))
    return 0


def run_generate(args: argparse.Namespace, settings: Settings) -> int:
    if settings.environment is not Environment.LOCAL:
        raise GenerateError("generate writes local files only; set SHIPTRACK_ENV=local")
    truth = generate(
        Request(
            data_root=settings.data_root,
            profile=PROFILES[args.profile],
            seed=args.seed,
            start=args.start,
            days=args.days,
            workers=args.workers,
        )
    )
    print(json.dumps({"rows": truth.rows, "defects": truth.defects}, indent=2))
    return 0


def run_check(args: argparse.Namespace, settings: Settings) -> int:
    # Spark is imported only where needed, so the other commands work without it.
    from shiptrack.jobs.silver import clean_day
    from shiptrack.storage.session import local_session

    with local_session(settings.data_root) as spark:
        reports = clean_day(spark, settings.data_root, args.date)
    print(json.dumps([asdict(report) for report in reports], indent=2, default=str))
    return 1 if any(report.failures for report in reports) else 0


def run_load(args: argparse.Namespace, settings: Settings) -> int:
    from shiptrack.jobs.load import load_days
    from shiptrack.storage.session import local_session

    run_id = args.run_id or uuid4().hex
    with local_session(settings.data_root) as spark:
        loads = load_days(
            spark, settings.data_root, settings.silver_database, args.date, args.days, run_id
        )
    print(json.dumps([asdict(load) for load in loads], indent=2, default=str))
    return 1 if any(load.failures for load in loads) else 0


def run_verify(_args: argparse.Namespace, settings: Settings) -> int:
    from shiptrack.benchmark.silver_truth import compare_silver
    from shiptrack.storage.session import local_session

    with local_session(settings.data_root) as spark:
        result = compare_silver(spark, settings.data_root, settings.silver_database)
    print(json.dumps(asdict(result), indent=2, default=str))
    return 1 if result.mismatches or not result.days else 0


def run_score(args: argparse.Namespace, settings: Settings) -> int:
    from shiptrack.benchmark.defects import score_defects
    from shiptrack.storage.session import local_session

    with local_session(settings.data_root) as spark:
        score = score_defects(spark, settings.data_root, args.start, args.days)
    print(json.dumps(score.summary(), indent=2))
    return 1 if score.failures else 0


def main(argv: Sequence[str] | None = None, env: Mapping[str, str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        settings = load_settings(os.environ if env is None else env)
        configure_logging(settings.log_level)
        handler: Handler = args.handler
        return handler(args, settings)
    except (ConfigError, GenerateError) as error:
        print(f"shiptrack: {error}", file=sys.stderr)
        return 2
