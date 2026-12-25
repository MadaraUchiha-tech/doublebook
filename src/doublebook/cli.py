"""The command line."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from . import __version__, report
from .database import DatabaseError
from .explore import PointlessError
from .runner import RunError
from .scenario import ScenarioError, load
from .session import replay, search


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="doublebook",
        description="Find race conditions in apps that use PostgreSQL, without changing the app.",
    )
    parser.add_argument("--version", action="version", version=f"doublebook {__version__}")
    parser.add_argument("scenario", type=Path, help="the scenario file (TOML)")
    parser.add_argument(
        "--max-switches",
        type=int,
        default=2,
        metavar="N",
        help="how often an order may interrupt a request (default: 2)",
    )
    parser.add_argument(
        "--max-orders", type=int, default=300, metavar="N", help="stop after this many orders (default: 300)"
    )
    parser.add_argument(
        "--schedule", metavar="DIGITS", help="run only this order, as printed by an earlier search"
    )
    parser.add_argument("--html", type=Path, metavar="FILE", help="write a report to open in a browser")
    parser.add_argument("--json", type=Path, metavar="FILE", help="write the result as JSON")
    parser.add_argument("--quiet", action="store_true", help="don't show progress")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Exit codes: 0 no race, 1 race found, 2 the scenario or the app has a problem."""
    options = _parser().parse_args(argv)
    interactive = sys.stderr.isatty() and not options.quiet

    def progress(message: str) -> None:
        if interactive:
            print(f"\r\x1b[2K{message}", end="", file=sys.stderr, flush=True)

    try:
        scenario = load(options.scenario)
        if options.schedule is not None:
            if not options.schedule.isdigit():
                raise ScenarioError("--schedule takes digits, such as 0110")
            run = asyncio.run(replay(scenario, tuple(map(int, options.schedule))))
            print(report.one_run(scenario, run, sys.stdout.isatty()))
            return 0
        result = asyncio.run(search(scenario, options.max_switches, options.max_orders, progress))
    except (ScenarioError, DatabaseError, RunError, PointlessError) as error:
        progress("")
        print(f"doublebook: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130
    progress("")
    print(report.text(scenario, result, sys.stdout.isatty()))
    if options.html:
        options.html.write_text(report.html(scenario, result))
    if options.json:
        options.json.write_text(json.dumps(report.data(scenario, result), indent=2, default=str) + "\n")
    return 1 if result.finding else 0
