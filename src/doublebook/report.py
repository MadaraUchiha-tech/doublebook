"""Turns a result into text for the terminal and data for the HTML report."""

from __future__ import annotations

import json
import re
import shutil
import textwrap
from importlib import resources
from typing import Any

from .explain import explain, short
from .explore import Change, Finding, Result
from .runner import Run, Step
from .scenario import Scenario

BOLD, DIM, RED, GREEN, YELLOW, RESET = "\x1b[1m", "\x1b[2m", "\x1b[31m", "\x1b[32m", "\x1b[33m", "\x1b[0m"


def squeeze(sql: str) -> str:
    """Shorten SQL written by an ORM: one line, without the long list of columns."""
    text = " ".join(sql.split())
    text = re.sub(r"\$(\d+)::\w+( WITH(OUT)? TIME ZONE)?", r"$\1", text)
    text = re.sub(r"(?i)^(SELECT) .{40,}? (FROM) ", r"\1 ... \2 ", text)
    text = re.sub(r"(?i) RETURNING .{30,}$", " RETURNING ...", text)
    return re.sub(r"\b[a-z_]\w*\.(\w+)\b", r"\1", text) if len(sql) > 80 else text


def with_values(step: Step) -> str:
    """The statement with its values filled in, for reading only."""

    def value(match: re.Match[str]) -> str:
        index = int(match[1]) - 1
        if not 0 <= index < len(step.params):
            return match[0]
        found = step.params[index]
        return found if re.fullmatch(r"-?\d+(\.\d+)?|NULL|true|false", found) else f"'{found}'"

    return re.sub(r"\$(\d+)", value, squeeze(step.sql))


def outcome(step: Step) -> str:
    if step.error:
        return f"failed: {step.error}"
    match = re.fullmatch(r"(SELECT|UPDATE|DELETE|MERGE|INSERT 0) (\d+)", step.result)
    if not match:
        return ""
    count = int(match[2])
    return f"{count or 'no'} row{'' if count == 1 else 's'}"


def summary(result: Result) -> str:
    skipped = f", skipped {result.skipped} that couldn't differ" if result.skipped else ""
    scope = f"with up to {result.max_switches} interruptions"
    limit = "" if result.complete else ". Stopped at the limit, so there are orders left to try"
    return f"Tried {result.tried} orders {scope}{skipped}{limit}."


def _change_lines(change: Change) -> list[str]:
    def show(row: tuple[str | None, ...]) -> str:
        cells = (f"{c}={v}" for c, v in zip(change.columns, row, strict=True) if v not in (None, "", "(new)"))
        return textwrap.shorten(", ".join(cells), 110, placeholder=" ...")

    return [f"  + {short(change.table)}: {show(row)}" for row in change.extra] + [
        f"  - {short(change.table)}: {show(row)}" for row in change.missing
    ]


def _timeline(run: Run, names: list[str], paint: Any) -> list[str]:
    total = max(80, min(shutil.get_terminal_size((120, 24)).columns, 150))
    width = (total - 5) // len(run.actors)
    lines = ["     " + "".join(paint(names[a].ljust(width), BOLD) for a in run.actors)]
    for number, step in enumerate(run.steps, 1):
        column = run.actors.index(step.actor)
        cell = textwrap.wrap(with_values(step), width - 3)[:4]
        note = outcome(step)
        if step.waited:
            note = f"waited for a lock{', ' + note if note else ''}"
        if note:
            cell.append(f"→ {note}")
        for i, text in enumerate(cell):
            last = i == len(cell) - 1 and bool(note)
            colour = RED if step.error and last else DIM if last else ""
            margin = f"{number:>3}  " if i == 0 else "     "
            lines.append(margin + " " * (width * column) + paint(text, colour))
    ends = [f"{run.answers[a].status}".ljust(width) for a in run.actors]
    lines.append(paint("     " + "".join(ends), BOLD))
    return lines


def text(scenario: Scenario, result: Result, colour: bool = False) -> str:
    def paint(value: str, code: str) -> str:
        return f"{code}{value}{RESET}" if colour and code else value

    names = [r.name for r in scenario.requests]
    out: list[str] = []
    finding = result.finding
    if finding is None:
        verdict = "NO RACE FOUND" if result.complete else "NO RACE FOUND YET"
        out += [paint(verdict, BOLD + (GREEN if result.complete else YELLOW)), summary(result)]
    else:
        reason = explain(finding, names)
        out += [
            f"{paint('RACE FOUND', BOLD + RED)}  {reason.kind.lower()}, on try {finding.attempt}",
            f"{summary(result)} {result.races} of them went wrong.",
            f"The one below went wrong again in {finding.reproduced} of {finding.replays} replays.",
            "",
            *_timeline(finding.run, names, paint),
            "",
            *textwrap.wrap(f"Why: {reason.text}", 100),
        ]
        for rule, rows in finding.broken_rules.items():
            out.append(f"Rule broken: {rule} ({len(rows)} row{'' if len(rows) == 1 else 's'})")
        if finding.changes or finding.expected_answers:
            out += ["", "Compared with the closest result of running them one at a time:"]
            for actor, status in finding.expected_answers.items():
                got = finding.run.answers[actor].status
                out.append(f"  ! {names[actor]} was told {got}, but should have been told {status}")
            out += [line for change in finding.changes for line in _change_lines(change)]
        out += ["", *textwrap.wrap(f"Fix: {reason.advice}", 100)]
        out += ["", paint(f"Replay it with --schedule {''.join(map(str, finding.run.schedule))}", DIM)]
    for run in result.server_errors:
        failed = ", ".join(f"{names[a]} got {r.status}" for a, r in run.answers.items() if r.status >= 500)
        cause = next((s.error for s in run.steps if s.error), "")
        out += ["", paint(f"Also: a request crashed only when another was in its way ({failed})", YELLOW)]
        if cause:
            out.append(f"  PostgreSQL said: {cause}")
    return "\n".join(out)


def _run_data(run: Run) -> dict[str, Any]:
    return {
        "actors": list(run.actors),
        "schedule": "".join(map(str, run.schedule)),
        "steps": [
            {
                "actor": s.actor,
                "sql": with_values(s),
                "full_sql": " ".join(s.sql.split()),
                "params": list(s.params),
                "kind": s.kind,
                "reads": sorted(s.reads),
                "writes": sorted(s.writes),
                "waited": s.waited,
                "outcome": outcome(s),
                "failed": bool(s.error),
            }
            for s in run.steps
        ],
        "answers": {str(a): {"status": r.status, "body": r.body} for a, r in run.answers.items()},
    }


def _finding_data(finding: Finding, names: list[str]) -> dict[str, Any]:
    reason = explain(finding, names)
    return {
        "kind": reason.kind,
        "why": reason.text,
        "fix": reason.advice,
        "stale_step": reason.stale_step,
        "overtaken_at": reason.overtaken_at,
        "attempt": finding.attempt,
        "reproduced": finding.reproduced,
        "replays": finding.replays,
        "changes": [
            {"table": c.table, "columns": c.columns, "extra": c.extra, "missing": c.missing}
            for c in finding.changes
        ],
        "expected_answers": {str(a): s for a, s in finding.expected_answers.items()},
        "broken_rules": finding.broken_rules,
        "run": _run_data(finding.run),
    }


def data(scenario: Scenario, result: Result) -> dict[str, Any]:
    """Everything in the report, ready for JSON."""
    names = [r.name for r in scenario.requests]
    return {
        "scenario": scenario.name,
        "requests": [{"name": r.name, "method": r.method, "path": r.path} for r in scenario.requests],
        "race": result.finding is not None,
        "complete": result.complete,
        "tried": result.tried,
        "skipped": result.skipped,
        "races": result.races,
        "max_switches": result.max_switches,
        "finding": _finding_data(result.finding, names) if result.finding else None,
        "one_at_a_time": _run_data(result.serial[tuple(range(len(names)))]),
        "server_errors": [_run_data(r) for r in result.server_errors],
    }


def one_run(scenario: Scenario, run: Run, colour: bool = False) -> str:
    """Show a single order, without judging it."""

    def paint(value: str, code: str) -> str:
        return f"{code}{value}{RESET}" if colour and code else value

    return "\n".join(_timeline(run, [r.name for r in scenario.requests], paint))


def html(scenario: Scenario, result: Result) -> str:
    """The report as one HTML file with nothing to load from elsewhere."""
    page = resources.files(__package__).joinpath("report.html").read_text()
    content = json.dumps(data(scenario, result), default=str).replace("<", "\\u003c")
    return page.replace("/*DATA*/null", content)
