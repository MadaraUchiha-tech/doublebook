"""Says why an order went wrong, in words."""

from __future__ import annotations

from dataclasses import dataclass, replace

from .explore import Finding
from .runner import Run, Step
from .sqlfacts import ANY


@dataclass(frozen=True)
class Reason:
    kind: str
    text: str
    advice: str
    stale_step: int | None = None  # the read that was overtaken
    overtaken_at: int | None = None  # the step that made it out of date


def short(table: str) -> str:
    return table.removeprefix("public.")


def _publish_index(run: Run, actor: int, table: str) -> int | None:
    """When this request's change to a table became visible to the others."""
    for i, step in enumerate(run.steps):
        if step.actor == actor and not step.error and (table in step.publishes or ANY in step.publishes):
            return i
    return None


def _first_read(run: Run, actor: int, table: str) -> int | None:
    for i, step in enumerate(run.steps):
        if step.actor == actor and table in step.reads and step.kind == "data":
            return i
    return None


def _verb(step: Step) -> str:
    return step.sql.lstrip("( \n").split(None, 1)[0].upper()


def explain(finding: Finding, names: list[str]) -> Reason:
    """Find two requests that each read a table before the other's change to it was visible."""
    run = finding.run
    tables = sorted({t for s in run.steps for t in s.writes if t != ANY})
    for table in tables:
        for a in run.actors:
            for b in run.actors:
                if a >= b:
                    continue
                reads = _first_read(run, a, table), _first_read(run, b, table)
                saved = _publish_index(run, a, table), _publish_index(run, b, table)
                if None in reads or None in saved:
                    continue
                if reads[0] < saved[1] and reads[1] < saved[0]:  # type: ignore[operator]
                    reason = _reason(run, table, names[a], names[b], (a, b))
                    first = min(saved)  # type: ignore[type-var]
                    loser = 1 if first == saved[0] else 0
                    return replace(reason, stale_step=reads[loser], overtaken_at=first)
    return Reason(
        "Not serializable",
        "No one-at-a-time order of these requests leaves this data behind.",
        "Lock the rows a decision depends on, or use SERIALIZABLE transactions and retry them.",
    )


def _reason(run: Run, table: str, first: str, second: str, pair: tuple[int, int]) -> Reason:
    name = short(table)
    verbs = {_verb(s) for s in run.steps if s.actor in pair and table in s.writes and s.kind == "data"}
    both_read = f"{first} and {second} both read {name} before either had saved its change"
    if "INSERT" in verbs:
        return Reason(
            "Check, then insert",
            f"{both_read}. Each one saw that it could go ahead, and both did.",
            f"Take a lock before the check, such as SELECT ... FOR UPDATE on the row that {name} belongs to, "
            "or let the database refuse it with a unique or exclusion constraint.",
        )
    if verbs <= {"UPDATE"}:
        return Reason(
            "Lost update",
            f"{both_read}. The second one worked from an old value and wrote over the first.",
            f"Do the sum in the database (UPDATE {name} SET n = n - 1 WHERE n > 0), "
            "or read the row with SELECT ... FOR UPDATE.",
        )
    return Reason(
        "Stale read",
        f"{both_read}. At least one of them acted on data that was already out of date.",
        "Read the rows with SELECT ... FOR UPDATE, so the second request waits for the first.",
    )
