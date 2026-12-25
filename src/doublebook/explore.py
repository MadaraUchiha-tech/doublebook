"""Decides which orders to try, and whether what came out of one is a race.

An order is wrong if running the same requests one after the other could not have ended the same way: the
same data left behind, and the same requests told that they succeeded. The answers matter as much as the
data. Two withdrawals of 80 from a balance of 100 can leave a believable 20 and still both report success.
This is serializability as the app's users see it, and it needs no rule from the user.

There are far too many orders to try them all, so two ideas keep the number small:

* Few interruptions first. Most races need only one or two switches at the wrong moment (this is the
  finding behind Microsoft's CHESS), so orders are tried by how often they interrupt a request.
* Skip orders that can't differ. Swapping two neighbouring statements that touch different data changes
  nothing, so orders that only differ by such swaps are one case (a Mazurkiewicz trace).
"""

from __future__ import annotations

import heapq
import itertools
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

from .database import Database, State
from .runner import Decision, Run, Runner, Step
from .scenario import Rule

Key = tuple[tuple[int, int, str, frozenset[tuple[int, int]]], ...]


@dataclass
class Change:
    """Rows of one table that are there but shouldn't be, or the other way round."""

    table: str
    columns: list[str]
    extra: list[tuple[str | None, ...]]
    missing: list[tuple[str | None, ...]]


@dataclass
class Finding:
    run: Run
    attempt: int
    changes: list[Change]  # compared with the closest one-at-a-time result
    expected_answers: dict[int, int]  # requests that would have had another status in that result
    broken_rules: dict[str, list[dict[str, str]]]
    reproduced: int = 0
    replays: int = 0


@dataclass
class Result:
    serial: dict[tuple[int, ...], Run]
    tried: int = 0
    skipped: int = 0
    complete: bool = False
    max_switches: int = 0
    races: int = 0
    finding: Finding | None = None
    server_errors: list[Run] = field(default_factory=list)
    states: list[State] = field(default_factory=list)  # every different result seen


class PointlessError(Exception):
    """The scenario can't show a race. The message says why."""


def trace_key(steps: Sequence[Step]) -> Key:
    """The same for two orders exactly when every pair of steps that matter to each other kept its order."""
    counts: Counter[int] = Counter()
    places = []
    for step in steps:
        places.append((step.actor, counts[step.actor]))
        counts[step.actor] += 1
    return tuple(
        sorted(
            (
                step.actor,
                places[i][1],
                step.sql,
                frozenset(
                    places[j] for j in range(i) if steps[j].actor != step.actor and step.depends_on(steps[j])
                ),
            )
            for i, step in enumerate(steps)
        )
    )


def predict(parent: Run, prefix: Sequence[int]) -> list[Step]:
    """The order the parent's steps would take, if the requests did the same things under a new schedule."""
    left = {actor: [s for s in parent.steps if s.actor == actor] for actor in parent.actors}
    order: list[Step] = []
    current = -1
    for current in prefix:
        if left.get(current):
            order.append(left[current].pop(0))
    while any(left.values()):
        if not left.get(current):
            current = min(actor for actor, steps in left.items() if steps)
        order.append(left[current].pop(0))
    return order


def interrupts(decision: Decision, chosen: int) -> bool:
    """Whether this choice stops a request that could have gone on."""
    return decision.current is not None and decision.current in decision.ready and chosen != decision.current


class Explorer:
    def __init__(
        self,
        runner: Runner,
        db: Database,
        rules: Sequence[Rule] = (),
        max_switches: int = 2,
        max_runs: int = 300,
        prune: bool = True,
        progress: Callable[[str], None] = lambda _: None,
    ) -> None:
        self.runner = runner
        self.db = db
        self.rules = rules
        self.max_switches = max_switches
        self.max_runs = max_runs
        self.prune = prune
        self.progress = progress
        self.serial_states: dict[tuple[int, ...], State] = {}

    async def explore(self, replays: int = 3) -> Result:
        result = Result(await self._run_one_at_a_time(), max_switches=self.max_switches)
        everyone = tuple(range(len(self.runner.requests)))
        seen: dict[Key, None] = {}
        queue: list[tuple[int, int, tuple[int, ...]]] = []
        parents: dict[tuple[int, ...], Run] = {}
        numbers = itertools.count()

        def expand(run: Run, start: int) -> None:
            cost = 0
            for i, decision in enumerate(run.decisions):
                for other in decision.ready if i >= start else ():
                    if other == decision.chosen:
                        continue
                    total = cost + interrupts(decision, other)
                    prefix = (*run.schedule[:i], other)
                    if total <= self.max_switches and prefix not in parents:
                        parents[prefix] = run
                        heapq.heappush(queue, (total, next(numbers), prefix))
                cost += interrupts(decision, decision.chosen)

        for order in itertools.permutations(everyone):
            seen[trace_key(result.serial[order].steps)] = None
            expand(result.serial[order], 0)

        while queue and result.tried < self.max_runs:
            _, _, prefix = heapq.heappop(queue)
            if self.prune and trace_key(predict(parents[prefix], prefix)) in seen:
                result.skipped += 1
                continue
            run = await self._run(prefix)
            result.tried += 1
            seen[trace_key(run.steps)] = None
            state = self.db.comparable(run.rows)
            if state not in result.states:
                result.states.append(state)
            self.progress(f"tried {result.tried} orders, {len(queue)} to go")
            finding = self._judge(run, result.serial, result.tried)
            if finding is not None:
                result.races += 1
                result.finding = result.finding or finding
            elif self._new_server_error(run, result):
                result.server_errors.append(run)
            expand(run, len(prefix))
        result.complete = not queue

        if result.finding is not None:
            await self._replay(result, replays)
        return result

    async def _run(self, schedule: Sequence[int] = (), actors: Sequence[int] | None = None) -> Run:
        run = await self.runner.run(schedule, actors)
        for rule in self.rules:
            names, rows = await self.db.query(rule.sql)
            if rows:
                run.broken_rules[rule.name] = [
                    dict(zip(names, map(str, row), strict=True)) for row in rows[:20]
                ]
        return run

    async def _run_one_at_a_time(self) -> dict[tuple[int, ...], Run]:
        """Run every group of requests in every order, one after the other. These results are all correct."""
        everyone = range(len(self.runner.requests))
        self.progress("running the requests one at a time")
        runs: dict[tuple[int, ...], Run] = {}
        for size in range(len(everyone) + 1):
            for order in itertools.permutations(everyone, size):
                runs[order] = await self._run(actors=order)
                # Twice, because one order may leave a random value behind that another doesn't.
                again = await self._run(actors=order)
                self.db.mask_volatile(runs[order].rows, again.rows)
        self.serial_states = {order: self.db.comparable(run.rows) for order, run in runs.items()}

        for order, run in runs.items():
            if run.broken_rules:
                names = " then ".join(self.runner.requests[a].name for a in order) or "nothing"
                raise PointlessError(
                    f"the rule {next(iter(run.broken_rules))!r} is already broken when the requests run one "
                    f"at a time ({names}), so this isn't a race"
                )
        if all(state == self.serial_states[()] for state in self.serial_states.values()):
            got = runs[tuple(everyone)].answers.items()
            answers = ", ".join(f"{self.runner.requests[a].name}: {r.status}" for a, r in got)
            raise PointlessError(
                f"none of these requests changes any data, so there is nothing to check ({answers})"
            )
        return runs

    def _judge(self, run: Run, serial: dict[tuple[int, ...], Run], attempt: int) -> Finding | None:
        state = self.db.comparable(run.rows)
        succeeded = {actor for actor, answer in run.answers.items() if answer.ok}

        def wrong_answers(order: tuple[int, ...]) -> list[int]:
            """Requests that were told something else than they would have been in this order."""
            answers = serial[order].answers
            return [a for a in run.actors if (a in succeeded) != (a in answers and answers[a].ok)]

        # A request that reported an error may have done nothing, so orders without it are fine too.
        orders = [order for order in serial if succeeded <= set(order)]
        if not run.broken_rules and any(
            state == self.serial_states[order] and not wrong_answers(order) for order in orders
        ):
            return None

        def distance(order: tuple[int, ...]) -> tuple[int, int]:
            rows = sum(part.total() for part in _difference(state, self.serial_states[order]))
            return rows + len(wrong_answers(order)), -len(order)

        closest = min(orders, key=distance)
        changes = []
        for name, rows in state.items():
            expected = self.serial_states[closest][name]
            extra, missing = rows - expected, expected - rows
            if extra or missing:
                changes.append(
                    Change(
                        name, self.db.tables[name].columns, list(extra.elements()), list(missing.elements())
                    )
                )
        expected_answers = {
            a: serial[closest].answers[a].status for a in wrong_answers(closest) if a in closest
        }
        return Finding(run, attempt, changes, expected_answers, run.broken_rules)

    def _new_server_error(self, run: Run, result: Result) -> bool:
        """A request that crashes only when another one is in its way, for example on a deadlock."""
        usual = {
            a: {r.answers[a].status for r in result.serial.values() if a in r.answers} for a in run.actors
        }
        failing = {
            (a, r.status) for a, r in run.answers.items() if r.status >= 500 and r.status not in usual[a]
        }
        known = {(a, r.answers[a].status) for r in result.server_errors for a in r.answers}
        return bool(failing - known)

    async def _replay(self, result: Result, times: int) -> None:
        assert result.finding is not None
        for number in range(times):
            self.progress(f"replaying the race, {number + 1} of {times}")
            again = await self._run(result.finding.run.schedule)
            result.finding.replays += 1
            result.finding.reproduced += self._judge(again, result.serial, 0) is not None


def _difference(a: State, b: State) -> list[Counter[tuple[str | None, ...]]]:
    return [part for name in a for part in (a[name] - b[name], b[name] - a[name])]
