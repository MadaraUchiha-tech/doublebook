"""Runs the requests together, letting exactly one of them reach the database at a time."""

from __future__ import annotations

import asyncio
import enum
import time
from collections.abc import Sequence
from dataclasses import dataclass, field

import httpx

from .database import Backup, Database, Row
from .protocol import Group
from .proxy import Connection, Hooks, Proxy
from .scenario import Request
from .sqlfacts import ANY, Analyzer, Facts, overlap

QUIET = 0.4  # with no sign of life for this long, a request is waiting for something outside the database
STUCK = 20.0


class RunError(Exception):
    """A run could not be finished. The message says why."""


class Place(enum.Enum):
    WORKING = "working"  # the app or the database is busy with it
    HELD = "held"  # its next statement is waiting for permission
    LOCKED = "locked"  # PostgreSQL makes it wait for a lock
    OUTSIDE = "outside"  # it waits for something we can't see, such as a lock inside the app
    DONE = "done"


@dataclass(eq=False)
class Step:
    """One group of statements sent by one request."""

    actor: int
    connection: int
    sql: str
    params: tuple[str, ...]
    kind: str  # data, commit or rollback
    reads: frozenset[str]
    writes: frozenset[str]
    shares: frozenset[str]
    publishes: frozenset[str]  # tables whose changes become visible to others when this step ends
    strict: bool  # above READ COMMITTED, when a statement runs matters more
    waited: bool = False
    result: str = ""
    error: str = ""
    position: int = -1  # the order in which steps finished

    def depends_on(self, other: Step) -> bool:
        """Whether swapping the two could change what either of them sees or does."""
        if self.actor == other.actor:
            return True
        if (self.strict or other.strict) and (
            overlap(self.writes | self.publishes, other.reads | other.writes | other.shares | other.publishes)
            or overlap(
                other.writes | other.publishes, self.reads | self.writes | self.shares | self.publishes
            )
        ):
            return True
        return (
            overlap(self.writes, other.writes | other.shares)
            or overlap(self.shares, other.writes)
            or overlap(self.publishes, other.reads | other.writes | other.shares | other.publishes)
            or overlap(other.publishes, self.reads | self.writes | self.shares)
        )


@dataclass(frozen=True)
class Decision:
    """A point where more than one request could have gone next."""

    ready: tuple[int, ...]
    chosen: int
    current: int | None


@dataclass
class Answer:
    status: int
    body: str

    @property
    def ok(self) -> bool:
        return self.status < 400


@dataclass
class Run:
    """What happened when the requests ran in one particular order."""

    actors: tuple[int, ...]
    decisions: list[Decision]
    steps: list[Step]  # in the order they finished
    answers: dict[int, Answer]
    rows: dict[str, list[Row]]
    broken_rules: dict[str, list[dict[str, str]]] = field(default_factory=dict)

    @property
    def schedule(self) -> tuple[int, ...]:
        return tuple(d.chosen for d in self.decisions)


@dataclass(eq=False)
class _Actor:
    number: int
    request: Request
    place: Place = Place.WORKING
    step: Step | None = None  # held, or sent and not answered yet
    conn: Connection | None = None
    gate: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[Answer] | None = None
    seen: float = 0.0


@dataclass
class _Transaction:
    """What a connection has done since its transaction began."""

    writes: frozenset[str] = frozenset()
    statements: int = 0


class Runner(Hooks):
    def __init__(
        self,
        proxy: Proxy,
        db: Database,
        start: Backup,
        client: httpx.AsyncClient,
        requests: Sequence[Request],
    ) -> None:
        self.proxy = proxy
        self.db = db
        self.start = start
        self.client = client
        self.requests = requests
        self.analyzer = Analyzer(db.catalog)
        self.actors: list[_Actor] = []
        self.current: _Actor | None = None
        self.owners: dict[Connection, _Actor] = {}
        self.transactions: dict[Connection, _Transaction] = {}
        self.steps: list[Step] = []
        self.changed = asyncio.Event()
        proxy.hooks = self

    # What the proxy reports

    async def before(self, conn: Connection, group: Group) -> None:
        facts = [self.analyzer.facts(s.sql) for s in group.statements]
        self._note_isolation(conn, group, facts)
        actor = self._owner(conn)
        if actor is None:
            return
        self.owners[conn] = actor
        actor.seen = time.monotonic()
        step = self._step(actor, conn, group, facts)
        if step is None:
            return
        actor.step, actor.conn, actor.place = step, conn, Place.HELD
        actor.gate.clear()
        self.changed.set()
        await actor.gate.wait()

    def after(self, conn: Connection, group: Group) -> None:
        actor = self.owners.get(conn)
        if conn.status == "I":
            self.transactions.pop(conn, None)
            conn.isolation = None
        if actor is None:
            return
        actor.seen = time.monotonic()
        if actor.step is not None and actor.conn is conn and actor.gate.is_set():
            step, actor.step = actor.step, None
            step.result = ", ".join(conn.tags)
            if conn.error:
                step.error = f"{conn.error.get('C', '')} {conn.error.get('M', '')}".strip()
            step.position = len(self.steps)
            self.steps.append(step)
            actor.place = Place.WORKING
        self.changed.set()

    def closed(self, conn: Connection) -> None:
        self.owners.pop(conn, None)
        self.transactions.pop(conn, None)
        self.changed.set()

    def _note_isolation(self, conn: Connection, group: Group, facts: Sequence[Facts]) -> None:
        for statement, fact in zip(group.statements, facts, strict=True):
            if fact.kind in ("begin", "none"):
                text = statement.sql.lower()
                for level in ("serializable", "repeatable read", "read committed"):
                    if level in text and ("begin" in text or "transaction" in text or "isolation" in text):
                        conn.isolation = level
                        break

    def _owner(self, conn: Connection) -> _Actor | None:
        """Which request a statement belongs to.

        Only one request is allowed to move at a time, so a statement on a connection nobody is using
        has to come from the one that is moving. That is why the app needs no changes and no tags.
        """
        if not self.actors:
            return None
        known = self.owners.get(conn)
        if known in self.actors and conn.status != "I":
            return known
        moving = [a for a in self.actors if a.place in (Place.WORKING, Place.OUTSIDE) and a.step is None]
        for actor in (known, self.current):
            if actor in moving:
                return actor
        return moving[0] if moving else None

    def _step(self, actor: _Actor, conn: Connection, group: Group, facts: Sequence[Facts]) -> Step | None:
        """Describe a group as a step, or return None if holding it back would change nothing."""
        transaction = self.transactions.get(conn)
        inside = conn.status != "I" or any(f.kind == "begin" for f in facts)
        reads, writes, shares = (
            frozenset[str]().union(*(getattr(f, name) for f in facts))
            for name in ("reads", "writes", "shares")
        )
        ends = [f.kind for f in facts if f.kind in ("commit", "rollback")]
        kind = "data" if any(f.kind == "data" for f in facts) else ends[-1] if ends else "none"
        level = conn.isolation or self.db.default_isolation
        strict = level in ("repeatable read", "serializable")

        if kind == "none":
            return None
        if kind in ("commit", "rollback"):
            if transaction is None or not (transaction.writes or strict):
                return None  # it only read, so nothing changes for the others
            publishes = transaction.writes
        else:
            transaction = self.transactions.setdefault(conn, _Transaction())
            if strict and transaction.statements == 0:
                reads |= {ANY}  # the snapshot is taken now, and it covers every table
            transaction.statements += 1
            transaction.writes |= writes
            publishes = transaction.writes if not inside or "commit" in ends else frozenset()
        return Step(
            actor=actor.number,
            connection=conn.number,
            sql="; ".join(s.sql.strip().rstrip(";") for s in group.statements),
            params=tuple(p for s in group.statements for p in s.params),
            kind=kind,
            reads=reads,
            writes=writes,
            shares=shares,
            publishes=publishes,
            strict=strict,
        )

    # Running one order

    async def run(self, schedule: Sequence[int] = (), actors: Sequence[int] | None = None) -> Run:
        """Send the requests and let them move in the given order.

        After the schedule runs out, the request that moved last keeps going until it finishes or has to wait.
        """
        numbers = tuple(range(len(self.requests))) if actors is None else tuple(actors)
        await self.db.restore(self.start)
        self.steps, self.owners, self.transactions = [], {}, {}
        self.actors, self.current = [], None
        decisions: list[Decision] = []
        plan = list(schedule)
        try:
            for number in numbers:  # each one stops at its first statement
                actor = _Actor(number, self.requests[number], seen=time.monotonic())
                self.actors.append(actor)
                self.current = actor
                actor.task = asyncio.create_task(self._send(actor))
                await self._settle()
            self.current = None
            while True:
                ready = tuple(a.number for a in self.actors if a.place is Place.HELD)
                if not ready:
                    if all(a.place is Place.DONE for a in self.actors):
                        break
                    await self._break_deadlock()
                    continue
                chosen = self._choose(ready, plan)
                decisions.append(Decision(ready, chosen, self.current.number if self.current else None))
                await self._move(next(a for a in self.actors if a.number == chosen))
            answers = {a.number: await a.task for a in self.actors if a.task}
        finally:
            for actor in self.actors:
                if actor.task and not actor.task.done():
                    actor.task.cancel()
                actor.gate.set()
            self.actors = []
        return Run(numbers, decisions, self.steps, answers, await self.db.raw_rows())

    async def _send(self, actor: _Actor) -> Answer:
        request = actor.request
        try:
            response = await self.client.request(
                request.method, request.path, json=request.json, data=request.form, headers=request.headers
            )
            return Answer(response.status_code, response.text[:2000])
        except httpx.HTTPError as error:
            raise RunError(f"{request.name}: {request.method} {request.path} failed: {error!r}") from error
        finally:
            actor.seen = time.monotonic()
            self.changed.set()

    def _choose(self, ready: tuple[int, ...], plan: list[int]) -> int:
        while plan:
            wanted = plan.pop(0)
            if wanted in ready:
                return wanted
        if self.current and self.current.number in ready:
            return self.current.number
        return ready[0]

    async def _move(self, actor: _Actor) -> None:
        self.current = actor
        step = actor.step
        assert step is not None
        actor.place, actor.seen = Place.WORKING, time.monotonic()
        actor.gate.set()
        await self._settle()
        if step.kind != "data" or step.publishes or actor.place is Place.DONE:
            # Something may have been let go that another request was waiting for outside the database.
            for other in self.actors:
                if other.place is Place.OUTSIDE:
                    other.place, other.seen = Place.WORKING, time.monotonic()
            await self._settle()

    async def _settle(self) -> None:
        """Wait until nobody can move without permission."""
        started = time.monotonic()
        pause = 0.002
        while True:
            self.changed.clear()
            for actor in self.actors:
                if actor.place is Place.WORKING and actor.step is None:
                    self._check_done(actor)
            working = [a for a in self.actors if a.place is Place.WORKING]
            if not working:
                # A lock may have been released just now, so ask again about everyone who was waiting.
                for actor in self.actors:
                    if actor.place is Place.LOCKED and not await self._is_locked(actor):
                        if actor.place is Place.LOCKED:
                            actor.place = Place.WORKING
                        working.append(actor)
                if not working and not self.changed.is_set():
                    return
                continue
            if time.monotonic() - started > STUCK:
                names = ", ".join(a.request.name for a in working)
                raise RunError(f"gave up after {STUCK:.0f} seconds waiting for {names}")
            try:
                await asyncio.wait_for(self.changed.wait(), pause)
                continue
            except TimeoutError:
                pause = min(pause * 1.5, 0.05)
            for actor in working:
                locked = actor.step is not None and await self._is_locked(actor)
                if locked and actor.step is not None and actor.place is Place.WORKING:
                    actor.step.waited = True
                    actor.place = Place.LOCKED

    def _check_done(self, actor: _Actor) -> None:
        silent = time.monotonic() - actor.seen
        if actor.task is not None and actor.task.done():
            # Some frameworks answer first and commit afterwards.
            open_transaction = any(o is actor and c.status != "I" for c, o in self.owners.items())
            if not open_transaction or silent > QUIET:
                actor.place = Place.DONE
        elif silent > QUIET:
            actor.place = Place.OUTSIDE

    async def _is_locked(self, actor: _Actor) -> bool:
        return actor.step is not None and actor.conn is not None and await self.db.is_waiting(actor.conn.pid)

    async def _break_deadlock(self) -> None:
        """Everyone is waiting. PostgreSQL ends a deadlock itself, after deadlock_timeout."""
        started = time.monotonic()
        while time.monotonic() - started < STUCK:
            self.changed.clear()
            for actor in self.actors:
                if actor.place is Place.OUTSIDE:
                    actor.place, actor.seen = Place.WORKING, time.monotonic()
            await self._settle()
            if any(a.place in (Place.HELD, Place.DONE) for a in self.actors) and not all(
                a.place in (Place.LOCKED, Place.OUTSIDE, Place.DONE) for a in self.actors
            ):
                return
            if all(a.place is Place.DONE for a in self.actors):
                return
            await asyncio.sleep(0.05)
        raise RunError("every request is waiting for another one, and nothing ended the deadlock")
