"""Work out which tables a statement touches, and how, so that orders which can't differ are skipped.

When in doubt this answers "everything" (``ANY``). That only costs extra runs. Claiming that two
statements are independent when they aren't would hide a race.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from functools import lru_cache

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

logging.getLogger("sqlglot").setLevel(logging.ERROR)  # it warns about statements that are skipped below

ANY = "*"
ADVISORY = "(advisory lock)"

_NOTHING = re.compile(
    r"(set|show|reset|discard|deallocate|savepoint|release|listen|unlisten|notify|close|explain)\b|rollback\s+to\b",
    re.I,
)
_BEGIN = re.compile(r"(begin|start\s+transaction)\b", re.I)
_COMMIT = re.compile(r"(commit|end)\b", re.I)
_ROLLBACK = re.compile(r"(rollback|abort)\b", re.I)
_COMMENT = re.compile(r"^(\s|--[^\n]*(\n|$)|/\*.*?\*/)+", re.S)
_SYSTEM_SCHEMAS = {"pg_catalog", "information_schema"}


@dataclass(frozen=True)
class Facts:
    """What a statement does. ``kind`` is ``begin``, ``commit``, ``rollback``, ``data`` or ``none``."""

    kind: str
    reads: frozenset[str] = frozenset()
    writes: frozenset[str] = frozenset()  # also rows locked with FOR UPDATE
    shares: frozenset[str] = frozenset()  # rows locked with FOR SHARE, or by a foreign key check

    @property
    def tables(self) -> frozenset[str]:
        return self.reads | self.writes | self.shares


@dataclass
class Catalog:
    """What is known about the database's schema."""

    tables: set[str] = field(default_factory=set)  # schema.name
    parents: dict[str, set[str]] = field(default_factory=dict)  # table -> tables its foreign keys point to
    children: dict[str, set[str]] = field(default_factory=dict)
    triggered: set[str] = field(default_factory=set)  # tables with user triggers or rules
    functions: set[str] = field(default_factory=set)  # user-defined functions

    def resolve(self, table: exp.Table) -> str | None:
        """The full name of a table, ANY for a view or something unknown, None for a system table."""
        name, schema = table.name, table.db
        if schema in _SYSTEM_SCHEMAS or (not schema and name.startswith("pg_")):
            return None
        if schema:
            return f"{schema}.{name}" if f"{schema}.{name}" in self.tables else ANY
        if f"public.{name}" in self.tables:
            return f"public.{name}"
        return next((t for t in sorted(self.tables) if t.endswith(f".{name}")), ANY)


def overlap(a: frozenset[str], b: frozenset[str]) -> bool:
    if not a or not b:
        return False
    return ANY in a or ANY in b or not a.isdisjoint(b)


class Analyzer:
    def __init__(self, catalog: Catalog) -> None:
        self.catalog = catalog
        self.facts = lru_cache(maxsize=4096)(self._facts)

    def _facts(self, sql: str) -> Facts:
        text = _COMMENT.sub("", sql).strip()
        if not text.strip("; "):
            return Facts("none")
        for pattern, kind in (
            (_NOTHING, "none"),
            (_BEGIN, "begin"),
            (_COMMIT, "commit"),
            (_ROLLBACK, "rollback"),
        ):
            if pattern.match(text) and ";" not in text.rstrip("; \n"):
                return Facts(kind)
        try:
            trees = [t for t in sqlglot.parse(text, read="postgres") if t is not None]
        except (SqlglotError, RecursionError):
            return Facts("data", frozenset({ANY}), frozenset({ANY}))
        parts = [self._tree(tree) for tree in trees]
        if not any(p.kind == "data" for p in parts):
            return parts[0] if len(parts) == 1 else Facts("none")
        reads, writes, shares = (
            frozenset().union(*(getattr(p, name) for p in parts)) for name in ("reads", "writes", "shares")
        )
        return Facts("data", reads, writes, shares)

    def _tree(self, tree: exp.Expr) -> Facts:
        if isinstance(tree, exp.Transaction):
            return Facts("begin")
        if isinstance(tree, exp.Commit):
            return Facts("commit")
        if isinstance(tree, exp.Rollback):
            return Facts("rollback")
        if isinstance(tree, exp.Set) or (
            isinstance(tree, exp.Command)
            and _NOTHING.match(f"{tree.this} {tree.args.get('expression') or ''}")
        ):
            return Facts("none")
        if not isinstance(tree, exp.Query | exp.Insert | exp.Update | exp.Delete | exp.Merge):
            return Facts("data", frozenset({ANY}), frozenset({ANY}))

        reads: set[str] = set()
        writes: set[str] = set()
        shares: set[str] = set()
        cte_names = {cte.alias for cte in tree.find_all(exp.CTE)}
        targets = {}
        for change in tree.find_all(exp.Insert, exp.Update, exp.Delete, exp.Merge):
            table = change.this if isinstance(change.this, exp.Table) else change.this.find(exp.Table)
            if table is not None:
                targets[id(table)] = change

        for table in tree.find_all(exp.Table):
            if (
                not table.name
                or isinstance(table.parent, exp.Lock)
                or (table.name in cte_names and not table.db)
            ):
                continue
            name = self.catalog.resolve(table)
            if name is None:
                continue
            if id(table) in targets:
                self._change(targets[id(table)], name, reads, writes, shares)
            else:
                reads.add(name)
                self._row_locks(table, name, writes, shares)

        for call in tree.find_all(exp.Anonymous):
            called = call.name.lower()
            if "advisory" in called:
                writes.add(ADVISORY)
            elif called in self.catalog.functions:
                reads.add(ANY)
                writes.add(ANY)
        if not reads and not writes and not shares:
            return Facts("none")
        return Facts("data", frozenset(reads), frozenset(writes), frozenset(shares))

    def _change(
        self, change: exp.Expr, name: str, reads: set[str], writes: set[str], shares: set[str]
    ) -> None:
        writes.add(name)
        if name in self.catalog.triggered:
            writes.add(ANY)
        if not isinstance(change, exp.Insert):
            reads.add(name)
        if not isinstance(change, exp.Delete):
            shares.update(self.catalog.parents.get(name, ()))
        if not isinstance(change, exp.Insert):
            # Deleting a row, or changing its key, checks and may cascade to the tables pointing at it.
            children = self.catalog.children.get(name, set())
            (writes if isinstance(change, exp.Delete) else shares).update(children)

    @staticmethod
    def _row_locks(table: exp.Table, name: str, writes: set[str], shares: set[str]) -> None:
        select = table.find_ancestor(exp.Select)
        while select is not None:
            for lock in select.args.get("locks") or ():
                only = [t.name for t in lock.expressions]
                if not only or table.name in only or table.alias in only:
                    # FOR UPDATE and FOR NO KEY UPDATE both block other writers.
                    (writes if lock.args.get("update") else shares).add(name)
            select = select.find_ancestor(exp.Select)
