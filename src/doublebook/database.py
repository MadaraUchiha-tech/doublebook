"""Reading the schema, and putting the data back to where it was before every run."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from .proxy import Upstream
from .sqlfacts import Catalog

BACKUP = "_doublebook"
Row = tuple[str | None, ...]
State = dict[str, Counter[Row]]  # table -> its rows, as text

_USER_SCHEMA = (
    "n.nspname NOT IN ('pg_catalog', 'information_schema')"
    r" AND n.nspname NOT LIKE 'pg\_%' AND n.nspname NOT LIKE '\_doublebook%'"
)


class DatabaseError(Exception):
    """The database can't be used for a run. The message says why."""


@dataclass
class Table:
    schema: str
    name: str
    columns: list[str] = field(default_factory=list)
    generated: set[str] = field(default_factory=set)
    serial: set[str] = field(default_factory=set)  # filled from a sequence
    foreign: dict[str, tuple[str, str]] = field(
        default_factory=dict
    )  # column -> (table, column) it points to

    @property
    def full_name(self) -> str:
        return f"{self.schema}.{self.name}"

    @property
    def ident(self) -> sql.Identifier:
        return sql.Identifier(self.schema, self.name)


@dataclass
class Backup:
    schema: str
    tables: dict[str, sql.Identifier] = field(default_factory=dict)
    sequences: list[tuple[str, str, int, bool]] = field(default_factory=list)


class Database:
    """A direct connection to PostgreSQL, next to the ones that go through the proxy."""

    def __init__(self, url: str, conn: psycopg.AsyncConnection[Any]) -> None:
        self.conn = conn
        parts = conninfo_to_dict(url)
        self.upstream = Upstream(str(parts.get("host") or "localhost"), int(parts.get("port") or 5432))
        self.tables: dict[str, Table] = {}
        self.catalog = Catalog()
        self.default_isolation = "read committed"
        self.masked: set[tuple[str, str]] = set()
        self._known_keys: dict[tuple[str, str], set[str | None]] = {}

    @classmethod
    async def open(cls, url: str) -> Database:
        try:
            conn = await psycopg.AsyncConnection.connect(url, autocommit=True, application_name="doublebook")
        except psycopg.OperationalError as error:
            raise DatabaseError(f"can't connect to the database: {error}") from error
        return cls(url, conn)

    async def close(self) -> None:
        await self.conn.close()

    async def _all(self, query: str) -> list[tuple[Any, ...]]:
        return await (await self.conn.execute(query)).fetchall()

    async def refresh(self) -> None:
        """Read the schema. Called after the app has started, because many apps create their tables then."""
        self.tables.clear()
        self.catalog = Catalog()
        self.default_isolation = (await self._all("SHOW default_transaction_isolation"))[0][0]
        for schema, name, column, generated, serial in await self._all(
            f"""
            SELECT n.nspname, c.relname, a.attname, a.attgenerated <> '',
                   a.attidentity <> '' OR pg_get_expr(d.adbin, d.adrelid) LIKE 'nextval(%'
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
            LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
            WHERE c.relkind = 'r' AND {_USER_SCHEMA} ORDER BY 1, 2, a.attnum"""
        ):
            table = self.tables.setdefault(f"{schema}.{name}", Table(schema, name))
            table.columns.append(column)
            if generated:
                table.generated.add(column)
            if serial:
                table.serial.add(column)
        self.catalog.tables = set(self.tables)

        for child, column, parent, target in await self._all("""
            SELECT n.nspname || '.' || c.relname, a.attname, pn.nspname || '.' || p.relname, pa.attname
            FROM pg_constraint k
            JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_class p ON p.oid = k.confrelid JOIN pg_namespace pn ON pn.oid = p.relnamespace
            CROSS JOIN LATERAL unnest(k.conkey, k.confkey) AS u(col, ref)
            JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = u.col
            JOIN pg_attribute pa ON pa.attrelid = p.oid AND pa.attnum = u.ref
            WHERE k.contype = 'f'"""):
            if child in self.tables:
                self.tables[child].foreign[column] = (parent, target)
                self.catalog.parents.setdefault(child, set()).add(parent)
                self.catalog.children.setdefault(parent, set()).add(child)

        self.catalog.triggered = {
            name
            for (name,) in await self._all("""
            SELECT n.nspname || '.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid = c.oid AND NOT t.tgisinternal)
               OR EXISTS (SELECT 1 FROM pg_rewrite r WHERE r.ev_class = c.oid AND r.rulename <> '_RETURN')""")
        }
        self.catalog.functions = {
            name.lower()
            for (name,) in await self._all(
                f"""SELECT p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                    WHERE {_USER_SCHEMA}"""
            )
        }

    async def is_waiting(self, pid: int) -> bool:
        """Whether a server process is waiting for a lock that another one holds."""
        row = await (await self.conn.execute("SELECT cardinality(pg_blocking_pids(%s))", (pid,))).fetchone()
        return bool(row and row[0])

    async def save(self, schema: str = BACKUP) -> Backup:
        """Copy every table into another schema, so that ``restore`` can put the data back."""
        backup = Backup(schema)
        await self.conn.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {0} CASCADE; CREATE SCHEMA {0}").format(sql.Identifier(schema))
        )
        for number, (name, table) in enumerate(sorted(self.tables.items())):
            backup.tables[name] = sql.Identifier(schema, f"t{number}")
            await self.conn.execute(
                sql.SQL("CREATE UNLOGGED TABLE {} AS TABLE {}").format(backup.tables[name], table.ident)
            )
        for schema_name, name, last, start in await self._all(
            "SELECT schemaname, sequencename, last_value, start_value FROM pg_sequences"
        ):
            backup.sequences.append((schema_name, name, start if last is None else last, last is not None))
        self.masked = {(name, column) for name, table in self.tables.items() for column in table.serial}
        for name, column in self.masked:
            query = sql.SQL("SELECT {}::text FROM {}").format(sql.Identifier(column), self.tables[name].ident)
            self._known_keys[name, column] = {
                row[0] for row in await (await self.conn.execute(query)).fetchall()
            }
        return backup

    async def restore(self, backup: Backup) -> None:
        """Put back the data and the sequences that ``save`` copied."""
        if not backup.tables:
            return
        try:
            async with self.conn.transaction():
                await self.conn.execute("SET LOCAL lock_timeout = '5s'")
                await self.conn.execute(
                    "SET LOCAL session_replication_role = replica"
                )  # no triggers or key checks
                tables = {name: self.tables[name] for name in backup.tables}
                everything = sql.SQL(", ").join(table.ident for table in tables.values())
                await self.conn.execute(sql.SQL("TRUNCATE {} CASCADE").format(everything))
                for name, table in tables.items():
                    columns = [sql.Identifier(c) for c in table.columns if c not in table.generated]
                    if columns:
                        copy = "INSERT INTO {0} ({1}) OVERRIDING SYSTEM VALUE SELECT {1} FROM {2}"
                        await self.conn.execute(
                            sql.SQL(copy).format(
                                table.ident, sql.SQL(", ").join(columns), backup.tables[name]
                            )
                        )
                for sequence in backup.sequences:
                    await self.conn.execute(
                        "SELECT setval(format('%%I.%%I', %s::text, %s::text)::regclass, %s, %s)", sequence
                    )
        except psycopg.errors.LockNotAvailable as error:
            raise DatabaseError(
                "can't reset the data: something holds a lock. Does a request leave a transaction open?"
            ) from error
        except psycopg.errors.InsufficientPrivilege as error:
            raise DatabaseError(
                f"the database user must be a superuser to reset the data: {error}"
            ) from error

    async def drop(self, backup: Backup) -> None:
        await self.conn.execute(
            sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(backup.schema))
        )

    async def raw_rows(self) -> dict[str, list[Row]]:
        rows: dict[str, list[Row]] = {}
        for name, table in self.tables.items():
            if table.columns:
                columns = sql.SQL(", ").join(
                    sql.SQL("{}::text").format(sql.Identifier(c)) for c in table.columns
                )
                query = sql.SQL("SELECT {} FROM {}").format(columns, table.ident)
                rows[name] = await (await self.conn.execute(query)).fetchall()
        return rows

    def comparable(self, rows: dict[str, list[Row]]) -> State:
        """Replace values that differ from run to run anyway, such as new IDs."""
        return {
            name: Counter(self._mask(self.tables[name], row) for row in found) for name, found in rows.items()
        }

    def _mask(self, table: Table, row: Row) -> Row:
        masked = []
        for column, value in zip(table.columns, row, strict=True):
            source = (table.full_name, column)
            if source not in self.masked:
                source = table.foreign.get(column, source)
            if source in self.masked and value is not None and value not in self._known_keys.get(source, ()):
                value = "(new)"
            masked.append(value)
        return tuple(masked)

    def mask_volatile(self, first: dict[str, list[Row]], second: dict[str, list[Row]]) -> None:
        """Mask columns that differ between two identical runs, such as timestamps and random IDs."""
        for name, table in self.tables.items():
            for index, column in enumerate(table.columns):
                if Counter(r[index] for r in first[name]) != Counter(r[index] for r in second[name]):
                    before = {r[index] for r in first[name]} & {r[index] for r in second[name]}
                    self._known_keys.setdefault((name, column), before)
                    self.masked.add((name, column))

    async def query(self, text: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        cursor = await self.conn.execute(text)
        names = [column.name for column in cursor.description or ()]
        return names, await cursor.fetchall()
