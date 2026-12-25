import struct
from typing import Any

import pytest

from doublebook.explore import predict, trace_key
from doublebook.protocol import Statement, StatementTracker, error_fields
from doublebook.report import squeeze
from doublebook.runner import Run, Step
from doublebook.scenario import ScenarioError, dig, fill, parse
from doublebook.sqlfacts import ADVISORY, ANY, Analyzer, Catalog

CATALOG = Catalog(
    tables={"public.rooms", "public.bookings", "public.logs"},
    parents={"public.bookings": {"public.rooms"}},
    children={"public.rooms": {"public.bookings"}},
    triggered={"public.logs"},
    functions={"book_room"},
)
ROOMS, BOOKINGS, LOGS = "public.rooms", "public.bookings", "public.logs"


@pytest.mark.parametrize(
    ("sql", "kind", "reads", "writes", "shares"),
    [
        ("SELECT 1", "none", set(), set(), set()),
        ("SELECT * FROM pg_catalog.pg_class", "none", set(), set(), set()),
        ("ROLLBACK TO SAVEPOINT a", "none", set(), set(), set()),
        ("/* tag */ COMMIT", "commit", set(), set(), set()),
        ("SELECT * FROM rooms", "data", {ROOMS}, set(), set()),
        ("SELECT * FROM rooms FOR UPDATE", "data", {ROOMS}, {ROOMS}, set()),
        ("SELECT * FROM rooms FOR SHARE", "data", {ROOMS}, set(), {ROOMS}),
        (
            "SELECT 1 FROM rooms r JOIN bookings b ON b.room = r.id FOR UPDATE OF r",
            "data", {ROOMS, BOOKINGS}, {ROOMS}, set(),
        ),
        ("INSERT INTO bookings VALUES (1)", "data", set(), {BOOKINGS}, {ROOMS}),
        ("DELETE FROM rooms", "data", {ROOMS}, {ROOMS, BOOKINGS}, set()),
        ("WITH rooms AS (SELECT * FROM bookings) SELECT * FROM rooms", "data", {BOOKINGS}, set(), set()),
        ("INSERT INTO logs VALUES (1)", "data", set(), {LOGS, ANY}, set()),
        ("SELECT book_room(1)", "data", {ANY}, {ANY}, set()),
        ("SELECT pg_advisory_lock(1)", "data", set(), {ADVISORY}, set()),
        ("SELECT * FROM a_view", "data", {ANY}, set(), set()),
        ("this is not sql", "data", {ANY}, {ANY}, set()),
        ("CREATE TABLE x (id int)", "data", {ANY}, {ANY}, set()),
    ],
)  # fmt: skip
def test_what_a_statement_touches(sql: str, kind: str, reads: Any, writes: Any, shares: Any) -> None:
    facts = Analyzer(CATALOG).facts(sql)
    assert (facts.kind, facts.reads, facts.writes, facts.shares) == (kind, reads, writes, shares)


def message(kind: str, body: bytes) -> tuple[int, bytes]:
    return ord(kind), kind.encode() + struct.pack("!I", len(body) + 4) + body


def test_prepared_statements_are_shown_as_sql() -> None:
    tracker = StatementTracker()
    sql = b"SELECT $1, $2, $3, $4\0"
    oids = struct.pack("!H4I", 4, 23, 25, 1184, 0)
    assert tracker.feed(*message("P", b"s1\0" + sql + oids)) is None
    values = [struct.pack("!i", 7), b"hi", struct.pack("!q", 86_400_000_000), None]
    body = b"\0s1\0" + struct.pack("!H4H", 4, 1, 0, 1, 0) + struct.pack("!H", 4)
    for value in values:
        body += struct.pack("!i", -1) if value is None else struct.pack("!i", len(value)) + value
    assert tracker.feed(*message("B", body)) is None
    statement = tracker.feed(*message("E", b"\0" + struct.pack("!i", 0)))
    assert statement == Statement("SELECT $1, $2, $3, $4", ("7", "hi", "2000-01-02 00:00:00+00", "NULL"))


def test_simple_query_and_error() -> None:
    assert StatementTracker().feed(*message("Q", b"SELECT 1\0")) == Statement("SELECT 1")
    _, raw = message("E", b"SERROR\0C40P01\0Mdeadlock detected\0\0")
    assert error_fields(raw)["C"] == "40P01"


def step(actor: int, sql: str, reads: str = "", writes: str = "", publishes: str = "") -> Step:
    sets = [frozenset(x.split()) for x in (reads, writes, "", publishes)]
    return Step(actor, 1, sql, (), "data", *sets, strict=False)


def test_orders_are_equal_when_only_unrelated_steps_are_swapped() -> None:
    a, b, c = step(0, "a", reads="x"), step(1, "b", reads="y"), step(1, "c", publishes="x")
    assert trace_key([a, b, c]) == trace_key([b, a, c])
    assert trace_key([a, b, c]) != trace_key([b, c, a])


def test_uncommitted_writes_do_not_affect_readers() -> None:
    write, read, commit = step(0, "w", writes="x"), step(1, "r", reads="x"), step(0, "c", publishes="x")
    assert not write.depends_on(read)
    assert commit.depends_on(read)
    assert write.depends_on(step(1, "w2", writes="x"))


def test_predicting_an_order() -> None:
    steps = [step(0, "a1"), step(0, "a2"), step(1, "b1"), step(1, "b2")]
    parent = Run((0, 1), [], steps, {}, {})
    assert [s.sql for s in predict(parent, (0, 1))] == ["a1", "b1", "b2", "a2"]


def scenario_data(**changes: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "database": {"url": "postgresql://localhost/test"},
        "app": {"url": "http://localhost:8000/", "command": "run"},
        "request": [{"path": "/a"}, {"path": "/b"}],
    }
    return data | changes


def test_a_scenario_gets_defaults() -> None:
    scenario = parse(scenario_data())
    assert [r.name for r in scenario.requests] == ["A", "B"]
    assert scenario.app_url == "http://localhost:8000"


@pytest.mark.parametrize(
    ("changes", "complaint"),
    [
        ({"request": [{"path": "/a"}]}, "two or three"),
        ({"request": [{"path": "/a", "name": "x"}, {"path": "/b", "name": "x"}]}, "different name"),
        ({"request": [{"path": "/a", "bdy": 1}, {"path": "/b"}]}, "unknown setting: bdy"),
        ({"request": [{}, {"path": "/b"}]}, "needs `path`"),
        ({"app": {"url": "http://localhost"}}, "set `command`"),
        ({"database": {}}, "needs `url`"),
    ],
)
def test_a_wrong_scenario_is_explained(changes: dict[str, Any], complaint: str) -> None:
    with pytest.raises(ScenarioError, match=complaint):
        parse(scenario_data(**changes))


def test_variables() -> None:
    assert fill({"id": "{room}", "path": ["/rooms/{room}"]}, {"room": 7}) == {"id": 7, "path": ["/rooms/7"]}
    assert dig({"items": [{"id": 3}]}, "items.0.id") == 3
    with pytest.raises(ScenarioError):
        dig({}, "id")


def test_long_sql_is_shortened() -> None:
    columns = ", ".join(f"rooms.column_{i}" for i in range(9))
    assert squeeze(f"SELECT {columns}\nFROM rooms WHERE rooms.id = $1::INTEGER") == (
        "SELECT ... FROM rooms WHERE id = $1"
    )
