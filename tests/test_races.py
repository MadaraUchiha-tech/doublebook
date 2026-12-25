"""Runs the real thing: a FastAPI app, the proxy and PostgreSQL."""

import asyncio
from dataclasses import replace
from typing import Any

import psycopg
import pytest

from doublebook import report
from doublebook.database import DatabaseError
from doublebook.explain import explain
from doublebook.explore import Explorer, PointlessError, Result
from doublebook.scenario import Request, Scenario
from doublebook.session import _runner, search


def find(scenario: Scenario) -> Result:
    return asyncio.run(search(scenario))


@pytest.mark.parametrize(
    ("paths", "kind"),
    [
        (("/withdraw/unsafe", "/withdraw/unsafe"), "Lost update"),
        (("/withdraw/asyncpg", "/withdraw/asyncpg"), "Lost update"),
        (("/withdraw/autocommit", "/withdraw/autocommit"), "Lost update"),
        (("/withdraw/late-commit", "/withdraw/late-commit"), "Lost update"),
        (("/withdraw/unsafe?amount=10", "/withdraw/atomic?amount=10"), "Lost update"),
        (("/claim/unsafe?who=ana", "/claim/unsafe?who=ben"), "Check, then insert"),
        (("/leave/unsafe?who=ana", "/leave/unsafe?who=ben"), "Lost update"),
    ],
)
def test_finds_races(scenario: Any, paths: tuple[str, str], kind: str) -> None:
    result = find(scenario(*paths))
    assert result.finding is not None
    assert result.finding.reproduced == result.finding.replays == 3
    assert all(answer.ok for answer in result.finding.run.answers.values())
    assert explain(result.finding, ["A", "B"]).kind == kind


@pytest.mark.parametrize(
    "paths",
    [
        ("/withdraw/locked", "/withdraw/locked"),
        ("/withdraw/atomic", "/withdraw/atomic"),
        ("/withdraw/advisory-lock", "/withdraw/advisory-lock"),
        ("/claim/locked?who=ana", "/claim/locked?who=ben"),
        ("/leave/serializable?who=ana", "/leave/serializable?who=ben"),
        ("/audit?note=one", "/audit?note=two"),  # random keys and unrelated rows are not a race
        ("/withdraw/atomic?amount=10", "/audit?note=two"),
        ("/audit/close", "/audit/if-open?note=two"),  # a random key that only one order leaves behind
    ],
)
def test_correct_code_is_not_reported(scenario: Any, paths: tuple[str, str]) -> None:
    result = find(scenario(*paths))
    assert result.finding is None
    assert result.complete
    assert not result.server_errors


def test_a_lock_inside_the_app_is_noticed(scenario: Any) -> None:
    result = find(scenario("/withdraw/app-lock", "/withdraw/app-lock"))
    assert result.finding is None
    assert result.complete


def test_reports_requests_that_crash_under_contention(scenario: Any) -> None:
    result = find(scenario("/withdraw/repeatable-read", "/withdraw/repeatable-read"))
    assert result.finding is None
    assert "could not serialize access" in report.text(scenario("/", "/"), result)


def test_survives_a_deadlock(scenario: Any) -> None:
    result = find(scenario("/transfer?source=1&target=2", "/transfer?source=2&target=1"))
    assert result.finding is None
    assert any("deadlock detected" in s.error for run in result.server_errors for s in run.steps)


def test_three_requests(scenario: Any) -> None:
    result = find(scenario(*["/withdraw/unsafe?amount=10"] * 3))
    assert result.finding is not None


def test_a_rule_explains_what_broke(scenario: Any) -> None:
    rule = (
        "a coupon is used once",
        "SELECT coupon_id, count(*) AS uses FROM claims GROUP BY 1 HAVING count(*) > 1",
    )
    result = find(scenario("/claim/unsafe?who=ana", "/claim/unsafe?who=ben", rules=(rule,)))
    assert result.finding is not None
    assert result.finding.broken_rules == {"a coupon is used once": [{"coupon_id": "1", "uses": "2"}]}


def test_a_rule_that_is_always_broken_is_not_a_race(scenario: Any) -> None:
    with pytest.raises(PointlessError, match="already broken"):
        find(scenario("/withdraw/unsafe", "/withdraw/unsafe", rules=(("never", "SELECT 1 AS one"),)))


def test_requests_that_change_nothing(scenario: Any) -> None:
    with pytest.raises(PointlessError, match="nothing to check"):
        find(scenario("/balance", "/balance", method="GET"))


def test_puts_the_data_back(scenario: Any, database_url: str) -> None:
    find(scenario("/claim/unsafe?who=ana", "/claim/unsafe?who=ben"))
    with psycopg.connect(database_url) as conn:
        assert conn.execute("SELECT count(*) FROM claims").fetchone() == (0,)
        assert conn.execute("SELECT nextval('claims_id_seq')").fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM pg_namespace WHERE nspname LIKE '%doublebook%'"
        ).fetchone() == (0,)


@pytest.mark.parametrize(
    "paths",
    [
        ("/withdraw/unsafe", "/withdraw/locked"),
        ("/withdraw/unsafe?amount=10", "/withdraw/atomic?amount=20"),
        ("/claim/unsafe?who=ana", "/claim/locked?who=ben"),
        ("/leave/unsafe?who=ana", "/leave/serializable?who=ben"),
        ("/transfer?source=1&target=2", "/withdraw/unsafe"),
    ],
)
def test_skipping_orders_never_hides_a_result(scenario: Any, paths: tuple[str, str]) -> None:
    """Skipped orders are claimed to be equal to one that was tried. Try them all and compare."""

    async def states(prune: bool) -> Result:
        async with _runner(scenario(*paths)) as (runner, db):
            return await Explorer(runner, db, max_switches=3, max_runs=1000, prune=prune).explore(replays=0)

    pruned, full = asyncio.run(states(True)), asyncio.run(states(False))
    assert pruned.complete and full.complete
    assert pruned.tried < full.tried
    assert all(state in pruned.states for state in full.states)
    assert (pruned.finding is None) == (full.finding is None)


def test_setup_is_undone_so_a_scenario_can_run_twice(scenario: Any, database_url: str) -> None:
    setup = Request("take one", "POST", "/withdraw/atomic?amount=1")
    wanted = replace(scenario("/withdraw/unsafe", "/withdraw/unsafe"), setup=(setup,))
    for _ in range(2):
        assert find(wanted).finding is not None
        with psycopg.connect(database_url) as conn:
            assert conn.execute("SELECT balance FROM accounts WHERE id = 1").fetchone() == (100,)


def test_the_html_report_is_one_safe_file(scenario: Any) -> None:
    named = replace(scenario("/withdraw/unsafe", "/withdraw/unsafe"), name="</script><b>x")
    page = report.html(named, find(named))
    assert "</script><b>x" not in page
    assert "/*DATA*/null" not in page


def test_a_remote_database_is_refused(scenario: Any) -> None:
    remote = replace(scenario("/", "/"), database_url="postgresql://db.example.com/app")
    with pytest.raises(DatabaseError, match="isn't on your machine"):
        find(remote)
