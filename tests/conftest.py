import os
import socket
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from doublebook.scenario import Scenario, parse

HERE = Path(__file__).parent


@pytest.fixture(scope="session")
def database_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """DOUBLEBOOK_TEST_URL if it is set, otherwise a throwaway PostgreSQL that comes with the dev tools."""
    if url := os.environ.get("DOUBLEBOOK_TEST_URL"):
        name = f"doublebook_{os.environ.get('PYTEST_XDIST_WORKER', 'main')}"
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
            conn.execute(f"CREATE DATABASE {name}")
        yield make_conninfo(url, dbname=name)
        return
    import pixeltable_pgserver

    server = pixeltable_pgserver.get_server(tmp_path_factory.mktemp("pg"))
    yield server.get_uri()
    server.cleanup()


@pytest.fixture()
def scenario(database_url: str) -> Any:
    def build(*paths: str, method: str = "POST", rules: tuple[tuple[str, str], ...] = ()) -> Scenario:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        parts = conninfo_to_dict(database_url)
        login = f"{parts['user']}:{parts.get('password') or ''}"
        return parse(
            {
                "database": {"url": database_url},
                "app": {
                    "command": f"{sys.executable} -m uvicorn sample_app:app --port {port} --log-level error",
                    "directory": str(HERE),
                    "url": f"http://127.0.0.1:{port}",
                    "env": {"DATABASE_URL": f"postgresql://{login}@127.0.0.1:{{port}}/{parts['dbname']}"},
                },
                "request": [{"method": method, "path": path} for path in paths],
                "rule": [{"name": n, "sql": s} for n, s in rules],
            }
        )

    return build


@pytest.fixture(autouse=True)
def _not_too_slow() -> Iterator[None]:
    started = time.monotonic()
    yield
    assert time.monotonic() - started < 60
