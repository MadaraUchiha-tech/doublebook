"""Puts the pieces together: the database, the proxy, the app, and the search."""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import os
import shlex
import signal
import tempfile
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from typing import IO, Any

import httpx
from psycopg.conninfo import conninfo_to_dict

from .database import BACKUP, Backup, Database, DatabaseError
from .explore import Explorer, Result
from .proxy import Proxy
from .runner import Run, Runner
from .scenario import Request, Scenario, ScenarioError, dig, fill

START_TIMEOUT = 40.0


def _is_local(url: str) -> bool:
    host = str(conninfo_to_dict(url).get("host") or "localhost")
    if host.startswith("/") or host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


@contextlib.asynccontextmanager
async def _app(scenario: Scenario, port: int, client: httpx.AsyncClient) -> AsyncIterator[None]:
    """Start the app with its database connection pointing at the proxy, and wait until it answers."""
    process: asyncio.subprocess.Process | None = None
    with tempfile.TemporaryFile() as log:
        if scenario.command is not None:
            env = {k: str(v).replace("{port}", str(port)) for k, v in scenario.env.items()}
            process = await asyncio.create_subprocess_exec(
                *shlex.split(scenario.command),
                cwd=scenario.directory,
                env={**os.environ, **env},
                stdout=log,
                stderr=log,
                start_new_session=True,
            )
        try:
            await _wait_until_ready(scenario, client, process, log)
            yield
        finally:
            if process is not None and process.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGTERM)
                try:
                    await asyncio.wait_for(process.wait(), 5)
                except TimeoutError:
                    os.killpg(process.pid, signal.SIGKILL)
                    await process.wait()


async def _wait_until_ready(
    scenario: Scenario, client: httpx.AsyncClient, process: asyncio.subprocess.Process | None, log: IO[bytes]
) -> None:
    for _ in range(int(START_TIMEOUT / 0.1)):
        if process is not None and process.returncode is not None:
            log.seek(0)
            tail = log.read()[-1500:].decode("utf-8", "replace").strip()
            raise ScenarioError(f"the app stopped with exit code {process.returncode}:\n{tail}")
        with contextlib.suppress(httpx.TransportError):
            await client.get(scenario.ready)
            return
        await asyncio.sleep(0.1)
    raise ScenarioError(
        f"the app didn't answer at {scenario.app_url}{scenario.ready} in {START_TIMEOUT:.0f} seconds"
    )


async def _set_up(scenario: Scenario, client: httpx.AsyncClient) -> tuple[Request, ...]:
    """Send the setup requests, and fill what they returned into the requests under test."""
    variables: dict[str, Any] = {}

    def filled(request: Request) -> Request:
        return replace(
            request,
            path=str(fill(request.path, variables)),
            json=fill(request.json, variables),
            form=fill(request.form, variables),
            headers=fill(request.headers, variables),
        )

    for request in scenario.setup:
        ready = filled(request)
        response = await client.request(
            ready.method, ready.path, json=ready.json, data=ready.form, headers=ready.headers
        )
        if response.status_code >= 400:
            raise ScenarioError(
                f"{ready.name} ({ready.method} {ready.path}) answered {response.status_code}: "
                f"{response.text[:300]}"
            )
        for name, path in ready.capture.items():
            variables[name] = dig(response.json(), path)
    return tuple(filled(request) for request in scenario.requests)


@contextlib.asynccontextmanager
async def _runner(scenario: Scenario) -> AsyncIterator[tuple[Runner, Database]]:
    if not _is_local(scenario.database_url) and not scenario.allow_remote:
        raise DatabaseError(
            "this database isn't on your machine. doublebook rewrites the data on every run, so it only uses "
            "local databases unless you set `allow_remote = true` under [database]"
        )
    db = await Database.open(scenario.database_url)
    proxy = Proxy(db.upstream)
    try:
        await proxy.start(scenario.proxy_port)
        async with (
            httpx.AsyncClient(base_url=scenario.app_url, timeout=60, trust_env=False) as client,
            _app(scenario, proxy.port, client),
        ):
            await db.refresh()
            before = await db.save(f"{BACKUP}_before")  # what the setup requests add is removed again too
            start: Backup | None = None
            try:
                requests = await _set_up(scenario, client)
                start = await db.save()
                yield Runner(proxy, db, start, client, requests), db
            finally:
                await db.restore(before)
                for backup in filter(None, (before, start)):
                    await db.drop(backup)
    finally:
        await proxy.stop()
        await db.close()


async def search(
    scenario: Scenario,
    max_switches: int = 2,
    max_runs: int = 300,
    progress: Callable[[str], None] = lambda _: None,
) -> Result:
    async with _runner(scenario) as (runner, db):
        return await Explorer(runner, db, scenario.rules, max_switches, max_runs, progress=progress).explore()


async def replay(scenario: Scenario, schedule: tuple[int, ...]) -> Run:
    async with _runner(scenario) as (runner, _):
        return await runner.run(schedule)
