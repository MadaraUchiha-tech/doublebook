"""The scenario file: which app to run, and which requests to send at the same time."""

from __future__ import annotations

import tomllib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


class ScenarioError(Exception):
    """The scenario file is wrong. The message says where."""


@dataclass(frozen=True)
class Request:
    name: str
    method: str
    path: str
    json: Any = None
    form: dict[str, str] | None = None
    headers: dict[str, str] = field(default_factory=dict)
    capture: dict[str, str] = field(default_factory=dict)  # variable -> dotted path in the JSON answer


@dataclass(frozen=True)
class Rule:
    name: str
    sql: str  # finds rows that break the rule


@dataclass(frozen=True)
class Scenario:
    name: str
    database_url: str
    app_url: str
    requests: tuple[Request, ...]
    setup: tuple[Request, ...] = ()
    rules: tuple[Rule, ...] = ()
    command: str | None = None
    directory: Path = Path()
    env: dict[str, str] = field(default_factory=dict)
    ready: str = "/"
    proxy_port: int = 0
    allow_remote: bool = False


_KEYS: dict[str, set[str]] = {
    "": {"name", "database", "app", "proxy", "setup", "request", "rule"},
    "database": {"url", "allow_remote"},
    "app": {"url", "command", "directory", "env", "ready"},
    "proxy": {"port"},
    "request": {"name", "method", "path", "json", "form", "headers", "capture"},
    "rule": {"name", "sql"},
}


def _check(table: Any, section: str, where: str) -> dict[str, Any]:
    if not isinstance(table, dict):
        raise ScenarioError(f"{where} should be a table")
    unknown = sorted(set(table) - _KEYS[section])
    if unknown:
        raise ScenarioError(
            f"{where} has an unknown setting: {unknown[0]}. Known: {', '.join(sorted(_KEYS[section]))}"
        )
    return table


def _text(table: dict[str, Any], key: str, where: str) -> str:
    value = table.get(key)
    if not isinstance(value, str) or not value:
        raise ScenarioError(f"{where} needs `{key}`, as text")
    return value


def _request(raw: Any, where: str, default_name: str) -> Request:
    table = _check(raw, "request", where)
    return Request(
        name=table.get("name", default_name),
        method=table.get("method", "GET").upper(),
        path=_text(table, "path", where),
        json=table.get("json"),
        form=table.get("form"),
        headers=table.get("headers", {}),
        capture=table.get("capture", {}),
    )


def parse(data: dict[str, Any], directory: Path = Path(), default_name: str = "scenario") -> Scenario:
    _check(data, "", "the scenario")
    database = _check(data.get("database", {}), "database", "[database]")
    app = _check(data.get("app", {}), "app", "[app]")
    proxy = _check(data.get("proxy", {}), "proxy", "[proxy]")
    requests = [
        _request(raw, f"[[request]] number {i + 1}", chr(ord("A") + i))
        for i, raw in enumerate(data.get("request", []))
    ]
    if not 2 <= len(requests) <= 3:
        raise ScenarioError(f"a scenario needs two or three [[request]] entries, not {len(requests)}")
    if len({r.name for r in requests}) != len(requests):
        raise ScenarioError("each [[request]] needs a different name")
    command = app.get("command")
    if command is None and not proxy.get("port"):
        raise ScenarioError(
            "set `command` under [app], or a fixed `port` under [proxy] that your running app uses"
        )
    return Scenario(
        name=data.get("name", default_name),
        database_url=_text(database, "url", "[database]"),
        app_url=_text(app, "url", "[app]").rstrip("/"),
        requests=tuple(requests),
        setup=tuple(
            _request(raw, f"[[setup]] number {i + 1}", f"setup {i + 1}")
            for i, raw in enumerate(data.get("setup", []))
        ),
        rules=tuple(
            Rule(_text(_check(raw, "rule", "[[rule]]"), "name", "[[rule]]"), _text(raw, "sql", "[[rule]]"))
            for raw in data.get("rule", [])
        ),
        command=command,
        directory=(directory / app.get("directory", ".")).resolve(),
        env=app.get("env", {}),
        ready=app.get("ready", "/"),
        proxy_port=proxy.get("port", 0),
        allow_remote=database.get("allow_remote", False),
    )


def load(path: Path) -> Scenario:
    try:
        data = tomllib.loads(path.read_text())
    except OSError as error:
        raise ScenarioError(f"can't read {path}: {error.strerror}") from error
    except tomllib.TOMLDecodeError as error:
        raise ScenarioError(f"{path} isn't valid TOML: {error}") from error
    return parse(data, path.parent, path.stem)


def fill(value: Any, variables: dict[str, Any]) -> Any:
    """Replace ``{name}`` with a variable. A string that is only ``{name}`` keeps the variable's type."""
    if isinstance(value, dict):
        return {key: fill(item, variables) for key, item in value.items()}
    if isinstance(value, list):
        return [fill(item, variables) for item in value]
    if isinstance(value, str):
        if value.startswith("{") and value.endswith("}") and value[1:-1] in variables:
            return variables[value[1:-1]]
        for name, found in variables.items():
            value = value.replace("{" + name + "}", str(found))
    return value


def dig(value: Any, path: str) -> Any:
    """Follow a dotted path such as ``items.0.id`` into decoded JSON."""
    for key in path.split("."):
        try:
            value = value[int(key)] if isinstance(value, list) else value[key]
        except (KeyError, IndexError, TypeError, ValueError):
            raise ScenarioError(f"the answer has nothing at `{path}`") from None
    return value
