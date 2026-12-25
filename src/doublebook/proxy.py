"""A PostgreSQL proxy that can hold a statement until it is told to let it go."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import socket
from dataclasses import dataclass, field

from . import protocol
from .protocol import Group, StatementTracker


@dataclass(frozen=True)
class Upstream:
    host: str
    port: int

    async def connect(self) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        if self.host.startswith("/"):
            return await asyncio.open_unix_connection(f"{self.host}/.s.PGSQL.{self.port}")
        return await asyncio.open_connection(self.host, self.port)


@dataclass(eq=False)
class Connection:
    """One client connection and the server connection behind it."""

    number: int
    pid: int = 0  # the server process, used to ask PostgreSQL what it is waiting for
    status: str = "I"  # I: idle, T: in a transaction, E: in a failed transaction
    isolation: str | None = None  # set for the current transaction, if the client asked for a level
    tracker: StatementTracker = field(default_factory=StatementTracker)
    waiting: Group | None = None  # sent to the server and not answered yet
    tags: list[str] = field(default_factory=list)
    error: dict[str, str] | None = None


class Hooks:
    """What the proxy tells its owner. The default lets everything through."""

    async def before(self, conn: Connection, group: Group) -> None:
        """Called before a group is sent to the server. The group is held until this returns."""

    def after(self, conn: Connection, group: Group) -> None:
        """Called when the server has finished with a group."""

    def closed(self, conn: Connection) -> None:
        """Called when a connection ends."""


class Proxy:
    def __init__(self, upstream: Upstream) -> None:
        self.upstream = upstream
        self.hooks = Hooks()
        self.connections: set[Connection] = set()
        self.port = 0
        self._numbers = itertools.count(1)
        self._server: asyncio.Server | None = None
        self._tasks: set[asyncio.Task[None]] = set()

    async def start(self, port: int = 0) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
        for task in list(self._tasks):
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self._tasks.add(task)
        try:
            await self._serve(reader, writer)
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.CancelledError):
            pass
        finally:
            self._tasks.discard(task)
            writer.close()

    async def _serve(self, client_in: asyncio.StreamReader, client_out: asyncio.StreamWriter) -> None:
        code, startup = await protocol.read_startup(client_in)
        while code in (protocol.SSL_REQUEST, protocol.GSS_REQUEST):
            client_out.write(b"N")  # no encryption: the proxy has to be able to read the SQL
            code, startup = await protocol.read_startup(client_in)

        server_in, server_out = await self.upstream.connect()
        for writer in (client_out, server_out):
            sock = writer.get_extra_info("socket")
            if sock.family != socket.AF_UNIX:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        server_out.write(startup)
        if code == protocol.CANCEL_REQUEST:
            await server_out.drain()
            server_out.close()
            return

        conn = Connection(next(self._numbers))
        self.connections.add(conn)
        pumps = [
            asyncio.create_task(self._from_client(conn, client_in, server_out)),
            asyncio.create_task(self._from_server(conn, server_in, client_out)),
        ]
        try:
            await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)
            self.connections.discard(conn)
            server_out.close()
            self.hooks.closed(conn)

    async def _from_client(
        self, conn: Connection, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        group = Group()
        while True:
            kind, raw = await protocol.read_message(reader)
            if kind in b"pdcfX":  # password, copy data and goodbye: nothing to schedule
                writer.write(raw)
                await writer.drain()
                continue
            group.raw += raw
            statement = conn.tracker.feed(kind, raw)
            if statement is not None:
                group.statements.append(statement)
            if kind not in protocol.GROUP_END:
                continue
            group.ends_with_flush = kind == ord("H")
            if group.statements:
                await self.hooks.before(conn, group)
                conn.tags, conn.error, conn.waiting = [], None, group
            writer.write(group.raw)
            await writer.drain()
            group = Group()

    async def _from_server(
        self, conn: Connection, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        while True:
            kind, raw = await protocol.read_message(reader)
            finished = False
            if kind == ord("K"):
                conn.pid = int.from_bytes(raw[5:9], "big")
            elif kind == ord("C"):
                conn.tags.append(raw[5:-1].decode("ascii", "replace"))
            elif kind == ord("E"):
                conn.error = protocol.error_fields(raw)
            elif kind == ord("Z"):
                conn.status = chr(raw[5])
                finished = True
            if kind in b"CEIs" and conn.waiting is not None and conn.waiting.ends_with_flush:
                finished = True
            # Tell the owner before the client, so the client's next message can't overtake the news.
            if finished and conn.waiting is not None:
                group, conn.waiting = conn.waiting, None
                self.hooks.after(conn, group)
            writer.write(raw)
            with contextlib.suppress(ConnectionError):
                await writer.drain()
