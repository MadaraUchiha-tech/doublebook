"""The parts of the PostgreSQL wire protocol (version 3) needed to see what a client is running.

Clients send SQL in two ways. A simple query is one ``Q`` message holding the text. The extended
protocol splits it up: ``Parse`` names a statement, ``Bind`` attaches values to it, ``Execute`` runs
it and ``Sync`` ends the group. ``StatementTracker`` follows both and says which SQL is about to run.
"""

from __future__ import annotations

import asyncio
import struct
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

SSL_REQUEST = 80877103
GSS_REQUEST = 80877104
CANCEL_REQUEST = 80877102

# Client messages that end a group. The server does not answer until it sees one of these.
GROUP_END = frozenset(b"QSHF")

INT_SIZES = {21: "!h", 23: "!i", 20: "!q", 26: "!I"}
BOOL_OID = 16
TEXT_OIDS = {25, 1042, 1043, 705}
UUID_OID = 2950
TIME_OIDS = {1114: "", 1184: "+00"}  # timestamp, timestamptz
EPOCH = datetime(2000, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Statement:
    sql: str
    params: tuple[str, ...] = ()


@dataclass
class Group:
    """Client messages that are sent to the server together."""

    raw: bytearray = field(default_factory=bytearray)
    statements: list[Statement] = field(default_factory=list)
    ends_with_flush: bool = False


async def read_message(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """Read one message and return its type byte and its raw bytes, header included."""
    head = await reader.readexactly(5)
    length = int.from_bytes(head[1:5], "big")
    if length < 4:
        raise ConnectionError(f"invalid message length {length}")
    return head[0], head + await reader.readexactly(length - 4)


async def read_startup(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """Read the first message on a connection, which has no type byte. Returns its code and raw bytes."""
    head = await reader.readexactly(8)
    length, code = struct.unpack("!II", head)
    if not 8 <= length <= 10_000:
        raise ConnectionError(f"invalid startup length {length}")
    return code, head + await reader.readexactly(length - 8)


class _Fields:
    def __init__(self, raw: bytes) -> None:
        self.data = raw
        self.at = 5

    def text(self) -> str:
        end = self.data.index(0, self.at)
        value = self.data[self.at : end].decode("utf-8", "replace")
        self.at = end + 1
        return value

    def int16(self) -> int:
        self.at += 2
        return int.from_bytes(self.data[self.at - 2 : self.at], "big", signed=True)

    def int32(self) -> int:
        self.at += 4
        return int.from_bytes(self.data[self.at - 4 : self.at], "big", signed=True)

    def take(self, size: int) -> bytes:
        self.at += size
        return self.data[self.at - size : self.at]


def _show(value: bytes | None, binary: bool, oid: int) -> str:
    if value is None:
        return "NULL"
    if not binary:
        return value.decode("utf-8", "replace")
    if oid in INT_SIZES and len(value) == struct.calcsize(INT_SIZES[oid]):
        return str(struct.unpack(INT_SIZES[oid], value)[0])
    if oid == BOOL_OID and len(value) == 1:
        return "true" if value[0] else "false"
    if oid in TEXT_OIDS:
        return value.decode("utf-8", "replace")
    if oid == UUID_OID and len(value) == 16:
        return str(uuid.UUID(bytes=value))
    if oid in TIME_OIDS and len(value) == 8:
        moment = EPOCH + timedelta(microseconds=struct.unpack("!q", value)[0])
        return moment.strftime("%Y-%m-%d %H:%M:%S") + TIME_OIDS[oid]
    return f"<{len(value)} bytes>"


class StatementTracker:
    """Remembers prepared statements on one connection, so an ``Execute`` can be shown as SQL."""

    def __init__(self) -> None:
        self._prepared: dict[str, tuple[str, list[int]]] = {}
        self._portals: dict[str, Statement] = {}

    def feed(self, kind: int, raw: bytes) -> Statement | None:
        """Take one client message. Returns a statement if this message makes the server run one."""
        fields = _Fields(raw)
        if kind == ord("Q"):
            return Statement(fields.text())
        if kind == ord("P"):
            name, sql = fields.text(), fields.text()
            self._prepared[name] = (sql, [fields.int32() for _ in range(fields.int16())])
        elif kind == ord("B"):
            portal, name = fields.text(), fields.text()
            sql, oids = self._prepared.get(name, ("", []))
            self._portals[portal] = Statement(sql, self._params(fields, oids))
        elif kind == ord("E"):
            return self._portals.get(fields.text(), Statement(""))
        return None

    @staticmethod
    def _params(fields: _Fields, oids: list[int]) -> tuple[str, ...]:
        formats = [fields.int16() for _ in range(fields.int16())]
        shown = []
        for i in range(fields.int16()):
            size = fields.int32()
            value = None if size < 0 else fields.take(size)
            binary = bool(formats[i] if len(formats) > 1 else formats[0]) if formats else False
            shown.append(_show(value, binary, oids[i] if i < len(oids) else 0))
        return tuple(shown)


def error_fields(raw: bytes) -> dict[str, str]:
    """Decode an ErrorResponse into its fields: ``C`` is the SQLSTATE and ``M`` the message."""
    fields, found = _Fields(raw), {}
    while fields.at < len(raw) and raw[fields.at]:
        code = chr(raw[fields.at])
        fields.at += 1
        found[code] = fields.text()
    return found
