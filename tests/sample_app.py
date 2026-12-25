"""An app with one endpoint for each way to get concurrency wrong, and for each way to get it right."""

import os
import threading
from collections.abc import Iterator
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import asyncpg
import psycopg
from fastapi import Depends, FastAPI, HTTPException
from psycopg import IsolationLevel
from psycopg.rows import scalar_row

URL = os.environ["DATABASE_URL"]
SCHEMA = """
DROP TABLE IF EXISTS claims, coupons, accounts, doctors, audit CASCADE;
CREATE TABLE accounts (id int PRIMARY KEY, balance int NOT NULL);
CREATE TABLE coupons (id int PRIMARY KEY, uses_left int NOT NULL);
CREATE TABLE claims (id serial PRIMARY KEY, coupon_id int NOT NULL REFERENCES coupons, who text NOT NULL,
                     at timestamptz NOT NULL DEFAULT now());
CREATE TABLE doctors (name text PRIMARY KEY, on_call boolean NOT NULL);
CREATE TABLE audit (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), note text NOT NULL);
INSERT INTO accounts VALUES (1, 100), (2, 100);
INSERT INTO coupons VALUES (1, 1);
INSERT INTO doctors VALUES ('ana', true), ('ben', true);
"""


@asynccontextmanager
async def lifespan(app: FastAPI) -> Any:
    with psycopg.connect(URL) as conn:
        conn.execute(SCHEMA)
    app.state.pool = await asyncpg.create_pool(URL, min_size=1, max_size=4)
    yield
    await app.state.pool.close()


app = FastAPI(lifespan=lifespan)
app_lock = threading.Lock()


@contextmanager
def transaction(level: IsolationLevel | None = None) -> Iterator[Any]:
    with psycopg.connect(URL, row_factory=scalar_row) as conn:
        conn.isolation_level = level
        yield conn


@app.get("/")
def home() -> str:
    return "ok"


def withdraw(conn: Any, amount: int, lock: str = "") -> int:
    balance = conn.execute(f"SELECT balance FROM accounts WHERE id = 1 {lock}").fetchone()
    if balance < amount:
        raise HTTPException(409, "not enough money")
    conn.execute("UPDATE accounts SET balance = %s WHERE id = 1", (balance - amount,))
    return balance - amount


@app.post("/withdraw/unsafe")
def withdraw_unsafe(amount: int = 80) -> int:
    with transaction() as conn:
        return withdraw(conn, amount)


@app.post("/withdraw/locked")
def withdraw_locked(amount: int = 80) -> int:
    with transaction() as conn:
        return withdraw(conn, amount, "FOR UPDATE")


@app.post("/withdraw/atomic")
def withdraw_atomic(amount: int = 80) -> str:
    with transaction() as conn:
        done = conn.execute(
            "UPDATE accounts SET balance = balance - %s WHERE id = 1 AND balance >= %s", (amount, amount)
        ).rowcount
    if not done:
        raise HTTPException(409, "not enough money")
    return "ok"


@app.post("/withdraw/repeatable-read")
def withdraw_repeatable_read(amount: int = 80) -> int:
    with transaction(IsolationLevel.REPEATABLE_READ) as conn:
        return withdraw(conn, amount)  # the loser gets an error it doesn't handle


@app.post("/withdraw/app-lock")
def withdraw_app_lock(amount: int = 80) -> int:
    with app_lock, transaction() as conn:
        return withdraw(conn, amount)


@app.post("/withdraw/advisory-lock")
def withdraw_advisory_lock(amount: int = 80) -> int:
    with transaction() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(1)")
        return withdraw(conn, amount)


@app.post("/withdraw/asyncpg")
async def withdraw_asyncpg(amount: int = 80) -> str:
    async with app.state.pool.acquire() as conn, conn.transaction():
        balance = await conn.fetchval("SELECT balance FROM accounts WHERE id = $1", 1)
        if balance < amount:
            raise HTTPException(409, "not enough money")
        await conn.execute("UPDATE accounts SET balance = $1 WHERE id = $2", balance - amount, 1)
    return "ok"


@app.post("/withdraw/autocommit")
async def withdraw_autocommit(amount: int = 80) -> str:
    """Reads and writes in two separate transactions, perhaps on two different connections."""
    balance = await app.state.pool.fetchval("SELECT balance FROM accounts WHERE id = 1")
    if balance < amount:
        raise HTTPException(409, "not enough money")
    await app.state.pool.execute("UPDATE accounts SET balance = $1 WHERE id = 1", balance - amount)
    return "ok"


def late_commit() -> Iterator[Any]:
    conn = psycopg.connect(URL, row_factory=scalar_row)
    try:
        yield conn
        conn.commit()  # FastAPI runs this after it has sent the answer
    finally:
        conn.close()


@app.post("/withdraw/late-commit")
def withdraw_late_commit(amount: int = 80, conn: Any = Depends(late_commit)) -> int:  # noqa: B008
    return withdraw(conn, amount)


@app.post("/claim/unsafe")
def claim_unsafe(who: str) -> str:
    return claim(who, "")


@app.post("/claim/locked")
def claim_locked(who: str) -> str:
    return claim(who, "FOR UPDATE")


def claim(who: str, lock: str) -> str:
    with transaction() as conn:
        limit = conn.execute(f"SELECT uses_left FROM coupons WHERE id = 1 {lock}").fetchone()
        if conn.execute("SELECT count(*) FROM claims WHERE coupon_id = 1").fetchone() >= limit:
            raise HTTPException(409, "used up")
        conn.execute("INSERT INTO claims (coupon_id, who) VALUES (1, %s)", (who,))
    return "ok"


@app.post("/leave/unsafe")
def leave_unsafe(who: str) -> str:
    return leave(who, IsolationLevel.REPEATABLE_READ)


@app.post("/leave/serializable")
def leave_serializable(who: str) -> str:
    for _ in range(5):
        try:
            return leave(who, IsolationLevel.SERIALIZABLE)
        except psycopg.errors.SerializationFailure:
            continue
    raise HTTPException(503, "busy")


def leave(who: str, level: IsolationLevel) -> str:
    with transaction(level) as conn:
        if conn.execute("SELECT count(*) FROM doctors WHERE on_call").fetchone() < 2:
            raise HTTPException(409, "you are the last one on call")
        conn.execute("UPDATE doctors SET on_call = false WHERE name = %s", (who,))
    return "ok"


@app.post("/transfer")
def transfer(source: int, target: int) -> str:
    """Locks the two accounts in the order they were given, so opposite transfers can deadlock."""
    with transaction() as conn:
        conn.execute("UPDATE accounts SET balance = balance - 10 WHERE id = %s", (source,))
        conn.execute("UPDATE accounts SET balance = balance + 10 WHERE id = %s", (target,))
    return "ok"


@app.post("/audit")
def audit(note: str) -> str:
    with transaction() as conn:
        conn.execute("INSERT INTO audit (note) VALUES (%s)", (note,))
    return "ok"


@app.post("/audit/close")
def close_audit() -> str:
    with transaction() as conn:
        conn.execute("UPDATE accounts SET balance = 0 WHERE id = 1")
    return "ok"


@app.post("/audit/if-open")
def audit_if_open(note: str) -> str:
    with transaction() as conn:
        if not conn.execute("SELECT balance FROM accounts WHERE id = 1 FOR UPDATE").fetchone():
            raise HTTPException(409, "closed")
        conn.execute("INSERT INTO audit (note) VALUES (%s)", (note,))
    return "ok"


@app.get("/balance")
def balance() -> int:
    with transaction() as conn:
        return conn.execute("SELECT balance FROM accounts WHERE id = 1").fetchone()
