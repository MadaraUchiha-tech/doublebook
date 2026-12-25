# doublebook

Find race conditions in apps that use PostgreSQL, without changing the app.

My clinic booking app passed all 21 of its tests and still let two patients book the same doctor at the same time. Tests send one request, wait, and send the next, so they never see what happens when two arrive together. doublebook makes them arrive together, in every order that matters, and shows you the one that breaks.

![A doublebook report: two requests read the same coupon before either has saved its change, and both succeed](docs/report.png)

You don't have to tag queries, change code or describe what "correct" means. It works with any language, because all it sees is the traffic between your app and PostgreSQL. The tests cover psycopg and asyncpg in Python, and there is an example in Node.js.

## Try it

You need Python 3.11+, Node.js and a local PostgreSQL that you can use for testing.

```sh
pip install git+https://github.com/MadaraUchiha-tech/doublebook

git clone https://github.com/MadaraUchiha-tech/doublebook
cd doublebook/examples/coupon-shop-node && npm install

docker run -d --rm -p 5432:5432 -e POSTGRES_PASSWORD=postgres postgres:18-alpine
doublebook claim.toml --html report.html   # finds the race
doublebook claim-safely.toml               # same app with FOR UPDATE: no race
```

## Use it on your app

Describe two or three requests in a TOML file:

```toml
name = "Two patients book the same slot"

[database]
url = "postgresql://postgres:postgres@localhost:5432/clinic_test"

[app]
command = "uvicorn app.main:app --port 8000"
url = "http://127.0.0.1:8000"
env = { DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:{port}/clinic_test" }  # {port} is doublebook's

[[setup]]                        # optional: runs once, before the search
method = "POST"
path = "/api/doctors"
json = { full_name = "Dr. Rao", specialty = "Cardiology" }
capture = { doctor = "id" }      # use it below as {doctor}

[[request]]
name = "Asha"
method = "POST"
path = "/api/appointments"
json = { doctor_id = "{doctor}", scheduled_at = "2030-01-15T10:00:00Z" }

[[request]]
name = "Bilal"
method = "POST"
path = "/api/appointments"
json = { doctor_id = "{doctor}", scheduled_at = "2030-01-15T10:15:00Z" }
```

Then run `doublebook booking.toml`. It exits with 0 if it found no race, 1 if it found one and 2 if something is wrong with the setup, so it can guard a CI pipeline. `--json` writes the result for other tools, and `--schedule` replays one exact order.

You can add rules of your own as SQL that finds bad rows. They are optional:

```toml
[[rule]]
name = "a coupon is used once"
sql = "SELECT code, count(*) FROM claims GROUP BY code HAVING count(*) > 1"
```

> **Use a test database.** doublebook resets the data before every order it tries, and puts it back at the end. It refuses databases that aren't on your machine unless you set `allow_remote = true`. The database user has to be a superuser.

## How it works

```text
           ┌── request A ──▶ ┌─────┐ ── SQL ──▶ ┌────────────┐
doublebook │                 │ app │            │ doublebook │ ──▶ PostgreSQL
           └── request B ──▶ └─────┘ ── SQL ──▶ │   proxy    │
                                                └────────────┘
                                       holds every statement until it's its turn
```

1. **Learn what is correct.** It runs the requests one at a time, in every order, and remembers the data and the answers.
2. **Take control.** The proxy speaks PostgreSQL's wire protocol and holds each statement. Only one request may move at a time, so each statement clearly belongs to that request.
3. **Try other orders.** It starts with orders that interrupt a request once, then twice. Orders that only swap unrelated statements can't differ, so it skips them.
4. **Judge.** If an order ends in a way that no one-at-a-time order can, it's a race. doublebook replays it three times and explains it.

[docs/design.md](docs/design.md) covers the decisions behind this, including the one I got wrong at first.

## What it found in my own app

| CareSlot | Orders tried | Skipped as equal | Result |
|---|---|---|---|
| Before the fix | 40 | 32 | Double booking, found on the 5th order |
| After locking the doctor's row | 53 | 35 | No race |

Each search took about 4 to 5 seconds on an M3 Pro, including starting the app.

## Limits

- "No race found" covers the requests you gave it, with up to two interruptions. It isn't a proof. `--max-switches` goes further and takes longer.
- It only resets PostgreSQL. If your app also keeps state in Redis, files or memory, that state carries over between orders.
- It compares data and whether each request succeeded, but not what the responses say.
- A request must do its work before it answers. Background jobs aren't followed.
- The connection between your app and doublebook can't be encrypted.

## Similar tools

- [InterLeave](https://github.com/gauri-i-i/InterLeave) also sits between an app and PostgreSQL. It needs tagged queries and a rule you write.
- [sqlloom](https://github.com/Anime5hka/sqlloom) tries every order of transactions you write in JavaScript or SQL, at each isolation level.
- [Frontrun](https://pypi.org/project/frontrun/) explores thread, asyncio and process orders inside Python code.

The idea of finding these bugs from an app's SQL traffic comes from the [ACIDRain](https://dl.acm.org/doi/10.1145/3035918.3064037) paper (Warszawski and Bailis, 2017).

## Develop

```sh
uv sync
uv run pytest -n 4     # starts its own PostgreSQL, or uses DOUBLEBOOK_TEST_URL
uv run ruff check && uv run mypy
```

| File | What it does |
|---|---|
| `protocol.py`, `proxy.py` | Read the wire protocol and hold statements |
| `sqlfacts.py` | Works out which tables a statement reads, writes and locks |
| `runner.py` | Runs the requests in one given order |
| `explore.py` | Chooses the orders and judges the results |
| `explain.py`, `report.py` | Turn a finding into words, text and HTML |
| `database.py`, `session.py` | Save and reset the data, start and stop the app |

## License

MIT
