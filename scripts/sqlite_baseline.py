"""SQLite side of cmd/measure: one JSON request per line in, one reply out.

Python's sqlite3 module is the C library, so times are SQLite's own. Rows are
parsed before the clock starts, which favours SQLite over the engine, whose
ingest time includes parsing.
"""

import gc
import json
import os
import sqlite3
import sys
import time
from datetime import datetime
from typing import Any

BATCH = 5000


def millis(ts: str) -> int:
    return round(datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() * 1000)


def connect(path: str) -> sqlite3.Connection:
    db = sqlite3.connect(path, isolation_level=None)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")  # fsync on every commit
    # Room for the whole database, so no query pays for pages another evicted.
    db.execute("PRAGMA cache_size=-3000000")
    db.execute("PRAGMA mmap_size=3000000000")
    return db


def load(req: dict[str, Any]) -> dict[str, Any]:
    """Create the table with its indexes, then insert in durable batches."""
    fields: list[str] = req["fields"]
    db = connect(req["db"])
    cols = ", ".join(f'"{f}"' for f in fields)
    db.execute(f"CREATE TABLE logs ({cols}, raw TEXT)")
    for i, index in enumerate(req["indexes"]):
        db.execute(f"CREATE INDEX idx{i} ON logs ({index})")
    insert = f"INSERT INTO logs VALUES ({', '.join('?' * (len(fields) + 1))})"
    spent, count = 0.0, 0

    def flush(rows: list[list[Any]]) -> float:
        start = time.perf_counter()
        db.execute("BEGIN")
        db.executemany(insert, rows)
        db.execute("COMMIT")
        return time.perf_counter() - start

    rows: list[list[Any]] = []
    with open(req["file"], encoding="utf-8", newline="\n") as f:
        for line in f:
            if req["limit"] and count == req["limit"]:
                break
            line = line.rstrip("\n")
            doc = json.loads(line)
            doc["ts"] = millis(doc["ts"])
            rows.append([doc.get(name) for name in fields] + [line])
            count += 1
            if len(rows) == BATCH:
                spent += flush(rows)
                rows = []
    if rows:
        spent += flush(rows)
    db.execute("ANALYZE")
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    db.close()
    return {"rows": count, "seconds": spent, "bytes": os.path.getsize(req["db"])}


def main() -> None:
    # Nothing here makes reference cycles, and a collection over a large result
    # would be timed as part of the query.
    gc.disable()
    db: sqlite3.Connection | None = None
    for line in sys.stdin:
        req = json.loads(line)
        if req["op"] == "load":
            reply = load(req)
        elif req["op"] == "open":
            db = connect(req["db"])
            reply = {"version": sqlite3.sqlite_version}
        elif req["op"] == "query" and db is not None:
            start = time.perf_counter()
            rows = db.execute(f"SELECT raw FROM logs WHERE {req['sql']}").fetchall()
            spent = time.perf_counter() - start
            plan = db.execute(f"EXPLAIN QUERY PLAN SELECT raw FROM logs WHERE {req['sql']}").fetchall()
            reply = {"rows": len(rows), "seconds": spent, "plan": "; ".join(p[3] for p in plan)}
            del rows  # freed here, or the next query would be timed freeing them
        else:
            reply = {"error": f"bad request {req['op']}"}
        print(json.dumps(reply), flush=True)


if __name__ == "__main__":
    main()
