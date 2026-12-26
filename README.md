# partitioned-log-engine-with-query-planner

A log store for one machine that decides, from small indexes and before it reads any rows, which parts of the data a query can skip. It answers this question: how fast can structured logs be ingested and queried on one machine, and how much do indexes and predicate pushdown save over a full scan?

## Quickstart

You need Go 1.25 or later. Docker is needed only for the snapshot step.

```
docker compose up -d
go run ./cmd/plog demo
```

The demo generates 250,000 log lines and runs everything on them: a primary and a replica in separate processes, ingest, queries, a query plan, a replica restart, a crash of the primary, and a snapshot with a restore. It takes about half a minute once Go has built it, and deletes its files at the end. Part of the output, from a laptop with an Intel Core Ultra 7 155U and an NVMe SSD:

```
== ingest with an fsync before every acknowledgement
ingested 200000 lines (0 rejected), 46.81 MiB, in 2.475s: 80796 lines/s, 18.91 MiB/s

== query: service = "api" AND status >= 500 AND msg CONTAINS "timeout" AND ts < "2026-12-25T03:00:00Z"
...
the same count from the indexes, then from reading every block of every partition:
count=42 elapsed=1.6917ms segments=0/3 skipped blocks=0/3 skipped rows_evaluated=3198 bytes_read=15.4 KiB of 229.5 KiB
count=42 elapsed=39.128ms segments=0/193 skipped blocks=0/193 skipped rows_evaluated=200000 bytes_read=148.5 KiB of 13.84 MiB

== explain: service IN ("api", "web") AND latency_ms > 800 AND ts >= "2026-12-25T22:00:00Z"
query: (service IN ("api", "web") AND latency_ms > 800 AND ts >= 1798236000000)
time range: 2026-12-25T22:00:00Z .. open
partition key service in [api web]
partitions: 4 considered, 189 pruned by key or hour
partition api/2026122522
  seg-000001.seg  skip  zone latency_ms: [0.1, 726.4] fails > 800
...
segments: 4, skipped 4; blocks to scan: 0, skipped 0
estimated read: 0 B of 300.2 KiB (0.0%), rows to evaluate <= 0
expected: about 0 lines in 0.00 ms

== stop the replica, ingest more, start it again
ingested 50000 lines (0 rejected), 11.70 MiB, in 530ms: 94383 lines/s, 22.09 MiB/s
ready again after 325ms: {"detail":"applied 250000, primary at 250000, 0 behind","ready":true}

== kill the primary, start it again, count the lines
count=250000 elapsed=1.639ms segments=0/244 skipped blocks=0/193 skipped rows_evaluated=250000 bytes_read=11.65 MiB of 25.49 MiB

== snapshot to object storage and restore
snapshot 20261226T134543.385817100Z: 244 segments, 250000 rows, 18.65 MiB, complete through sequence 250000
restored 20261226T134543.385817100Z: 244 segments, 250000 rows, 18.65 MiB, complete through sequence 250000
count=250000 elapsed=560.9µs segments=0/244 skipped blocks=0/244 skipped rows_evaluated=250000 bytes_read=0 B of 17.32 MiB
```

To run it as a server:

```
go run ./cmd/plog serve --dir data/store
go run ./cmd/plog gen -n 100000 --out data/lines.jsonl
go run ./cmd/plog ingest  --addr 127.0.0.1:8080 data/lines.jsonl
go run ./cmd/plog query   --addr 127.0.0.1:8080 -q 'service = "api" AND status >= 500'
go run ./cmd/plog explain --addr 127.0.0.1:8080 -q 'service = "api" AND status >= 500'
go run ./cmd/plog replica --primary 127.0.0.1:8080 --dir data/replica
```

Queries compare fields with `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN` and `CONTAINS`, joined by `AND`, `OR`, `NOT` and parentheses. Times are RFC 3339, a date, or relative, as in `ts > "now-1h"`. `go run ./cmd/plog help` lists the other commands. The HTTP endpoints are described at the top of [internal/api/server.go](internal/api/server.go).

The server listens on this machine only, unless told otherwise. Put a proxy with authentication in front of it before opening it to a network. Keep `--fsync` at `always` or `interval` where a power cut must not lose lines.

## Results

Skipping makes lookups of one path or one request id, and of the server errors of one section or service, **21 to 284 times faster** than reading everything with the same engine. Ingest of a web server log and an application log is **2.9 to 3.5 times faster than SQLite** with four indexes, in 6 to 20 times less disk space.

Six of the twelve queries measured, p95 of 20 runs in milliseconds:

| Query | Lines searched | Lines found | This engine | Same engine, no skipping | gzip and grep |
|---|--:|--:|--:|--:|--:|
| One path on one day, access log | 1,891,714 | 1,051 | **0.69** | 195 | 365 |
| Server errors in one section, access log | 1,891,714 | 2 | **2.0** | 139 | 439 |
| Path never seen, access log | 1,891,714 | 0 | **2.9** | 187 | 389 |
| Request id never seen, generated log | 1,000,000 | 0 | **0.99** | 81.2 | 470 |
| Errors of one service in one hour, generated log | 1,000,000 | 912 | **2.3** | 71.8 | 473 |
| One request id, generated log | 1,000,000 | 1 | **3.7** | 77.8 | 472 |

Two kinds of query are also faster than in SQLite with an index suited to them and its whole database in cache: those that return a large part of the log, and those for one path or service within an hour or a day.

| Query | Lines found | This engine | SQLite |
|---|--:|--:|--:|
| All successful requests, access log | 1,701,534 | **583** | 953 |
| All info lines, generated log | 476,711 | **346** | 449 |
| Errors of one service in one hour, generated log | 912 | **2.3** | 3.4 |
| One path on one day, access log | 1,051 | **0.69** | 1.7 |

Ingest, with an fsync before every acknowledged batch of 5,000 lines:

| System | Access log, lines/s | Generated log, lines/s |
|---|--:|--:|
| This engine | **221,132** | **153,326** |
| SQLite, four indexes | 62,922 | 53,231 |

Durability, checked on every push:

| Test | Result |
|---|---|
| Power cut at every disk operation, three fsync policies, four ways of losing unsynced data | More than 16,000 cuts, and the store opens after each one |
| A real ext4 volume shut down 300 times while clients write, fsync `always` | 0 acknowledged lines lost |
| The same with fsync `interval` | 0 acknowledged lines lost |
| Server killed 24 times while clients write | 0 acknowledged lines lost |

Under load, with the server, its replica and the client on one machine with 4 threads:

| Test | Result |
|---|---|
| 60,000 lines a second for five minutes, fsync `always` | 18,000,500 lines, all on both servers. Median acknowledgement 3.5 ms |
| Highest rate it kept up with for 20 seconds | 140,000 lines a second, 95% acknowledged within 280 ms |
| Log on disk during the five minutes | 448 MiB at most |

What each kind of index is worth, measured by leaving it out:

| Index | Question | With it | Without it |
|---|---|--:|--:|
| Bloom filter | Request id never seen, generated log | **0.37 ms** | 58.4 ms |
| Smallest and largest value | Latency over 900 ms, generated log | **13.6 ms** | 55.8 ms |
| Partitions by key and time | One path on one day, access log | **0.40 ms** | 1.54 ms |
| Bitmaps | Server errors in one section, access log | **1.01 ms** | 1.56 ms |

`explain` also predicts the time a query takes. On 80 questions it had not seen, 91% of the predictions were within a factor of two.

Hardware: GitHub Actions runners with 4 threads. Query and ingest times are from an Intel Xeon Platinum 8573C for the access log and an AMD EPYC 7763 for the generated log, at commit 331e742. The load test ran on an AMD EPYC 9V74 at commit 331e742, and the index and prediction studies on an AMD EPYC 9V45 and 9V74 at commit 4103b91. The [measure](.github/workflows/measure.yml) workflow produces them all, or these commands, of which the first three also need Python 3, gzip and grep:

```
sh scripts/fetch_access_log.sh
go run ./cmd/measure --data access    --lines 2000000 --out results/access.json
go run ./cmd/measure --data generated --lines 1000000 --out results/generated.json
go run ./cmd/measure --study load --out results/load.json
go run ./cmd/measure --study indexes --data generated --out results/indexes-generated.json
go run ./cmd/measure --study cost --out results/cost.json
```

All twelve queries on all four systems, with bytes read and disk sizes, are in [docs/writeup.md](docs/writeup.md). Every single run is in [results/](results/).

## Design

The hard problem is a segment format that is cheap to write, cheap to skip, and correct after a crash in the middle of a write. Skipping needs indexes, and keeping indexes up to date is what makes writing expensive.

**Write path.** A line goes to a write-ahead log and to a segment in memory, and is acknowledged after the log is fsynced. Lines are partitioned by a key, such as the service, and by time. When a segment is full it is sealed: written once, with its indexes, and never changed. Indexes are built only then, so they cost nothing while a line is waiting for its acknowledgement.

**Segment format.** A segment is a run of blocks of up to 8,192 rows. Each field is its own zstd-compressed column, next to a column of the original lines, so a query decompresses only the fields it names, and the lines only where something matched. The footer holds the indexes, chosen for each field by what was in it:

| Field content | Index | What it rules out |
|---|---|---|
| Up to 64 distinct values | One bitmap of rows per value | Segments, blocks and rows |
| Numbers and timestamps | Smallest and largest value | Segments and blocks |
| Strings with more values | Bloom filter | Segments, for `=` and `IN` |

**Planner.** It drops partitions by key and time, then segments, then blocks, using the footers alone. `explain` prints each decision with its reason and an estimate of the bytes left to read.

**Recovery.** Sealed segments are listed in a manifest that is replaced atomically and records the log sequence it covers. On start the engine replays the log after that point and cuts off a half-written last record, which was never acknowledged. Damage to an older log file or to the index of a segment stops it from opening, because continuing would hide lost lines.

**How it is checked:**

- The engine runs on an in-memory disk that loses power at every single disk operation, and has to come back with every line that was fsynced, each exactly once.
- The server is killed 24 times while clients write. Every acknowledged line must come back exactly once, and every line served must be one a client sent.
- The log is cut at every byte of its last three records.
- Random queries over awkward data must give the same count with indexes, without them, and from a separate evaluator over the plain JSON.

**Choices rejected:**

- Sorted segments with compaction, as in a log-structured merge tree. They skip ranges better but add a second write path with its own ways to fail. Partitioning by time gets most of the benefit.
- An inverted index over message text. It would raise the cost of every write to speed up one kind of query.
- Building indexes as lines arrive. The log already makes the unsealed part durable, and scanning it is quick because it is small and in memory.

Loki also partitions by labels and time, but indexes only the labels and searches everything else as text. ClickHouse also skips blocks with small indexes, but sorts its data and merges it in the background, with indexes declared in the schema. Here nothing is sorted, merged or declared. [docs/writeup.md](docs/writeup.md) has the full design, the trade-offs and the record of decisions.

## Licence of the data

The access log is the [NASA Kennedy Space Center web server log for July 1995](https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html) from the Internet Traffic Archive, collected by Jim Dumoulin and contributed by Martin Arlitt and Carey Williamson. Its licence says "The traces may be freely redistributed". The script downloads it and leaves out the client addresses.

## Resume names

Mini LogScale Engine, Query Planner Bench
