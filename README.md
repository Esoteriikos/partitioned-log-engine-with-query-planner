# partitioned-log-engine-with-query-planner

A log store for one machine that decides, from small indexes and before it reads any rows, which parts of the data a query can skip. It answers this question: how fast can structured logs be ingested and queried on one machine, and how much do indexes and predicate pushdown save over a full scan?

## Quickstart

You need Go 1.25 or later. Docker is needed only for the snapshot step.

```
docker compose up -d
go run ./cmd/plog demo
```

The demo generates 250,000 log lines and runs everything on them: a primary and a replica in separate processes, ingest, queries, a query plan, a replica restart, a crash of the primary, and a snapshot with a restore. It takes a minute or two and deletes its files at the end. Part of the output:

```
== ingest with an fsync before every acknowledgement
ingested 200000 lines (0 rejected), 46.81 MiB, in 11.333s: 17647 lines/s, 4.13 MiB/s

== query: service = "api" AND status >= 500 AND msg CONTAINS "timeout" AND ts < "2026-12-25T03:00:00Z"
...
the same count from the indexes, then from reading every block of every partition:
count=42 elapsed=2.0422ms segments=0/3 skipped blocks=0/3 skipped rows_evaluated=3198 bytes_read=15.4 KiB of 229.5 KiB
count=42 elapsed=89.2263ms segments=0/193 skipped blocks=0/193 skipped rows_evaluated=200000 bytes_read=148.5 KiB of 13.84 MiB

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

== stop the replica, ingest more, start it again
ingested 50000 lines (0 rejected), 11.70 MiB, in 2.562s: 19514 lines/s, 4.57 MiB/s
ready again after 2.349s: {"detail":"applied 250000, primary at 250000, 0 behind","ready":true}

== kill the primary, start it again, count the lines
count=250000 elapsed=3.5754ms segments=0/244 skipped blocks=0/193 skipped rows_evaluated=250000 bytes_read=11.65 MiB of 25.49 MiB

== snapshot to object storage and restore
snapshot 20261226T081134.706426400Z: 244 segments, 250000 rows, 18.65 MiB, complete through sequence 250000
restored 20261226T081134.706426400Z: 244 segments, 250000 rows, 18.65 MiB, complete through sequence 250000
count=250000 elapsed=11.449ms segments=0/244 skipped blocks=0/244 skipped rows_evaluated=250000 bytes_read=0 B of 17.32 MiB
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

## Results

Skipping makes queries for exact values 19 to 125 times faster than a full scan by the same engine. For a range of a number, such as latency over 900 ms, it gains 1.4 to 3 times. For text searches and queries that match much of the data it gains almost nothing. Ingest is 2.6 to 3.7 times faster than SQLite with four indexes, in 6 to 20 times less disk space.

Where the engine loses:

- **SQLite finds a few rows faster when an index fits the question.** It takes 0.1 ms or less where the engine takes 1 to 16 ms, because it goes straight to the row while the engine checks every segment's footer. For replies over 1 MB, which are spread over many segments, SQLite is 29 times faster.
- **gzip and grep win by about 8% when 90% of the lines match.** Skipping cannot help there, and grep has no columns to decode.
- **gzip files are about half the size,** and are written 1.7 to 3 times faster.

**Public access log, 1,891,714 lines**. Query time, p95 of 20 runs, in ms:

| Query | Rows | This engine | Same, no skipping | SQLite | gzip and grep |
|---|--:|--:|--:|--:|--:|
| One path, one day | 1,051 | 1.5 | 192 | **1.4** | 349 |
| Path never seen | 0 | 4.2 | 186 | **0.06** | 334 |
| Server errors in one section | 2 | 2.7 | 149 | **0.09** | 393 |
| Replies over 1 MB | 3,103 | 134 | 186 | **4.7** | 553 |
| Text in path | 64,879 | **216** | 227 | 293 | 350 |
| All successful requests | 1,701,534 | 551 | 594 | 1163 | **507** |

**Generated application log, 1,000,000 lines**. Query time, p95 of 20 runs, in ms:

| Query | Rows | This engine | Same, no skipping | SQLite | gzip and grep |
|---|--:|--:|--:|--:|--:|
| One request id | 1 | 2.9 | 54.5 | **0.07** | 383 |
| Request id never seen | 0 | 1.0 | 55.2 | **0.06** | 385 |
| Errors of one service, one hour | 912 | **1.8** | 52.5 | 2.7 | 385 |
| Latency over 900 ms | 13 | 15.8 | 49.4 | **0.10** | 397 |
| Text in message | 83,195 | 248 | 246 | **217** | 411 |
| All info lines | 476,711 | **278** | 329 | 387 | 414 |

SQLite has an index suited to every question except the two text searches, and enough cache for its whole database. "No skipping" is this engine reading every block of every partition.

Compressed bytes the engine reads for each query:

| Query | With skipping | Without | Share |
|---|--:|--:|--:|
| One path, one day, access log | 20 KiB | 7.1 MiB | 0.3% |
| Path never seen, access log | 44 KiB | 6.9 MiB | 0.6% |
| Server errors in one section, access log | 137 KiB | 271 KiB | 50.4% |
| Replies over 1 MB, access log | 8.6 MiB | 9.7 MiB | 88.9% |
| Text in path, access log | 9.6 MiB | 10.0 MiB | 96.1% |
| All successful requests, access log | 16.9 MiB | 17.2 MiB | 98.4% |
| One request id, generated | 475 KiB | 9.2 MiB | 5.0% |
| Request id never seen, generated | 42 KiB | 9.0 MiB | 0.5% |
| Errors of one service, one hour, generated | 218 KiB | 552 KiB | 39.5% |
| Latency over 900 ms, generated | 2.5 MiB | 4.9 MiB | 51.8% |
| Text in message, generated | 40.5 MiB | 40.5 MiB | 100.0% |
| All info lines, generated | 38.3 MiB | 39.0 MiB | 98.2% |

Ingest and size on disk:

| System | Access log, lines/s | Generated, lines/s | Access log on disk | Generated on disk |
|---|--:|--:|--:|--:|
| This engine, fsync before each acknowledgement | 218,445 | 156,868 | 31.7 MiB | 69.8 MiB |
| This engine, no fsync | 252,778 | 170,658 | same | same |
| SQLite, fsync on each commit | 84,226 | 42,162 | 629.4 MiB | 437.6 MiB |
| gzip | 671,235 | 271,261 | 16.5 MiB | 31.7 MiB |

Uncompressed, the lines take 276.8 MiB and 234.8 MiB. Each ingest is the median of three runs over 300,000 lines, in batches of 5,000. The engine's time includes parsing the JSON and building indexes. SQLite's leaves out the parsing.

All of these numbers come from commit `d05fb52` on GitHub Actions `ubuntu-latest` runners with 4 threads: an AMD EPYC 7763 for the access log and an AMD EPYC 9V74 for the generated log. The raw numbers are in [results/access.json](results/access.json) and [results/generated.json](results/generated.json). To repeat them, run the `measure` workflow, or these commands, which also need Python 3, gzip and grep:

```
sh scripts/fetch_access_log.sh
go run ./cmd/measure --data access    --lines 2000000 --out results/access.json
go run ./cmd/measure --data generated --lines 1000000 --out results/generated.json
```

The demo output above is from a laptop: Intel Core Ultra 7 155U, 16 GB of memory, NVMe SSD, Windows 11, with other programs running.

The access log is the [NASA Kennedy Space Center web server log for July 1995](https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html) from the Internet Traffic Archive, collected by Jim Dumoulin and contributed by Martin Arlitt and Carey Williamson. Its licence says "The traces may be freely redistributed". The script downloads it and leaves out the client addresses.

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

- The server is killed 24 times while clients write. Every acknowledged line must come back exactly once, and every line served must be one a client sent.
- The log is cut at every byte of its last three records.
- Random queries over awkward data must give the same count with indexes, without them, and from a separate evaluator over the plain JSON.

**Choices rejected:**

- Sorted segments with compaction, as in a log-structured merge tree. They skip ranges better but add a second write path with its own ways to fail. Partitioning by time gets most of the benefit.
- An inverted index over message text. It would raise the cost of every write to speed up one kind of query.
- Building indexes as lines arrive. The log already makes the unsealed part durable, and scanning it is quick because it is small and in memory.

Loki also partitions by labels and time, but indexes only the labels and searches everything else as text. ClickHouse also skips blocks with small indexes, but sorts its data and merges it in the background, with indexes declared in the schema. Here nothing is sorted, merged or declared. [PLAN.md](PLAN.md) has the full design and the record of decisions.

## Limits

- **Text search reads the column.** `CONTAINS` on a field with many values uses no index.
- **No aggregation.** A query returns a count and the matching lines, and nothing else.
- **One thread per query.** Segments are scanned one after another.
- **Types are strict.** `status = 500` does not match a line where the status is the string `"500"`.
- **Many small partitions are slow.** Each partition and period makes at least one file. For light traffic use a longer `--partition-span`.
- **The crash tests kill the process, not the power.** With `--fsync never`, a power cut can lose acknowledged lines. With `always`, the default, they are on disk before the acknowledgement.
- **Damage to the newest log file looks like a crash.** After a power cut the two cannot be told apart, so the log is cut at the first bad record. The server says so when it starts, and keeps the cut bytes in a `.cut` file beside the log.
- **The replica is for reading.** It takes no writes and does not take over if the primary fails.
- **No access control.** The server listens on this machine only, unless told otherwise.

## Resume names

Mini LogScale Engine, Query Planner Bench
