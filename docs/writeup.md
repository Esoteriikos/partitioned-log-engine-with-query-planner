# How much can a log store avoid reading?

## The question

How fast can structured logs, one JSON object per line, be ingested and queried on one machine, and how much do small indexes and predicate pushdown save over a full scan? The second half matters more. A log is written once and read many times, and most queries touch a small part of it. The engine should be able to say, before it reads any rows, which parts it will not read and why.

It is compared with two things people use for this job, on the same lines and the same questions:

- **gzip and grep** over rotated files. No index, no parsing, every byte read.
- **SQLite** with B-tree indexes suited to the questions, and a cache that holds the whole database.

`cmd/measure` runs every question on every system and stops if two of them find a different number of lines.

## Design

**The hard problem** is a segment format that is cheap to write, cheap to skip, and correct after a crash in the middle of a write. Indexes make skipping cheap but are expensive to maintain while appending. The way out is to build them only when a segment is sealed, and to make the unsealed part durable through a write-ahead log.

**Write path.** A line gets a sequence number, goes to the log and to a segment in memory, and is acknowledged after the log is fsynced. Lines are partitioned by a key and a period of time. A segment is sealed when it is full, or when all unsealed segments together hold too much, oldest first. Without the second rule a quiet partition would hold its log files on disk for ever.

**Segment file.** Blocks of up to 8,192 rows, each with one zstd column per field and one column of the original lines. Then a footer with the smallest and largest values, a dictionary with one bitmap per value for fields of up to 64 values, and Bloom filters for strings with more. The engine picks the index from what the field holds; nobody declares one.

**Planner.** A filter is compiled once per query and evaluated against each footer. `AND` skips a segment if any part proves that no row matches, `OR` only if every part does. The same checks then run on each block, and bitmaps also pick out rows.

**Durability.** File contents are safe after an fsync of the file, and names only after an fsync of the directory. The manifest is replaced by a rename and records the log sequence it covers. On start the engine replays the log after that point.

**Replica and snapshots.** A replica copies log records over HTTP under the same sequence numbers. A store has a random ID, so a replica cannot follow the wrong one. A snapshot writes its list of files last, so an interrupted upload is never mistaken for a complete one.

## What cutting the power found

The test runs the engine on an in-memory disk that keeps apart what was written and what was fsynced. It cuts the power at every disk operation, under each fsync policy, and drops the unsynced part in four ways: all of it, none of it, everything after some point, or random sectors. Half of the time the process is killed first and the power goes later. The first version failed in five ways, all invisible to a test that only kills the process:

| What went wrong | Cause | Fix |
|---|---|---|
| The store did not open: a listed segment was missing | Directories made for a new partition were never fsynced | Fsync each parent before relying on a new directory |
| Acknowledged lines were gone | The name of the log's own directory was never fsynced | The same |
| The store came back as another store, which its replicas refuse | `STORE_ID` was not fsynced | Write, fsync, rename, fsync the directory |
| The store did not open under `never` | A finished log file could have a torn end, which is allowed only in the newest | Fsync a finished file under every policy |
| Lines were served and later disappeared | After a process crash, recovered lines had never been fsynced | Fsync the recovered log before serving it |

With the fixes, all 16,332 cuts pass. The same check on a real ext4 volume, shut down 15 times under each policy while clients wrote, lost no acknowledged line with `always` or `interval`, and 120 with `never`.

## Results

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

All of these numbers come from commit `d05fb52` on GitHub Actions `ubuntu-latest` runners with 4 threads: an AMD EPYC 7763 for the access log and an AMD EPYC 9V74 for the generated log. The raw numbers are in [results/access.json](../results/access.json) and [results/generated.json](../results/generated.json). To repeat them, run the `measure` workflow, or these commands, which also need Python 3, gzip and grep:

```
sh scripts/fetch_access_log.sh
go run ./cmd/measure --data access    --lines 2000000 --out results/access.json
go run ./cmd/measure --data generated --lines 1000000 --out results/generated.json
```

The demo output in the README is from a laptop: Intel Core Ultra 7 155U, 16 GB of memory, NVMe SSD, Windows 11, with other programs running.

What they say:

- **Skipping is worth 19 to 125 times on exact values,** 1.4 to 3 times on ranges of a number, and almost nothing on text searches and broad queries.
- **SQLite finds a few rows faster when an index fits the question.** It goes straight to the row, while the engine checks the footer of every segment. For replies over 1 MB, which are spread over many segments, SQLite is 29 times faster.
- **gzip and grep win by about 8% when 90% of the lines match.** Skipping cannot help there, and grep has no columns to decode.
- **gzip files are about half the size** and are written 1.7 to 3 times faster.

The cost of checking a footer has since been cut. Over 1,200 small segments, a query that a bitmap rules out went from 1.1 ms to 0.15 ms, one that a Bloom filter rules out from 1.4 to 0.33 ms, and one that a smallest or largest value rules out from 1.7 to 0.11 ms.

## Limits

- **Text search reads the column.** `CONTAINS` on a field with many values uses no index.
- **No aggregation.** A query returns a count and the matching lines, and nothing else.
- **One thread per query.** Segments are scanned one after another.
- **Types are strict.** `status = 500` does not match a line where the status is the string `"500"`.
- **Many small partitions are slow.** Each partition and period makes at least one file. For light traffic use a longer `--partition-span`.
- **`--fsync never` can lose acknowledged lines in a power cut.** In 15 cuts on a real ext4 volume it lost 120 of them. With `always`, the default, and `interval`, lines are on disk before the acknowledgement.
- **Damage to the newest log file looks like a crash.** After a power cut the two cannot be told apart, so the log is cut at the first bad record. The server says so when it starts, and keeps the cut bytes in a `.cut` file beside the log.
- **The replica is for reading.** It takes no writes and does not take over if the primary fails.
- **No access control.** The server listens on this machine only, unless told otherwise.

## Rejected

- **Sorted segments with compaction,** as in a log-structured merge tree. They skip ranges better but add a second write path with its own ways to fail. Partitioning by time gets most of the benefit.
- **An inverted index over message text.** It would raise the cost of every write to speed up one kind of query.
- **Indexes built as lines arrive.** The log already makes the unsealed part durable, and scanning it is quick because it is small and in memory.
- **Converting between types.** Treating `"500"` and `500` as equal made the indexes disagree with the scan.
- **One Bloom index for the whole store.** Checking 1,200 filters one by one takes about 0.3 ms, which leaves little to gain for a second structure to keep correct.
- **A pure columnar file per field.** It compresses better, but a segment would no longer be written in one pass.

## Other decisions

- Directory names carry a hash of the partition key. Windows and macOS treat `API` and `api` as one directory, which overwrote segments.
- A row enters its segment while the lock that gave it its number is still held. Without that, a seal beside an ingest could mark rows as sealed that were in no segment. A query can therefore see a row just before its writer is told it is durable.
- Partitions seal four at a time and share one manifest write, because rewriting the manifest for each segment made many small partitions slow.
- The first SQLite comparison was unfair to SQLite: a cache too small, a question without an index, and a timer that included freeing the previous answer. All three were fixed before the numbers above.
