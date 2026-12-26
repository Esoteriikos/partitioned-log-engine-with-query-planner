# How much can a log store avoid reading?

## The question

How fast can structured logs, one JSON object per line, be ingested and queried on one machine, and how much do small indexes and predicate pushdown save over a full scan? The second half matters more. A log is written once and read many times, and most queries touch a small part of it. The engine should be able to say, before it reads any rows, which parts it will not read and why.

It is compared with two things people use for this job, on the same lines and the same questions:

- **gzip and grep** over rotated files. No index, no parsing, every byte read.
- **SQLite** with B-tree indexes suited to the questions, and a cache that holds the whole database.

`cmd/measure` runs every question on every system and stops if two of them find a different number of lines.

## Design

**The hard problem** is a segment format that is cheap to write, cheap to skip, and correct after a crash in the middle of a write. Indexes make skipping cheap but are expensive to maintain while appending. The way out is to build them only when a segment is sealed, and to make the unsealed part durable through a write-ahead log.

**Write path.** A line gets a sequence number, goes to the log and to a segment in memory, and is acknowledged after the log is fsynced. Lines are partitioned by a key and a period of time. One goroutine does all the sealing. It seals a segment when it is full, when all unsealed segments together hold too much, oldest first, or when its oldest row would keep log files that nothing else needs.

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

With the fixes, all of its more than 16,000 cuts pass.

A second test does the same on a real ext4 volume, which it shuts down 300 times under each policy while clients write. With `always` and `interval`, no line acknowledged before a shutdown was lost. With `never`, 10,651 of 2.4 million were, which is what that policy trades for speed.

That test needs care. A power cut stops the server too, but here the server lives on for a moment. An fsync that ends just after the shutdown can report success for data that is gone. Plain files written without the engine show it as well: it happened to 60 of 6,000, and to none whose fsync ended before. [upstream.md](upstream.md) describes the likely cause in the kernel. So the test counts what was acknowledged before the shutdown.

Looking into this turned up a sixth fault, for a disk that fails and not for a power cut. Two threads could fsync the log at once. Linux reports a failed write to one of them and lets the other succeed, so lines could be acknowledged after they were lost. Now one fsync runs at a time, and the first failure stops the log. A test with a disk that fails once shows the difference.

## Results

**Public access log, 1,891,714 lines**. Query time, p95 of 20 runs, in ms:

| Query | Rows | This engine | Same, no skipping | SQLite | gzip and grep |
|---|--:|--:|--:|--:|--:|
| One path, one day | 1,051 | **0.69** | 195 | 1.7 | 365 |
| Path never seen | 0 | 2.9 | 187 | **0.07** | 389 |
| Server errors in one section | 2 | 2.0 | 139 | **0.09** | 439 |
| Replies over 1 MB | 3,103 | 146 | 206 | **5.9** | 533 |
| Text in path | 64,879 | **232** | 254 | 259 | 378 |
| All successful requests | 1,701,534 | 583 | 639 | 953 | **466** |

**Generated application log, 1,000,000 lines**. Query time, p95 of 20 runs, in ms:

| Query | Rows | This engine | Same, no skipping | SQLite | gzip and grep |
|---|--:|--:|--:|--:|--:|
| One request id | 1 | 3.7 | 77.8 | **0.10** | 472 |
| Request id never seen | 0 | 0.99 | 81.2 | **0.06** | 470 |
| Errors of one service, one hour | 912 | **2.3** | 71.8 | 3.4 | 473 |
| Latency over 900 ms | 13 | 20.8 | 67.8 | **0.10** | 468 |
| Text in message | 83,195 | 321 | 324 | **242** | 501 |
| All info lines | 476,711 | **346** | 403 | 449 | 533 |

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
| This engine, fsync before each acknowledgement | 221,132 | 153,326 | 31.7 MiB | 69.8 MiB |
| This engine, no fsync | 203,476 | 155,981 | same | same |
| SQLite, fsync on each commit | 62,922 | 53,231 | 629.4 MiB | 437.6 MiB |
| gzip | 721,454 | 239,142 | 16.5 MiB | 31.7 MiB |

Uncompressed, the lines take 276.8 MiB and 234.8 MiB. Each ingest is the median of three runs over 300,000 lines, in batches of 5,000. The engine's time includes parsing the JSON and building indexes. SQLite's leaves out the parsing.

All of these numbers come from commit `331e742` on GitHub Actions `ubuntu-latest` runners with 4 threads: an INTEL(R) XEON(R) PLATINUM 8573C for the access log and an AMD EPYC 7763 64-Core Processor for the generated log. The raw numbers are in [results/access.json](../results/access.json) and [results/generated.json](../results/generated.json). To repeat them, run the `measure` workflow, or these commands, which also need Python 3, gzip and grep:

```
sh scripts/fetch_access_log.sh
go run ./cmd/measure --data access    --lines 2000000 --out results/access.json
go run ./cmd/measure --data generated --lines 1000000 --out results/generated.json
```

The demo output in the README is from a laptop: Intel Core Ultra 7 155U, 16 GB of memory, NVMe SSD, Windows 11, with other programs running.

Skipping is worth 21 to 284 times on exact values and 1.4 to 3.3 times on ranges of a number.

Checking a footer used to cost more. Over 1,200 small segments, a query that a bitmap rules out went from 1.1 ms to 0.15 ms, one that a Bloom filter rules out from 1.4 to 0.33 ms, and one that a smallest or largest value rules out from 1.7 to 0.11 ms.

## What fuzzing found

Four fuzz targets run on every push and for longer every week. One stores random lines and checks that every line and value comes back, and that each query finds the same rows with indexes and without. One opens files whose checksums are right and whose contents are not. The others read random queries and random log records. A further test changes every byte of a segment file in turn, in three ways: each time an error says so, or every answer stays the same.

- Opening a segment trusted its footer. A forged or buggy one could cause a panic. Now offsets, row numbers, bitmap and filter sizes are all checked first.
- A query string with an escape the parser did not know, such as `\u0026` from a JSON library, lost its backslash without a word and asked for another string. JSON and Go escapes now work, and broken ones are refused.
- A field name or partition key that is not valid UTF-8 could not be found after a seal or a restart, because the footer and manifest are JSON.

Since those fixes, 20 minutes on each target made 62 million tries without a failure.

## What each index is worth

The same lines went into five stores: one with everything, one without each kind of index in turn, and one with none. Partition pruning was turned off for a sixth. All had to give the same answers. Median time of 15 runs, in ms, for the questions where leaving something out matters most:

| Left out | Question | With everything | Without it | Factor |
|---|---|--:|--:|--:|
| Bloom filters | Request id never seen, generated | 0.37 | 58.4 | 158 |
| Bloom filters | Path never seen, access log | 2.03 | 117 | 58 |
| Bloom filters | One request id, generated | 1.67 | 56.3 | 34 |
| Zone maps | Latency over 900 ms, generated | 13.6 | 55.8 | 4.1 |
| Zone maps | Replies over 1 MB, access log | 88.0 | 115 | 1.3 |
| Partition pruning | One path, one day, access log | 0.40 | 1.54 | 3.9 |
| Bitmaps | Server errors in one section, access log | 1.01 | 1.56 | 1.5 |
| Bitmaps | All info lines, generated | 237 | 288 | 1.2 |
| All indexes | Server errors in one section, access log | 1.01 | 54.1 | 54 |

The kinds stand in for each other. Without bitmaps, a Bloom filter covers the section and a zone map the status, so the question about server errors stays fast until all of them are gone. Together the indexes take 6% to 10% of the ingest rate and add 4% to 7% to the size on disk.

Hardware: 4 threads of an AMD EPYC 9V45 for the access log and of an EPYC 9V74 for the generated log, commit 4103b91. All seven questions on all six stores are in [results/indexes-access.json](../results/indexes-access.json) and [results/indexes-generated.json](../results/indexes-generated.json), from `go run ./cmd/measure --study indexes`.

## Predicting the time of a query

`explain` ends with the number of lines it expects and the time it expects to take. The planner works out from the footers how many segments it will test, how many values it will decode and compare, and how many bytes and lines it will read and return. Bitmaps give exact counts, zone maps an even spread between the smallest and largest value, and Bloom filters the number of different values. Each unit of work has a cost.

The costs come from 160 questions of ten kinds on both data sets. Half of them set the costs, and the other half test the result:

| Predicted from | Median error | 90th percentile | Within a factor of 2 | Pairs in the right order |
|---|--:|--:|--:|--:|
| Compressed bytes to read | 1.55 times | 2.86 times | 64% | 89% |
| Work expected from the footers | 1.16 times | 1.99 times | 91% | 95% |
| Work the query really did | 1.08 times | 1.30 times | 99% | 97% |

Setting the costs on one data set and predicting the other gives a median error of 1.41 times in both directions.

The first version set the costs on the expected work and not on the work done. Wrong guesses of row counts then leaked into the costs, and reading lines came out as free. The study also showed that a search for text in a field that holds only numbers read the whole column. Such segments are now skipped, which took that question from tens of milliseconds to under a tenth of one.

Hardware: 4 threads of an AMD EPYC 9V74, commit 4103b91. All questions are in [results/cost.json](../results/cost.json), from `go run ./cmd/measure --study cost`.

## How much a server takes

A server with `--fsync always`, its replica and the client share one machine with 4 threads. The client sends 500 lines per request on a fixed schedule, so a request that has to wait counts its wait. Five queries a second run beside it. First one rate for five minutes, then rising rates for 20 seconds each:

| Lines offered per second | For | Acknowledged per second | Ack, median ms | Ack, p95 ms | Query, p95 ms | Memory | Log on disk | Replica behind, at most |
|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| 60,000 | 300 s | 60,001 | 3.5 | 98.2 | 71.9 | 572 MiB | 448 MiB | 31,500 |
| 20,000 | 20 s | 20,005 | 2.9 | 19.6 | 49.1 | 577 MiB | 434 MiB | 2,000 |
| 40,000 | 20 s | 40,020 | 3.0 | 46.9 | 68.3 | 547 MiB | 377 MiB | 8,000 |
| 60,000 | 20 s | 59,906 | 3.2 | 78.9 | 67.3 | 591 MiB | 426 MiB | 20,500 |
| 80,000 | 20 s | 80,013 | 4.0 | 87.8 | 74.2 | 602 MiB | 381 MiB | 16,500 |
| 100,000 | 20 s | 99,978 | 9.0 | 138 | 96.6 | 675 MiB | 395 MiB | 28,000 |
| 120,000 | 20 s | 118,873 | 29.9 | 235 | 115 | 761 MiB | 438 MiB | 56,000 |
| 140,000 | 20 s | 139,558 | 63.7 | 280 | 145 | 920 MiB | 406 MiB | 159,000 |
| 160,000 | 21 s | 151,891 | 451 | 1,201 | 184 | 1,530 MiB | 392 MiB | 527,000 |
| 180,000 | 25 s | 145,856 | 2,678 | 4,733 | 168 | 2,117 MiB | 462 MiB | 380,000 |

The server keeps up with 140,000 lines a second, counting a rate as kept if at least 99% of it is acknowledged as it comes in. Past that a queue builds up, and nothing is lost. After the steady rate all 18,000,500 lines were on the primary and on the replica, and at the end all 36,002,500.

The first run of this test ended badly. At 70,000 lines a second the server fell behind after a while, and its log grew to 5.5 GB. Two faults in sealing were behind it:

- Every writer that found the store full queued up to seal it. By the time it had its turn the decision was out of date, and it sealed a segment that had only just begun. There were 21,000 segments in place of a few hundred. Now one sealer decides anew each time, and writers wait only when twice the allowed amount is unsealed.
- A partition with little traffic was not sealed while all of them together stayed under the limit. Its oldest row then kept every log file after it. Now such a row gets its partition sealed.

The replica was next. It parsed on one core and waited for an fsync after every 10,000 records, so at 130,000 lines a second it fell a million records behind. It now parses on all cores and asks for up to 100,000 records at a time when it is behind.

`TestReplicaFailures` kills a replica eight times while the primary takes writes, and then the primary. The replica ends with exactly the primary's lines, answers queries while the primary is gone, and reports in `/ready` that it has lost contact.

Hardware: 4 threads of an AMD EPYC 9V74 80-Core Processor, commit 331e742, from `go run ./cmd/measure --study load`. The state of the servers at every second is in [results/load.json](../results/load.json).

## Running it safely

- With `--fsync always`, the default, and `--fsync interval`, a line is on disk before it is acknowledged. With `never` the operating system decides, and a power cut can lose the latest acknowledged lines, about 36 for each cut in the test above.
- The server listens on this machine only, unless told otherwise, and does not check who is asking. Put a proxy with authentication in front of it before opening it to a network.
- Send writes to the primary. A replica answers queries and refuses writes with status 403.
- If the newest log file ends in a bad record, the server cuts it there, says so when it starts, and keeps the bytes in a `.cut` file beside the log.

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
