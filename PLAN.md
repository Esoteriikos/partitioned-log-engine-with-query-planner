# Plan: partitioned-log-engine-with-query-planner

From the roadmap in `Github_Updates/github-roadmap.md`. Standards in `Github_Updates/projects/STANDARDS.md`.

**Key features:** Partitioned ingest, replicas, S3 snapshots, bitmap indexes, predicate pushdown, failure replay

**Resume names:** Mini LogScale Engine, Query Planner Bench

## The question

How fast can structured logs (one JSON object per line) be ingested and
queried on one machine, and how much do per-segment indexes and predicate
pushdown save over a full scan? The second half matters more than the first:
a log store is written once and read many times, and most queries touch a
small slice of the data. The engine should be able to say, before it reads a
byte, which segments it will not read and why.

## The baseline

Two tools that people actually use for this job, both measured on the same
data and the same queries, on the same machine:

1. **grep over compressed files.** Logs rotated into gzip files, queried with
   `gzip -dc | grep`. This is the floor: no index, no parse, every byte read.
   It is also hard to beat on a broad query that matches most lines.
2. **SQLite with an index.** The same rows loaded into one table with a
   B-tree index on the partition key and timestamp, queried with SQL. This is
   the obvious "just use a database" answer. Loading goes through Python's
   built-in `sqlite3` module (the real C library), so the ingest number for
   the baseline is SQLite's, not Python's.

Both are measured by scripts in `scripts/` and their raw output lands in
`results/`.

## The hard problem

A segment format that is cheap to write and cheap to skip, and that recovers
correctly after a crash in the middle of a write.

*Cheap to write* means the writer appends; it never rewrites or re-sorts data
on disk. *Cheap to skip* means a query can reject a whole segment, or a block
inside it, from a small footer, without decompressing rows. *Correct recovery*
means: after `kill -9` at any instant, every line the writer acknowledged is
still there and every line it did not acknowledge is either fully there or
absent, never half there.

These pull against each other. Indexes make skipping cheap but are expensive
to maintain on an append path. The way out is to build indexes only when a
segment is sealed, and to make the unsealed tail durable through a
write-ahead log instead of through the segment file.

## Design

### Write path

```
client ──POST /ingest──> engine ──append──> WAL (fsync by policy) ──ack──>
                              │
                              └──> active segment (in memory, per partition)
                                        │ size limit reached
                                        v
                                  seal: write blocks + indexes + footer
                                  to <seg>.tmp, fsync, rename, update manifest
```

- A **WAL record** is `len u32 | crc32 u32 | seq u64 | partition key | raw line`.
  Records are appended to a WAL file that rotates at a size limit. Recovery
  reads records until the first bad length or CRC and truncates there. A torn
  tail record was never acknowledged, so dropping it is correct.
- **fsync policy** is `always` (fsync before every ack), `interval` (a
  background fsync every N ms; acks wait for it), or `never` (OS decides).
  A process crash loses nothing under any policy because the data is in the
  OS page cache. A power loss can lose un-fsynced acks under `interval` and
  `never`. The crash tests cover process kills only; that is stated.
- A **partition** is `(partition field value, hour of timestamp)`. The field
  defaults to `service`. Each partition owns one active segment and any
  number of sealed segments under `data/<key>/<yyyymmddhh>/`.
- The **manifest** (`MANIFEST.json`, written to a temp file and renamed)
  lists sealed segments and the WAL sequence number through which they
  cover. Recovery opens the manifest, verifies each sealed segment's footer,
  and replays WAL records with a higher sequence number into active segments.
  WAL files whose records are all covered by sealed segments are deleted
  once more than `wal.retain` files are behind.

### Segment format

```
"PLSG" magic, version
block 0: column 0 (zstd) | column 1 (zstd) | ... | raw lines (zstd)
block 1: ...
footer (zstd): rows, blocks[] {offset, per-column {offset, clen, rlen},
               rows, ts min/max, zone maps}, dictionaries + bitmaps,
               bloom filters, field stats
footer length u32 | footer crc32 | "PLSG"
```

Each block holds up to N rows (default 8192). Within a block, each top-level
JSON field is stored as its own column (a tagged variant per value: null,
bool, int, float, string), compressed with zstd on its own, next to a column
of the raw lines. A query that filters on two fields decompresses two columns,
not the rows, and only decompresses the raw column for blocks that have at
least one match. This is why "bytes scanned" is a real number here and not a
proxy.

At seal time the writer decides per field:

- distinct values ≤ 64 (low cardinality): a **dictionary and one bitmap per
  value** over the segment's row ids. `field = v` becomes a bitmap lookup;
  a value missing from the dictionary skips the segment. `CONTAINS` on such a
  field is evaluated against the dictionary, not the rows.
- numeric or timestamp: **min/max zone maps** per block and per segment.
- any other string field: a **bloom filter** over the segment (1% false
  positive target). A miss skips the segment; a hit proves nothing and the
  planner says so.

Rejected: a sorted-by-key layout (LSM style). It makes range skipping better
but needs compaction, which is a second write path with its own failure
modes. The partition-by-hour layout gets most of the time-range benefit for
free. Rejected: an inverted index over message text. It roughly doubles write
cost and the question here is what the cheap indexes buy; a text index is a
level 3 or 4 experiment if the numbers say `CONTAINS` is the bottleneck.

### Query language

Small, so the parser and planner stay readable:

```
service = "api" AND status >= 500 AND ts >= "2026-12-01T00:00:00Z"
  AND msg CONTAINS "timeout" AND NOT (region IN ("eu-1", "eu-2"))
```

Field comparisons (`= != < <= > >=`), `IN`, `CONTAINS`, `AND`, `OR`, `NOT`,
parentheses, string and number literals, RFC 3339 timestamps, and `now-1h`
style relative times for `ts`. The parser produces an expression tree; there
is no projection, grouping or aggregation at level 1 beyond `count`.

### Planner

For every partition and segment the planner evaluates the filter tree against
the footer only:

- `AND`: skip the segment if any child can prove no row matches.
- `OR`: skip only if every child can prove it.
- leaf on `ts` or a numeric field: zone map; leaf on a dictionary field:
  bitmap; leaf on a bloom field with `=` or `IN`: bloom; anything else: must
  scan.

Partitions are pruned first by the hour range implied by `ts` predicates and
by the partition field if it appears in an `AND` with `=` or `IN`. Surviving
segments are scanned block by block with the same zone-map and bitmap checks
at block level. The cost estimate is the sum of compressed column bytes the
scan will read, plus an estimated row count from bitmap cardinalities. `EXPLAIN`
prints each segment with `scan` or `skip` and the reason, and totals: segments
and bytes scanned versus total.

### Replication

A replica is a second process on the same machine that streams WAL records
from the primary over HTTP (`GET /wal?from=<seq>`), appends them to its own
WAL and applies them to its own engine. `GET /ready` returns 200 once the
replica's applied sequence is within `replica.lag` records of the primary's.
After a pause the replica resumes from its last applied sequence. If the
primary has already deleted the WAL files it needs, the replica reports that
and must be re-seeded from a snapshot; it does not silently diverge.

### Snapshots

`snapshot` uploads the manifest and every sealed segment to an S3 bucket
(MinIO in Docker for tests) under a timestamped prefix, then uploads a
`SNAPSHOT.json` listing them with sizes and checksums. `restore` downloads
that listing, fetches each object, verifies checksums, and writes a manifest.
Unsealed data (the active tail in the WAL) is not part of a snapshot; the
command says how many rows it left behind.

### How this compares to Loki and ClickHouse

Loki indexes only labels (a small set of low-cardinality fields) and stores
log lines in compressed chunks; a query filters chunks by labels and then
greps the lines. ClickHouse stores every column in its own sorted, compressed
file with sparse primary-key marks and optional skip indexes (min/max, set,
bloom), so a query reads only the columns it names and only the granules the
marks and skip indexes allow. This engine sits between them: like Loki it
partitions by a key and time and keeps raw lines, like ClickHouse it stores
columns inside each block and keeps min/max and bloom metadata per block or
segment, and like both it builds indexes at seal time, not on the append
path. What differs: there is no sort key and no compaction (a segment is
written once and never moved), bitmaps are chosen automatically by observed
cardinality instead of declared labels or `INDEX` clauses, and the planner
reports its skipping decisions as the primary output rather than as a
debugging aid. Both Loki and ClickHouse scale across machines; this does not.

## Levels

1. **Works**: `go run ./cmd/plog demo` generates logs, ingests them with WAL
   and sealed zstd segments, builds bitmap, zone-map and bloom indexes, runs a
   query and an `EXPLAIN`, starts a replica that catches up after a pause,
   snapshots to MinIO and restores, and passes the crash test. CI runs
   `go vet` and `go test ./...` on every push. The README shows real output.
2. **Measured**: ingest rate, query p95 for a selective and a broad query,
   and bytes scanned with and without pushdown, against `gzip -dc | grep` and
   SQLite with an index, on the public access-log sample and the synthetic
   set. Numbers in `results/` with the exact command; the README says where
   the engine loses.
3. **Hard part**: tests that show each index pays for itself (bytes scanned
   and query time with each index disabled in turn), a segment-format
   fuzz test, and a cost model checked against measured scan times.
4. **Proven**: crash tests under `interval` fsync with simulated power loss
   (a fault-injecting file layer), load tests to the point where ingest
   falls behind, limits written down, write-up of what the numbers say.

## Done criteria for level 1

- One command (`go run ./cmd/plog demo`) runs the whole path and prints ingest
  rate, query results, an `EXPLAIN`, replica readiness and snapshot/restore
  status, with no manual steps beyond Docker being up.
- `go vet ./...` and `go test ./...` pass locally and in CI.
- The crash test (`go test -run TestCrash ./...`) kills the writer mid-segment
  at least 20 times and finds every acknowledged line and no partial line.
- The public access-log sample loads, with its source and licence recorded.
- README follows the STANDARDS layout with `Level 1 of 4` and the date.

## Decisions

Recorded as they are made, newest last.

- 2026-12-25: Go, single module, binary `plog`. Dependencies kept to zstd
  (`klauspost/compress`) and the MinIO client; bitmaps, bloom filters, the
  parser and the planner are written here, because they are the point.
- 2026-12-25: columns inside row-oriented blocks instead of a pure columnar
  file. Keeps the writer append-only and makes "bytes scanned" honest, at the
  cost of worse compression than a per-segment column file.
- 2026-12-25: indexes built at seal, never on the append path. The WAL makes
  the unsealed tail durable; the active segment is in memory and scanned
  without indexes.
- 2026-12-25: SQLite baseline is driven from Python's built-in `sqlite3`
  (the real C library) rather than a pure-Go port, so the baseline is the
  tool people use and not a slower reimplementation of it.
