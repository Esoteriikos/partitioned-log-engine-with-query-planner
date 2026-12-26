# Plan: partitioned-log-engine-with-query-planner

From the roadmap in `Github_Updates/github-roadmap.md`. Standards in `Github_Updates/projects/STANDARDS.md`.

### `partitioned-log-engine-with-query-planner` (backlog)

**Key features:** Partitioned ingest, replicas, S3 snapshots, bitmap indexes, predicate pushdown, failure replay

**Resume names:** Mini LogScale Engine, Query Planner Bench

Levels follow `STANDARDS.md`:

1. **Works**: one command runs the smallest honest version end to end.
2. **Measured**: compared with the obvious existing tool, numbers in README.
3. **Hard part**: own design for the difficult piece, with tests.
4. **Proven**: failure and load tests, limits, write-up.

Before level 1, write here: the question this answers, the baseline, the hard problem, and what "done" means.

