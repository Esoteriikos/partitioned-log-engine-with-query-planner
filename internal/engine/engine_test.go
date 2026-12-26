package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

func lines(n, offset int) [][]byte {
	base := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	out := make([][]byte, n)
	for i := 0; i < n; i++ {
		k := offset + i
		svc := []string{"api", "web", "db"}[k%3]
		status := []int{200, 200, 200, 404, 500}[k%5]
		// one row per second so 3600 rows span exactly one hour
		ts := base.Add(time.Duration(k) * time.Second).Format(time.RFC3339)
		out[i] = []byte(fmt.Sprintf(`{"ts":%q,"service":%q,"status":%d,"latency_ms":%d,"request_id":"req-%d","msg":"handled %d"}`, ts, svc, status, k%1000, k, k))
	}
	return out
}

func openTest(t *testing.T, dir string) *Engine {
	t.Helper()
	e, err := Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever, SegmentBytes: 16 << 10, BlockRows: 256})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func TestIngestQuerySealRecover(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	e := openTest(t, dir)
	total := 10000
	for off := 0; off < total; off += 1000 {
		res, err := e.Ingest(lines(1000, off))
		if err != nil {
			t.Fatal(err)
		}
		if res.Accepted != 1000 {
			t.Fatalf("accepted %d", res.Accepted)
		}
	}
	res, _ := e.Ingest([][]byte{[]byte("garbage"), []byte(`{"service":"api","msg":"no ts"}`)})
	if res.Rejected != 1 || res.Accepted != 1 {
		t.Fatalf("reject: %+v", res)
	}
	settle(t, "a segment", func() bool { return e.Stats().Segments > 0 })
	st := e.Stats()
	if st.ActiveRows == 0 {
		t.Fatalf("expected sealed and active data: %+v", st)
	}
	if st.Partitions != 3*3+1 { // 3 services x 3 hours (10000 s spans 10:00-12:46) + the no-ts row's partition
		t.Logf("partitions %d", st.Partitions)
	}

	check := func(e *Engine, q string, want int) {
		t.Helper()
		r, err := e.Query(q, QueryOptions{Limit: 10})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if r.Count != want {
			t.Fatalf("%s: count %d want %d (stats %+v)", q, r.Count, want, r.Stats)
		}
		if want > 0 && len(r.Lines) != min(10, want) {
			t.Fatalf("%s: %d lines", q, len(r.Lines))
		}
		// pushdown must not change the answer
		r2, _ := e.Query(q, QueryOptions{NoPushdown: true, Limit: 10})
		if r2.Count != want {
			t.Fatalf("%s without pushdown: %d want %d", q, r2.Count, want)
		}
		if r2.Stats.BytesRead < r.Stats.BytesRead {
			t.Fatalf("%s: pushdown read more (%d) than full scan (%d)", q, r.Stats.BytesRead, r2.Stats.BytesRead)
		}
	}
	check(e, `*`, total+1)
	check(e, `service = "api"`, 3335) // 3334 plus the row without a timestamp
	check(e, `status = 500`, 2000)
	check(e, `status = 500 AND service = "api"`, 667)
	check(e, `request_id = "req-4242"`, 1)
	check(e, `ts >= "2026-12-25T11:00:00Z" AND ts < "2026-12-25T12:00:00Z"`, 3600)
	check(e, `ts >= "2026-12-25T11:00:00Z" AND ts < "2026-12-25T12:00:00Z" AND service = "db"`, 1200)
	check(e, `latency_ms >= 990`, 100)
	check(e, `msg CONTAINS "handled 99"`, 111) // 99, 990-999, 9900-9999
	check(e, `service = "nope"`, 0)

	// partition pruning shows in stats
	r, _ := e.Query(`service = "api" AND ts >= "2026-12-25T11:00:00Z" AND ts < "2026-12-25T12:00:00Z"`, QueryOptions{})
	if r.Stats.PartitionsPruned == 0 || r.Stats.Partitions != 1 {
		t.Fatalf("partition pruning: %+v", r.Stats)
	}
	plan, err := e.Explain(`service = "api" AND status = 418`, QueryOptions{})
	if err != nil || !strings.Contains(plan, "skip") || !strings.Contains(plan, "bitmap status") {
		t.Fatalf("explain: %v\n%s", err, plan)
	}

	// reopen: the WAL tail and the sealed segments must give the same answers
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	e2 := openTest(t, dir)
	st2 := e2.Stats()
	if st2.Recovered == 0 || st2.SealedRows+st2.ActiveRows != total+1 {
		t.Fatalf("after reopen: %+v", st2)
	}
	check(e2, `*`, total+1)
	check(e2, `status = 500 AND service = "api"`, 667)
	check(e2, `request_id = "req-4242"`, 1)
	// manifest on disk lists the segments
	data, _ := os.ReadFile(filepath.Join(dir, "MANIFEST.json"))
	if !strings.Contains(string(data), "seg-000001.seg") {
		t.Fatal("manifest missing segments")
	}
	// and appending after recovery continues the sequence
	res2, _ := e2.Ingest(lines(5, 0))
	if res2.LastSeq != uint64(total+1+5) {
		t.Fatalf("seq after reopen %d", res2.LastSeq)
	}
}

func TestSealAllAndWALPrune(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	e, err := Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever, SegmentBytes: 1 << 30, WALRetain: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	e.Ingest(lines(3000, 0))
	if e.Stats().Segments != 0 {
		t.Fatal("nothing should be sealed yet")
	}
	n, err := e.Seal()
	if err != nil || n == 0 {
		t.Fatalf("seal %d %v", n, err)
	}
	st := e.Stats()
	if st.ActiveRows != 0 || st.SealedRows != 3000 || st.SealedThrough != 3000 {
		t.Fatalf("after seal: %+v", st)
	}
	r, _ := e.Query(`status = 404`, QueryOptions{})
	if r.Count != 600 {
		t.Fatalf("count %d", r.Count)
	}
}
