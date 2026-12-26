package engine

import (
	"fmt"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

func TestPeriods(t *testing.T) {
	t.Parallel()
	for _, span := range []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour, 7 * 24 * time.Hour} {
		for _, ts := range []string{"2026-12-25T10:59:59.999Z", "2026-12-25T00:00:00Z", "1969-12-31T23:59:59Z", "1960-03-01T05:00:00Z"} {
			at, _ := time.Parse(time.RFC3339, ts)
			p := periodOf(at.UnixMilli(), span)
			from, to := periodRange(p)
			if at.UnixMilli() < from || at.UnixMilli() > to || to-from+1 != span.Milliseconds() {
				t.Errorf("%s with span %s: %s covers %d..%d", ts, span, p, from, to)
			}
		}
	}
}

// The span can change between runs; old partitions keep theirs.
func TestSpanChange(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	for _, span := range []time.Duration{24 * time.Hour, time.Hour} {
		e, err := Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever, PartitionSpan: span})
		if err != nil {
			t.Fatal(err)
		}
		var in [][]byte
		for h := 0; h < 24; h++ {
			in = append(in, []byte(fmt.Sprintf(`{"service":"s","ts":"2026-12-25T%02d:30:00Z"}`, h)))
		}
		e.Ingest(in)
		if _, err := e.Seal(); err != nil {
			t.Fatal(err)
		}
		if span == time.Hour {
			r, err := e.Query(`ts >= "2026-12-25T20:00:00Z"`, QueryOptions{})
			if err != nil || r.Count != 8 {
				t.Fatalf("count %d want 8, %v", r.Count, err)
			}
			if r.Stats.PartitionsPruned != 20 {
				t.Fatalf("pruned %d partitions, want 20", r.Stats.PartitionsPruned)
			}
		}
		e.Close()
	}
}
