package engine

import (
	"fmt"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// BenchmarkManySegments times queries over a store of many small segments,
// where looking at every segment is most of the work.
func BenchmarkManySegments(b *testing.B) {
	const segments, rows = 1200, 100
	e, err := Open(Config{Dir: b.TempDir(), FsyncPolicy: wal.SyncNever, ActiveBytes: 1 << 40})
	if err != nil {
		b.Fatal(err)
	}
	defer e.Close()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for s := 0; s < segments; s++ {
		var lines [][]byte
		for i := 0; i < rows; i++ {
			ts := start.Add(time.Duration(s/4)*time.Hour + time.Duration(i)*time.Second)
			lines = append(lines, fmt.Appendf(nil, `{"ts":%q,"service":"s%d","id":"id-%d-%d","n":%d,"level":"info"}`, ts.Format(time.RFC3339), s%4, s, i, i))
		}
		if _, err := e.Ingest(lines); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := e.Seal(); err != nil {
		b.Fatal(err)
	}
	for _, c := range []struct {
		name, q string
		want    int
	}{
		{"bloom-miss", `id = "nowhere"`, 0},
		{"bitmap-miss", `level = "fatal"`, 0},
		{"zone-miss", `n > 5000`, 0},
		{"one-row", `id = "id-700-50"`, 1},
	} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				res, err := e.Query(c.q, QueryOptions{Limit: 10})
				if err != nil || res.Count != c.want {
					b.Fatalf("count %d, %v", res.Count, err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/segments, "ns/segment")
		})
	}
}
