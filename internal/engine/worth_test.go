package engine

import (
	"math"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/gen"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

func generated(t *testing.T, without index.Set, n int) *Engine {
	t.Helper()
	e, err := Open(Config{Dir: t.TempDir(), FsyncPolicy: wal.SyncNever, BlockRows: 50, PartitionSpan: 6 * time.Hour, Without: without})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	var lines [][]byte
	g := gen.New(n, gen.Options{Seed: 3})
	for l := g.Next(); l != nil; l = g.Next() {
		lines = append(lines, append([]byte(nil), l...))
	}
	if _, err := e.Ingest(lines); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Seal(); err != nil {
		t.Fatal(err)
	}
	return e
}

// TestEachIndexPays leaves out one way to skip data at a time. The answer
// must stay the same, and the question that way is for must cost more.
func TestEachIndexPays(t *testing.T) {
	const n = 20000
	all := generated(t, 0, n)
	for _, c := range []struct {
		name    string
		q       string
		without index.Set
		opts    QueryOptions
		factor  float64 // how much more must be read without it
	}{
		{"bitmap", `status = 500 AND level = "error"`, index.Bitmaps, QueryOptions{}, math.Inf(1)},
		{"bloom", `request_id = "never-seen"`, index.Blooms, QueryOptions{}, math.Inf(1)},
		{"zone", `ts >= "2026-12-25T10:00:00Z" AND ts < "2026-12-25T10:05:00Z"`, index.Zones, QueryOptions{}, 5},
		{"pruning", `service = "api" AND ts < "2026-12-25T02:00:00Z"`, 0, QueryOptions{NoPruning: true}, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := all
			if c.without != 0 {
				e = generated(t, c.without, n)
			}
			// Lines are counted, not returned: reading them costs the same
			// either way and would hide the difference.
			with, err := all.Query(c.q, QueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			without, err := e.Query(c.q, c.opts)
			if err != nil {
				t.Fatal(err)
			}
			if with.Count != without.Count {
				t.Fatalf("%d lines with it, %d without", with.Count, without.Count)
			}
			a, b := with.Stats, without.Stats
			t.Logf("%d lines; with: %d B, %d segments looked at; without: %d B, %d segments", with.Count, a.BytesRead, a.Segments, b.BytesRead, b.Segments)
			switch {
			case c.opts.NoPruning:
				if b.Segments < 4*a.Segments {
					t.Errorf("pruning left %d segments of %d to look at", a.Segments, b.Segments)
				}
			case math.IsInf(c.factor, 1):
				if a.BytesRead != 0 || b.BytesRead == 0 {
					t.Errorf("read %d B with it, %d B without", a.BytesRead, b.BytesRead)
				}
			case float64(b.BytesRead) < c.factor*float64(a.BytesRead):
				t.Errorf("read %d B with it, %d B without: not %.1f times as much", a.BytesRead, b.BytesRead, c.factor)
			}
		})
	}
}

// TestEstimate compares the expected number of lines with the real one.
func TestEstimate(t *testing.T) {
	e := generated(t, 0, 20000)
	for _, c := range []struct {
		q   string
		off float64 // the factor the estimate may be off by
	}{
		{`*`, 1.001},
		{`service = "api"`, 1.001},
		{`level IN ("info", "error")`, 1.001},
		{`NOT level = "info"`, 1.001},
		{`ts >= "2026-12-25T10:00:00Z" AND ts < "2026-12-25T14:00:00Z"`, 1.1},
		{`service = "api" AND level = "info"`, 1.001},
		{`level = "error" AND level = "warn"`, 0},
		{`service = "api" OR level = "info"`, 1.3},
	} {
		est, err := e.Estimate(c.q, QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		res, err := e.Query(c.q, QueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if c.off == 0 {
			if est.Rows != 0 || res.Count != 0 {
				t.Errorf("%s: expected %.0f lines, found %d, wanted none", c.q, est.Rows, res.Count)
			}
			continue
		}
		if f := est.Rows / float64(res.Count); f > c.off || f < 1/c.off {
			t.Errorf("%s: expected %.0f lines, found %d", c.q, est.Rows, res.Count)
		}
	}
}
