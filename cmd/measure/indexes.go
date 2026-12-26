package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// variant is a store built, or asked, without one of the ways to skip data.
type variant struct {
	Name      string    `json:"name"`
	Without   index.Set `json:"-"`
	noPruning bool
	Seconds   []float64 `json:"ingest_seconds,omitempty"`
	Rate      float64   `json:"median_lines_per_second,omitempty"`
	Disk      int64     `json:"bytes_on_disk"`
	Segments  int       `json:"segments"`
	e         *engine.Engine
}

type variantAnswer struct {
	timing
	BytesRead       int64 `json:"bytes_read"`
	SegmentsSkipped int   `json:"segments_skipped"`
	BlocksRead      int   `json:"blocks_read"`
	RowsEvaluated   int   `json:"rows_evaluated"`
}

type indexQuestion struct {
	Name     string                    `json:"name"`
	Plog     string                    `json:"plog"`
	Rows     int                       `json:"rows"`
	Variants map[string]*variantAnswer `json:"variants"`
}

// Questions that only the time helps with, added to the ones all systems get.
var tenMinutes = map[string]string{
	"access":    `ts >= "1995-07-04T12:00:00Z" AND ts < "1995-07-04T12:10:00Z"`,
	"generated": `ts >= "2026-12-25T10:20:00Z" AND ts < "2026-12-25T10:30:00Z"`,
}

// studyIndexes builds the same store with each kind of index left out in
// turn and asks every store the same questions.
func studyIndexes(name string, lines, ingestLines, repeats, rounds int, out string) error {
	ds, ok := datasets[name]
	if !ok || out == "" {
		return fmt.Errorf("give --out and --data access or --data generated")
	}
	tmp, err := os.MkdirTemp("", "plog-indexes-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := prepare(&ds, tmp, lines); err != nil {
		return err
	}
	vs := []*variant{
		{Name: "everything"},
		{Name: "no bitmaps", Without: index.Bitmaps},
		{Name: "no bloom filters", Without: index.Blooms},
		{Name: "no zone maps", Without: index.Zones},
		{Name: "no indexes", Without: index.All},
		{Name: "no partition pruning", noPruning: true},
	}
	open := func(v *variant, dir string) (*engine.Engine, error) {
		c := config(ds, dir, wal.SyncNever)
		c.Without = v.Without
		return engine.Open(c)
	}
	var sample [][]byte
	if err := eachBatch(ds.file, min(ingestLines, lines), func(b [][]byte) error { sample = append(sample, b...); return nil }); err != nil {
		return err
	}
	for i := range repeats {
		for k := range vs {
			v := vs[(k+i)%len(vs)]
			if v.noPruning {
				continue // the same store as the first
			}
			dir := filepath.Join(tmp, "ingest")
			e, err := open(v, dir)
			if err != nil {
				return err
			}
			d, err := ingest(e, sample)
			e.Close()
			os.RemoveAll(dir)
			if err != nil {
				return err
			}
			v.Seconds = append(v.Seconds, d.Seconds())
		}
	}
	n := len(sample)
	sample = nil
	total := 0
	for i, v := range vs {
		if v.noPruning {
			v.e = vs[0].e
		} else {
			s := slices.Clone(v.Seconds)
			slices.Sort(s)
			v.Rate = float64(n) / s[len(s)/2]
			if v.e, err = open(v, filepath.Join(tmp, fmt.Sprint("store", i))); err != nil {
				return err
			}
			defer v.e.Close()
			total = 0
			if err := eachBatch(ds.file, lines, func(b [][]byte) error { total += len(b); _, err := ingestBatches(v.e, b); return err }); err != nil {
				return err
			}
			if _, err := v.e.Seal(); err != nil {
				return err
			}
		}
		st := v.e.Stats()
		v.Disk, v.Segments = st.SegmentBytes, st.Segments
		fmt.Printf("built %s: %.0f lines/s, %d bytes\n", v.Name, v.Rate, v.Disk)
	}
	questions := append(slices.Clone(ds.questions), question{Name: "any line in ten minutes", Plog: tenMinutes[name]})
	res := make([]indexQuestion, len(questions))
	for qi, q := range questions {
		r := indexQuestion{Name: q.Name, Plog: q.Plog, Rows: -1, Variants: map[string]*variantAnswer{}}
		times := map[string][]time.Duration{}
		for round := -1; round < rounds; round++ {
			for k := range vs {
				v := vs[(k+max(round, 0))%len(vs)]
				got, took, err := timeQuery(v.e, q.Plog, engine.QueryOptions{Limit: 1 << 30, NoPruning: v.noPruning})
				if err != nil {
					return err
				}
				if r.Rows < 0 {
					r.Rows = got.Count
				} else if r.Rows != got.Count {
					return fmt.Errorf("%q: %s found %d lines, not %d", q.Name, v.Name, got.Count, r.Rows)
				}
				if round < 0 {
					r.Variants[v.Name] = &variantAnswer{BytesRead: got.Stats.BytesRead, SegmentsSkipped: got.Stats.SegmentsSkipped, BlocksRead: got.Stats.Blocks, RowsEvaluated: got.Stats.RowsEvaluated}
				} else {
					times[v.Name] = append(times[v.Name], took)
				}
			}
		}
		for name, d := range times {
			r.Variants[name].timing = summarise(d)
		}
		res[qi] = r
		fmt.Printf("%-34s %8d lines", r.Name, r.Rows)
		for _, v := range vs {
			fmt.Printf(" | %s %.2f ms %d B", v.Name, r.Variants[v.Name].P50, r.Variants[v.Name].BytesRead)
		}
		fmt.Println()
	}
	return writeJSON(out, map[string]any{
		"dataset": ds.name, "source": ds.source, "lines": total, "ingest_lines": n, "commit": commit(), "when": time.Now().UTC(), "machine": machine(),
		"notes": []string{
			"Every store holds the same lines. A query returns every matching line and must find the same number in each.",
			"Without bitmaps, a string field gets a bloom filter instead, whatever its number of values.",
			"The stores take turns within a round, and ingest is not fsynced so that index work is not hidden by the disk.",
		},
		"stores": vs, "queries": res,
	})
}

// prepare writes the lines of a generated data set and fills in the question
// that depends on them.
func prepare(ds *dataset, tmp string, lines int) error {
	if ds.file == "" {
		ds.file = filepath.Join(tmp, "lines.jsonl")
		if err := generate(ds.file, lines); err != nil {
			return err
		}
	}
	if ds.name != "generated" {
		return nil
	}
	var middle []byte
	n := 0
	if err := eachBatch(ds.file, lines, func(b [][]byte) error {
		if at := lines/2 - n; at >= 0 && at < len(b) {
			middle = b[at]
		}
		n += len(b)
		return nil
	}); err != nil {
		return err
	}
	ds.questions = slices.Clone(ds.questions)
	return requestID(ds, middle)
}
