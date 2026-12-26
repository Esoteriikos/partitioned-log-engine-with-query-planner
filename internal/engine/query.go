package engine

import (
	"fmt"
	"math"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/planner"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/query"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
)

// QueryOptions controls a query.
type QueryOptions struct {
	Limit      int  // max lines returned; 0 means count only
	NoPushdown bool // read every block of every partition and use no index
	Now        time.Time
}

// ScanStats counts what a query touched.
type ScanStats struct {
	Partitions       int   `json:"partitions"`
	PartitionsPruned int   `json:"partitions_pruned"`
	Segments         int   `json:"segments"`
	SegmentsSkipped  int   `json:"segments_skipped"`
	Blocks           int   `json:"blocks"`
	BlocksSkipped    int   `json:"blocks_skipped"`
	RowsEvaluated    int   `json:"rows_evaluated"`
	ActiveRows       int   `json:"active_rows"`
	BytesRead        int64 `json:"bytes_read"`
	BytesTotal       int64 `json:"bytes_total"`
	EstimatedBytes   int64 `json:"estimated_bytes"`
	EstimatedMaxRows int   `json:"estimated_max_rows"`
}

// Result is a query's answer.
type Result struct {
	Count   int           `json:"count"`
	Lines   [][]byte      `json:"-"`
	Stats   ScanStats     `json:"stats"`
	Elapsed time.Duration `json:"elapsed_ns"`
	Plan    string        `json:"plan,omitempty"`
}

type target struct {
	p       *partition
	readers []*segment.Reader // sealed, then views of sealing/active builders
	pending [][]segment.Row   // open-block rows per view
	tail    []bool            // whether the reader is a view of an unsealed segment
}

// snapshot picks the partitions a query must look at, under the read lock,
// and returns stable views of their segments.
func (e *Engine) snapshot(ex query.Expr, pushdown bool) ([]target, int) {
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	var keys []string
	if pushdown {
		lo, hi = planner.TimeRange(ex, e.cfg.TSField)
		keys = planner.KeyValues(ex, e.cfg.KeyField)
	}
	keySet := map[string]bool{}
	for _, k := range keys {
		keySet[k] = true
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	var out []target
	pruned := 0
	ids := make([]string, 0, len(e.parts))
	for id := range e.parts {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		p := e.parts[id]
		from, to := periodRange(p.hour)
		if (keys != nil && !keySet[p.key]) || to < lo || from > hi {
			pruned++
			continue
		}
		t := target{p: p}
		for _, s := range p.sealed {
			t.readers = append(t.readers, s.reader)
			t.pending = append(t.pending, nil)
			t.tail = append(t.tail, false)
		}
		for _, b := range append(append([]*segment.Builder(nil), p.sealing...), p.active) {
			if b == nil || b.Rows() == 0 {
				continue
			}
			r, rows := b.View()
			t.readers = append(t.readers, r)
			t.pending = append(t.pending, rows)
			t.tail = append(t.tail, true)
		}
		out = append(out, t)
	}
	return out, pruned
}

// Query parses q and runs it.
func (e *Engine) Query(q string, opts QueryOptions) (*Result, error) {
	start := time.Now()
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	ex, err := query.Parse(q, query.Options{TSField: e.cfg.TSField, Now: opts.Now})
	if err != nil {
		return nil, err
	}
	fields := query.Fields(ex)
	targets, pruned := e.snapshot(ex, !opts.NoPushdown)
	res := &Result{}
	res.Stats.PartitionsPruned = pruned
	res.Stats.Partitions = len(targets)
	for _, t := range targets {
		for i, r := range t.readers {
			pl := planner.Plan(ex, r, fields, !opts.NoPushdown)
			res.Stats.BytesTotal += pl.TotalBytes
			if t.pending[i] != nil {
				// the active tail: every pending row is evaluated in memory
				for _, row := range t.pending[i] {
					res.Stats.BytesTotal += int64(len(row.Raw))
				}
			}
			res.Stats.Segments++
			if pl.Skip.Yes && !t.tail[i] {
				res.Stats.SegmentsSkipped++
				continue
			}
			res.Stats.EstimatedBytes += pl.EstBytes
			res.Stats.EstimatedMaxRows += pl.EstRows
			res.Stats.BlocksSkipped += pl.BlockSkips
			if !pl.Skip.Yes {
				if err := e.scanBlocks(ex, r, pl.Blocks, opts, res); err != nil {
					return nil, err
				}
			}
			if rows := t.pending[i]; len(rows) > 0 {
				if err := e.scanRows(ex, rows, opts, res); err != nil {
					return nil, err
				}
			}
		}
	}
	res.Elapsed = time.Since(start)
	return res, nil
}

func (e *Engine) scanBlocks(ex query.Expr, r *segment.Reader, blocks []int, opts QueryOptions, res *Result) error {
	m := r.Meta()
	indexes := r
	if opts.NoPushdown {
		indexes = nil
	}
	for _, bi := range blocks {
		b := m.Blocks[bi]
		res.Stats.Blocks++
		res.Stats.RowsEvaluated += b.Rows
		cache := map[string][]segment.Value{}
		col := func(f string) ([]segment.Value, bool, error) {
			if v, ok := cache[f]; ok {
				return v, true, nil
			}
			vals, n, ok, err := r.Column(bi, f)
			if err != nil || !ok {
				return nil, ok, err
			}
			res.Stats.BytesRead += int64(n)
			cache[f] = vals
			return vals, true, nil
		}
		matches, err := planner.Eval(ex, indexes, b.FirstRow, b.Rows, col)
		if err != nil {
			return err
		}
		hits := 0
		for _, ok := range matches {
			if ok {
				hits++
			}
		}
		if hits == 0 {
			continue
		}
		res.Count += hits
		if opts.Limit > 0 && len(res.Lines) < opts.Limit {
			lines, n, err := r.Raw(bi)
			if err != nil {
				return err
			}
			res.Stats.BytesRead += int64(n)
			for i, ok := range matches {
				if ok {
					res.Lines = append(res.Lines, append([]byte(nil), lines[i]...))
					if len(res.Lines) >= opts.Limit {
						break
					}
				}
			}
		}
	}
	return nil
}

// scanRows evaluates in-memory rows of the open block of an active segment.
func (e *Engine) scanRows(ex query.Expr, rows []segment.Row, opts QueryOptions, res *Result) error {
	res.Stats.ActiveRows += len(rows)
	res.Stats.RowsEvaluated += len(rows)
	cols := map[string][]segment.Value{}
	col := func(f string) ([]segment.Value, bool, error) {
		if v, ok := cols[f]; ok {
			return v, true, nil
		}
		vals := make([]segment.Value, len(rows))
		found := false
		for i, row := range rows {
			for _, fl := range row.Fields {
				if fl.Name == f {
					vals[i] = fl.Value
					found = true
					break
				}
			}
		}
		if !found {
			return nil, false, nil
		}
		cols[f] = vals
		return vals, true, nil
	}
	matches, err := planner.Eval(ex, nil, 0, len(rows), col)
	if err != nil {
		return err
	}
	for i, ok := range matches {
		if !ok {
			continue
		}
		res.Count++
		res.Stats.BytesRead += int64(len(rows[i].Raw))
		if opts.Limit > 0 && len(res.Lines) < opts.Limit {
			res.Lines = append(res.Lines, append([]byte(nil), rows[i].Raw...))
		}
	}
	return nil
}

// Explain returns the plan as text without running the scan.
func (e *Engine) Explain(q string, opts QueryOptions) (string, error) {
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	ex, err := query.Parse(q, query.Options{TSField: e.cfg.TSField, Now: opts.Now})
	if err != nil {
		return "", err
	}
	fields := query.Fields(ex)
	targets, pruned := e.snapshot(ex, !opts.NoPushdown)
	var sb strings.Builder
	fmt.Fprintf(&sb, "query: %s\n", ex)
	lo, hi := planner.TimeRange(ex, e.cfg.TSField)
	if lo != math.MinInt64 || hi != math.MaxInt64 {
		fmt.Fprintf(&sb, "time range: %s .. %s\n", fmtMS(lo), fmtMS(hi))
	}
	if keys := planner.KeyValues(ex, e.cfg.KeyField); keys != nil {
		fmt.Fprintf(&sb, "partition key %s in %v\n", e.cfg.KeyField, keys)
	}
	fmt.Fprintf(&sb, "partitions: %d considered, %d pruned by key or hour\n", len(targets), pruned)
	var segs, skipped, blocks, blocksSkipped int
	var total, est int64
	var estRows int
	for _, t := range targets {
		fmt.Fprintf(&sb, "partition %s/%s\n", t.p.key, t.p.hour)
		for i, r := range t.readers {
			pl := planner.Plan(ex, r, fields, !opts.NoPushdown)
			total += pl.TotalBytes
			segs++
			name := "active"
			if pl.Path != "" {
				name = filepath.Base(pl.Path)
			}
			if t.tail[i] {
				n := len(t.pending[i])
				fmt.Fprintf(&sb, "  %-15s scan  %d encoded blocks + %d rows in memory, indexes come at seal\n", name, len(r.Meta().Blocks), n)
				est += pl.EstBytes
				for _, row := range t.pending[i] {
					est += int64(len(row.Raw))
					total += int64(len(row.Raw))
				}
				estRows += pl.EstRows + n
				blocks += len(pl.Blocks)
				continue
			}
			if pl.Skip.Yes {
				skipped++
				fmt.Fprintf(&sb, "  %-15s skip  %s\n", name, pl.Skip.Reason)
				continue
			}
			blocks += len(pl.Blocks)
			blocksSkipped += pl.BlockSkips
			est += pl.EstBytes
			estRows += pl.EstRows
			why := ""
			if pl.BlockSkips > 0 {
				why = " (" + pl.BlockWhy + ")"
			}
			fmt.Fprintf(&sb, "  %-15s scan  %d/%d blocks, %s of %s, rows <= %d%s\n", name, len(pl.Blocks), len(pl.Blocks)+pl.BlockSkips, fmtBytes(pl.EstBytes), fmtBytes(pl.TotalBytes), pl.EstRows, why)
		}
	}
	pct := 0.0
	if total > 0 {
		pct = 100 * float64(est) / float64(total)
	}
	fmt.Fprintf(&sb, "segments: %d, skipped %d; blocks to scan: %d, skipped %d\n", segs, skipped, blocks, blocksSkipped)
	fmt.Fprintf(&sb, "estimated read: %s of %s (%.1f%%), rows to evaluate <= %d\n", fmtBytes(est), fmtBytes(total), pct, estRows)
	return sb.String(), nil
}

func fmtMS(ms int64) string {
	if ms == math.MinInt64 || ms == math.MaxInt64 {
		return "open"
	}
	return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano)
}

func fmtBytes(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.2f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(n)/(1<<10))
	}
	return fmt.Sprintf("%d B", n)
}

// FmtBytes formats a byte count for humans.
func FmtBytes(n int64) string { return fmtBytes(n) }
