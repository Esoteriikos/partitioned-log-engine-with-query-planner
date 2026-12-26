package engine

import (
	"fmt"
	"math"
	"path/filepath"
	"slices"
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
	NoPruning  bool // look into every partition, whatever its key and time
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
	Work    planner.Work  `json:"-"`
}

// target is one partition a query must look at.
type target struct {
	p      *partition
	sealed []*sealedSeg
	tails  []tail
}

// tail is a view of an unsealed segment: its encoded blocks, and the rows of
// the block still open.
type tail struct {
	r    *segment.Reader
	rows []segment.Row
}

// snapshot picks the partitions a query must look at, under the read lock,
// and returns stable views of their segments.
func (e *Engine) snapshot(ex query.Expr, pushdown bool) (out []target, pruned int) {
	lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
	var keys []string
	if pushdown {
		lo, hi = planner.TimeRange(ex, e.cfg.TSField)
		keys = planner.KeyValues(ex, e.cfg.KeyField)
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if keys == nil {
		out = make([]target, 0, len(e.order))
	}
	for _, p := range e.order {
		if p.to < lo || p.from > hi || keys != nil && !slices.Contains(keys, p.key) {
			pruned++
			continue
		}
		t := target{p: p, sealed: p.sealed}
		for _, b := range p.sealing {
			r, rows := b.View()
			t.tails = append(t.tails, tail{r, rows})
		}
		if p.active != nil && p.active.Rows() > 0 {
			r, rows := p.active.View()
			t.tails = append(t.tails, tail{r, rows})
		}
		out = append(out, t)
	}
	return out, pruned
}

func rawBytes(rows []segment.Row) (n int64) {
	for i := range rows {
		n += int64(len(rows[i].Raw))
	}
	return n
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
	f := planner.Compile(ex)
	targets, pruned := e.snapshot(ex, !opts.NoPushdown && !opts.NoPruning)
	res := &Result{Work: planner.Work{Queries: 1}}
	res.Stats.PartitionsPruned = pruned
	res.Stats.Partitions = len(targets)
	popts := planner.Options{FullScan: opts.NoPushdown}
	scan := func(r *segment.Reader, pl planner.SegmentPlan) error {
		res.Stats.Segments++
		res.Stats.BytesTotal += pl.TotalBytes
		res.Stats.EstimatedBytes += pl.EstBytes
		res.Stats.EstimatedMaxRows += pl.EstRows
		res.Stats.BlocksSkipped += pl.BlockSkips
		return scanBlocks(r, &pl, opts, res)
	}
	for _, t := range targets {
		for _, s := range t.sealed {
			pl := f.Plan(s.reader, popts)
			if pl.Skip {
				res.Stats.Segments++
				res.Stats.SegmentsSkipped++
				res.Stats.BytesTotal += pl.TotalBytes
				continue
			}
			if err := scan(s.reader, pl); err != nil {
				return nil, err
			}
		}
		for _, tl := range t.tails {
			if err := scan(tl.r, f.Plan(tl.r, popts)); err != nil {
				return nil, err
			}
			res.Stats.BytesTotal += rawBytes(tl.rows)
			if len(tl.rows) > 0 {
				if err := scanRows(f, tl.rows, opts, res); err != nil {
					return nil, err
				}
			}
		}
	}
	res.Work.Segments = float64(res.Stats.Segments)
	res.Work.Blocks = float64(res.Stats.Blocks)
	res.Work.Rows = float64(len(res.Lines))
	res.Elapsed = time.Since(start)
	return res, nil
}

func scanBlocks(r *segment.Reader, pl *planner.SegmentPlan, opts QueryOptions, res *Result) error {
	m := r.Meta()
	for _, bi := range pl.Blocks {
		b := m.Blocks[bi]
		res.Stats.Blocks++
		res.Stats.RowsEvaluated += b.Rows
		res.Work.BlockRows += float64(b.Rows)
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
			res.Work.Values += float64(len(vals))
			res.Work.ColBytes += float64(m.Blocks[bi].Size(f))
			cache[f] = vals
			return vals, true, nil
		}
		matches, err := pl.Eval(b.FirstRow, b.Rows, col)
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
			res.Work.RawBytes += float64(b.Raw.RLen)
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
func scanRows(f *planner.Filter, rows []segment.Row, opts QueryOptions, res *Result) error {
	res.Stats.ActiveRows += len(rows)
	res.Stats.RowsEvaluated += len(rows)
	cols := map[string][]segment.Value{}
	col := func(name string) ([]segment.Value, bool, error) {
		if v, ok := cols[name]; ok {
			return v, true, nil
		}
		vals := make([]segment.Value, len(rows))
		found := false
		for i, row := range rows {
			for _, fl := range row.Fields {
				if fl.Name == name {
					vals[i] = fl.Value
					found = true
					break
				}
			}
		}
		if !found {
			return nil, false, nil
		}
		cols[name] = vals
		return vals, true, nil
	}
	matches, err := f.EvalRows(len(rows), col)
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
	f := planner.Compile(ex)
	popts := planner.Options{FullScan: opts.NoPushdown, Explain: true}
	targets, pruned := e.snapshot(ex, !opts.NoPushdown && !opts.NoPruning)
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
	work := planner.Work{Queries: 1}
	for _, t := range targets {
		fmt.Fprintf(&sb, "partition %s/%s\n", t.p.key, t.p.hour)
		for _, sg := range t.sealed {
			pl := f.Plan(sg.reader, popts)
			work.Add(pl.Est)
			total += pl.TotalBytes
			segs++
			name := filepath.Base(sg.reader.Path())
			if pl.Skip {
				skipped++
				fmt.Fprintf(&sb, "  %-15s skip  %s\n", name, pl.Reason)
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
		for _, tl := range t.tails {
			pl := f.Plan(tl.r, popts)
			work.Add(pl.Est)
			work.Values += float64(len(tl.rows))
			segs++
			blocks += len(pl.Blocks)
			blocksSkipped += pl.BlockSkips
			est += pl.EstBytes + rawBytes(tl.rows)
			total += pl.TotalBytes + rawBytes(tl.rows)
			estRows += pl.EstRows + len(tl.rows)
			fmt.Fprintf(&sb, "  %-15s scan  %d encoded blocks + %d rows in memory, indexes come at seal\n", "active", len(tl.r.Meta().Blocks), len(tl.rows))
		}
	}
	pct := 0.0
	if total > 0 {
		pct = 100 * float64(est) / float64(total)
	}
	fmt.Fprintf(&sb, "segments: %d, skipped %d; blocks to scan: %d, skipped %d\n", segs, skipped, blocks, blocksSkipped)
	fmt.Fprintf(&sb, "estimated read: %s of %s (%.1f%%), rows to evaluate <= %d\n", fmtBytes(est), fmtBytes(total), pct, estRows)
	fmt.Fprintf(&sb, "expected: about %.0f lines in %.2f ms\n", work.Rows, planner.Measured.Time(work).Seconds()*1000)
	return sb.String(), nil
}

// Estimate returns the work q is expected to take, without doing it.
func (e *Engine) Estimate(q string, opts QueryOptions) (est planner.Work, err error) {
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	ex, err := query.Parse(q, query.Options{TSField: e.cfg.TSField, Now: opts.Now})
	if err != nil {
		return est, err
	}
	est.Queries = 1
	f := planner.Compile(ex)
	targets, _ := e.snapshot(ex, !opts.NoPushdown && !opts.NoPruning)
	for _, t := range targets {
		for _, s := range t.sealed {
			est.Add(f.Plan(s.reader, planner.Options{FullScan: opts.NoPushdown, Explain: true}).Est)
		}
		for _, tl := range t.tails {
			est.Add(f.Plan(tl.r, planner.Options{FullScan: opts.NoPushdown, Explain: true}).Est)
		}
	}
	return est, nil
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
