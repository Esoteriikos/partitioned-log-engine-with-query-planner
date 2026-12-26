package planner

import (
	"math"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/query"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
)

// Work is what a query does, in units that each take about the same time
// wherever they occur. The planner estimates it from footers alone, and the
// engine counts it while it runs.
type Work struct {
	Queries   float64 `json:"queries"`      // 1, for what every query costs
	Segments  float64 `json:"segments"`     // footers tested
	Blocks    float64 `json:"blocks"`       // blocks opened
	BlockRows float64 `json:"block_rows"`   // rows in them
	Values    float64 `json:"values"`       // column values decoded and compared
	ColBytes  float64 `json:"column_bytes"` // columns, after decompression
	RawBytes  float64 `json:"line_bytes"`   // original lines, after decompression
	Rows      float64 `json:"rows"`         // lines returned
}

// Units is the number of parts of a Work.
const Units = 8

// Parts lists the parts of w in the order Weights lists their cost.
func (w Work) Parts() [Units]float64 {
	return [Units]float64{w.Queries, w.Segments, w.Blocks, w.BlockRows, w.Values, w.ColBytes, w.RawBytes, w.Rows}
}

// Add adds o to w.
func (w *Work) Add(o Work) {
	w.Queries += o.Queries
	w.Segments += o.Segments
	w.Blocks += o.Blocks
	w.BlockRows += o.BlockRows
	w.Values += o.Values
	w.ColBytes += o.ColBytes
	w.RawBytes += o.RawBytes
	w.Rows += o.Rows
}

// Weights is what one unit of each part of a Work costs, in nanoseconds.
type Weights [Units]float64

// Measured holds the costs found by cmd/measure --study cost on a GitHub
// Actions runner (AMD EPYC, 4 threads) and recorded in results/cost.json. A
// slower machine takes longer for all of them, so the order of two estimates
// holds even where their size does not.
var Measured = Weights{0, 309, 0, 5.92, 22.8, 1.13, 0.76, 77.5}

// Time turns work into a duration.
func (c Weights) Time(w Work) time.Duration {
	ns := 0.0
	for i, x := range w.Parts() {
		ns += c[i] * x
	}
	return time.Duration(ns)
}

// guess shares of rows for predicates no index says anything about.
const (
	guessContains = 0.1
	guessRange    = 1.0 / 3
	guessNull     = 0.05
)

// estimate is the work of scanning one block.
func (b *binding) estimate(root *node, bm *segment.BlockMeta) Work {
	est := Work{Blocks: 1, BlockRows: float64(bm.Rows)}
	read := map[string]float64{} // the chance that each column is read
	share := b.visit(root, bm, 1, read)
	for _, c := range bm.Columns {
		if p := read[c.Name]; p > 0 {
			est.Values += p * float64(bm.Rows)
			est.ColBytes += p * float64(c.RLen)
		}
	}
	est.Rows = share * float64(bm.Rows)
	est.RawBytes = someRow(est.Rows) * float64(bm.Raw.RLen)
	return est
}

// someRow is the chance that a block with n expected matches has any.
func someRow(n float64) float64 { return 1 - math.Exp(-n) }

// visit returns the share of a block's rows expected to match n, and notes
// the columns eval would read, given that it gets to n with chance p.
func (b *binding) visit(n *node, bm *segment.BlockMeta, p float64, read map[string]float64) float64 {
	switch n.kind {
	case nodeAnd: // in the order eval takes: indexed children first
		var both *index.Bitmap // rows every indexed child accepts
		for _, k := range n.kids {
			if k.kind != nodeLeaf {
				continue
			}
			if m := b.bitmap(k); m != nil && both == nil {
				both = m
			} else if m != nil {
				both = both.And(m)
			}
		}
		share := 1.0
		if both != nil {
			share = float64(both.CountInRange(bm.FirstRow, bm.FirstRow+bm.Rows)) / float64(bm.Rows)
			if share == 0 {
				return 0
			}
		}
		for _, k := range n.kids {
			if k.kind != nodeLeaf || b.bitmap(k) == nil {
				share *= b.visit(k, bm, p*someRow(share*float64(bm.Rows)), read)
			}
		}
		return share
	case nodeOr:
		miss := 1.0
		for _, k := range n.kids {
			miss *= 1 - b.visit(k, bm, p, read)
		}
		return 1 - miss
	case nodeNot:
		return 1 - b.visit(n.kids[0], bm, p, read)
	case nodeAll:
		return 1
	}
	if m := b.bitmap(n); m != nil {
		return float64(m.CountInRange(bm.FirstRow, bm.FirstRow+bm.Rows)) / float64(bm.Rows)
	}
	read[n.field] = max(read[n.field], p)
	return b.leafShare(n, bm)
}

func (b *binding) leafShare(n *node, bm *segment.BlockMeta) float64 {
	switch {
	case n.null:
		return guessNull
	case n.isNum:
		z, ok := bm.Zones[n.field]
		if b.r == nil || !ok || z.Count == 0 {
			return guessRange
		}
		return float64(z.Count) / float64(bm.Rows) * zoneShare(z.Min, z.Max, float64(z.Count), n.op, n.num)
	case len(n.hashes) > 0:
		distinct := float64(bm.Rows)
		if b.r != nil {
			if f := b.r.Field(n.field); f != nil && f.Bloom() != nil {
				distinct = max(1, f.Bloom().Distinct())
			}
		}
		return min(1, float64(len(n.hashes))/distinct)
	case n.like:
		return guessContains
	case n.op == query.OpNe:
		return 1
	}
	return guessRange
}

// zoneShare is the share of n numbers spread evenly over [lo, hi] that
// satisfy op v.
func zoneShare(lo, hi, n float64, op query.Op, v float64) float64 {
	below := 0.0 // share of numbers under v
	switch {
	case v > hi:
		below = 1
	case v > lo:
		below = (v - lo) / (hi - lo)
	}
	one := 1 / n
	if v < lo || v > hi {
		one = 0
	}
	switch op {
	case query.OpEq:
		return one
	case query.OpNe:
		return 1 - one
	case query.OpLt:
		return below
	case query.OpLe:
		return min(1, below+one)
	case query.OpGt:
		return max(0, 1-below-one)
	}
	return 1 - below
}
