package planner

import (
	"math"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/query"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
)

// Estimate is the work a query is expected to take, worked out from footers
// alone. Unlike EstBytes and EstRows in a SegmentPlan, which are bounds, these
// are best guesses.
type Estimate struct {
	Segments float64 `json:"segments"`     // footers tested
	Blocks   float64 `json:"blocks"`       // blocks opened
	Values   float64 `json:"values"`       // column values decoded and compared
	ColBytes float64 `json:"column_bytes"` // columns, after decompression
	RawBytes float64 `json:"line_bytes"`   // original lines, after decompression
	Rows     float64 `json:"rows"`         // lines returned
}

// Add adds the work of o to e.
func (e *Estimate) Add(o Estimate) {
	e.Segments += o.Segments
	e.Blocks += o.Blocks
	e.Values += o.Values
	e.ColBytes += o.ColBytes
	e.RawBytes += o.RawBytes
	e.Rows += o.Rows
}

// Features lists the parts of e in the order Weights lists their cost.
func (e Estimate) Features() [6]float64 {
	return [6]float64{e.Segments, e.Blocks, e.Values, e.ColBytes, e.RawBytes, e.Rows}
}

// Weights is what one unit of each part of an Estimate costs, in nanoseconds.
type Weights [6]float64

// Time turns an estimate into a duration.
func (w Weights) Time(e Estimate) time.Duration {
	ns := 0.0
	for i, x := range e.Features() {
		ns += w[i] * x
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
func (b *binding) estimate(root *node, bm *segment.BlockMeta) Estimate {
	est := Estimate{Blocks: 1}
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
		share := 1.0
		for _, indexed := range []bool{true, false} {
			for _, k := range n.kids {
				if (k.kind == nodeLeaf && b.bitmap(k) != nil) == indexed {
					share *= b.visit(k, bm, p*someRow(share*float64(bm.Rows)), read)
				}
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
