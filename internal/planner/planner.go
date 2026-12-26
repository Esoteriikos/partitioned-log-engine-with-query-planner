// Package planner decides, from segment footers alone, which segments and
// blocks a query must read, and evaluates the filter over the rows of the
// blocks it could not skip.
package planner

import (
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/query"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
)

// scope is what a pruning pass can see: a whole segment or one block.
type scope struct {
	r     *segment.Reader
	meta  *segment.Meta
	block int // -1 for the whole segment
}

func (s scope) zone(field string) (index.Zone, bool) {
	if s.block < 0 {
		z, ok := s.meta.Zones[field]
		return z, ok
	}
	z, ok := s.meta.Blocks[s.block].Zones[field]
	return z, ok
}

// present reports whether the field occurs anywhere in scope.
func (s scope) present(field string) bool {
	if s.block < 0 {
		st, ok := s.meta.Fields[field]
		return ok && st.Rows > 0
	}
	for _, c := range s.meta.Blocks[s.block].Columns {
		if c.Name == field {
			return true
		}
	}
	return false
}

// rowRange is [lo, hi) of row ids in scope.
func (s scope) rowRange() (int, int) {
	if s.block < 0 {
		return 0, s.meta.Rows
	}
	b := s.meta.Blocks[s.block]
	return b.FirstRow, b.FirstRow + b.Rows
}

// Skip is the result of pruning: whether the scope can be skipped and why.
type Skip struct {
	Yes    bool
	Reason string
}

// prune returns whether no row in scope can match e.
func prune(e query.Expr, s scope) Skip {
	switch n := e.(type) {
	case *query.All:
		return Skip{}
	case *query.And:
		for _, c := range n.Children {
			if sk := prune(c, s); sk.Yes {
				return sk
			}
		}
		return Skip{}
	case *query.Or:
		var reasons []string
		for _, c := range n.Children {
			sk := prune(c, s)
			if !sk.Yes {
				return Skip{}
			}
			reasons = append(reasons, sk.Reason)
		}
		return Skip{Yes: true, Reason: strings.Join(reasons, "; ")}
	case *query.Not:
		// NOT x matches rows where x does not match, which includes rows
		// lacking the field, so metadata cannot rule it out.
		return Skip{}
	case *query.Cmp:
		return pruneLeaf(n.Field, s, func(v segment.Value) bool { return cmpValue(v, n.Op, n.Value) }, func() []query.Literal {
			if n.Op == query.OpEq {
				return []query.Literal{n.Value}
			}
			return nil
		}, n.Value, n.Op)
	case *query.In:
		return pruneLeaf(n.Field, s, func(v segment.Value) bool {
			for _, l := range n.Values {
				if cmpValue(v, query.OpEq, l) {
					return true
				}
			}
			return false
		}, func() []query.Literal { return n.Values }, query.Literal{}, -1)
	case *query.Contains:
		return pruneLeaf(n.Field, s, func(v segment.Value) bool {
			return v.Kind == segment.KindString && strings.Contains(v.S, n.Needle)
		}, nil, query.Literal{}, -1)
	}
	return Skip{}
}

// pruneLeaf applies the field-absent, dictionary, bloom and zone-map checks
// for one predicate. match says whether a given stored value satisfies it;
// eqLits lists literals the predicate tests equality against (for blooms);
// lit and op describe a plain comparison for the zone map (op -1 if none).
func pruneLeaf(field string, s scope, match func(segment.Value) bool, eqLits func() []query.Literal, lit query.Literal, op query.Op) Skip {
	if !s.present(field) {
		return Skip{Yes: true, Reason: fmt.Sprintf("field %s absent", field)}
	}
	if d := s.r.Dict(field); d != nil {
		lo, hi := s.rowRange()
		for i, val := range d.Values {
			if match(valueFromString(val)) && d.Bitmaps[i].AnyInRange(lo, hi) {
				return Skip{}
			}
		}
		return Skip{Yes: true, Reason: fmt.Sprintf("bitmap %s: no matching value", field)}
	}
	if s.block < 0 && eqLits != nil {
		if b := s.r.Bloom(field); b != nil {
			lits := eqLits()
			if len(lits) > 0 {
				any := false
				for _, l := range lits {
					if b.MayContain(l.Canonical()) {
						any = true
						break
					}
				}
				if !any {
					return Skip{Yes: true, Reason: fmt.Sprintf("bloom %s: value absent", field)}
				}
			}
		}
	}
	if op >= 0 && lit.IsNumeric() {
		z, ok := s.zone(field)
		if !ok || z.Count == 0 {
			// the field exists but never as a number: a numeric comparison
			// cannot match
			return Skip{Yes: true, Reason: fmt.Sprintf("zone %s: no numeric values", field)}
		}
		v := lit.Num()
		var hit bool
		switch op {
		case query.OpEq:
			hit = z.Overlaps(v, v)
		case query.OpNe:
			hit = !(z.Min == v && z.Max == v)
		case query.OpLt:
			hit = z.Min < v
		case query.OpLe:
			hit = z.Min <= v
		case query.OpGt:
			hit = z.Max > v
		case query.OpGe:
			hit = z.Max >= v
		}
		if !hit {
			return Skip{Yes: true, Reason: fmt.Sprintf("zone %s: [%s, %s] fails %s %s", field, fnum(z.Min), fnum(z.Max), op, lit.Canonical())}
		}
	}
	return Skip{}
}

func fnum(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return fmt.Sprintf("%d", int64(f))
	}
	return fmt.Sprintf("%g", f)
}

// valueFromString rebuilds a Value from a dictionary key. Dictionary keys
// are canonical strings, so numbers come back as numbers.
func valueFromString(s string) segment.Value {
	l := literalFromString(s)
	switch l.Kind {
	case query.LitInt:
		return segment.Value{Kind: segment.KindInt, I: l.I}
	case query.LitFloat:
		return segment.Value{Kind: segment.KindFloat, F: l.F}
	case query.LitBool:
		return segment.Value{Kind: segment.KindBool, B: l.B}
	}
	return segment.Value{Kind: segment.KindString, S: s}
}

func literalFromString(s string) query.Literal {
	if s == "true" {
		return query.Literal{Kind: query.LitBool, B: true}
	}
	if s == "false" {
		return query.Literal{Kind: query.LitBool, B: false}
	}
	if len(s) > 0 && (s[0] == '-' || (s[0] >= '0' && s[0] <= '9')) {
		var i int64
		if _, err := fmt.Sscan(s, &i); err == nil && fmt.Sprint(i) == s {
			return query.Literal{Kind: query.LitInt, I: i}
		}
		var f float64
		if _, err := fmt.Sscan(s, &f); err == nil {
			return query.Literal{Kind: query.LitFloat, F: f}
		}
	}
	return query.Literal{Kind: query.LitString, S: s}
}

// cmpValue evaluates `v op lit` with SQL-like typing: numbers compare with
// numbers, strings with strings, bools with bools; anything else is false,
// including every comparison against a missing or null value.
func cmpValue(v segment.Value, op query.Op, lit query.Literal) bool {
	switch {
	case v.IsNumeric() && lit.IsNumeric():
		a, b := v.Num(), lit.Num()
		if v.Kind == segment.KindInt && lit.Kind == query.LitInt {
			return cmpOrdered(v.I, op, lit.I)
		}
		return cmpOrdered(a, op, b)
	case v.Kind == segment.KindString && lit.Kind == query.LitString:
		return cmpOrdered(v.S, op, lit.S)
	case v.Kind == segment.KindBool && lit.Kind == query.LitBool:
		if op == query.OpEq {
			return v.B == lit.B
		}
		if op == query.OpNe {
			return v.B != lit.B
		}
		return false
	case lit.Kind == query.LitNull:
		if op == query.OpEq {
			return v.Kind == segment.KindNull
		}
		if op == query.OpNe {
			return v.Kind != segment.KindNull && v.Kind != segment.KindMissing
		}
		return false
	case v.Kind == segment.KindString && lit.IsNumeric():
		// a number stored as a string: compare numerically if it parses
		l := literalFromString(v.S)
		if l.IsNumeric() {
			return cmpOrdered(l.Num(), op, lit.Num())
		}
		return false
	}
	return false
}

func cmpOrdered[T int64 | float64 | string](a T, op query.Op, b T) bool {
	switch op {
	case query.OpEq:
		return a == b
	case query.OpNe:
		return a != b
	case query.OpLt:
		return a < b
	case query.OpLe:
		return a <= b
	case query.OpGt:
		return a > b
	case query.OpGe:
		return a >= b
	}
	return false
}

// SegmentPlan is the planner's decision for one segment.
type SegmentPlan struct {
	Path       string
	Key        string
	Hour       string
	Skip       Skip
	Blocks     []int  // blocks to scan (nil if Skip.Yes)
	BlockSkips int    // blocks skipped by block-level checks
	BlockWhy   string // a sample reason for block skips
	TotalBytes int64  // compressed bytes of all blocks
	EstBytes   int64  // compressed bytes the scan will read (columns + raw)
	EstRows    int    // upper bound on matching rows
	Rows       int
}

// Plan prunes one segment for expression e. fields are the fields the
// expression refers to (query.Fields). With pushdown false every block is
// scanned, which is how the baseline "no indexes" number is measured.
func Plan(e query.Expr, r *segment.Reader, fields []string, pushdown bool) SegmentPlan {
	m := r.Meta()
	p := SegmentPlan{Path: r.Path(), Key: m.Key, Hour: m.Hour, Rows: m.Rows}
	for _, b := range m.Blocks {
		p.TotalBytes += blockBytes(b)
	}
	if pushdown {
		p.Skip = prune(e, scope{r: r, meta: m, block: -1})
		if p.Skip.Yes {
			return p
		}
	}
	for i := range m.Blocks {
		if pushdown {
			if sk := prune(e, scope{r: r, meta: m, block: i}); sk.Yes {
				p.BlockSkips++
				if p.BlockWhy == "" {
					p.BlockWhy = sk.Reason
				}
				continue
			}
		}
		p.Blocks = append(p.Blocks, i)
		b := m.Blocks[i]
		p.EstBytes += scanBytes(r, b, fields)
		p.EstRows += estRows(e, r, m, i)
	}
	return p
}

// blockBytes is the compressed size of every column of a block.
func blockBytes(b segment.BlockMeta) int64 {
	n := int64(b.Raw.CLen)
	for _, c := range b.Columns {
		n += int64(c.CLen)
	}
	return n
}

// scanBytes is what evaluating fields on block b will read: each referenced
// column that has no dictionary (dictionary fields are answered by bitmaps)
// plus the raw column, which is needed to return matching lines.
func scanBytes(r *segment.Reader, b segment.BlockMeta, fields []string) int64 {
	n := int64(b.Raw.CLen)
	for _, f := range fields {
		if r.Dict(f) != nil {
			continue
		}
		for _, c := range b.Columns {
			if c.Name == f {
				n += int64(c.CLen)
			}
		}
	}
	return n
}

// estRows bounds the matching rows of a block: the tightest bitmap count
// among AND-ed dictionary predicates, else the block's row count.
func estRows(e query.Expr, r *segment.Reader, m *segment.Meta, bi int) int {
	b := m.Blocks[bi]
	lo, hi := b.FirstRow, b.FirstRow+b.Rows
	best := b.Rows
	var walk func(query.Expr)
	walk = func(e query.Expr) {
		switch n := e.(type) {
		case *query.And:
			for _, c := range n.Children {
				walk(c)
			}
		case *query.Cmp, *query.In, *query.Contains:
			if bm := dictBitmap(e, r); bm != nil {
				if c := bm.CountInRange(lo, hi); c < best {
					best = c
				}
			}
		}
	}
	walk(e)
	return best
}

// dictBitmap answers a leaf predicate from a dictionary: the union of the
// bitmaps of every dictionary value that satisfies it. nil if the field has
// no dictionary.
func dictBitmap(e query.Expr, r *segment.Reader) *index.Bitmap {
	var field string
	var match func(segment.Value) bool
	switch n := e.(type) {
	case *query.Cmp:
		field = n.Field
		match = func(v segment.Value) bool { return cmpValue(v, n.Op, n.Value) }
	case *query.In:
		field = n.Field
		match = func(v segment.Value) bool {
			for _, l := range n.Values {
				if cmpValue(v, query.OpEq, l) {
					return true
				}
			}
			return false
		}
	case *query.Contains:
		field = n.Field
		match = func(v segment.Value) bool { return v.Kind == segment.KindString && strings.Contains(v.S, n.Needle) }
	default:
		return nil
	}
	d := r.Dict(field)
	if d == nil {
		return nil
	}
	out := index.NewBitmap(r.Meta().Rows)
	for i, val := range d.Values {
		if match(valueFromString(val)) {
			out = out.Or(d.Bitmaps[i])
		}
	}
	return out
}

// ColumnSource gives the evaluator the values of a field for a block.
type ColumnSource func(field string) ([]segment.Value, bool, error)

// Eval returns, for each row of a block of n rows starting at row id first,
// whether it matches e. r may be nil for in-memory rows with no indexes.
func Eval(e query.Expr, r *segment.Reader, first, n int, col ColumnSource) ([]bool, error) {
	out := make([]bool, n)
	switch node := e.(type) {
	case *query.All:
		for i := range out {
			out[i] = true
		}
		return out, nil
	case *query.And:
		for i := range out {
			out[i] = true
		}
		for _, c := range node.Children {
			sub, err := Eval(c, r, first, n, col)
			if err != nil {
				return nil, err
			}
			for i := range out {
				out[i] = out[i] && sub[i]
			}
		}
		return out, nil
	case *query.Or:
		for _, c := range node.Children {
			sub, err := Eval(c, r, first, n, col)
			if err != nil {
				return nil, err
			}
			for i := range out {
				out[i] = out[i] || sub[i]
			}
		}
		return out, nil
	case *query.Not:
		sub, err := Eval(node.X, r, first, n, col)
		if err != nil {
			return nil, err
		}
		for i := range out {
			out[i] = !sub[i]
		}
		return out, nil
	}
	// leaf
	if r != nil {
		if bm := dictBitmap(e, r); bm != nil {
			for i := range out {
				out[i] = bm.Get(first + i)
			}
			return out, nil
		}
	}
	var field string
	var match func(segment.Value) bool
	switch node := e.(type) {
	case *query.Cmp:
		field = node.Field
		match = func(v segment.Value) bool { return cmpValue(v, node.Op, node.Value) }
	case *query.In:
		field = node.Field
		match = func(v segment.Value) bool {
			for _, l := range node.Values {
				if cmpValue(v, query.OpEq, l) {
					return true
				}
			}
			return false
		}
	case *query.Contains:
		field = node.Field
		match = func(v segment.Value) bool {
			return v.Kind == segment.KindString && strings.Contains(v.S, node.Needle)
		}
	default:
		return nil, fmt.Errorf("planner: unknown node %T", e)
	}
	vals, ok, err := col(field)
	if err != nil {
		return nil, err
	}
	if !ok {
		return out, nil // field absent in this block: nothing matches
	}
	for i := range out {
		if i < len(vals) {
			out[i] = match(vals[i])
		}
	}
	return out, nil
}

// TimeRange extracts the [lo, hi] millisecond bounds that top-level AND
// predicates on the timestamp field imply. Open ends are ±MaxInt64.
func TimeRange(e query.Expr, tsField string) (lo, hi int64) {
	lo, hi = math.MinInt64, math.MaxInt64
	var conj []query.Expr
	if a, ok := e.(*query.And); ok {
		conj = a.Children
	} else {
		conj = []query.Expr{e}
	}
	for _, c := range conj {
		cmp, ok := c.(*query.Cmp)
		if !ok || cmp.Field != tsField || !cmp.Value.IsNumeric() {
			continue
		}
		v := int64(cmp.Value.Num())
		switch cmp.Op {
		case query.OpEq:
			lo, hi = max(lo, v), min(hi, v)
		case query.OpGt:
			lo = max(lo, v+1)
		case query.OpGe:
			lo = max(lo, v)
		case query.OpLt:
			hi = min(hi, v-1)
		case query.OpLe:
			hi = min(hi, v)
		}
	}
	return lo, hi
}

// KeyValues extracts the partition-key values that top-level AND predicates
// pin with = or IN. nil means any key.
func KeyValues(e query.Expr, keyField string) []string {
	var conj []query.Expr
	if a, ok := e.(*query.And); ok {
		conj = a.Children
	} else {
		conj = []query.Expr{e}
	}
	var out []string
	for _, c := range conj {
		switch n := c.(type) {
		case *query.Cmp:
			if n.Field == keyField && n.Op == query.OpEq {
				out = append(out, n.Value.Canonical())
			}
		case *query.In:
			if n.Field == keyField {
				for _, l := range n.Values {
					out = append(out, l.Canonical())
				}
			}
		}
	}
	if out == nil {
		return nil
	}
	sort.Strings(out)
	return out
}
