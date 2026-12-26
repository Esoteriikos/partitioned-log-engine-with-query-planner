// Package planner decides, from segment footers alone, which segments and
// blocks a query must read, and evaluates the filter over the rows of the
// blocks it could not skip.
package planner

import (
	"fmt"
	"math"
	"slices"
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

// hasZones is false where zone maps were never recorded, so a missing zone
// means "unknown" and not "no numbers": segments built without indexes, and
// the segment-wide zones of an unsealed segment.
func (s scope) hasZones() bool {
	return !s.meta.NoIndexes && (s.block >= 0 || s.meta.Fields != nil)
}

// present reports whether the field occurs anywhere in scope.
func (s scope) present(field string) bool {
	if s.block < 0 {
		if s.meta.Fields == nil {
			return true // a view of an unsealed segment: nothing recorded
		}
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
	default:
		field, match, ok := leaf(e)
		if !ok {
			return Skip{}
		}
		return pruneLeaf(e, field, match, s)
	}
}

// leaf returns the field a predicate reads and the test it applies.
func leaf(e query.Expr) (field string, match func(segment.Value) bool, ok bool) {
	switch n := e.(type) {
	case *query.Cmp:
		return n.Field, func(v segment.Value) bool { return cmpValue(v, n.Op, n.Value) }, true
	case *query.In:
		return n.Field, func(v segment.Value) bool {
			for _, l := range n.Values {
				if cmpValue(v, query.OpEq, l) {
					return true
				}
			}
			return false
		}, true
	case *query.Contains:
		return n.Field, func(v segment.Value) bool {
			return v.Kind == segment.KindString && strings.Contains(v.S, n.Needle)
		}, true
	}
	return "", nil, false
}

// testsNull reports whether a predicate mentions null. Indexes do not record
// null rows, so such a predicate must read the column.
func testsNull(e query.Expr) bool {
	switch n := e.(type) {
	case *query.Cmp:
		return n.Value.Kind == query.LitNull
	case *query.In:
		for _, l := range n.Values {
			if l.Kind == query.LitNull {
				return true
			}
		}
	}
	return false
}

// stringEqualities returns the strings a predicate needs one of, or nil if it
// can also match some other way. Bloom filters hold only string values.
func stringEqualities(e query.Expr) []string {
	switch n := e.(type) {
	case *query.Cmp:
		if n.Op == query.OpEq && n.Value.Kind == query.LitString {
			return []string{n.Value.S}
		}
	case *query.In:
		var out []string
		for _, l := range n.Values {
			if l.Kind != query.LitString {
				return nil
			}
			out = append(out, l.S)
		}
		return out
	}
	return nil
}

// exact is the magnitude below which every int64 is exact as a float64. Zone
// maps hold float64, so past it a strict comparison has to allow equality.
const exact = 1 << 53

// zoneMayMatch reports whether a value inside [z.Min, z.Max] can satisfy op.
func zoneMayMatch(z index.Zone, op query.Op, v float64) bool {
	loose := math.Abs(v) >= exact
	switch op {
	case query.OpEq:
		return z.Overlaps(v, v)
	case query.OpNe:
		return loose || z.Min != v || z.Max != v
	case query.OpLt:
		return z.Min < v || loose && z.Min == v
	case query.OpLe:
		return z.Min <= v
	case query.OpGt:
		return z.Max > v || loose && z.Max == v
	case query.OpGe:
		return z.Max >= v
	}
	return true
}

// pruneLeaf tries, in order: the field is absent, the bitmaps show no
// matching value, the bloom filter rules the strings out, the zone map rules
// the number out.
func pruneLeaf(e query.Expr, field string, match func(segment.Value) bool, s scope) Skip {
	if !s.present(field) {
		return Skip{Yes: true, Reason: fmt.Sprintf("field %s absent", field)}
	}
	if testsNull(e) {
		return Skip{}
	}
	if d := s.r.Dict(field); d != nil {
		lo, hi := s.rowRange()
		for i, v := range d.Values {
			if match(v) && d.Bitmaps[i].AnyInRange(lo, hi) {
				return Skip{}
			}
		}
		return Skip{Yes: true, Reason: fmt.Sprintf("bitmap %s: no matching value", field)}
	}
	if s.block < 0 {
		if strs := stringEqualities(e); len(strs) > 0 {
			if b := s.r.Bloom(field); b != nil && !slices.ContainsFunc(strs, b.MayContain) {
				return Skip{Yes: true, Reason: fmt.Sprintf("bloom %s: value absent", field)}
			}
		}
	}
	n, ok := e.(*query.Cmp)
	if !ok || !n.Value.IsNumeric() || !s.hasZones() {
		return Skip{}
	}
	z, _ := s.zone(field)
	if z.Count == 0 {
		return Skip{Yes: true, Reason: fmt.Sprintf("zone %s: no numeric values", field)}
	}
	if !zoneMayMatch(z, n.Op, n.Value.Num()) {
		return Skip{Yes: true, Reason: fmt.Sprintf("zone %s: [%s, %s] fails %s %s", field, fnum(z.Min), fnum(z.Max), n.Op, n.Value.Canonical())}
	}
	return Skip{}
}

func fnum(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return fmt.Sprintf("%d", int64(f))
	}
	return fmt.Sprintf("%g", f)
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
		if pushdown {
			p.EstBytes += scanBytes(r, b, fields)
			p.EstRows += estRows(e, r, m, i)
		} else {
			p.EstBytes += scanBytes(nil, b, fields)
			p.EstRows += b.Rows
		}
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
		if r != nil && r.Dict(f) != nil {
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
	field, match, ok := leaf(e)
	if !ok || testsNull(e) {
		return nil
	}
	d := r.Dict(field)
	if d == nil {
		return nil
	}
	out := index.NewBitmap(r.Meta().Rows)
	for i, v := range d.Values {
		if match(v) {
			out = out.Or(d.Bitmaps[i])
		}
	}
	return out
}

// ColumnSource gives the evaluator the values of a field for a block.
type ColumnSource func(field string) ([]segment.Value, bool, error)

// Eval returns, for each row of a block of n rows starting at row id first,
// whether it matches e. r may be nil to use no indexes. An AND answers its
// indexed children first and stops once no row is left, so columns that
// cannot change the answer are never read.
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
		for _, c := range indexedFirst(node.Children, r) {
			sub, err := Eval(c, r, first, n, col)
			if err != nil {
				return nil, err
			}
			left := false
			for i := range out {
				out[i] = out[i] && sub[i]
				left = left || out[i]
			}
			if !left {
				break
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
	field, match, isLeaf := leaf(e)
	if !isLeaf {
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

// indexedFirst orders the children of an AND so the ones bitmaps can answer
// come before the ones that read a column.
func indexedFirst(children []query.Expr, r *segment.Reader) []query.Expr {
	if r == nil {
		return children
	}
	var indexed, rest []query.Expr
	for _, c := range children {
		if field, _, ok := leaf(c); ok && !testsNull(c) && r.Dict(field) != nil {
			indexed = append(indexed, c)
		} else {
			rest = append(rest, c)
		}
	}
	return append(indexed, rest...)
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
	for _, c := range conj {
		var lits []query.Literal
		switch n := c.(type) {
		case *query.Cmp:
			if n.Field == keyField && n.Op == query.OpEq {
				lits = []query.Literal{n.Value}
			}
		case *query.In:
			if n.Field == keyField {
				lits = n.Values
			}
		}
		// Only strings map to one partition name; a number may have been
		// written several ways.
		var out []string
		for _, l := range lits {
			if l.Kind != query.LitString {
				out = nil
				break
			}
			key := l.S
			if key == "" {
				key = segment.NoKey
			}
			out = append(out, key)
		}
		if out != nil {
			sort.Strings(out)
			return out
		}
	}
	return nil
}
