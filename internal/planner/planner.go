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

// Filter is a query's filter made ready to test against many segments: what
// every segment needs of it is worked out once.
type Filter struct {
	root   *node
	fields []string
	leaves int
}

type nodeKind uint8

const (
	nodeAll nodeKind = iota
	nodeAnd
	nodeOr
	nodeNot
	nodeLeaf
)

type node struct {
	kind nodeKind
	kids []*node

	// a leaf predicate
	id     int // its place in binding.bitmaps
	field  string
	match  func(segment.Value) bool
	null   bool     // mentions null, which no index records
	hashes []uint64 // the strings it needs one of, for bloom filters; nil if it can match otherwise
	isNum  bool     // compares with a number
	isStr  bool     // only a string can match
	op     query.Op // of any comparison
	like   bool     // a CONTAINS
	num    float64
	lit    query.Literal
}

// Compile prepares a filter.
func Compile(e query.Expr) *Filter {
	f := &Filter{fields: query.Fields(e)}
	f.root = f.compile(e)
	return f
}

func (f *Filter) compile(e query.Expr) *node {
	group := func(kind nodeKind, children []query.Expr) *node {
		n := &node{kind: kind}
		for _, c := range children {
			n.kids = append(n.kids, f.compile(c))
		}
		return n
	}
	switch x := e.(type) {
	case *query.And:
		return group(nodeAnd, x.Children)
	case *query.Or:
		return group(nodeOr, x.Children)
	case *query.Not:
		return group(nodeNot, []query.Expr{x.X})
	}
	field, match, ok := leaf(e)
	if !ok {
		return &node{kind: nodeAll}
	}
	n := &node{kind: nodeLeaf, id: f.leaves, field: field, match: match, null: testsNull(e)}
	f.leaves++
	for _, s := range stringEqualities(e) {
		n.hashes = append(n.hashes, index.Hash64(s))
	}
	if c, ok := e.(*query.Cmp); ok {
		n.op = c.Op
		if c.Value.IsNumeric() {
			n.isNum, n.num, n.lit = true, c.Value.Num(), c.Value
		}
	}
	_, n.like = e.(*query.Contains)
	n.isStr = n.like || len(n.hashes) > 0
	if c, ok := e.(*query.Cmp); ok && c.Value.Kind == query.LitString {
		n.isStr = true
	}
	return n
}

// binding is a filter applied to one segment.
type binding struct {
	f       *Filter
	r       *segment.Reader // nil: use no index
	bitmaps []*index.Bitmap // by leaf; the rows a dictionary says match
	tried   []bool
}

// bitmap answers a leaf from the field's dictionary: the union of the rows of
// every value that satisfies it. nil if the field has no dictionary.
func (b *binding) bitmap(n *node) *index.Bitmap {
	if b.r == nil || n.null {
		return nil
	}
	if b.tried == nil {
		b.tried, b.bitmaps = make([]bool, b.f.leaves), make([]*index.Bitmap, b.f.leaves)
	}
	if b.tried[n.id] {
		return b.bitmaps[n.id]
	}
	b.tried[n.id] = true
	d := b.r.Field(n.field).Dict()
	if d == nil {
		return nil
	}
	var out *index.Bitmap
	for i, v := range d.Values {
		if n.match(v) {
			if out == nil {
				out = d.Bitmaps[i]
			} else {
				out = out.Or(d.Bitmaps[i])
			}
		}
	}
	if out == nil {
		out = &index.Bitmap{}
	}
	b.bitmaps[n.id] = out
	return out
}

// skip reports whether no row of block bi, or of the whole segment if bi is
// negative, can match n. If why is not nil the reasons are appended to it.
func (b *binding) skip(n *node, bi int, why *[]string) bool {
	switch n.kind {
	case nodeLeaf:
		if bi < 0 {
			return b.leafSkipsSegment(n, why)
		}
		return b.leafSkipsBlock(n, bi, why)
	case nodeAnd:
		for _, k := range n.kids {
			if b.skip(k, bi, why) {
				return true
			}
		}
	case nodeOr:
		before := 0
		if why != nil {
			before = len(*why)
		}
		for _, k := range n.kids {
			if !b.skip(k, bi, why) {
				if why != nil {
					*why = (*why)[:before]
				}
				return false
			}
		}
		return true
	}
	// NOT x matches rows where x does not match, which includes rows lacking
	// the field, so metadata cannot rule it out.
	return false
}

// leafSkipsSegment tries, in order: the field is absent, the bitmaps show no
// matching value, the bloom filter rules the strings out, the zone map rules
// the number out.
func (b *binding) leafSkipsSegment(n *node, why *[]string) bool {
	if !b.r.HasFields() {
		return false // a view of an unsealed segment: nothing recorded
	}
	f := b.r.Field(n.field)
	if f == nil || f.Stats.Rows == 0 {
		if why != nil {
			*why = append(*why, fmt.Sprintf("field %s absent", n.field))
		}
		return true
	}
	if n.null {
		return false
	}
	if d := f.Dict(); d != nil {
		for _, v := range d.Values { // every listed value occurs in the segment
			if n.match(v) {
				return false
			}
		}
		if why != nil {
			*why = append(*why, fmt.Sprintf("bitmap %s: no matching value", n.field))
		}
		return true
	}
	if n.isStr && f.Stats.Strings == 0 {
		if why != nil {
			*why = append(*why, fmt.Sprintf("field %s: no strings", n.field))
		}
		return true
	}
	if len(n.hashes) > 0 {
		if bl := f.Bloom(); bl != nil && !mayContainAny(bl, n.hashes) {
			if why != nil {
				*why = append(*why, fmt.Sprintf("bloom %s: value absent", n.field))
			}
			return true
		}
	}
	return n.zoneSkips(f.Zone, b.r.Meta().Without, why)
}

func mayContainAny(b *index.Bloom, hashes []uint64) bool {
	for _, h := range hashes {
		if b.MayContainHash(h) {
			return true
		}
	}
	return false
}

func (b *binding) leafSkipsBlock(n *node, bi int, why *[]string) bool {
	bm := &b.r.Meta().Blocks[bi]
	if !slices.ContainsFunc(bm.Columns, func(c segment.ColumnMeta) bool { return c.Name == n.field }) {
		if why != nil {
			*why = append(*why, fmt.Sprintf("field %s absent", n.field))
		}
		return true
	}
	if n.null {
		return false
	}
	if m := b.bitmap(n); m != nil {
		if m.AnyInRange(bm.FirstRow, bm.FirstRow+bm.Rows) {
			return false
		}
		if why != nil {
			*why = append(*why, fmt.Sprintf("bitmap %s: no matching value", n.field))
		}
		return true
	}
	return n.zoneSkips(bm.Zones[n.field], b.r.Meta().Without, why)
}

// zoneSkips reports whether a zone map rules the predicate out. A missing
// zone means no numbers, unless zone maps were not built.
func (n *node) zoneSkips(z index.Zone, without index.Set, why *[]string) bool {
	if !n.isNum || without.Has(index.Zones) {
		return false
	}
	if z.Count == 0 {
		if why != nil {
			*why = append(*why, fmt.Sprintf("zone %s: no numeric values", n.field))
		}
		return true
	}
	if !zoneMayMatch(z, n.op, n.num) {
		if why != nil {
			*why = append(*why, fmt.Sprintf("zone %s: [%s, %s] fails %s %s", n.field, fnum(z.Min), fnum(z.Max), n.op, n.lit.Canonical()))
		}
		return true
	}
	return false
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
	Skip       bool
	Reason     string // why, if Explain was asked for
	Blocks     []int  // blocks to scan (nil if Skip)
	BlockSkips int    // blocks skipped by block-level checks
	BlockWhy   string // a sample reason for block skips, if Explain was asked for
	TotalBytes int64  // compressed bytes of all blocks
	EstBytes   int64  // compressed bytes the scan will read (columns + raw)
	EstRows    int    // upper bound on matching rows
	Est        Work   // the work expected, if Explain was asked for

	b *binding
}

// Options controls Plan.
type Options struct {
	FullScan bool // use no index and scan every block
	Explain  bool // record reasons and estimate the work
}

// Plan decides which blocks of a segment the filter needs.
func (f *Filter) Plan(r *segment.Reader, opts Options) SegmentPlan {
	m := r.Meta()
	p := SegmentPlan{TotalBytes: m.DataBytes}
	var why *[]string
	if opts.Explain {
		why = &[]string{}
		p.Est.Segments = 1
	}
	if opts.FullScan {
		p.b = &binding{f: f}
	} else {
		if b := (binding{f: f, r: r}); b.skip(f.root, -1, why) {
			p.Skip = true
			if why != nil {
				p.Reason = strings.Join(*why, "; ")
			}
			return p
		}
		p.b = &binding{f: f, r: r}
	}
	for i := range m.Blocks {
		b := &m.Blocks[i]
		if !opts.FullScan && p.b.skip(f.root, i, why) {
			p.BlockSkips++
			if why != nil {
				if p.BlockWhy == "" {
					p.BlockWhy = strings.Join(*why, "; ")
				}
				*why = (*why)[:0]
			}
			continue
		}
		p.Blocks = append(p.Blocks, i)
		p.EstBytes += p.b.scanBytes(b)
		p.EstRows += p.b.estRows(f.root, b)
		if opts.Explain {
			p.Est.Add(p.b.estimate(f.root, b))
		}
	}
	return p
}

// scanBytes is what evaluating the filter on a block will read: each column
// it names that has no dictionary (dictionary fields are answered by
// bitmaps), plus the raw column, which is needed to return matching lines.
func (b *binding) scanBytes(bm *segment.BlockMeta) int64 {
	n := int64(bm.Raw.CLen)
	for _, f := range b.f.fields {
		if b.r != nil && b.r.Field(f).Dict() != nil {
			continue
		}
		for _, c := range bm.Columns {
			if c.Name == f {
				n += int64(c.CLen)
			}
		}
	}
	return n
}

// estRows bounds the matching rows of a block: the tightest bitmap count
// among AND-ed dictionary predicates, else the block's row count.
func (b *binding) estRows(n *node, bm *segment.BlockMeta) int {
	best := bm.Rows
	switch n.kind {
	case nodeAnd:
		for _, k := range n.kids {
			best = min(best, b.estRows(k, bm))
		}
	case nodeLeaf:
		if m := b.bitmap(n); m != nil {
			best = min(best, m.CountInRange(bm.FirstRow, bm.FirstRow+bm.Rows))
		}
	}
	return best
}

// ColumnSource gives the evaluator the values of a field for a block.
type ColumnSource func(field string) ([]segment.Value, bool, error)

// Eval returns, for each of the n rows starting at row id first, whether it
// matches the filter, using the indexes of the planned segment. An AND
// answers its indexed children first and stops once no row is left, so
// columns that cannot change the answer are never read.
func (p *SegmentPlan) Eval(first, n int, col ColumnSource) ([]bool, error) {
	return p.b.eval(p.b.f.root, first, n, col)
}

// EvalRows is Eval for rows that are in no segment yet.
func (f *Filter) EvalRows(n int, col ColumnSource) ([]bool, error) {
	return (&binding{f: f}).eval(f.root, 0, n, col)
}

func (b *binding) eval(nd *node, first, n int, col ColumnSource) ([]bool, error) {
	out := make([]bool, n)
	switch nd.kind {
	case nodeAll:
		for i := range out {
			out[i] = true
		}
		return out, nil
	case nodeAnd:
		for i := range out {
			out[i] = true
		}
		for _, indexed := range []bool{true, false} {
			for _, k := range nd.kids {
				if (k.kind == nodeLeaf && b.bitmap(k) != nil) != indexed {
					continue
				}
				sub, err := b.eval(k, first, n, col)
				if err != nil {
					return nil, err
				}
				left := false
				for i := range out {
					out[i] = out[i] && sub[i]
					left = left || out[i]
				}
				if !left {
					return out, nil
				}
			}
		}
		return out, nil
	case nodeOr:
		for _, k := range nd.kids {
			sub, err := b.eval(k, first, n, col)
			if err != nil {
				return nil, err
			}
			for i := range out {
				out[i] = out[i] || sub[i]
			}
		}
		return out, nil
	case nodeNot:
		sub, err := b.eval(nd.kids[0], first, n, col)
		if err != nil {
			return nil, err
		}
		for i := range out {
			out[i] = !sub[i]
		}
		return out, nil
	}
	if bm := b.bitmap(nd); bm != nil {
		for i := range out {
			out[i] = bm.Get(first + i)
		}
		return out, nil
	}
	vals, ok, err := col(nd.field)
	if err != nil || !ok {
		return out, err // not ok: field absent in this block, nothing matches
	}
	for i := range min(n, len(vals)) {
		out[i] = nd.match(vals[i])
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
