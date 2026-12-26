package engine

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// oddLine makes a line whose fields change type, go missing, hold null, hold
// numbers as strings, and sit around 2^53 where float64 stops being exact.
func oddLine(r *rand.Rand, i int) string {
	pick := func(s ...string) string { return s[r.Intn(len(s))] }
	parts := []string{fmt.Sprintf(`"n":%d`, i), fmt.Sprintf(`"ts":%q`, time.Date(2026, 12, 25, 10, 0, i*3, 0, time.UTC).Format(time.RFC3339))}
	add := func(p float64, name, val string) {
		if r.Float64() < p {
			parts = append(parts, fmt.Sprintf("%q:%s", name, val))
		}
	}
	add(0.95, "service", pick(`"api"`, `"API"`, `"a/b"`, `"a_b"`, `""`, `7`))
	add(0.9, "code", pick(`200`, `"200"`, `500`, `500.0`, `null`, `true`, `"x"`))
	add(0.9, "id", fmt.Sprintf(`"id-%d"`, r.Intn(400)))
	add(0.8, "wide", pick(fmt.Sprint(r.Intn(1000)), fmt.Sprintf(`"%d"`, r.Intn(1000)), fmt.Sprintf("%.2f", r.Float64()*100), `null`))
	add(0.8, "big", fmt.Sprint(int64(1)<<53+int64(r.Intn(200))))
	return "{" + strings.Join(parts, ",") + "}"
}

type pred struct {
	text string
	test func(map[string]any) bool
}

// oddPred builds a random filter and, separately, the same test over the
// plain decoded JSON. The two share no code.
func oddPred(r *rand.Rand, depth int) pred {
	if depth > 0 && r.Float64() < 0.6 {
		a, b := oddPred(r, depth-1), oddPred(r, depth-1)
		switch r.Intn(3) {
		case 0:
			return pred{"(" + a.text + " AND " + b.text + ")", func(m map[string]any) bool { return a.test(m) && b.test(m) }}
		case 1:
			return pred{"(" + a.text + " OR " + b.text + ")", func(m map[string]any) bool { return a.test(m) || b.test(m) }}
		default:
			return pred{"NOT " + a.text, func(m map[string]any) bool { return !a.test(m) }}
		}
	}
	ops := []string{"=", "!=", "<", "<=", ">", ">="}
	op := ops[r.Intn(len(ops))]
	hold := func(c int) bool {
		return map[string]bool{"=": c == 0, "!=": c != 0, "<": c < 0, "<=": c <= 0, ">": c > 0, ">=": c >= 0}[op]
	}
	num := func(field string, v int64) pred {
		return pred{fmt.Sprintf("%s %s %d", field, op, v), func(m map[string]any) bool {
			n, ok := m[field].(json.Number)
			if !ok {
				return false
			}
			if i, err := n.Int64(); err == nil {
				return hold(cmpInt(i, v))
			}
			f, _ := n.Float64()
			return hold(cmpFloat(f, float64(v)))
		}}
	}
	str := func(field, v string) pred {
		return pred{fmt.Sprintf("%s %s %q", field, op, v), func(m map[string]any) bool {
			s, ok := m[field].(string)
			return ok && hold(strings.Compare(s, v))
		}}
	}
	switch r.Intn(9) {
	case 0:
		return num("code", []int64{200, 500, 404}[r.Intn(3)])
	case 1:
		return str("code", []string{"200", "x", "y"}[r.Intn(3)])
	case 2:
		return str("service", []string{"api", "API", "a/b", "a_b", "", "none"}[r.Intn(6)])
	case 3:
		return str("id", fmt.Sprintf("id-%d", r.Intn(500)))
	case 4:
		return num("wide", int64(r.Intn(1100)))
	case 5:
		return num("big", int64(1)<<53+int64(r.Intn(220)-10))
	case 6:
		sub := fmt.Sprint(r.Intn(100))
		return pred{fmt.Sprintf("id CONTAINS %q", sub), func(m map[string]any) bool {
			s, ok := m["id"].(string)
			return ok && strings.Contains(s, sub)
		}}
	case 7:
		f := []string{"code", "wide", "gone"}[r.Intn(3)]
		if r.Intn(2) == 0 {
			return pred{f + " = null", func(m map[string]any) bool { v, ok := m[f]; return ok && v == nil }}
		}
		return pred{f + " != null", func(m map[string]any) bool { v, ok := m[f]; return ok && v != nil }}
	default:
		a, b := fmt.Sprintf("id-%d", r.Intn(500)), fmt.Sprintf("id-%d", r.Intn(500))
		return pred{fmt.Sprintf("id IN (%q, %q, 200)", a, b), func(m map[string]any) bool { return m["id"] == a || m["id"] == b }}
	}
}

func cmpInt(a, b int64) int {
	if a < b {
		return -1
	} else if a > b {
		return 1
	}
	return 0
}

func cmpFloat(a, b float64) int {
	if a < b {
		return -1
	} else if a > b {
		return 1
	}
	return 0
}

// Indexes may only make a query cheaper. Every random filter must give the
// same count with indexes, without them, and from a plain JSON loop, whether
// the rows are in memory, sealed, or recovered.
func TestIndexesNeverChangeAnswers(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewSource(7))
	var docs []map[string]any
	var in [][]byte
	for i := 0; i < 3000; i++ {
		l := oddLine(r, i)
		d := json.NewDecoder(strings.NewReader(l))
		d.UseNumber()
		var m map[string]any
		if err := d.Decode(&m); err != nil {
			t.Fatal(err)
		}
		docs = append(docs, m)
		in = append(in, []byte(l))
	}
	dir := t.TempDir()
	cfg := Config{Dir: dir, FsyncPolicy: wal.SyncNever, BlockRows: 64}
	e, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	if _, err := e.Ingest(in); err != nil {
		t.Fatal(err)
	}
	skips := 0
	check := func(state string, n int) {
		t.Helper()
		for q := 0; q < n; q++ {
			p := oddPred(r, 2)
			want := 0
			for _, m := range docs {
				if p.test(m) {
					want++
				}
			}
			for _, noPush := range []bool{false, true} {
				res, err := e.Query(p.text, QueryOptions{NoPushdown: noPush})
				if err != nil {
					t.Fatalf("%s: %v", p.text, err)
				}
				if res.Count != want {
					t.Fatalf("%s, no pushdown=%v: %s\ngot %d want %d", state, noPush, p.text, res.Count, want)
				}
				skips += res.Stats.SegmentsSkipped + res.Stats.BlocksSkipped
			}
		}
	}
	check("in memory", 200)
	if _, err := e.Seal(); err != nil {
		t.Fatal(err)
	}
	check("sealed", 400)
	if skips == 0 {
		t.Fatal("no query skipped anything, so this test shows nothing")
	}
	e.Ingest(in[:500])
	docs = append(docs, docs[:500]...)
	e.Close()
	if e, err = Open(cfg); err != nil {
		t.Fatal(err)
	}
	check("sealed and recovered", 200)
}

// Writers, seals and queries at once, then a restart: every line exactly once.
func TestConcurrentIngestAndSealLosesNothing(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := Config{Dir: dir, FsyncPolicy: wal.SyncNever, BlockRows: 32, SegmentBytes: 8 << 10, WALRetain: 1}
	e, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const writers, batches, size = 6, 40, 25
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := 0; b < batches; b++ {
				var in [][]byte
				for i := 0; i < size; i++ {
					in = append(in, []byte(fmt.Sprintf(`{"service":"s%d","id":"w%d-b%d-i%d"}`, i%3, w, b, i)))
				}
				if _, err := e.Ingest(in); err != nil {
					t.Error(err)
				}
				if b%10 == 0 {
					e.Seal()
				}
				if _, err := e.Query(`service = "s1" AND id CONTAINS "b3"`, QueryOptions{Limit: 5}); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	e.Close()
	if e, err = Open(cfg); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	res, err := e.Query("*", QueryOptions{Limit: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, l := range res.Lines {
		seen[string(l)]++
	}
	if len(res.Lines) != writers*batches*size || len(seen) != len(res.Lines) {
		t.Fatalf("%d lines, %d distinct, want %d of both", len(res.Lines), len(seen), writers*batches*size)
	}
}

func TestLineWithoutTimestampKeepsItsHour(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := Config{Dir: dir, FsyncPolicy: wal.SyncNever}
	e, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.Ingest([][]byte{[]byte(`{"service":"api"}`)})
	before := time.Now()
	e.Close()
	time.Sleep(5 * time.Millisecond)
	if e, err = Open(cfg); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	r, err := e.Query(fmt.Sprintf(`ts <= "%s"`, before.UTC().Format(time.RFC3339Nano)), QueryOptions{})
	if err != nil || r.Count != 1 {
		t.Fatalf("recovery moved the line in time: %+v %v", r, err)
	}
}

func TestSecondOpenIsRefused(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	e, err := Open(Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if e2, err := Open(Config{Dir: dir}); err == nil {
		e2.Close()
		t.Fatal("two engines on one directory would corrupt the log")
	}
}

// A trickle into many partitions must still be sealed, or the log and memory
// grow without bound.
func TestActiveLimitSealsQuietPartitions(t *testing.T) {
	t.Parallel()
	e, err := Open(Config{Dir: t.TempDir(), FsyncPolicy: wal.SyncNever, ActiveBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	for i := 0; i < 50; i++ {
		var in [][]byte
		for k := 0; k < 100; k++ {
			in = append(in, []byte(fmt.Sprintf(`{"service":"s%d","pad":"%040d"}`, k%20, i)))
		}
		if _, err := e.Ingest(in); err != nil {
			t.Fatal(err)
		}
	}
	if st := e.Stats(); st.SealedThrough < 3000 {
		t.Fatalf("sealed through %d of %d", st.SealedThrough, st.LastSeq)
	}
}

// TestBytesThatAreNotText uses field names and keys that are not UTF-8. They
// must be found before a seal, after it, and after a restart.
func TestBytesThatAreNotText(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	e, err := Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	check := func(when string) {
		t.Helper()
		for q, want := range map[string]int{"service = \"a\xfa\"": 2, "service = \"a\"": 1, "note = \"\xff\"": 1} {
			for _, full := range []bool{false, true} {
				res, err := e.Query(q, QueryOptions{NoPushdown: full})
				if err != nil || res.Count != want {
					t.Errorf("%s, %q, full scan %v: %+v %v, want %d", when, q, full, res, err, want)
				}
			}
		}
	}
	if _, err := e.Ingest([][]byte{[]byte("{\"service\":\"a\xfa\",\"note\":\"\xff\"}"), []byte("{\"service\":\"a\xfa\",\"\xfb\":1}"), []byte(`{"service":"a"}`)}); err != nil {
		t.Fatal(err)
	}
	check("before the seal")
	if _, err := e.Seal(); err != nil {
		t.Fatal(err)
	}
	check("after the seal")
	e.Close()
	if e, err = Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever}); err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	check("after a restart")
}
