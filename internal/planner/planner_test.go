package planner

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/query"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
)

func buildSegment(t *testing.T) *segment.Reader {
	t.Helper()
	b := segment.NewBuilder(segment.Options{Key: "api", Hour: "2026122510", BlockRows: 100})
	base := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 1000; i++ {
		svc := []string{"api", "web", "db"}[i%3]
		status := []int{200, 200, 200, 404, 500}[i%5]
		ts := base.Add(time.Duration(i) * time.Second).Format(time.RFC3339)
		line := fmt.Sprintf(`{"ts":%q,"service":%q,"status":%d,"latency_ms":%d,"request_id":"req-%d","msg":"handled %d%s"}`,
			ts, svc, status, i, i, i, map[bool]string{true: " timeout", false: ""}[i%50 == 0])
		r, err := segment.ParseLine([]byte(line), segment.ParseOptions{})
		if err != nil {
			t.Fatal(err)
		}
		b.Add(r, uint64(i+1))
	}
	path := filepath.Join(t.TempDir(), "s.seg")
	if _, err := b.Seal(path); err != nil {
		t.Fatal(err)
	}
	r, err := segment.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func plan(t *testing.T, r *segment.Reader, q string) SegmentPlan {
	t.Helper()
	e, err := query.Parse(q, query.Options{Now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	return Plan(e, r, query.Fields(e), true)
}

func TestSegmentSkips(t *testing.T) {
	r := buildSegment(t)
	cases := []struct {
		q      string
		skip   bool
		reason string
	}{
		{`service = "nope"`, true, "bitmap service"},
		{`service = "api"`, false, ""},
		{`status = 418`, true, "bitmap status"},
		{`status >= 500`, false, ""},
		{`status > 500`, true, "bitmap status"},
		{`request_id = "req-5"`, false, ""},
		{`request_id = "nothing-like-this"`, true, "bloom request_id"},
		{`latency_ms > 5000`, true, "zone latency_ms"},
		{`latency_ms < 0`, true, "zone latency_ms"},
		{`latency_ms >= 999`, false, ""},
		{`ts < "2026-12-25T10:00:00Z"`, true, "zone ts"},
		{`ts >= "2026-12-25T10:16:39Z"`, false, ""},
		{`ts > "2026-12-25T10:16:39Z"`, true, "zone ts"},
		{`absent = 1`, true, "field absent"},
		{`service = "nope" OR status = 418`, true, "bitmap"},
		{`service = "nope" OR status = 500`, false, ""},
		{`NOT service = "nope"`, false, ""},
		{`msg CONTAINS "timeout"`, false, ""},
		{`service CONTAINS "e"`, false, ""},
		{`service CONTAINS "z"`, true, "bitmap service"},
		{`msg = 5`, true, "msg"},
	}
	for _, c := range cases {
		p := plan(t, r, c.q)
		if p.Skip.Yes != c.skip {
			t.Errorf("%s: skip=%v (%s) want %v", c.q, p.Skip.Yes, p.Skip.Reason, c.skip)
			continue
		}
		if c.skip && !contains(p.Skip.Reason, c.reason) {
			t.Errorf("%s: reason %q want %q", c.q, p.Skip.Reason, c.reason)
		}
	}
}

func contains(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && (func() bool { return indexOf(s, sub) >= 0 })())
}
func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func TestBlockSkipsAndEstimates(t *testing.T) {
	r := buildSegment(t)
	// rows 300..399 live in block 3 (100 rows per block, one row per second)
	p := plan(t, r, `ts >= "2026-12-25T10:05:00Z" AND ts < "2026-12-25T10:06:40Z"`)
	if p.Skip.Yes || len(p.Blocks) != 1 || p.Blocks[0] != 3 || p.BlockSkips != 9 {
		t.Fatalf("time range plan: %+v", p)
	}
	if p.EstBytes >= p.TotalBytes || p.EstBytes <= 0 {
		t.Fatalf("est bytes %d total %d", p.EstBytes, p.TotalBytes)
	}
	// latency zone per block
	p = plan(t, r, `latency_ms >= 950`)
	if len(p.Blocks) != 1 || p.Blocks[0] != 9 {
		t.Fatalf("latency plan %+v", p)
	}
	// bitmap estimate: status 500 is every 5th row
	p = plan(t, r, `status = 500 AND service = "api"`)
	if p.EstRows > 200 || p.EstRows < 60 {
		t.Fatalf("est rows %d", p.EstRows)
	}
	// without pushdown everything is scanned
	e, _ := query.Parse(`status = 418`, query.Options{})
	p = Plan(e, r, query.Fields(e), false)
	if p.Skip.Yes || len(p.Blocks) != 10 || p.BlockSkips != 0 || p.EstBytes <= 0 || p.EstBytes > p.TotalBytes {
		t.Fatalf("no pushdown plan %+v", p)
	}
}

func TestEval(t *testing.T) {
	r := buildSegment(t)
	col := func(bi int) ColumnSource {
		return func(f string) ([]segment.Value, bool, error) {
			v, _, ok, err := r.Column(bi, f)
			return v, ok, err
		}
	}
	count := func(q string) int {
		e, err := query.Parse(q, query.Options{})
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for bi, b := range r.Meta().Blocks {
			m, err := Eval(e, r, b.FirstRow, b.Rows, col(bi))
			if err != nil {
				t.Fatal(err)
			}
			for _, ok := range m {
				if ok {
					n++
				}
			}
		}
		return n
	}
	cases := map[string]int{
		`*`:                                        1000,
		`service = "api"`:                          334,
		`status = 500`:                             200,
		`status >= 404`:                            400,
		`status = 500 AND service = "api"`:         67,
		`status = 500 OR status = 404`:             400,
		`NOT status = 200`:                         400,
		`latency_ms < 10`:                          10,
		`latency_ms >= 10 AND latency_ms < 20`:     10,
		`msg CONTAINS "timeout"`:                   20,
		`request_id = "req-77"`:                    1,
		`request_id IN ("req-1", "req-2", "x")`:    2,
		`status IN (404, 500) AND service != "db"`: 267,
		`absent = 1`:                               0,
		`NOT absent = 1`:                           1000,
		`msg = "handled 5"`:                        1,
	}
	for q, want := range cases {
		if got := count(q); got != want {
			t.Errorf("%s: %d want %d", q, got, want)
		}
	}
}

func TestTimeRangeAndKeys(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	e, _ := query.Parse(`ts >= "2026-12-25T10:00:00Z" AND ts < "2026-12-25T11:00:00Z" AND service IN ("a","b") AND x = 1`, query.Options{Now: now})
	lo, hi := TimeRange(e, "ts")
	if lo != 1798192800000 || hi != 1798196400000-1 {
		t.Fatalf("range %d %d", lo, hi)
	}
	if k := KeyValues(e, "service"); len(k) != 2 || k[0] != "a" {
		t.Fatalf("keys %v", k)
	}
	e2, _ := query.Parse(`service = "a" OR x = 1`, query.Options{})
	if KeyValues(e2, "service") != nil {
		t.Fatal("OR must not pin the key")
	}
}
