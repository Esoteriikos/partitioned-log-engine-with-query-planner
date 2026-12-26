package segment

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func mkRow(t *testing.T, i int) Row {
	t.Helper()
	svc := []string{"api", "web", "db"}[i%3]
	status := []int{200, 200, 200, 404, 500}[i%5]
	line := fmt.Sprintf(`{"ts":"2026-12-25T10:%02d:%02dZ","service":%q,"status":%d,"latency_ms":%.1f,"request_id":"req-%d","msg":"handled request %d","nested":{"a":1}}`,
		i/60%60, i%60, svc, status, float64(i)*0.5, i, i)
	r, err := ParseLine([]byte(line), ParseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestParseLine(t *testing.T) {
	r := mkRow(t, 8)
	if r.Key != "db" {
		t.Fatalf("key %q", r.Key)
	}
	want, _ := time.Parse(time.RFC3339, "2026-12-25T10:00:08Z")
	if r.TS != want.UnixMilli() {
		t.Fatalf("ts %d", r.TS)
	}
	got := map[string]Value{}
	for _, f := range r.Fields {
		got[f.Name] = f.Value
	}
	if got["status"].Kind != KindInt || got["status"].I != 404 {
		t.Fatal("status")
	}
	if got["latency_ms"].Kind != KindFloat || got["latency_ms"].Num() != 4 {
		t.Fatal("latency")
	}
	if got["nested"].Kind != KindString || got["nested"].S != `{"a":1}` {
		t.Fatalf("nested %+v", got["nested"])
	}
	if got["ts"].Kind != KindInt {
		t.Fatal("ts should be int millis")
	}
	if _, err := ParseLine([]byte("not json"), ParseOptions{}); err == nil {
		t.Fatal("want error")
	}
	// missing ts gets now
	fixed := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r2, _ := ParseLine([]byte(`{"service":"x"}`), ParseOptions{Now: func() time.Time { return fixed }})
	if r2.TS != fixed.UnixMilli() {
		t.Fatal("default ts")
	}
}

func TestColumnRoundTrip(t *testing.T) {
	vals := []Value{{Kind: KindInt, I: -5}, {Kind: KindString, S: "héllo"}, {}, {Kind: KindNull}, {Kind: KindBool, B: true}, {Kind: KindFloat, F: 2.5}, {Kind: KindInt, I: 1 << 40}}
	got, err := DecodeColumn(EncodeColumn(vals))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(vals) {
		t.Fatal("len")
	}
	for i := range vals {
		if got[i] != vals[i] {
			t.Fatalf("%d: %+v != %+v", i, got[i], vals[i])
		}
	}
	lines := [][]byte{[]byte("a"), []byte(""), []byte("longer line")}
	rl, err := DecodeRaw(EncodeRaw(lines))
	if err != nil || len(rl) != 3 || string(rl[2]) != "longer line" || len(rl[1]) != 0 {
		t.Fatal("raw")
	}
}

func TestSealAndOpen(t *testing.T) {
	dir := t.TempDir()
	b := NewBuilder(Options{Key: "api", Hour: "2026122510", BlockRows: 100})
	n := 1000
	for i := 0; i < n; i++ {
		b.Add(mkRow(t, i), uint64(i+1))
	}
	if b.Rows() != n {
		t.Fatal("rows")
	}
	path := filepath.Join(dir, "seg-1.seg")
	m, err := b.Seal(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Blocks) != 10 || m.Rows != n || m.MinSeq != 1 || m.MaxSeq != uint64(n) {
		t.Fatalf("meta %+v", m)
	}
	// indexes chosen by cardinality
	if !m.Fields["service"].HasDict || m.Fields["service"].Distinct != 3 {
		t.Fatalf("service should have dict: %+v", m.Fields["service"])
	}
	if !m.Fields["status"].HasDict {
		t.Fatal("status should have dict")
	}
	if !m.Fields["request_id"].HasBloom || m.Fields["request_id"].HasDict {
		t.Fatalf("request_id should have bloom: %+v", m.Fields["request_id"])
	}
	if _, ok := m.Zones["latency_ms"]; !ok {
		t.Fatal("latency zone")
	}
	if z := m.TSZone(); z.Count != n {
		t.Fatalf("ts zone %+v", z)
	}
	if _, ok := m.Dicts["latency_ms"]; ok {
		t.Fatal("latency_ms has 1000 distinct values and must not have a dict")
	}

	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.Meta().Rows != n {
		t.Fatal("reopened rows")
	}
	d := r.Field("service").Dict()
	if d == nil || len(d.Values) != 3 || d.Values[1].S != "web" || d.Bitmaps[1].Count() != 333 {
		t.Fatalf("dict %+v", d)
	}
	bl := r.Field("request_id").Bloom()
	if bl == nil || !bl.MayContain("req-500") {
		t.Fatal("bloom")
	}
	vals, _, ok, err := r.Column(5, "status")
	if err != nil || !ok || len(vals) != 100 || vals[3].I != 404 {
		t.Fatalf("column: %v %v %d", err, ok, len(vals))
	}
	if _, _, ok, _ := r.Column(5, "absent"); ok {
		t.Fatal("absent column should report !ok")
	}
	lines, _, err := r.Raw(9)
	if err != nil || len(lines) != 100 || string(lines[99]) != string(mkRow(t, 999).Raw) {
		t.Fatal("raw block")
	}
	z := r.Meta().Blocks[5].Zones["latency_ms"]
	if z.Min != 250 || z.Max != 299.5 {
		t.Fatalf("block zone %+v", z)
	}
}

func TestViewOfOpenSegment(t *testing.T) {
	b := NewBuilder(Options{Key: "api", BlockRows: 10})
	for i := 0; i < 25; i++ {
		b.Add(mkRow(t, i), uint64(i+1))
	}
	r, pending := b.View()
	if len(r.Meta().Blocks) != 2 || len(pending) != 5 {
		t.Fatalf("view: %d blocks %d pending", len(r.Meta().Blocks), len(pending))
	}
	// more adds must not disturb the view
	for i := 25; i < 100; i++ {
		b.Add(mkRow(t, i), uint64(i+1))
	}
	lines, _, err := r.Raw(1)
	if err != nil || len(lines) != 10 || string(lines[0]) != string(mkRow(t, 10).Raw) {
		t.Fatal("view raw")
	}
}

func TestTruncatedFileRejected(t *testing.T) {
	dir := t.TempDir()
	b := NewBuilder(Options{Key: "api", BlockRows: 10})
	for i := 0; i < 30; i++ {
		b.Add(mkRow(t, i), uint64(i+1))
	}
	path := filepath.Join(dir, "s.seg")
	if _, err := b.Seal(path); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	os.WriteFile(path, data[:len(data)-7], 0o644)
	if _, err := Open(path); err == nil {
		t.Fatal("truncated segment must not open")
	}
	data[len(data)-20] ^= 1
	os.WriteFile(path, data, 0o644)
	if _, err := Open(path); err == nil {
		t.Fatal("corrupt footer must not open")
	}
}

func TestParseLineShapes(t *testing.T) {
	cases := map[string]map[string]Value{
		`{}`:                        {},
		` { "a" : 1 , "b" : "x" } `: {"a": {Kind: KindInt, I: 1}, "b": {Kind: KindString, S: "x"}},
		`{"a\"b":"c\\","n":null}`:   {`a"b`: {Kind: KindString, S: `c\`}, "n": {Kind: KindNull}},
		`{"o":{"x":[1,"]}"]},"t":true,"f":false,"e":1.5e3}`: {
			"o": {Kind: KindString, S: `{"x":[1,"]}"]}`}, "t": {Kind: KindBool, B: true}, "f": {Kind: KindBool}, "e": {Kind: KindFloat, F: 1500}},
		`{"a":1,"a":2}`:         {"a": {Kind: KindInt, I: 2}},
		`{"ts":"rubbish"}`:      {},
		`{"u":"\u00e9","a":[]}`: {"u": {Kind: KindString, S: "é"}, "a": {Kind: KindString, S: "[]"}},
	}
	for src, want := range cases {
		r, err := ParseLine([]byte(src), ParseOptions{})
		if err != nil {
			t.Errorf("%s: %v", src, err)
			continue
		}
		if len(r.Fields) != len(want)+1 { // plus the timestamp
			t.Errorf("%s: fields %+v", src, r.Fields)
		}
		for _, f := range r.Fields {
			if f.Name != "ts" && f.Value != want[f.Name] {
				t.Errorf("%s: %s = %+v want %+v", src, f.Name, f.Value, want[f.Name])
			}
		}
	}
	for _, bad := range []string{``, `[1]`, `{"a":}`, `{"a":1`, `{"a":1} x`, `null`} {
		if _, err := ParseLine([]byte(bad), ParseOptions{}); err == nil {
			t.Errorf("%q: want an error", bad)
		}
	}
}
