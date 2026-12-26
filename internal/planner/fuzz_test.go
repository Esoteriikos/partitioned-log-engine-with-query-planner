package planner

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"strconv"
	"testing"

	"github.com/klauspost/compress/zstd"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/query"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs/vfstest"
)

// sealLines writes the lines that parse to a segment and returns its rows.
func sealLines(t testing.TB, disk vfs.FS, path string, lines [][]byte, blockRows int) []segment.Row {
	b := segment.NewBuilder(segment.Options{Key: "k", Hour: "2026122510", BlockRows: blockRows, FS: disk})
	var rows []segment.Row
	for _, l := range lines {
		r, err := segment.ParseLine(l, segment.ParseOptions{})
		if err != nil {
			continue
		}
		rows = append(rows, r)
		b.Add(r, uint64(len(rows)))
	}
	if len(rows) == 0 {
		return nil
	}
	if _, err := b.Seal(path); err != nil {
		t.Fatal(err)
	}
	return rows
}

// matches runs a filter over a segment and returns the row ids it accepts.
func matches(r *segment.Reader, e query.Expr, full bool) ([]int, error) {
	p := Compile(e).Plan(r, Options{FullScan: full, Explain: true})
	var out []int
	for _, bi := range p.Blocks {
		b := r.Meta().Blocks[bi]
		got, err := p.Eval(b.FirstRow, b.Rows, func(f string) ([]segment.Value, bool, error) {
			v, _, ok, err := r.Column(bi, f)
			return v, ok, err
		})
		if err != nil {
			return nil, err
		}
		for i, ok := range got {
			if ok {
				out = append(out, b.FirstRow+i)
			}
		}
	}
	return out, nil
}

var fuzzQueries = []string{`*`, `service = "api"`, `status >= 500 AND n < 7`, `id = "id-3"`, `NOT msg CONTAINS "a"`, `n = 4 OR status = null`, `id IN ("id-1", "x") OR service != "web"`}

func smallLines() [][]byte {
	var out [][]byte
	for i := range 90 {
		out = append(out, fmt.Appendf(nil, `{"ts":%d,"service":%q,"status":%d,"n":%d,"id":"id-%d","msg":"handled %d","x":null}`, 1798192800000+i, []string{"api", "web"}[i%2], 200+100*(i%4), i, i, i*i))
	}
	return out
}

// FuzzRoundTrip stores arbitrary lines and checks that every line and value
// comes back, and that asking for each value finds its row with the indexes
// exactly as it does without them.
func FuzzRoundTrip(f *testing.F) {
	f.Add([]byte(`{"a":1,"b":"x"}`+"\n"+`{"a":1.5,"b":null}`+"\n"+`{"a":"1","c":[1,2]}`), uint8(2))
	f.Add([]byte(`{"a":9007199254740993}`+"\n"+`{"a":9007199254740992}`+"\n"+`{"a":-0.0}`+"\n"+`{"a":1e400}`), uint8(1))
	f.Add([]byte(`{"":"","b\u0000":"\ud800"}`+"\n"+`{"b":true,"b":false}`+"\n"+"{\"b\":\"\xff\xfe\"}"), uint8(3))
	f.Add([]byte("{\"\xfa\":null,\"\xfb\":2}"), uint8(1))
	f.Add(bytes.Join(smallLines(), []byte("\n")), uint8(16))
	f.Fuzz(func(t *testing.T, data []byte, blockRows uint8) {
		disk := vfstest.New()
		rows := sealLines(t, disk, "s.seg", bytes.Split(data, []byte("\n")), 1+int(blockRows))
		if rows == nil {
			return
		}
		r, err := segment.OpenFS(disk, "s.seg")
		if err != nil {
			t.Fatal(err)
		}
		for bi, b := range r.Meta().Blocks {
			raw, _, err := r.Raw(bi)
			if err != nil {
				t.Fatal(err)
			}
			for i := range b.Rows {
				row := rows[b.FirstRow+i]
				if !bytes.Equal(raw[i], row.Raw) {
					t.Fatalf("row %d: line %q came back as %q", b.FirstRow+i, row.Raw, raw[i])
				}
				for _, fl := range row.Fields {
					vals, _, ok, err := r.Column(bi, fl.Name)
					if err != nil || !ok || vals[i] != fl.Value {
						t.Fatalf("row %d field %q: %+v came back as %+v, %v", b.FirstRow+i, fl.Name, fl.Value, vals, err)
					}
				}
			}
		}
		for id, row := range rows[:min(len(rows), 8)] {
			for _, fl := range row.Fields {
				lit := query.Literal{Kind: query.LitNull}
				switch fl.Value.Kind {
				case segment.KindString:
					lit = query.Literal{Kind: query.LitString, S: fl.Value.S}
				case segment.KindInt:
					lit = query.Literal{Kind: query.LitInt, I: fl.Value.I}
				case segment.KindFloat:
					lit = query.Literal{Kind: query.LitFloat, F: fl.Value.F}
				case segment.KindBool:
					lit = query.Literal{Kind: query.LitBool, B: fl.Value.B}
				}
				for _, op := range []query.Op{query.OpEq, query.OpNe, query.OpLt, query.OpLe, query.OpGt, query.OpGe} {
					e := &query.Cmp{Field: fl.Name, Op: op, Value: lit}
					with, err := matches(r, e, false)
					if err != nil {
						t.Fatal(err)
					}
					without, err := matches(r, e, true)
					if err != nil {
						t.Fatal(err)
					}
					if fmt.Sprint(with) != fmt.Sprint(without) {
						t.Fatalf("%s: rows %v with indexes, %v without", e, with, without)
					}
					if op == query.OpEq && !contains(with, id) {
						t.Fatalf("%s: row %d not found in %v", e, id, with)
					}
				}
			}
		}
	})
}

func contains(ids []int, id int) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// useAll reads everything a segment file offers.
func useAll(r *segment.Reader) error {
	for bi, b := range r.Meta().Blocks {
		for _, c := range b.Columns {
			if _, _, _, err := r.Column(bi, c.Name); err != nil {
				return err
			}
		}
		if _, _, err := r.Raw(bi); err != nil {
			return err
		}
	}
	for _, q := range fuzzQueries {
		e, err := query.Parse(q, query.Options{})
		if err != nil {
			panic(err)
		}
		for _, full := range []bool{false, true} {
			if _, err := matches(r, e, full); err != nil {
				return err
			}
		}
	}
	return nil
}

// FuzzOpen gives Open files whose checksums are right and whose contents are
// not. It may refuse them, but nothing may panic or run away.
func FuzzOpen(f *testing.F) {
	disk := vfstest.New()
	sealLines(f, disk, "s.seg", smallLines(), 32)
	file, err := vfs.ReadFile(disk, "s.seg")
	if err != nil {
		f.Fatal(err)
	}
	blocks, footer := splitFile(f, file)
	f.Add(blocks, footer)
	f.Add([]byte{}, []byte(`{"version":1}`))
	f.Add([]byte{}, []byte(`{"version":1,"rows":1,"blocks":[{"rows":1}],"fields":{"service":null}}`))
	f.Fuzz(func(t *testing.T, blocks, footer []byte) {
		disk := vfstest.New()
		writeFile(t, disk, "s.seg", joinFile(blocks, footer))
		if r, err := segment.OpenFS(disk, "s.seg"); err == nil {
			_ = useAll(r)
		}
	})
}

var enc, _ = zstd.NewWriter(nil)
var dec, _ = zstd.NewReader(nil)

// splitFile takes a segment file apart into its blocks and plain footer.
func splitFile(t testing.TB, file []byte) (blocks, footer []byte) {
	tail := file[len(file)-16:]
	n := int(binary.LittleEndian.Uint32(tail))
	end := len(file) - 16
	footer, err := dec.DecodeAll(file[end-n:end], nil)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Clone(file[6 : end-n]), footer
}

func joinFile(blocks, footer []byte) []byte {
	cf := enc.EncodeAll(footer, nil)
	out := append([]byte("PLSG\x01\x00"), blocks...)
	out = append(out, cf...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(cf)))
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))
	out = binary.LittleEndian.AppendUint32(out, crc32.ChecksumIEEE(cf))
	return append(out, "PLSG"...)
}

func writeFile(t testing.TB, disk vfs.FS, name string, data []byte) {
	f, err := disk.OpenFile(name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
}

// TestEveryDamagedByte changes each byte of a segment file in turn. Either
// an error says so, or every answer is what it was before.
func TestEveryDamagedByte(t *testing.T) {
	disk := vfstest.New()
	sealLines(t, disk, "s.seg", smallLines(), 32)
	file, err := vfs.ReadFile(disk, "s.seg")
	if err != nil {
		t.Fatal(err)
	}
	answers := func(data []byte) (out string, err error) {
		d := vfstest.New()
		writeFile(t, d, "s.seg", data)
		r, err := segment.OpenFS(d, "s.seg")
		if err != nil {
			return "", err
		}
		if err := useAll(r); err != nil {
			return "", err
		}
		for bi := range r.Meta().Blocks {
			raw, _, err := r.Raw(bi)
			if err != nil {
				return "", err
			}
			out += string(bytes.Join(raw, []byte("\n")))
		}
		for _, q := range fuzzQueries {
			e, _ := query.Parse(q, query.Options{})
			ids, err := matches(r, e, false)
			if err != nil {
				return "", err
			}
			out += fmt.Sprint(ids)
		}
		return out, nil
	}
	want, err := answers(file)
	if err != nil {
		t.Fatal(err)
	}
	refused := 0
	for i := range file {
		for _, flip := range []byte{0x01, 0x80, 0xff} {
			bad := bytes.Clone(file)
			bad[i] ^= flip
			got, err := answers(bad)
			if err != nil {
				refused++
			} else if got != want {
				t.Fatalf("byte %d of %d changed by %#x: answers differ and nothing said so", i, len(file), flip)
			}
		}
	}
	t.Logf("%d changes to %s bytes, %d refused", 3*len(file), strconv.Itoa(len(file)), refused)
}
