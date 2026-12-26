package wal

import (
	"bytes"
	"testing"
)

// FuzzStream reads arbitrary bytes as log records. Whatever it accepts must
// be exactly the bytes those records are written as.
func FuzzStream(f *testing.F) {
	two := EncodeRecord(EncodeRecord(nil, Record{Seq: 1, TS: 5, Key: "api", Line: []byte(`{"a":1}`)}), Record{Seq: 2})
	f.Add(two)
	f.Add(two[:len(two)-3])
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 1})
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewStreamReader(bytes.NewReader(data))
		var back []byte
		for {
			rec, err := r.Next()
			if err != nil {
				break
			}
			back = EncodeRecord(back, rec)
		}
		if !bytes.HasPrefix(data, back) {
			t.Fatalf("read %x as records that are written %x", data, back)
		}
	})
}
