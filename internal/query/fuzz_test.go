package query

import (
	"testing"
	"time"
)

// FuzzParse checks that no text panics the parser, and that a filter printed
// and parsed again is the same filter.
func FuzzParse(f *testing.F) {
	for _, q := range []string{
		`*`, ``, `service = "api" AND status >= 500 AND ts > "now-1h"`, `NOT (a IN ("x", 2, null, true) OR b CONTAINS "\"q\"")`,
		`a = -1.5e3`, `((((a=1))))`, `a != "`, `ts < "2026-12-25"`, `AND AND`, "a = \"\x00\xff\"",
	} {
		f.Add(q)
	}
	opts := Options{Now: time.Unix(1798192800, 0)}
	f.Fuzz(func(t *testing.T, q string) {
		e, err := Parse(q, opts)
		if err != nil {
			return
		}
		again, err := Parse(e.String(), opts)
		if err != nil {
			t.Fatalf("%q prints as %q, which does not parse: %v", q, e, err)
		}
		if again.String() != e.String() {
			t.Fatalf("%q prints as %q and then as %q", q, e, again)
		}
	})
}
