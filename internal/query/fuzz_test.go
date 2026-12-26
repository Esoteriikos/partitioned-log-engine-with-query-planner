package query

import (
	"encoding/json"
	"strconv"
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
	// No field is a time here: those are turned into milliseconds on the way
	// in, so what is printed is not what was typed.
	opts := Options{Now: time.Unix(1798192800, 0), TSField: "-"}
	f.Fuzz(func(t *testing.T, q string) {
		_, _ = Parse(q, Options{}) // with a time field: must not panic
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

// TestEscapes checks that a string quoted by JSON or by Go keeps its value.
func TestEscapes(t *testing.T) {
	for _, want := range []string{"a&b", "<x>", "tab\tnew\nline", "\x00", "é", "日本", "😀", `back\slash "quoted"`, "\u2028"} {
		js, _ := json.Marshal(want)
		for _, q := range []string{string(js), strconv.Quote(want), strconv.QuoteToASCII(want)} {
			e, err := Parse("a = "+q, Options{})
			if err != nil {
				t.Errorf("%s: %v", q, err)
			} else if got := e.(*Cmp).Value.S; got != want {
				t.Errorf("%s means %q here, not %q", q, got, want)
			}
		}
	}
	for _, q := range []string{`"\x4"`, `"\u12"`, `"\uzzzz"`} {
		if e, err := Parse("a = "+q, Options{}); err == nil {
			t.Errorf("%s was accepted as %s", q, e)
		}
	}
}
