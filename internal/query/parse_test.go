package query

import (
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	cases := map[string]string{
		`service = "api"`:                           `service = "api"`,
		`status >= 500 AND service != "db"`:         `(status >= 500 AND service != "db")`,
		`a = 1 OR b = 2 AND c = 3`:                  `(a = 1 OR (b = 2 AND c = 3))`,
		`(a = 1 OR b = 2) AND NOT c CONTAINS "x"`:   `((a = 1 OR b = 2) AND NOT c CONTAINS "x")`,
		`region IN ("eu-1", "eu-2") AND ok = true`:  `(region IN ("eu-1", "eu-2") AND ok = true)`,
		`ts >= "2026-12-25T11:00:00Z" AND ts < now`: `(ts >= 1798196400000 AND ts < 1798200000000)`,
		`ts > now-1h`:                               `ts > 1798196400000`,
		`ts >= "2026-12-25"`:                        `ts >= 1798156800000`,
		`latency_ms > 12.5`:                         `latency_ms > 12.5`,
		`http.status == 200`:                        `http.status = 200`,
		``:                                          `*`,
		`*`:                                         `*`,
		`msg CONTAINS 'single quoted'`:              `msg CONTAINS "single quoted"`,
		`x = -3`:                                    `x = -3`,
	}
	for src, want := range cases {
		e, err := Parse(src, Options{Now: now})
		if err != nil {
			t.Errorf("%q: %v", src, err)
			continue
		}
		if e.String() != want {
			t.Errorf("%q: got %s want %s", src, e, want)
		}
	}
	bad := []string{`service =`, `service = api`, `(a = 1`, `a = 1 AND`, `ts = "not a time"`, `a ! 1`, `"str" = a`}
	for _, src := range bad {
		if _, err := Parse(src, Options{Now: now}); err == nil {
			t.Errorf("%q: expected error", src)
		}
	}
	e, _ := Parse(`a = 1 AND (b = 2 OR c CONTAINS "z") AND a IN (1,2)`, Options{})
	f := Fields(e)
	if len(f) != 3 || f[0] != "a" || f[1] != "b" || f[2] != "c" {
		t.Fatalf("fields %v", f)
	}
}
