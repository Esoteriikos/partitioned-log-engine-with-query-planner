package clf

import (
	"strings"
	"testing"
)

func TestConvert(t *testing.T) {
	cases := map[string]string{
		`h.example - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245`: `{"ts":"1995-07-01T04:00:01Z","section":"history","method":"GET","path":"/history/apollo/","protocol":"HTTP/1.0","status":200,"bytes":6245}`,
		`h - - [01/Jul/1995:00:00:01 -0400] "GET /x.html" 404 -`:                              `{"ts":"1995-07-01T04:00:01Z","section":"root","method":"GET","path":"/x.html","status":404,"bytes":null}`,
		`h - - [01/Jul/1995:00:00:01 -0400] "GET /a "b" c.txt HTTP/1.0" 200 1`:                `{"ts":"1995-07-01T04:00:01Z","section":"root","method":"GET","path":"/a \"b\" c.txt","protocol":"HTTP/1.0","status":200,"bytes":1}`,
		"h - - [01/Jul/1995:00:00:01 -0400] \"GET /caf\xe9/x HTTP/1.0\" 200 1":                `{"ts":"1995-07-01T04:00:01Z","section":"café","method":"GET","path":"/café/x","protocol":"HTTP/1.0","status":200,"bytes":1}`,
	}
	for in, want := range cases {
		got, err := Convert(in, Options{})
		if err != nil || string(got) != want {
			t.Errorf("%s\ngot  %s (%v)\nwant %s", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "alyssa.p", `h - - [bad] "GET / HTTP/1.0" 200 1`, `h - - [01/Jul/1995:00:00:01 -0400] "GET / HTTP/1.0" 200`} {
		if out, err := Convert(bad, Options{}); err == nil {
			t.Errorf("%q: converted to %s", bad, out)
		}
	}
	got, _ := Convert(`h.example - - [01/Jul/1995:00:00:01 -0400] "GET / HTTP/1.0" 200 1`, Options{WithHost: true})
	if want := `"host":"h.example"`; !strings.Contains(string(got), want) {
		t.Errorf("no host in %s", got)
	}
}
