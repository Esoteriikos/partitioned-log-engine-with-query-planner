package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

func TestEndpoints(t *testing.T) {
	e, err := engine.Open(engine.Config{Dir: t.TempDir(), FsyncPolicy: wal.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	srv := httptest.NewServer(New(e))
	defer srv.Close()
	call := func(method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(data)
	}
	code, body := call("POST", "/ingest", "{\"service\":\"api\",\"msg\":\"<a>\"}\n\nnot json\n{\"service\":\"web\"}\n")
	var in engine.IngestResult
	if err := json.Unmarshal([]byte(body), &in); err != nil || code != 200 || in.Accepted != 2 || in.Rejected != 1 {
		t.Fatalf("ingest: %d %s", code, body)
	}
	q := url.QueryEscape(`service = "api"`)
	if code, body = call("GET", "/query?q="+q, ""); code != 200 || !strings.Contains(body, `"count":1`) || !strings.Contains(body, `"msg":"<a>"`) {
		t.Fatalf("query: %d %s", code, body)
	}
	if code, body = call("GET", "/explain?q="+q, ""); code != 200 || !strings.Contains(body, "partition key service in [api]") {
		t.Fatalf("explain: %d %s", code, body)
	}
	for _, c := range []struct {
		method, path string
		want         int
	}{
		{"GET", "/health", 200}, {"GET", "/ready", 200}, {"GET", "/status", 200}, {"POST", "/seal", 200},
		{"GET", "/query?q=" + url.QueryEscape("service ="), 400}, {"GET", "/query?limit=x", 400}, {"GET", "/query?limit=-1", 400},
		{"GET", "/wal", 400}, {"GET", "/wal?from=1", 200}, {"GET", "/wal?from=1&max=0", 400}, {"POST", "/snapshot", 400}, {"GET", "/ingest", 405},
	} {
		if code, body := call(c.method, c.path, ""); code != c.want {
			t.Errorf("%s %s: %d want %d: %s", c.method, c.path, code, c.want, body)
		}
	}
}
