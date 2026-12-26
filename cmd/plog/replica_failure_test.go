package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/api"
)

// TestReplicaFailures kills a replica again and again while the primary takes
// writes, then the primary too. The replica must end with exactly the lines
// the primary has, answer queries while the primary is gone, and say that it
// is not up to date.
func TestReplicaFailures(t *testing.T) {
	t.Parallel()
	const kills = 8
	rng := rand.New(rand.NewSource(1))
	small := []string{"--segment-bytes", "20000", "--block-rows", "100", "--wal-file-bytes", "200000", "--wal-retain", "1000"}
	pargs := append([]string{"serve", "--dir", t.TempDir(), "--fsync", "always"}, small...)
	primary := startProc(t, pargs...)
	args := append([]string{"replica", "--primary", primary.url, "--dir", t.TempDir(), "--fsync", "always"}, small...)

	var acked atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 2 {
		wg.Go(func() {
			for b := 0; ; b++ {
				select {
				case <-stop:
					return
				default:
				}
				var body strings.Builder
				for i := range 50 {
					fmt.Fprintf(&body, "{\"service\":\"s%d\",\"id\":\"w%d-b%d-i%d\"}\n", i%3, w, b, i)
				}
				resp, err := http.Post(primary.url+"/ingest", "", strings.NewReader(body.String()))
				if err != nil {
					t.Errorf("ingest: %v", err)
					return
				}
				resp.Body.Close()
				if resp.StatusCode != 200 {
					t.Errorf("ingest: %s", resp.Status)
					return
				}
				acked.Add(50)
				time.Sleep(2 * time.Millisecond)
			}
		})
	}
	var rep *proc
	for range kills {
		rep = startProc(t, args...)
		time.Sleep(time.Duration(50+rng.Intn(250)) * time.Millisecond)
		rep.kill()
	}
	rep = startProc(t, args...)
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()

	state := func(p *proc) (int, string) {
		resp, err := http.Get(p.url + "/ready")
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	wait := func(code int, has string) {
		t.Helper()
		var got int
		var why string
		for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			if got, why = state(rep); got == code && strings.Contains(why, has) {
				return
			}
		}
		t.Fatalf("waited for %d %q, got %d %s\n%s", code, has, got, why, rep.out)
	}
	lines := func(p *proc) map[string]bool {
		t.Helper()
		resp, err := http.Get(p.url + "/query?q=*&limit=100000000")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var a api.QueryResponse
		if err := json.NewDecoder(resp.Body).Decode(&a); err != nil {
			t.Fatal(err)
		}
		set := map[string]bool{}
		for _, l := range a.Lines {
			set[string(l)] = true
		}
		if len(set) != a.Count || len(a.Lines) != a.Count {
			t.Fatalf("%d lines, %d of them different, for a count of %d", len(a.Lines), len(set), a.Count)
		}
		return set
	}
	same := func(want, got map[string]bool) {
		t.Helper()
		for l := range want {
			if !got[l] {
				t.Fatalf("the replica has %d lines of %d and lacks %s", len(got), len(want), l)
			}
		}
		if len(got) != len(want) {
			t.Fatalf("the replica has %d lines, the primary %d", len(got), len(want))
		}
	}
	n := int(acked.Load())
	wait(200, fmt.Sprintf("applied %d,", n))
	want := lines(primary)
	if len(want) != n {
		t.Fatalf("%d lines acknowledged, %d on the primary", n, len(want))
	}
	same(want, lines(rep))

	primary.kill()
	wait(503, "no contact")
	same(want, lines(rep)) // still answers, from what it has

	again := startProcAt(t, strings.TrimPrefix(primary.url, "http://"), pargs...)
	resp, err := http.Post(again.url+"/ingest", "", strings.NewReader(`{"service":"s0","id":"after"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	wait(200, fmt.Sprintf("applied %d,", n+1))
	same(lines(again), lines(rep))
	t.Logf("%d lines, %d kills of the replica and one of the primary, no line missing or doubled", n+1, kills)
}
