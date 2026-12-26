package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// The test binary doubles as plog, so tests can start and kill real processes.
func TestMain(m *testing.M) {
	if os.Getenv("PLOG_TEST_MAIN") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

// proc is a running plog child.
type proc struct {
	cmd *exec.Cmd
	url string
	out *bytes.Buffer
}

func startProc(t *testing.T, args ...string) *proc {
	t.Helper()
	return startProcAt(t, freeAddr(t), args...)
}

func startProcAt(t *testing.T, addr string, args ...string) *proc {
	t.Helper()
	p := &proc{url: "http://" + addr, out: &bytes.Buffer{}}
	p.cmd = exec.Command(os.Args[0], append(args, "--addr", addr)...)
	p.cmd.Env = append(os.Environ(), "PLOG_TEST_MAIN=1")
	p.cmd.Stdout, p.cmd.Stderr = p.out, p.out
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.kill)
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if resp, err := http.Get(p.url + "/health"); err == nil {
			resp.Body.Close()
			return p
		}
	}
	p.kill()
	t.Fatalf("%v did not come up: %s", args, p.out)
	return nil
}

// kill ends the process at once: SIGKILL, or TerminateProcess on Windows.
func (p *proc) kill() {
	p.cmd.Process.Kill()
	p.cmd.Wait()
}

func freeAddr(t *testing.T) string {
	t.Helper()
	addr, err := freePort()
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

// TestCrash kills the server at random moments while clients write, then
// opens what is left. Every acknowledged line must be there exactly once, and
// every line served must be one a client sent, byte for byte. Segments and
// WAL files are kept tiny so that kills land inside seals and rotations too.
func TestCrash(t *testing.T) {
	const stores, rounds = 4, 6 // 24 kills
	for s := 0; s < stores; s++ {
		t.Run(fmt.Sprintf("store%d", s), func(t *testing.T) {
			t.Parallel()
			crashStore(t, int64(s), rounds)
		})
	}
}

func crashStore(t *testing.T, seed int64, rounds int) {
	rng := rand.New(rand.NewSource(seed))
	dir := t.TempDir()
	policy := []string{"always", "interval", "never"}[seed%3]
	var mu sync.Mutex
	sent, acked := map[string]bool{}, map[string]bool{}
	torn, unsealed, halfSeals := 0, 0, 0

	for round := 0; round < rounds; round++ {
		p := startProc(t, "serve", "--dir", dir, "--fsync", policy, "--segment-bytes", "6000", "--block-rows", "40", "--wal-file-bytes", "20000", "--wal-retain", "1")
		var wg sync.WaitGroup
		for c := 0; c < 3; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for b := 0; ; b++ {
					var lines []string
					for i := 0; i < 20; i++ {
						lines = append(lines, fmt.Sprintf(`{"service":"s%d","id":"r%d-c%d-b%d-i%d","pad":%q}`, i%2, round, c, b, i, strings.Repeat("x", (b*7+i*13)%200)))
					}
					mu.Lock()
					for _, l := range lines {
						sent[l] = true
					}
					mu.Unlock()
					resp, err := http.Post(p.url+"/ingest", "", strings.NewReader(strings.Join(lines, "\n")))
					if err != nil {
						return // killed
					}
					var res engine.IngestResult
					err = json.NewDecoder(resp.Body).Decode(&res)
					resp.Body.Close()
					if err != nil || resp.StatusCode != 200 {
						return
					}
					if res.Accepted != len(lines) {
						t.Errorf("accepted %d of %d", res.Accepted, len(lines))
					}
					mu.Lock()
					for _, l := range lines {
						acked[l] = true
					}
					mu.Unlock()
				}
			}()
		}
		time.Sleep(time.Duration(50+rng.Intn(600)) * time.Millisecond)
		p.kill()
		wg.Wait()

		half, _ := filepath.Glob(filepath.Join(dir, "segments", "*", "*", "*.tmp"))
		halfSeals += len(half)
		e, err := engine.Open(engine.Config{Dir: dir, FsyncPolicy: wal.SyncNever, SegmentBytes: 6000, BlockRows: 40, WALFileBytes: 20000, WALRetain: 1})
		if err != nil {
			t.Fatalf("round %d: %v\n%s", round, err, p.out)
		}
		st := e.Stats()
		torn += st.WALTorn
		unsealed += st.ActiveRows
		res, err := e.Query("*", engine.QueryOptions{Limit: 1 << 30})
		if err != nil {
			t.Fatal(err)
		}
		e.Close()
		seen := map[string]bool{}
		for _, l := range res.Lines {
			if !sent[string(l)] {
				t.Fatalf("round %d: served a line nobody sent: %q", round, l)
			}
			if seen[string(l)] {
				t.Fatalf("round %d: served twice: %s", round, l)
			}
			seen[string(l)] = true
		}
		for l := range acked {
			if !seen[l] {
				t.Fatalf("round %d (fsync %s): lost an acknowledged line: %s", round, policy, l)
			}
		}
	}
	if len(acked) == 0 {
		t.Fatal("nothing was acknowledged, so this test shows nothing")
	}
	t.Logf("fsync %s: %d kills, %d lines sent, %d acknowledged, 0 lost; recovered %d unsealed rows, cut %d torn records, found %d half-written segments", policy, rounds, len(sent), len(acked), unsealed, torn, halfSeals)
}

// TestReplicaProcess follows a primary in another process, is killed, and
// catches up after a restart. The primary is then killed and restarted too.
func TestReplicaProcess(t *testing.T) {
	t.Parallel()
	pdir, rdir := t.TempDir(), t.TempDir()
	primary := startProc(t, "serve", "--dir", pdir, "--fsync", "never")
	post := func(from, n int) {
		var b strings.Builder
		for i := from; i < from+n; i++ {
			fmt.Fprintf(&b, "{\"service\":\"s\",\"n\":%d}\n", i)
		}
		resp, err := http.Post(primary.url+"/ingest", "", strings.NewReader(b.String()))
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("ingest: %v %v", err, resp)
		}
		resp.Body.Close()
	}
	ready := func(p *proc, want int) {
		t.Helper()
		var last string
		for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			resp, err := http.Get(p.url + "/ready")
			if err != nil {
				continue
			}
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			last = string(body)
			if resp.StatusCode == 200 && strings.Contains(last, fmt.Sprintf("applied %d,", want)) {
				return
			}
		}
		t.Fatalf("replica not ready at %d: %s %s", want, last, p.out)
	}
	args := []string{"replica", "--primary", primary.url, "--dir", rdir, "--fsync", "never"}
	post(0, 2000)
	rep := startProc(t, args...)
	ready(rep, 2000)
	rep.kill()
	post(2000, 3000)
	rep = startProc(t, args...)
	ready(rep, 5000)

	var out bytes.Buffer
	if err := run([]string{"query", "--addr", rep.url, "-q", "n >= 2500", "--limit", "0"}, &out); err != nil || !strings.Contains(out.String(), "count=2500") {
		t.Fatalf("query on the replica: %v %s", err, &out)
	}
	resp, err := http.Post(rep.url+"/ingest", "", strings.NewReader(`{"a":1}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 403 {
		t.Fatalf("a replica took a write: %d", resp.StatusCode)
	}
}
