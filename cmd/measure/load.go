package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/gen"
)

const (
	loadBatch   = 500 // lines per request
	loadWaiting = 512 // requests under way at once; past this the schedule slips, and the wait counts
	queryEvery  = 200 * time.Millisecond
)

// step is what happened while lines were offered at one rate.
type step struct {
	Offered  int      `json:"offered_lines_per_second"`
	Seconds  float64  `json:"seconds"`
	Acked    int      `json:"acknowledged_lines"`
	Rate     float64  `json:"acknowledged_lines_per_second"`
	Failed   int      `json:"failed_requests"`
	Ack      timing   `json:"acknowledgement"`
	Query    timing   `json:"query"`
	Memory   int64    `json:"peak_memory_bytes"`
	LogBytes int64    `json:"peak_log_bytes"`
	Lag      uint64   `json:"most_records_replica_was_behind"`
	Kept     bool     `json:"kept_up"`
	Followed bool     `json:"replica_caught_up"`
	CatchUp  float64  `json:"replica_caught_up_after_seconds"`
	Samples  []moment `json:"samples"`
}

// moment is one look at the servers, once a second.
type moment struct {
	Second   float64 `json:"second"`
	Memory   int64   `json:"memory_bytes"`
	LogBytes int64   `json:"log_bytes"`
	Segments int     `json:"segments"`
	Lag      uint64  `json:"replica_behind"`
}

type loadTest struct {
	primary, replica string // base URLs
	pid              int
	dir              string
	bodies           [][]byte
	client           *http.Client
	sent             int
}

// studyLoad sends lines to a server at one rate for a long time, and then at
// rising rates until it falls behind. A replica follows and queries run
// throughout.
func studyLoad(holdRate int, stepTime, holdTime time.Duration, out string) error {
	if out == "" {
		return fmt.Errorf("give --out")
	}
	tmp, err := os.MkdirTemp("", "plog-load-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	bin := filepath.Join(tmp, "plog.exe")
	if b, err := exec.Command("go", "build", "-o", bin, "./cmd/plog").CombinedOutput(); err != nil {
		return fmt.Errorf("build: %v: %s", err, b)
	}
	l := &loadTest{primary: "http://127.0.0.1:18080", replica: "http://127.0.0.1:18081", dir: filepath.Join(tmp, "primary"),
		client: &http.Client{Timeout: 60 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: loadWaiting}}}
	stop := func(c *exec.Cmd) { c.Process.Kill(); c.Wait() }
	p := exec.Command(bin, "serve", "--dir", l.dir, "--addr", "127.0.0.1:18080", "--fsync", "always")
	p.Stderr = os.Stderr
	if err := p.Start(); err != nil {
		return err
	}
	defer stop(p)
	l.pid = p.Process.Pid
	if err := l.up(l.primary); err != nil {
		return err
	}
	r := exec.Command(bin, "replica", "--primary", l.primary, "--dir", filepath.Join(tmp, "replica"), "--addr", "127.0.0.1:18081", "--fsync", "interval")
	r.Stderr = os.Stderr
	if err := r.Start(); err != nil {
		return err
	}
	defer stop(r)
	if err := l.up(l.replica); err != nil {
		return err
	}
	// An hour of lines, sent again and again.
	var body []byte
	const pool = 200000
	g := gen.New(pool, gen.Options{Seed: 1, Span: time.Hour})
	for i, line := 1, g.Next(); line != nil; i, line = i+1, g.Next() {
		body = append(append(body, line...), '\n')
		if i%loadBatch == 0 {
			l.bodies = append(l.bodies, body)
			body = nil
		}
	}

	// First a rate it should keep for as long as anyone likes.
	hold, err := l.run(holdRate, holdTime)
	if err != nil {
		return err
	}
	start := time.Now()
	if err := l.caughtUp(2 * time.Minute); err != nil {
		return err
	}
	hold.Followed, hold.CatchUp = true, time.Since(start).Seconds()
	fmt.Println(hold)
	counts, err := l.compare()
	if err != nil {
		return err
	}
	fmt.Printf("%d lines acknowledged, %v found\n", l.sent, counts)

	// Then more and more, until lines are no longer acknowledged in time.
	var steps []step
	followed := true
	for _, rate := range []int{20000, 40000, 60000, 80000, 100000, 120000, 140000, 160000, 180000, 200000, 250000, 300000} {
		s, err := l.run(rate, stepTime)
		if err != nil {
			return err
		}
		start := time.Now()
		if followed {
			if err := l.caughtUp(time.Minute); err != nil {
				fmt.Println(err)
				followed = false
			}
			s.CatchUp = time.Since(start).Seconds()
		}
		s.Followed = followed
		steps = append(steps, s)
		fmt.Println(s)
		if !s.Kept {
			break
		}
	}
	atEnd := map[string]int{}
	if followed {
		if atEnd, err = l.compare(); err != nil {
			return err
		}
		fmt.Printf("%d lines acknowledged, %v found\n", l.sent, atEnd)
	}
	return writeJSON(out, map[string]any{
		"commit": commit(), "when": time.Now().UTC(), "machine": machine(), "lines_per_request": loadBatch, "fsync": "always",
		"sustained": hold, "lines_found_after_sustained": counts,
		"steps": steps, "acknowledged_lines": l.sent, "lines_found_at_the_end": atEnd,
		"notes": []string{
			"The server, its replica and the client share one machine.",
			"Requests are sent on a fixed schedule. A request that has to wait for its turn counts that wait in its latency.",
			"A rate counts as kept if 95% of it is acknowledged in time and no request fails.",
			"A query finds the errors of one service, or one request id, and runs five times a second.",
		},
	})
}

// compare counts the lines on both servers. Every acknowledged line must be
// on both.
func (l *loadTest) compare() (map[string]int, error) {
	counts := map[string]int{}
	for name, u := range map[string]string{"primary": l.primary, "replica": l.replica} {
		var a struct{ Count int }
		if err := l.get(u+"/query?limit=0&q=*", &a); err != nil {
			return nil, err
		}
		counts[name] = a.Count
	}
	if counts["primary"] < l.sent || counts["primary"] != counts["replica"] {
		return counts, fmt.Errorf("%d lines acknowledged, %v found", l.sent, counts)
	}
	return counts, nil
}

func (s step) String() string {
	return fmt.Sprintf("offered %d/s for %.0f s: acknowledged %.0f/s, ack p50 %.1f p95 %.1f ms, query p50 %.1f p95 %.1f ms, memory %d MiB, log %d MiB, replica at most %d behind, %d failed, kept up %v, replica caught up %v after %.1f s",
		s.Offered, s.Seconds, s.Rate, s.Ack.P50, s.Ack.P95, s.Query.P50, s.Query.P95, s.Memory>>20, s.LogBytes>>20, s.Lag, s.Failed, s.Kept, s.Followed, s.CatchUp)
}

func (l *loadTest) run(rate int, length time.Duration) (step, error) {
	s := step{Offered: rate}
	var mu sync.Mutex
	var acks, queries []time.Duration
	var wg, side sync.WaitGroup
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start := time.Now()
	side.Go(func() {
		asks := []string{`service = "api" AND status >= 500`, `request_id = "00000000-zzzz"`}
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-time.After(queryEvery):
			}
			t := time.Now()
			var a struct{ Count int }
			if err := l.get(l.primary+"/query?limit=100&q="+url.QueryEscape(asks[i%len(asks)]), &a); err != nil {
				fmt.Fprintln(os.Stderr, "query:", err)
				continue
			}
			mu.Lock()
			queries = append(queries, time.Since(t))
			mu.Unlock()
		}
	})
	side.Go(func() {
		for {
			m, err := l.look()
			if err == nil {
				m.Second = time.Since(start).Seconds()
				s.Samples = append(s.Samples, m)
				s.Memory, s.LogBytes, s.Lag = max(s.Memory, m.Memory), max(s.LogBytes, m.LogBytes), max(s.Lag, m.Lag)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	})
	slots := make(chan struct{}, loadWaiting)
	gap := time.Duration(float64(time.Second) * loadBatch / float64(rate))
	inTime := 0
	for i := 0; ; i++ {
		due := start.Add(time.Duration(i) * gap)
		if due.Sub(start) >= length || time.Since(start) > 2*length {
			break
		}
		time.Sleep(time.Until(due))
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			resp, err := l.client.Post(l.primary+"/ingest", "", bytes.NewReader(l.bodies[i%len(l.bodies)]))
			ok := err == nil && resp.StatusCode == 200
			if err == nil {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			mu.Lock()
			defer mu.Unlock()
			if !ok {
				s.Failed++
				return
			}
			acks = append(acks, time.Since(due))
			s.Acked += loadBatch
			if time.Since(start) <= length+time.Second {
				inTime += loadBatch
			}
		})
	}
	wg.Wait()
	s.Seconds = time.Since(start).Seconds()
	cancel()
	side.Wait()
	if len(acks) == 0 || len(queries) == 0 {
		return s, fmt.Errorf("at %d lines a second nothing was answered", rate)
	}
	s.Rate = float64(s.Acked) / s.Seconds
	s.Kept = s.Failed == 0 && float64(inTime) >= 0.95*float64(rate)*length.Seconds()
	s.Ack, s.Query = summarise(acks), summarise(queries)
	s.Ack.AllMS, s.Query.AllMS = nil, nil // too many to keep
	l.sent += s.Acked
	return s, nil
}

// look reads the state of both servers.
func (l *loadTest) look() (m moment, err error) {
	var a, b engine.Stats
	if err := l.get(l.replica+"/status", &b); err != nil {
		return m, err
	}
	if err := l.get(l.primary+"/status", &a); err != nil {
		return m, err
	}
	m.Segments = a.Segments
	if a.LastSeq > b.LastSeq {
		m.Lag = a.LastSeq - b.LastSeq
	}
	filepath.WalkDir(filepath.Join(l.dir, "wal"), func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if i, err := d.Info(); err == nil {
				m.LogBytes += i.Size()
			}
		}
		return nil
	})
	if runtime.GOOS == "linux" {
		b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", l.pid))
		for line := range strings.Lines(string(b)) {
			if f := strings.Fields(line); len(f) > 1 && f[0] == "VmRSS:" {
				kb, _ := strconv.ParseInt(f[1], 10, 64)
				m.Memory = kb << 10
			}
		}
	}
	return m, nil
}

// caughtUp waits until the replica has everything.
func (l *loadTest) caughtUp(limit time.Duration) error {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if m, err := l.look(); err == nil && m.Lag == 0 {
			return nil
		}
	}
	return fmt.Errorf("the replica did not catch up within %v", limit)
}

func (l *loadTest) up(base string) error {
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if resp, err := l.client.Get(base + "/health"); err == nil {
			resp.Body.Close()
			return nil
		}
	}
	return fmt.Errorf("%s did not come up", base)
}

func (l *loadTest) get(u string, v any) error {
	resp, err := l.client.Get(u)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: %s", u, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}
