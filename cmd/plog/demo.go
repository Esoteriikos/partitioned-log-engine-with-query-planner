package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

func freePort() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer ln.Close()
	return ln.Addr().String(), nil
}

// child is another plog process on this machine.
type child struct {
	cmd *exec.Cmd
	url string
}

func startChild(env []string, args ...string) (*child, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	addr, err := freePort()
	if err != nil {
		return nil, err
	}
	c := &child{cmd: exec.Command(exe, append(args, "--addr", addr)...), url: "http://" + addr}
	c.cmd.Env = append(os.Environ(), env...)
	c.cmd.Stderr = os.Stderr
	if err := c.cmd.Start(); err != nil {
		return nil, err
	}
	if err := waitFor(30*time.Second, func() bool { return httpOK(c.url + "/health") }); err != nil {
		c.kill()
		return nil, fmt.Errorf("%s did not start: %w", args[0], err)
	}
	return c, nil
}

func (c *child) kill() {
	if c != nil {
		c.cmd.Process.Kill()
		c.cmd.Wait()
	}
}

func httpOK(url string) bool {
	resp, err := http.Get(url)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == 200
}

func waitFor(limit time.Duration, ok func() bool) error {
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return nil
		}
	}
	return errors.New("timed out")
}

// cmdDemo runs the whole path on generated lines: ingest, query, plan,
// replica, crash, snapshot, restore.
func cmdDemo(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	n := fs.Int("n", 200000, "lines to generate")
	keep := fs.String("dir", "", "keep the data here; a temporary directory if empty")
	if err := fs.Parse(args); err != nil {
		return err
	}
	dir := *keep
	if dir == "" {
		tmp, err := os.MkdirTemp("", "plog-demo-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		dir = tmp
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	step := func(format string, a ...any) { fmt.Fprintf(w, "\n== "+format+"\n", a...) }
	first, second := filepath.Join(dir, "first.jsonl"), filepath.Join(dir, "second.jsonl")
	primaryDir, replicaDir := filepath.Join(dir, "primary"), filepath.Join(dir, "replica")

	step("generate log lines")
	if err := run([]string{"gen", "-n", fmt.Sprint(*n), "--out", first}, w); err != nil {
		return err
	}
	if err := run([]string{"gen", "-n", fmt.Sprint(*n / 4), "--out", second, "--seed", "2", "--start", "2026-12-26T00:00:00Z", "--span", "6h"}, w); err != nil {
		return err
	}

	s3env, s3why := demoS3()
	step("start a primary and a replica, two processes")
	primary, err := startChild(s3env, "serve", "--dir", primaryDir)
	if err != nil {
		return err
	}
	defer func() { primary.kill() }()
	replicaArgs := []string{"replica", "--dir", replicaDir, "--primary", primary.url}
	replica, err := startChild(nil, replicaArgs...)
	if err != nil {
		return err
	}
	defer func() { replica.kill() }()
	fmt.Fprintf(w, "primary %s, replica %s\n", primary.url, replica.url)

	step("ingest with an fsync before every acknowledgement")
	if err := run([]string{"ingest", "--addr", primary.url, "--quiet", first}, w); err != nil {
		return err
	}
	if err := run([]string{"seal", "--addr", primary.url}, io.Discard); err != nil {
		return err
	}

	q := `service = "api" AND status >= 500 AND msg CONTAINS "timeout" AND ts < "2026-12-25T03:00:00Z"`
	step("query: %s", q)
	if err := run([]string{"query", "--addr", primary.url, "-q", q, "--limit", "2"}, w); err != nil {
		return err
	}
	fmt.Fprintln(w, "the same count from the indexes, then from reading every block of every partition:")
	if err := run([]string{"query", "--addr", primary.url, "-q", q, "--limit", "0"}, w); err != nil {
		return err
	}
	if err := run([]string{"query", "--addr", primary.url, "-q", q, "--limit", "0", "--no-pushdown"}, w); err != nil {
		return err
	}

	q = `service IN ("api", "web") AND latency_ms > 800 AND ts >= "2026-12-25T22:00:00Z"`
	step("explain: %s", q)
	if err := run([]string{"explain", "--addr", primary.url, "-q", q}, w); err != nil {
		return err
	}

	step("stop the replica, ingest more, start it again")
	replica.kill()
	if err := run([]string{"ingest", "--addr", primary.url, "--quiet", second}, w); err != nil {
		return err
	}
	if replica, err = startChild(nil, replicaArgs...); err != nil {
		return err
	}
	t := time.Now()
	if err := waitFor(60*time.Second, func() bool { return httpOK(replica.url + "/ready") }); err != nil {
		return fmt.Errorf("replica did not catch up: %w", err)
	}
	fmt.Fprintf(w, "ready again after %s: ", time.Since(t).Round(time.Millisecond))
	if err := getText(replica.url+"/ready", w); err != nil {
		return err
	}

	step("kill the primary, start it again, count the lines")
	primary.kill()
	if primary, err = startChild(s3env, "serve", "--dir", primaryDir); err != nil {
		return err
	}
	if err := run([]string{"query", "--addr", primary.url, "--limit", "0"}, w); err != nil {
		return err
	}

	step("snapshot to object storage and restore")
	if s3env == nil {
		fmt.Fprintf(w, "skipped, no object storage: %s\nstart it with: docker compose up -d\n", s3why)
		return nil
	}
	if err := run([]string{"snapshot", "--addr", primary.url}, w); err != nil {
		return err
	}
	for _, kv := range s3env {
		k, v, _ := strings.Cut(kv, "=")
		os.Setenv(k, v)
	}
	restored := filepath.Join(dir, "restored")
	if err := run([]string{"restore", "--dir", restored}, w); err != nil {
		return err
	}
	return run([]string{"query", "--dir", restored, "--limit", "0"}, w)
}

// demoS3 returns the PLOG_S3_* settings for the demo: the ones in the
// environment, or the MinIO from docker-compose.yml. It returns nil and a
// reason if neither answers.
func demoS3() ([]string, string) {
	env := []string{"PLOG_S3_PREFIX=demo"}
	if os.Getenv("PLOG_S3_ENDPOINT") == "" {
		env = append(env, "PLOG_S3_ENDPOINT=http://127.0.0.1:19000", "PLOG_S3_ACCESS_KEY=plogtest", "PLOG_S3_SECRET_KEY=plogtest-secret")
	}
	old := map[string]string{}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		old[k] = os.Getenv(k)
		os.Setenv(k, v)
	}
	defer func() {
		for k, v := range old {
			if v == "" {
				os.Unsetenv(k)
			} else {
				os.Setenv(k, v)
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := s3FromEnv(ctx); err != nil {
		return nil, err.Error()
	}
	return env, ""
}
