// Command plog is the CLI for the partitioned log engine.
//
//	plog demo                                    run every feature on generated lines
//	plog serve   --dir DATA --addr :8080         run the engine with the HTTP API
//	plog ingest  (--addr URL | --dir DATA) FILE  load JSON lines (- for stdin)
//	plog query   (--addr URL | --dir DATA) -q Q  run a filter
//	plog explain (--addr URL | --dir DATA) -q Q  show the plan
//	plog gen     -n N --out FILE                 write generated log lines
//	plog replica --primary URL --dir DATA2       follow a server and serve reads
//	plog snapshot --addr URL                     copy sealed segments to S3 (server side)
//	plog snapshots                               list snapshots
//	plog restore --dir NEWDIR                    build a data directory from a snapshot
//	plog convert --out FILE ACCESS_LOG[.gz]      Common Log Format to JSON lines
//	plog status  --addr URL                      engine counters
//	plog seal    --addr URL                      seal active segments
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/api"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/gen"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/replica"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/snapshot"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "plog:", err)
		os.Exit(1)
	}
}

var commands = map[string]func([]string, io.Writer) error{}

func init() {
	commands["serve"] = cmdServe
	commands["replica"] = cmdReplica
	commands["demo"] = cmdDemo
	commands["convert"] = cmdConvert
	commands["ingest"] = cmdIngest
	commands["snapshot"] = cmdSnapshot
	commands["snapshots"] = cmdSnapshots
	commands["restore"] = cmdRestore
	commands["query"] = cmdQuery
	commands["explain"] = cmdExplain
	commands["gen"] = cmdGen
	commands["status"] = cmdStatus
	commands["seal"] = cmdSeal
	commands["version"] = func(_ []string, w io.Writer) error { fmt.Fprintln(w, "plog 0.1.0"); return nil }
}

func run(args []string, w io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(w, usage())
		return nil
	}
	cmd, ok := commands[args[0]]
	if !ok {
		return fmt.Errorf("unknown command %q\n%s", args[0], usage())
	}
	return cmd(args[1:], w)
}

func usage() string {
	names := make([]string, 0, len(commands))
	for n := range commands {
		names = append(names, n)
	}
	return "usage: plog <command> [flags]\ncommands: " + strings.Join(sorted(names), ", ") + "\nrun plog <command> -h for flags\n"
}

func sorted(s []string) []string {
	for i := range s {
		for j := i + 1; j < len(s); j++ {
			if s[j] < s[i] {
				s[i], s[j] = s[j], s[i]
			}
		}
	}
	return s
}

// engineFlags are shared by every command that opens a data directory.
type engineFlags struct {
	dir, tsField, keyField, fsync string
	fsyncInterval, span           time.Duration
	segmentBytes                  int64
	walFileBytes                  int64
	blockRows, walRetain          int
	without                       string
}

func (f *engineFlags) bind(fs *flag.FlagSet) {
	fs.StringVar(&f.dir, "dir", "data", "data directory")
	fs.StringVar(&f.tsField, "ts-field", "ts", "field holding the timestamp")
	fs.StringVar(&f.keyField, "key-field", "service", "field used as the partition key")
	fs.DurationVar(&f.span, "partition-span", time.Hour, "time covered by one partition, in whole hours")
	fs.StringVar(&f.fsync, "fsync", "always", "fsync policy: always, interval or never")
	fs.DurationVar(&f.fsyncInterval, "fsync-interval", 50*time.Millisecond, "fsync period for the interval policy")
	fs.Int64Var(&f.segmentBytes, "segment-bytes", 32<<20, "seal the active segment past this size")
	fs.IntVar(&f.blockRows, "block-rows", 8192, "rows per block")
	fs.Int64Var(&f.walFileBytes, "wal-file-bytes", 64<<20, "start a new WAL file past this size")
	fs.IntVar(&f.walRetain, "wal-retain", 4, "WAL files kept beyond the sealed point, for replicas")
	fs.StringVar(&f.without, "without", "", "kinds of index not to build: bitmap, bloom, zone or all (for measuring what each is worth)")
}

func (f *engineFlags) config() (engine.Config, error) {
	pol, err := wal.ParsePolicy(f.fsync)
	if err != nil {
		return engine.Config{}, err
	}
	without, err := index.ParseSet(f.without)
	if err != nil {
		return engine.Config{}, err
	}
	return engine.Config{Dir: f.dir, TSField: f.tsField, KeyField: f.keyField, PartitionSpan: f.span, FsyncPolicy: pol, FsyncInterval: f.fsyncInterval,
		SegmentBytes: f.segmentBytes, BlockRows: f.blockRows, WALFileBytes: f.walFileBytes, WALRetain: f.walRetain, Without: without}, nil
}

func (f *engineFlags) open() (*engine.Engine, error) {
	cfg, err := f.config()
	if err != nil {
		return nil, err
	}
	return engine.Open(cfg)
}

func cmdServe(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	var ef engineFlags
	ef.bind(fs)
	addr := fs.String("addr", "127.0.0.1:8080", "listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	e, err := ef.open()
	if err != nil {
		return err
	}
	defer e.Close()
	st := e.Stats()
	fmt.Fprintf(w, "plog: serving %s on http://%s (fsync %s, %d segments, %d rows recovered from WAL)\n", ef.dir, *addr, st.FsyncPolicy, st.Segments, st.Recovered)
	if st.WALTorn > 0 {
		fmt.Fprintf(w, "plog: the log ended in an incomplete record; it was cut there and the cut bytes kept in %s\n", filepath.Join(ef.dir, "wal", "*.cut"))
	}
	h := api.New(e)
	h.Snapshot = func(ctx context.Context) (any, error) {
		s, prefix, err := s3FromEnv(ctx)
		if err != nil {
			return nil, err
		}
		return snapshot.Create(ctx, e, s, prefix)
	}
	srv, err := h.ListenAndServe(*addr)
	if err != nil {
		return err
	}
	return waitForSignal(srv)
}

func cmdReplica(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("replica", flag.ContinueOnError)
	var ef engineFlags
	ef.bind(fs)
	addr := fs.String("addr", "127.0.0.1:8081", "listen address")
	primary := fs.String("primary", "127.0.0.1:8080", "address of the server to follow")
	maxLag := fs.Uint64("max-lag", 0, "records behind the primary at which /ready still answers 200")
	if err := fs.Parse(args); err != nil {
		return err
	}
	e, err := ef.open()
	if err != nil {
		return err
	}
	defer e.Close()
	f := replica.New(e, replica.Options{Primary: *primary, MaxLag: *maxLag})
	h := api.New(e)
	h.ReadOnly = true
	h.Ready = f.Ready
	srv, err := h.ListenAndServe(*addr)
	if err != nil {
		return err
	}
	defer srv.Close()
	fmt.Fprintf(w, "plog: replica of %s on http://%s, resuming after sequence %d\n", *primary, *addr, e.AppliedSeq())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := f.Run(ctx); !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func waitForSignal(srv *http.Server) error {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	<-ch
	return srv.Close()
}

// target is either a running server or a data directory.
type target struct {
	addr string
	ef   engineFlags
}

func (t *target) bind(fs *flag.FlagSet) {
	fs.StringVar(&t.addr, "addr", "", "server address (http://host:port); if empty, open --dir directly")
	t.ef.bind(fs)
}

func (t *target) base() string {
	if strings.HasPrefix(t.addr, "http") {
		return strings.TrimRight(t.addr, "/")
	}
	return "http://" + t.addr
}

func openLines(path string) (io.ReadCloser, error) {
	if path == "-" {
		return io.NopCloser(os.Stdin), nil
	}
	return os.Open(path)
}

func cmdIngest(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("ingest", flag.ContinueOnError)
	var t target
	t.bind(fs)
	batch := fs.Int("batch", 5000, "lines per request or WAL batch")
	quiet := fs.Bool("quiet", false, "print only the summary line")
	if err := fs.Parse(args); err != nil {
		return err
	}
	files := fs.Args()
	if len(files) == 0 {
		return fmt.Errorf("ingest: give at least one file (or - for stdin)")
	}
	var e *engine.Engine
	if t.addr == "" {
		var err error
		if e, err = t.ef.open(); err != nil {
			return err
		}
		defer e.Close()
	}
	start := time.Now()
	var accepted, rejected int
	var bytesIn int64
	send := func(lines [][]byte) error {
		if len(lines) == 0 {
			return nil
		}
		if e != nil {
			res, err := e.Ingest(lines)
			accepted += res.Accepted
			rejected += res.Rejected
			return err
		}
		var body bytes.Buffer
		for _, l := range lines {
			body.Write(l)
			body.WriteByte('\n')
		}
		resp, err := http.Post(t.base()+"/ingest", "application/x-ndjson", &body)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		var res engine.IngestResult
		if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
			return fmt.Errorf("ingest: bad response: %v", err)
		}
		if resp.StatusCode != 200 {
			return fmt.Errorf("ingest: server returned %d", resp.StatusCode)
		}
		accepted += res.Accepted
		rejected += res.Rejected
		return nil
	}
	for _, path := range files {
		rc, err := openLines(path)
		if err != nil {
			return err
		}
		sc := bufio.NewScanner(rc)
		sc.Buffer(make([]byte, 1<<20), 16<<20)
		var lines [][]byte
		for sc.Scan() {
			line := sc.Bytes()
			if len(bytes.TrimSpace(line)) == 0 {
				continue
			}
			bytesIn += int64(len(line)) + 1
			lines = append(lines, append([]byte(nil), line...))
			if len(lines) >= *batch {
				if err := send(lines); err != nil {
					rc.Close()
					return err
				}
				lines = lines[:0]
				if !*quiet && accepted%100000 < *batch {
					fmt.Fprintf(w, "  %d lines in %.1fs\n", accepted, time.Since(start).Seconds())
				}
			}
		}
		if err := send(lines); err != nil {
			rc.Close()
			return err
		}
		rc.Close()
		if err := sc.Err(); err != nil {
			return err
		}
	}
	el := time.Since(start)
	fmt.Fprintf(w, "ingested %d lines (%d rejected), %s, in %s: %.0f lines/s, %s/s\n",
		accepted, rejected, engine.FmtBytes(bytesIn), el.Round(time.Millisecond), float64(accepted)/el.Seconds(), engine.FmtBytes(int64(float64(bytesIn)/el.Seconds())))
	return nil
}

func cmdQuery(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("query", flag.ContinueOnError)
	var t target
	t.bind(fs)
	q := fs.String("q", "*", "filter expression")
	limit := fs.Int("limit", 20, "lines to print (0: count only)")
	noPush := fs.Bool("no-pushdown", false, "read every block of every partition, using no index")
	asJSON := fs.Bool("json", false, "print the full JSON response")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if t.addr == "" {
		e, err := t.ef.open()
		if err != nil {
			return err
		}
		defer e.Close()
		res, err := e.Query(*q, engine.QueryOptions{Limit: *limit, NoPushdown: *noPush})
		if err != nil {
			return err
		}
		for _, l := range res.Lines {
			w.Write(l)
			w.Write([]byte{'\n'})
		}
		printStats(w, res.Count, res.Stats, res.Elapsed.String())
		return nil
	}
	u := fmt.Sprintf("%s/query?q=%s&limit=%d", t.base(), url.QueryEscape(*q), *limit)
	if *noPush {
		u += "&pushdown=off"
	}
	resp, err := http.Get(u)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("query: %s", strings.TrimSpace(string(body)))
	}
	if *asJSON {
		w.Write(body)
		return nil
	}
	var qr api.QueryResponse
	if err := json.Unmarshal(body, &qr); err != nil {
		return err
	}
	for _, l := range qr.Lines {
		w.Write(l)
		w.Write([]byte{'\n'})
	}
	printStats(w, qr.Count, qr.Stats, qr.Elapsed)
	return nil
}

func printStats(w io.Writer, count int, s engine.ScanStats, elapsed string) {
	fmt.Fprintf(w, "count=%d elapsed=%s segments=%d/%d skipped blocks=%d/%d skipped rows_evaluated=%d bytes_read=%s of %s\n",
		count, elapsed, s.SegmentsSkipped, s.Segments, s.BlocksSkipped, s.Blocks+s.BlocksSkipped, s.RowsEvaluated, engine.FmtBytes(s.BytesRead), engine.FmtBytes(s.BytesTotal))
}

func cmdExplain(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("explain", flag.ContinueOnError)
	var t target
	t.bind(fs)
	q := fs.String("q", "*", "filter expression")
	noPush := fs.Bool("no-pushdown", false, "plan as if there were no indexes")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if t.addr == "" {
		e, err := t.ef.open()
		if err != nil {
			return err
		}
		defer e.Close()
		plan, err := e.Explain(*q, engine.QueryOptions{NoPushdown: *noPush})
		if err != nil {
			return err
		}
		fmt.Fprint(w, plan)
		return nil
	}
	u := fmt.Sprintf("%s/explain?q=%s", t.base(), url.QueryEscape(*q))
	if *noPush {
		u += "&pushdown=off"
	}
	return getText(u, w)
}

func getText(u string, w io.Writer) error {
	resp, err := http.Get(u)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s", strings.TrimSpace(string(body)))
	}
	w.Write(body)
	return nil
}

func cmdGen(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("gen", flag.ContinueOnError)
	n := fs.Int("n", 100000, "lines to generate")
	out := fs.String("out", "-", "output file (- for stdout)")
	seed := fs.Int64("seed", 1, "random seed")
	start := fs.String("start", "2026-12-25T00:00:00Z", "first timestamp")
	span := fs.Duration("span", 24*time.Hour, "time span covered")
	services := fs.Int("services", 8, "distinct service names")
	if err := fs.Parse(args); err != nil {
		return err
	}
	st, err := time.Parse(time.RFC3339, *start)
	if err != nil {
		return err
	}
	var f *os.File
	if *out == "-" {
		f = os.Stdout
	} else {
		f, err = os.Create(*out)
		if err != nil {
			return err
		}
		defer f.Close()
	}
	bw := bufio.NewWriterSize(f, 1<<20)
	g := gen.New(*n, gen.Options{Seed: *seed, Start: st, Span: *span, Services: *services})
	var bytesOut int64
	for line := g.Next(); line != nil; line = g.Next() {
		bw.Write(line)
		bw.WriteByte('\n')
		bytesOut += int64(len(line)) + 1
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if *out != "-" {
		fmt.Fprintf(w, "wrote %d lines, %s, to %s\n", *n, engine.FmtBytes(bytesOut), *out)
	}
	return nil
}

func cmdStatus(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:8080", "server address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	t := target{addr: *addr}
	return getText(t.base()+"/status", w)
}

func cmdSeal(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("seal", flag.ContinueOnError)
	addr := fs.String("addr", "127.0.0.1:8080", "server address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	t := target{addr: *addr}
	resp, err := http.Post(t.base()+"/seal", "application/json", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	w.Write(body)
	return nil
}
