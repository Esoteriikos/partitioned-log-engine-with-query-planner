// Command measure compares the engine with SQLite and with grep over gzip
// files on the same lines and the same questions, and writes the numbers to
// a JSON file. Every query returns all matching lines from every system, and
// a run stops if two systems disagree on how many there are.
//
//	sh scripts/fetch_access_log.sh
//	go run ./cmd/measure --data access    --out results/access.json
//	go run ./cmd/measure --data generated --out results/generated.json
//
// More studies look inside the engine: what each kind of index is worth, how
// well the planner predicts the time a query takes, and how many lines a
// second a server takes before it falls behind.
//
//	go run ./cmd/measure --study indexes --data access --out results/indexes-access.json
//	go run ./cmd/measure --study cost --out results/cost.json
//	go run ./cmd/measure --study load --out results/load.json
package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/gen"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

const (
	batchLines  = 5000   // per acknowledged write, for the engine and SQLite
	rotateLines = 100000 // per gzip file, as a log rotated by size
)

type question struct {
	Name string   `json:"name"`
	Plog string   `json:"plog"`
	SQL  string   `json:"sql"`
	Grep []string `json:"grep"` // extended regular expressions, all of which must match
}

type dataset struct {
	name, source, file string
	keyField           string
	span               time.Duration
	fields, indexes    []string
	questions          []question
}

func ms(ts string) string {
	t, err := time.Parse(time.RFC3339, ts)
	if err != nil {
		panic(err)
	}
	return strconv.FormatInt(t.UnixMilli(), 10)
}

var datasets = map[string]dataset{
	"access": {
		name: "access", file: "data/nasa.jsonl", keyField: "section", span: 24 * time.Hour,
		source:  "NASA Kennedy Space Center HTTP log, July 1995, https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html, may be freely redistributed; client addresses left out",
		fields:  []string{"ts", "section", "method", "path", "protocol", "status", "bytes"},
		indexes: []string{"section, status, ts", "status, ts", "path, ts", "bytes"},
		questions: []question{
			{"one path, one day", `path = "/ksc.html" AND ts >= "1995-07-04T00:00:00Z" AND ts < "1995-07-05T00:00:00Z"`,
				"path = '/ksc.html' AND ts >= " + ms("1995-07-04T00:00:00Z") + " AND ts < " + ms("1995-07-05T00:00:00Z"),
				[]string{`"ts":"1995-07-04T`, `"path":"/ksc\.html"`}},
			{"path never seen", `path = "/no/such/page.html"`, "path = '/no/such/page.html'", []string{`"path":"/no/such/page\.html"`}},
			{"server errors in one section", `section = "shuttle" AND status >= 500`, "section = 'shuttle' AND status >= 500", []string{`"section":"shuttle"`, `"status":5..`}},
			{"replies over 1 MB", `bytes > 1000000`, "bytes > 1000000", []string{`"bytes":(1000000[0-9]|1[0-9]{6}|[2-9][0-9]{6}|[0-9]{8,})\}`}},
			{"text in path", `path CONTAINS "apollo-13"`, "instr(path, 'apollo-13') > 0", []string{`"path":"[^"]*apollo-13`}},
			{"all successful requests", `status = 200`, "status = 200", []string{`"status":200`}},
		},
	},
	"generated": {
		name: "generated", keyField: "service", span: time.Hour,
		source:  "plog gen, seed 1, 8 services over 24 hours",
		fields:  []string{"ts", "service", "level", "status", "method", "path", "region", "latency_ms", "bytes", "user_id", "request_id", "msg"},
		indexes: []string{"service, status, ts", "level", "latency_ms", "request_id"},
		questions: []question{
			{"one request id", "", "", nil}, // filled in from the data
			{"request id never seen", `request_id = "00000000-zzzz"`, "request_id = '00000000-zzzz'", []string{`"request_id":"00000000-zzzz"`}},
			{"errors of one service, one hour", `service = "api" AND status >= 500 AND ts >= "2026-12-25T10:00:00Z" AND ts < "2026-12-25T11:00:00Z"`,
				"service = 'api' AND status >= 500 AND ts >= " + ms("2026-12-25T10:00:00Z") + " AND ts < " + ms("2026-12-25T11:00:00Z"),
				[]string{`"ts":"2026-12-25T10:`, `"service":"api"`, `"status":5..`}},
			{"latency over 900 ms", `latency_ms > 900`, "latency_ms > 900", []string{`"latency_ms":(900\.[1-9]|90[1-9]\.|9[1-9][0-9]\.|[0-9]{4,}\.)`}},
			{"text in message", `msg CONTAINS "connection reset"`, "instr(msg, 'connection reset') > 0", []string{`"msg":"[^"]*connection reset`}},
			{"all info lines", `level = "info"`, "level = 'info'", []string{`"level":"info"`}},
		},
	},
}

type timing struct {
	Runs  int     `json:"runs"`
	P50   float64 `json:"p50_ms"`
	P95   float64 `json:"p95_ms"`
	Min   float64 `json:"min_ms"`
	AllMS []int64 `json:"all_us"`
}

func summarise(d []time.Duration) timing {
	s := slices.Clone(d)
	slices.Sort(s)
	at := func(p float64) float64 { // nearest rank
		i := int(p*float64(len(s))+0.999999) - 1
		return float64(s[min(max(i, 0), len(s)-1)].Microseconds()) / 1000
	}
	t := timing{Runs: len(s), P50: at(0.5), P95: at(0.95), Min: float64(s[0].Microseconds()) / 1000}
	for _, x := range d {
		t.AllMS = append(t.AllMS, x.Microseconds())
	}
	return t
}

type answer struct {
	question
	Rows            int               `json:"rows"`
	SQLPlan         string            `json:"sqlite_plan"`
	BytesRead       int64             `json:"bytes_read"`
	BytesReadNoPush int64             `json:"bytes_read_full_scan"`
	SegmentsSkipped int               `json:"segments_skipped"`
	Partitions      int               `json:"partitions_pruned"`
	Times           map[string]timing `json:"times"`
}

type ingestRun struct {
	System  string    `json:"system"`
	Lines   int       `json:"lines"`
	Bytes   int64     `json:"bytes"`
	Seconds []float64 `json:"seconds"`
	Rate    float64   `json:"median_lines_per_second"`
}

type report struct {
	Dataset  string           `json:"dataset"`
	Source   string           `json:"source"`
	Lines    int              `json:"lines"`
	RawBytes int64            `json:"raw_bytes"`
	Commit   string           `json:"commit"`
	When     time.Time        `json:"when"`
	Machine  map[string]any   `json:"machine"`
	Notes    []string         `json:"notes"`
	Disk     map[string]int64 `json:"bytes_on_disk"`
	Segments int              `json:"segments"`
	Ingest   []ingestRun      `json:"ingest"`
	Queries  []answer         `json:"queries"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "measure:", err)
		os.Exit(1)
	}
}

func run() error {
	name := flag.String("data", "generated", "access or generated")
	lines := flag.Int("lines", 1000000, "most lines to query")
	ingestLines := flag.Int("ingest-lines", 300000, "lines per timed ingest")
	repeats := flag.Int("ingest-repeats", 3, "timed ingests per system")
	rounds := flag.Int("rounds", 20, "times each query runs on each system")
	out := flag.String("out", "", "result file")
	study := flag.String("study", "systems", "systems, indexes, cost or load")
	stepTime := flag.Duration("step", 20*time.Second, "time at each rate of the load study")
	holdRate := flag.Int("hold-rate", 60000, "lines a second at the sustained rate of the load study")
	holdTime := flag.Duration("hold", 5*time.Minute, "time at the sustained rate of the load study")
	flag.Parse()
	switch *study {
	case "indexes":
		return studyIndexes(*name, *lines, *ingestLines, *repeats, *rounds, *out)
	case "cost":
		return studyCost(*lines, *rounds, *out)
	case "load":
		return studyLoad(*holdRate, *stepTime, *holdTime, *out)
	case "systems":
	default:
		return fmt.Errorf("unknown study %q", *study)
	}
	ds, ok := datasets[*name]
	if !ok || *out == "" {
		return fmt.Errorf("give --out and --data access or --data generated")
	}
	tmp, err := os.MkdirTemp("", "plog-measure-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if ds.file == "" {
		ds.file = filepath.Join(tmp, "lines.jsonl")
		if err := generate(ds.file, *lines); err != nil {
			return err
		}
	}
	rep := report{Dataset: ds.name, Source: ds.source, Commit: commit(), When: time.Now().UTC(), Machine: machine(), Disk: map[string]int64{},
		Notes: []string{
			"Each system has read all of its data once before the timed runs.",
			"Each query returns every matching line. The engine and SQLite run in one thread inside a process; grep includes starting gzip and grep.",
			"The result of one query is freed before the next is timed.",
			"Within a round the systems take turns, so other load on the machine falls on all of them.",
			"SQLite has an index suited to every question except the text searches, and a cache that holds its whole database.",
			"SQLite rows are parsed before its ingest clock starts; the engine's ingest time includes parsing and indexing.",
			fmt.Sprintf("The engine and SQLite make every %d lines durable with an fsync, except where the system name says otherwise.", batchLines),
		}}
	var middle []byte
	if err := eachBatch(ds.file, *lines, func(b [][]byte) error {
		for _, l := range b {
			rep.RawBytes += int64(len(l)) + 1
			if rep.Lines++; rep.Lines == *lines/2 {
				middle = l
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if ds.name == "generated" {
		if err := requestID(&ds, middle); err != nil {
			return err
		}
	}
	lite, err := startSQLite()
	if err != nil {
		return err
	}
	defer lite.close()

	var sample [][]byte
	if err := eachBatch(ds.file, min(*ingestLines, *lines), func(b [][]byte) error { sample = append(sample, b...); return nil }); err != nil {
		return err
	}
	if err := timeIngest(&rep, ds, sample, *repeats, tmp, lite); err != nil {
		return err
	}

	sample = nil
	fmt.Printf("loading %d lines into each system\n", rep.Lines)
	e, err := engine.Open(config(ds, filepath.Join(tmp, "plog"), wal.SyncAlways))
	if err != nil {
		return err
	}
	defer e.Close()
	if err := eachBatch(ds.file, *lines, func(b [][]byte) error { _, err := ingestBatches(e, b); return err }); err != nil {
		return err
	}
	if _, err := e.Seal(); err != nil {
		return err
	}
	st := e.Stats()
	rep.Segments, rep.Disk["plog"] = st.Segments, st.SegmentBytes
	db := filepath.Join(tmp, "logs.db")
	r, err := lite.ask(loadRequest(ds, db, rep.Lines))
	if err != nil {
		return err
	}
	rep.Disk["sqlite"] = r.Bytes
	var files []string
	if err := eachBatch(ds.file, *lines, func(b [][]byte) error {
		f, n, err := writeGzip(filepath.Join(tmp, "gz", fmt.Sprint(len(files))), b)
		files, rep.Disk["gzip"] = append(files, f...), rep.Disk["gzip"]+n
		return err
	}); err != nil {
		return err
	}
	if r, err = lite.ask(map[string]any{"op": "open", "db": db}); err != nil {
		return err
	}
	rep.Machine["sqlite"] = r.Version

	patterns, err := patternFiles(tmp, ds.questions)
	if err != nil {
		return err
	}
	debug.FreeOSMemory()
	systems := []struct {
		name string
		ask  func(q question, a *answer) (int, time.Duration, error)
	}{
		{"plog", func(q question, a *answer) (int, time.Duration, error) { return askPlog(e, q, false, a) }},
		{"plog, full scan", func(q question, a *answer) (int, time.Duration, error) { return askPlog(e, q, true, a) }},
		{"sqlite", func(q question, a *answer) (int, time.Duration, error) {
			r, err := lite.ask(map[string]any{"op": "query", "sql": q.SQL})
			a.SQLPlan = r.Plan
			return r.Rows, time.Duration(r.Seconds * float64(time.Second)), err
		}},
		{"gzip and grep", func(q question, _ *answer) (int, time.Duration, error) { return grep(files, patterns[q.Name]) }},
	}
	times := make([]map[string][]time.Duration, len(ds.questions))
	rep.Queries = make([]answer, len(ds.questions))
	for round := -1; round < *rounds; round++ { // the first round only warms up
		for qi, q := range ds.questions {
			a := &rep.Queries[qi]
			if round < 0 {
				a.question, a.Times, a.Rows = q, map[string]timing{}, -1
				times[qi] = map[string][]time.Duration{}
			}
			for k := range systems {
				s := systems[(k+max(round, 0))%len(systems)] // rotate who goes first
				rows, took, err := s.ask(q, a)
				if err != nil {
					return fmt.Errorf("%s, %s: %w", s.name, q.Name, err)
				}
				if a.Rows < 0 {
					a.Rows = rows
				} else if a.Rows != rows {
					return fmt.Errorf("%q: %s found %d rows, another system %d", q.Name, s.name, rows, a.Rows)
				}
				if round >= 0 {
					times[qi][s.name] = append(times[qi][s.name], took)
				}
			}
		}
		fmt.Printf("round %d of %d\n", round+1, *rounds)
	}
	for qi := range rep.Queries {
		for s, d := range times[qi] {
			rep.Queries[qi].Times[s] = summarise(d)
		}
	}
	if err := writeJSON(*out, rep); err != nil {
		return err
	}
	fmt.Print(markdown(&rep))
	return nil
}

// requestID makes the first question ask for the request in line.
func requestID(ds *dataset, line []byte) error {
	var doc struct {
		ID string `json:"request_id"`
	}
	if err := json.Unmarshal(line, &doc); err != nil {
		return err
	}
	ds.questions[0] = question{"one request id", fmt.Sprintf("request_id = %q", doc.ID), fmt.Sprintf("request_id = '%s'", doc.ID), []string{fmt.Sprintf(`"request_id":"%s"`, doc.ID)}}
	return nil
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	js, err := json.MarshalIndent(v, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(js, '\n'), 0o644)
}

func config(ds dataset, dir string, p wal.Policy) engine.Config {
	return engine.Config{Dir: dir, KeyField: ds.keyField, PartitionSpan: ds.span, FsyncPolicy: p}
}

// ingest writes and seals the lines, and returns the time taken.
func ingest(e *engine.Engine, data [][]byte) (time.Duration, error) {
	start := time.Now()
	if _, err := ingestBatches(e, data); err != nil {
		return 0, err
	}
	_, err := e.Seal()
	return time.Since(start), err
}

func ingestBatches(e *engine.Engine, data [][]byte) (time.Duration, error) {
	start := time.Now()
	for b := range slices.Chunk(data, batchLines) {
		res, err := e.Ingest(b)
		if err != nil {
			return 0, err
		}
		if res.Accepted != len(b) {
			return 0, fmt.Errorf("engine took %d of %d lines", res.Accepted, len(b))
		}
	}
	return time.Since(start), nil
}

func timeIngest(rep *report, ds dataset, data [][]byte, repeats int, tmp string, lite *sqlite) error {
	var size int64
	for _, l := range data {
		size += int64(len(l)) + 1
	}
	runs := []ingestRun{{System: "plog"}, {System: "plog, no fsync"}, {System: "sqlite"}, {System: "gzip"}}
	for i := 0; i < repeats; i++ {
		for k := range runs {
			dir := filepath.Join(tmp, fmt.Sprintf("in%d-%d", k, i))
			var secs float64
			switch runs[k].System {
			case "plog", "plog, no fsync":
				p := wal.SyncAlways
				if k == 1 {
					p = wal.SyncNever
				}
				e, err := engine.Open(config(ds, dir, p))
				if err != nil {
					return err
				}
				d, err := ingest(e, data)
				e.Close()
				if err != nil {
					return err
				}
				secs = d.Seconds()
			case "sqlite":
				if err := os.MkdirAll(dir, 0o755); err != nil {
					return err
				}
				r, err := lite.ask(loadRequest(ds, filepath.Join(dir, "logs.db"), len(data)))
				if err != nil {
					return err
				}
				secs = r.Seconds
			case "gzip":
				start := time.Now()
				if _, _, err := writeGzip(dir, data); err != nil {
					return err
				}
				secs = time.Since(start).Seconds()
			}
			os.RemoveAll(dir)
			runs[k].Lines, runs[k].Bytes = len(data), size
			runs[k].Seconds = append(runs[k].Seconds, secs)
			fmt.Printf("ingest %d of %d, %s: %.0f lines/s\n", i+1, repeats, runs[k].System, float64(len(data))/secs)
		}
	}
	for k := range runs {
		s := slices.Clone(runs[k].Seconds)
		slices.Sort(s)
		runs[k].Rate = float64(len(data)) / s[len(s)/2]
	}
	rep.Ingest = runs
	return nil
}

func askPlog(e *engine.Engine, q question, full bool, a *answer) (int, time.Duration, error) {
	runtime.GC() // clear the previous result, so this query is not timed doing it
	start := time.Now()
	res, err := e.Query(q.Plog, engine.QueryOptions{Limit: 1 << 30, NoPushdown: full})
	took := time.Since(start)
	if err != nil {
		return 0, 0, err
	}
	if len(res.Lines) != res.Count {
		return 0, 0, fmt.Errorf("%d lines for a count of %d", len(res.Lines), res.Count)
	}
	if full {
		a.BytesReadNoPush = res.Stats.BytesRead
	} else {
		a.BytesRead, a.SegmentsSkipped, a.Partitions = res.Stats.BytesRead, res.Stats.SegmentsSkipped, res.Stats.PartitionsPruned
	}
	return res.Count, took, nil
}

// patternFiles writes each pattern to a file for grep -f. As arguments their
// quotes do not survive the way Windows passes a command line to grep.
func patternFiles(dir string, qs []question) (map[string][]string, error) {
	out := map[string][]string{}
	for i, q := range qs {
		for j, p := range q.Grep {
			path := filepath.Join(dir, fmt.Sprintf("pattern-%d-%d", i, j))
			if err := os.WriteFile(path, []byte(p+"\n"), 0o644); err != nil {
				return nil, err
			}
			out[q.Name] = append(out[q.Name], path)
		}
	}
	return out, nil
}

// grep runs gzip -dc files | grep -E a | grep -E b and counts the lines. The
// patterns are read from files.
func grep(files, patterns []string) (int, time.Duration, error) {
	start := time.Now()
	cmds := []*exec.Cmd{exec.Command("gzip", append([]string{"-dc"}, files...)...)}
	for _, p := range patterns {
		cmds = append(cmds, exec.Command("grep", "-E", "-f", p))
	}
	for i, c := range cmds {
		c.Env = append(os.Environ(), "LC_ALL=C") // grep is much faster on bytes
		if i > 0 {
			in, err := cmds[i-1].StdoutPipe()
			if err != nil {
				return 0, 0, err
			}
			c.Stdin = in
		}
	}
	last, err := cmds[len(cmds)-1].StdoutPipe()
	if err != nil {
		return 0, 0, err
	}
	for _, c := range cmds {
		if err := c.Start(); err != nil {
			return 0, 0, err
		}
	}
	n, buf := 0, make([]byte, 1<<20)
	for {
		k, err := last.Read(buf)
		n += bytes.Count(buf[:k], []byte{'\n'})
		if err == io.EOF {
			break
		} else if err != nil {
			return 0, 0, err
		}
	}
	for i := len(cmds) - 1; i >= 0; i-- {
		err := cmds[i].Wait()
		// grep exits with 1 when nothing matches
		if x, ok := err.(*exec.ExitError); err != nil && !(ok && i > 0 && x.ExitCode() == 1) {
			return 0, 0, fmt.Errorf("%s: %w", cmds[i].Args[0], err)
		}
	}
	return n, time.Since(start), nil
}

// writeGzip stores the lines as rotated logs of rotateLines each.
func writeGzip(dir string, data [][]byte) (files []string, size int64, err error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, 0, err
	}
	for part := range slices.Chunk(data, rotateLines) {
		path := filepath.Join(dir, fmt.Sprintf("log-%04d.gz", len(files)))
		f, err := os.Create(path)
		if err != nil {
			return nil, 0, err
		}
		z := gzip.NewWriter(f)
		for _, l := range part {
			z.Write(l)
			z.Write([]byte{'\n'})
		}
		if err := z.Close(); err != nil {
			return nil, 0, err
		}
		st, err := f.Stat()
		if err != nil {
			return nil, 0, err
		}
		size += st.Size()
		if err := f.Close(); err != nil {
			return nil, 0, err
		}
		files = append(files, path)
	}
	return files, size, nil
}

// sqlite talks to scripts/sqlite_baseline.py.
type sqlite struct {
	cmd *exec.Cmd
	in  io.WriteCloser
	out *bufio.Reader
}

type sqliteReply struct {
	Rows    int     `json:"rows"`
	Seconds float64 `json:"seconds"`
	Bytes   int64   `json:"bytes"`
	Version string  `json:"version"`
	Plan    string  `json:"plan"`
	Error   string  `json:"error"`
}

func startSQLite() (*sqlite, error) {
	py := "python3"
	if runtime.GOOS == "windows" {
		py = "python"
	}
	s := &sqlite{cmd: exec.Command(py, "scripts/sqlite_baseline.py")}
	s.cmd.Stderr = os.Stderr
	var err error
	if s.in, err = s.cmd.StdinPipe(); err != nil {
		return nil, err
	}
	out, err := s.cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	s.out = bufio.NewReader(out)
	return s, s.cmd.Start()
}

func (s *sqlite) ask(req map[string]any) (sqliteReply, error) {
	var r sqliteReply
	js, err := json.Marshal(req)
	if err != nil {
		return r, err
	}
	if _, err := s.in.Write(append(js, '\n')); err != nil {
		return r, err
	}
	line, err := s.out.ReadBytes('\n')
	if err != nil {
		return r, fmt.Errorf("sqlite: %w", err)
	}
	if err := json.Unmarshal(line, &r); err != nil {
		return r, err
	}
	if r.Error != "" {
		return r, fmt.Errorf("sqlite: %s", r.Error)
	}
	return r, nil
}

func (s *sqlite) close() {
	s.in.Close()
	s.cmd.Wait()
}

func loadRequest(ds dataset, db string, limit int) map[string]any {
	return map[string]any{"op": "load", "file": ds.file, "db": db, "fields": ds.fields, "indexes": ds.indexes, "limit": limit}
}

func generate(path string, n int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	g := gen.New(n, gen.Options{Seed: 1})
	for l := g.Next(); l != nil; l = g.Next() {
		w.Write(l)
		w.WriteByte('\n')
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return f.Close()
}

// eachBatch calls fn with up to rotateLines lines at a time.
func eachBatch(path string, limit int, fn func([][]byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	var b [][]byte
	for n := 0; n < limit && sc.Scan(); n++ {
		if b = append(b, bytes.Clone(sc.Bytes())); len(b) == rotateLines {
			if err := fn(b); err != nil {
				return err
			}
			b = nil
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	if len(b) > 0 {
		return fn(b)
	}
	return nil
}

func output(name string, args ...string) string {
	b, err := exec.Command(name, args...).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func commit() string {
	c := output("git", "rev-parse", "--short", "HEAD")
	if output("git", "status", "--porcelain", "--untracked-files=no") != "" {
		c += " with local changes"
	}
	return c
}

func machine() map[string]any {
	m := map[string]any{"os": runtime.GOOS, "arch": runtime.GOARCH, "threads": runtime.NumCPU(), "go": runtime.Version()}
	if runtime.GOOS == "windows" {
		m["cpu"] = output("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name")
		m["disk"] = output("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_DiskDrive | Select-Object -First 1).Model")
	} else {
		m["cpu"] = output("sh", "-c", "grep -m1 'model name' /proc/cpuinfo | cut -d: -f2-")
	}
	m["grep"], _, _ = strings.Cut(output("grep", "--version"), "\n")
	return m
}

func markdown(r *report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "\n%s: %d lines, %s, commit %s\n\n", r.Dataset, r.Lines, engine.FmtBytes(r.RawBytes), r.Commit)
	fmt.Fprintf(&b, "| System | Ingest, lines/s | On disk |\n|---|--:|--:|\n")
	for _, i := range r.Ingest {
		size := "same as plog"
		if n, ok := r.Disk[i.System]; ok {
			size = engine.FmtBytes(n)
		}
		fmt.Fprintf(&b, "| %s | %.0f | %s |\n", i.System, i.Rate, size)
	}
	names := []string{"plog", "plog, full scan", "sqlite", "gzip and grep"}
	fmt.Fprintf(&b, "\n| Query, p95 in ms | Rows | %s |\n|---|--:|--:|--:|--:|--:|\n", strings.Join(names, " | "))
	for _, q := range r.Queries {
		fmt.Fprintf(&b, "| %s | %d |", q.Name, q.Rows)
		for _, n := range names {
			fmt.Fprintf(&b, " %.1f |", q.Times[n].P95)
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "\n| Bytes read | With pushdown | Full scan | Share |\n|---|--:|--:|--:|\n")
	for _, q := range r.Queries {
		fmt.Fprintf(&b, "| %s | %s | %s | %.1f%% |\n", q.Name, engine.FmtBytes(q.BytesRead), engine.FmtBytes(q.BytesReadNoPush), 100*float64(q.BytesRead)/float64(max(q.BytesReadNoPush, 1)))
	}
	return b.String()
}
