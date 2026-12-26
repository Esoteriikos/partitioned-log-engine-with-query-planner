// Package api is the HTTP front of the engine.
//
//	POST /ingest            body: one JSON object per line
//	GET  /query?q=&limit=   JSON: count, lines, stats
//	GET  /explain?q=        text plan
//	GET  /status            engine counters
//	GET  /health            200 when up
//	GET  /ready             200 when caught up (replica) or always (primary)
//	GET  /wal?from=&max=    WAL records in the on-disk format, for replicas
//	POST /seal              seal every active segment
//	POST /snapshot          copy every sealed segment to object storage
package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// Server serves one engine.
type Server struct {
	E     *engine.Engine
	Ready func() (bool, string) // nil means always ready
	// ReadOnly refuses writes, for a replica.
	ReadOnly bool
	// Snapshot takes a snapshot and returns its description; nil if there is
	// nowhere to put one.
	Snapshot func(context.Context) (any, error)
	mux      *http.ServeMux
}

// New builds the handler.
func New(e *engine.Engine) *Server {
	s := &Server{E: e, mux: http.NewServeMux()}
	s.mux.HandleFunc("POST /ingest", s.ingest)
	s.mux.HandleFunc("GET /query", s.query)
	s.mux.HandleFunc("GET /explain", s.explain)
	s.mux.HandleFunc("GET /status", s.status)
	s.mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	s.mux.HandleFunc("GET /ready", s.ready)
	s.mux.HandleFunc("GET /wal", s.walStream)
	s.mux.HandleFunc("POST /seal", s.seal)
	s.mux.HandleFunc("POST /snapshot", s.snapshot)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false) // return log lines as they were written
	enc.Encode(v)
}

func (s *Server) ingest(w http.ResponseWriter, r *http.Request) {
	if s.ReadOnly {
		writeJSON(w, 403, map[string]string{"error": "this is a replica; write to the primary"})
		return
	}
	sc := bufio.NewScanner(r.Body)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	var batch [][]byte
	var total engine.IngestResult
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		res, err := s.E.Ingest(batch)
		total.Accepted += res.Accepted
		total.Rejected += res.Rejected
		total.LastSeq = res.LastSeq
		if len(total.Errors) < 5 {
			total.Errors = append(total.Errors, res.Errors...)
		}
		batch = batch[:0]
		return err
	}
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		batch = append(batch, append([]byte(nil), line...))
		if len(batch) >= 5000 {
			if err := flush(); err != nil {
				writeJSON(w, 500, map[string]string{"error": err.Error()})
				return
			}
		}
	}
	if err := sc.Err(); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	if err := flush(); err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, total)
}

// QueryResponse is the JSON shape of /query.
type QueryResponse struct {
	Count   int               `json:"count"`
	Lines   []json.RawMessage `json:"lines"`
	Stats   engine.ScanStats  `json:"stats"`
	Elapsed string            `json:"elapsed"`
}

func (s *Server) query(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	limit := 100
	if l := r.URL.Query().Get("limit"); l != "" {
		var err error
		if limit, err = strconv.Atoi(l); err != nil || limit < 0 {
			writeJSON(w, 400, map[string]string{"error": "limit must be a number, 0 or higher"})
			return
		}
	}
	res, err := s.E.Query(q, engine.QueryOptions{Limit: limit, NoPushdown: r.URL.Query().Get("pushdown") == "off"})
	if err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	out := QueryResponse{Count: res.Count, Stats: res.Stats, Elapsed: res.Elapsed.String(), Lines: make([]json.RawMessage, 0, len(res.Lines))}
	for _, l := range res.Lines {
		out.Lines = append(out.Lines, json.RawMessage(l))
	}
	writeJSON(w, 200, out)
}

func (s *Server) explain(w http.ResponseWriter, r *http.Request) {
	plan, err := s.E.Explain(r.URL.Query().Get("q"), engine.QueryOptions{NoPushdown: r.URL.Query().Get("pushdown") == "off"})
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprint(w, plan)
}

func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, s.E.Stats())
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if s.Ready == nil {
		writeJSON(w, 200, map[string]any{"ready": true})
		return
	}
	ok, why := s.Ready()
	code := 200
	if !ok {
		code = 503
	}
	writeJSON(w, code, map[string]any{"ready": ok, "detail": why})
}

func (s *Server) seal(w http.ResponseWriter, r *http.Request) {
	n, err := s.E.Seal()
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]any{"sealed": n, "stats": s.E.Stats()})
}

func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) {
	if s.Snapshot == nil {
		writeJSON(w, 400, map[string]string{"error": "this server takes no snapshots"})
		return
	}
	ix, err := s.Snapshot(r.Context())
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, ix)
}

// Headers on /wal responses.
const (
	HeaderLastSeq = "X-Last-Seq"
	HeaderStoreID = "X-Store-Id"
)

func (s *Server) walStream(w http.ResponseWriter, r *http.Request) {
	from, err := strconv.ParseUint(r.URL.Query().Get("from"), 10, 64)
	if err != nil || from == 0 {
		http.Error(w, "from must be a sequence number, 1 or higher", 400)
		return
	}
	limit := 10000
	if m := r.URL.Query().Get("max"); m != "" {
		if limit, err = strconv.Atoi(m); err != nil || limit < 1 || limit > 100000 {
			http.Error(w, "max must be between 1 and 100000", 400)
			return
		}
	}
	wl := s.E.WAL()
	w.Header().Set(HeaderStoreID, s.E.StoreID())
	w.Header().Set(HeaderLastSeq, strconv.FormatUint(wl.LastSeq(), 10))
	// Collected before sending, so an error can still change the status.
	var buf []byte
	_, err = wl.Read(from, limit, func(rec wal.Record) error {
		buf = wal.EncodeRecord(buf, rec)
		return nil
	})
	if errors.Is(err, wal.ErrSeqGone) {
		http.Error(w, fmt.Sprintf("sequence %d is no longer in the log, which starts at %d", from, wl.OldestSeq()), http.StatusGone)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(buf)
}

// ListenAndServe starts serving on addr and returns once it is listening.
func (s *Server) ListenAndServe(addr string) (*http.Server, error) {
	srv := &http.Server{Addr: addr, Handler: s, ReadHeaderTimeout: 10 * time.Second}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go srv.Serve(ln)
	return srv, nil
}
