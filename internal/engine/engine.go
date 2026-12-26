// Package engine ties the WAL, partitions, segments and planner together.
package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// Config configures an Engine.
type Config struct {
	Dir           string
	TSField       string        // default "ts"
	KeyField      string        // default "service"
	FsyncPolicy   wal.Policy    // default always
	FsyncInterval time.Duration // for SyncInterval
	SegmentBytes  int64         // seal the active segment past this many bytes (compressed blocks + open rows); default 32 MiB
	BlockRows     int           // rows per block; default 8192
	WALRetain     int           // WAL files kept beyond what sealed segments cover; default 4
	NoIndexes     bool          // build no dictionaries, blooms or zone maps (for measurement)
	ReadOnly      bool          // open without recovering or writing (snapshot of a stopped engine)
}

func (c Config) withDefaults() Config {
	if c.TSField == "" {
		c.TSField = "ts"
	}
	if c.KeyField == "" {
		c.KeyField = "service"
	}
	if c.SegmentBytes <= 0 {
		c.SegmentBytes = 32 << 20
	}
	if c.BlockRows <= 0 {
		c.BlockRows = 8192
	}
	if c.WALRetain <= 0 {
		c.WALRetain = 4
	}
	return c
}

// SegmentEntry is one sealed segment in the manifest.
type SegmentEntry struct {
	Path   string `json:"path"` // relative to Dir
	Key    string `json:"key"`
	Hour   string `json:"hour"`
	Rows   int    `json:"rows"`
	MinSeq uint64 `json:"min_seq"`
	MaxSeq uint64 `json:"max_seq"`
	Bytes  int64  `json:"bytes"`
}

// Manifest lists sealed segments. Everything with a WAL sequence above
// SealedThrough may still be in the active (unsealed) tail.
type Manifest struct {
	Segments      []SegmentEntry `json:"segments"`
	SealedThrough uint64         `json:"sealed_through"`
	Updated       time.Time      `json:"updated"`
}

type partition struct {
	key, hour string
	dir       string
	active    *segment.Builder
	sealing   []*segment.Builder // taken out for sealing, still queryable
	sealed    []*sealedSeg
	nextID    int
}

type sealedSeg struct {
	entry  SegmentEntry
	reader *segment.Reader
}

// Engine is one log store.
type Engine struct {
	cfg Config
	wal *wal.WAL

	mu       sync.RWMutex
	parts    map[string]*partition
	manifest Manifest
	sealMu   sync.Mutex // serialises seals and manifest writes

	closed bool

	// counters
	ingested  int64
	rejected  int64
	bytesIn   int64
	recovered int64
}

// Open opens or creates the store in cfg.Dir, recovering from the manifest
// and WAL.
func Open(cfg Config) (*Engine, error) {
	cfg = cfg.withDefaults()
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	e := &Engine{cfg: cfg, parts: map[string]*partition{}}
	if err := e.loadManifest(); err != nil {
		return nil, err
	}
	if cfg.ReadOnly {
		return e, nil
	}
	w, err := wal.Open(wal.Options{Dir: filepath.Join(cfg.Dir, "wal"), Policy: cfg.FsyncPolicy, Interval: cfg.FsyncInterval})
	if err != nil {
		return nil, err
	}
	e.wal = w
	if err := e.replayWAL(); err != nil {
		w.Close()
		return nil, err
	}
	return e, nil
}

// Config returns the effective configuration.
func (e *Engine) Config() Config { return e.cfg }

// WAL exposes the log for replication.
func (e *Engine) WAL() *wal.WAL { return e.wal }

func (e *Engine) partitionID(key, hour string) string { return key + "/" + hour }

func hourOf(ms int64) string {
	return time.UnixMilli(ms).UTC().Format("2006010215")
}

func (e *Engine) loadManifest() error {
	data, err := os.ReadFile(filepath.Join(e.cfg.Dir, "MANIFEST.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	for _, se := range m.Segments {
		r, err := segment.Open(filepath.Join(e.cfg.Dir, filepath.FromSlash(se.Path)))
		if err != nil {
			// A segment that fails its checks is dropped from the manifest;
			// if the WAL still holds its rows they come back on replay.
			fmt.Fprintf(os.Stderr, "engine: dropping segment %s: %v\n", se.Path, err)
			continue
		}
		p := e.part(se.Key, se.Hour)
		p.sealed = append(p.sealed, &sealedSeg{entry: se, reader: r})
		var id int
		if _, err := fmt.Sscanf(filepath.Base(se.Path), "seg-%06d.seg", &id); err == nil && id >= p.nextID {
			p.nextID = id + 1
		}
		e.manifest.Segments = append(e.manifest.Segments, se)
	}
	e.manifest.SealedThrough = m.SealedThrough
	return nil
}

// part returns (creating if needed) a partition. Caller holds mu.
func (e *Engine) part(key, hour string) *partition {
	id := e.partitionID(key, hour)
	p, ok := e.parts[id]
	if !ok {
		p = &partition{key: key, hour: hour, dir: filepath.Join(e.cfg.Dir, "segments", sanitize(key), hour), nextID: 1}
		e.parts[id] = p
	}
	return p
}

func sanitize(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r == '/' || r == '\\' || r == ':' || r == '*' || r == '?' || r == '"' || r == '<' || r == '>' || r == '|' || r < 32 {
			b.WriteByte('_')
		} else {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "_"
	}
	return b.String()
}

func (e *Engine) replayWAL() error {
	from := e.manifest.SealedThrough + 1
	if e.wal.OldestSeq() > from {
		// the WAL was pruned past the manifest: cannot happen through this
		// code, but say so instead of silently losing the tail
		return fmt.Errorf("engine: WAL starts at %d but manifest sealed through %d", e.wal.OldestSeq(), e.manifest.SealedThrough)
	}
	// sealed ranges per partition, to skip records already in a segment
	return e.wal.Replay(from, func(rec wal.Record) error {
		row, err := segment.ParseLine(rec.Line, segment.ParseOptions{TSField: e.cfg.TSField, KeyField: e.cfg.KeyField})
		if err != nil {
			return nil // was rejected at ingest too
		}
		p := e.part(row.Key, hourOf(row.TS))
		for _, s := range p.sealed {
			if rec.Seq >= s.entry.MinSeq && rec.Seq <= s.entry.MaxSeq {
				return nil
			}
		}
		e.addRow(p, row, rec.Seq)
		e.recovered++
		return nil
	})
}

// addRow appends to a partition's active builder. Caller holds mu.
func (e *Engine) addRow(p *partition, row segment.Row, seq uint64) {
	if p.active == nil {
		p.active = segment.NewBuilder(segment.Options{Key: p.key, Hour: p.hour, TSField: e.cfg.TSField, BlockRows: e.cfg.BlockRows, NoIndexes: e.cfg.NoIndexes})
	}
	p.active.Add(row, seq)
}

// IngestResult reports an Ingest call.
type IngestResult struct {
	Accepted int      `json:"accepted"`
	Rejected int      `json:"rejected"`
	LastSeq  uint64   `json:"last_seq"`
	Errors   []string `json:"errors,omitempty"`
}

// Ingest parses lines, appends them to the WAL, waits for durability per
// the fsync policy, and adds them to the active segments. Lines that are not
// JSON objects are rejected and reported, not stored.
func (e *Engine) Ingest(lines [][]byte) (IngestResult, error) {
	if e.wal == nil {
		return IngestResult{}, errors.New("engine: read-only")
	}
	var res IngestResult
	rows := make([]segment.Row, 0, len(lines))
	recs := make([]wal.Record, 0, len(lines))
	now := time.Now()
	popts := segment.ParseOptions{TSField: e.cfg.TSField, KeyField: e.cfg.KeyField, Now: func() time.Time { return now }}
	for _, l := range lines {
		row, err := segment.ParseLine(l, popts)
		if err != nil {
			res.Rejected++
			if len(res.Errors) < 5 {
				res.Errors = append(res.Errors, err.Error())
			}
			continue
		}
		rows = append(rows, row)
		recs = append(recs, wal.Record{Key: row.Key, Line: row.Raw})
	}
	if len(rows) == 0 {
		return res, nil
	}
	seqs, err := e.wal.AppendBatch(recs)
	if err != nil {
		return res, err
	}
	var toSeal []*partition
	e.mu.Lock()
	for i, row := range rows {
		p := e.part(row.Key, hourOf(row.TS))
		e.addRow(p, row, seqs[i])
		e.bytesIn += int64(len(row.Raw))
		if p.active.Bytes() >= e.cfg.SegmentBytes {
			toSeal = append(toSeal, p)
		}
	}
	e.ingested += int64(len(rows))
	e.rejected += int64(res.Rejected)
	e.mu.Unlock()
	res.Accepted = len(rows)
	res.LastSeq = seqs[len(seqs)-1]
	for _, p := range dedupe(toSeal) {
		if err := e.sealPartition(p); err != nil {
			return res, err
		}
	}
	return res, nil
}

func dedupe(ps []*partition) []*partition {
	seen := map[*partition]bool{}
	var out []*partition
	for _, p := range ps {
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}

// sealPartition writes the partition's active builder to a segment file.
func (e *Engine) sealPartition(p *partition) error {
	e.sealMu.Lock()
	defer e.sealMu.Unlock()

	e.mu.Lock()
	b := p.active
	if b == nil || b.Rows() == 0 {
		e.mu.Unlock()
		return nil
	}
	p.active = nil
	p.sealing = append(p.sealing, b)
	id := p.nextID
	p.nextID++
	e.mu.Unlock()

	name := fmt.Sprintf("seg-%06d.seg", id)
	path := filepath.Join(p.dir, name)
	m, err := b.Seal(path)
	if err != nil {
		e.mu.Lock()
		// put the rows back so they are not lost from queries; they are
		// still in the WAL either way
		p.sealing = removeBuilder(p.sealing, b)
		if p.active == nil {
			p.active = b
		}
		e.mu.Unlock()
		return err
	}
	r, err := segment.Open(path)
	if err != nil {
		return err
	}
	rel, _ := filepath.Rel(e.cfg.Dir, path)
	entry := SegmentEntry{Path: filepath.ToSlash(rel), Key: p.key, Hour: p.hour, Rows: m.Rows, MinSeq: m.MinSeq, MaxSeq: m.MaxSeq, Bytes: r.Size()}

	e.mu.Lock()
	p.sealing = removeBuilder(p.sealing, b)
	p.sealed = append(p.sealed, &sealedSeg{entry: entry, reader: r})
	e.manifest.Segments = append(e.manifest.Segments, entry)
	e.manifest.SealedThrough = e.sealedThroughLocked()
	e.manifest.Updated = time.Now().UTC()
	snap := e.manifest
	snap.Segments = append([]SegmentEntry(nil), e.manifest.Segments...)
	e.mu.Unlock()

	if err := e.writeManifest(snap); err != nil {
		return err
	}
	if _, err := e.wal.Prune(snap.SealedThrough, e.cfg.WALRetain); err != nil {
		return err
	}
	return nil
}

func removeBuilder(bs []*segment.Builder, b *segment.Builder) []*segment.Builder {
	out := bs[:0]
	for _, x := range bs {
		if x != b {
			out = append(out, x)
		}
	}
	return out
}

// sealedThroughLocked is the highest sequence below which every record is in
// a sealed segment: one less than the oldest unsealed record, or the last
// acknowledged sequence if nothing is unsealed. Caller holds mu.
func (e *Engine) sealedThroughLocked() uint64 {
	last := e.wal.LastSeq()
	through := last
	for _, p := range e.parts {
		for _, b := range append(append([]*segment.Builder(nil), p.sealing...), p.active) {
			if b == nil || b.Rows() == 0 {
				continue
			}
			lo, _ := b.SeqRange()
			if lo-1 < through {
				through = lo - 1
			}
		}
	}
	return through
}

func (e *Engine) writeManifest(m Manifest) error {
	data, err := json.MarshalIndent(m, "", " ")
	if err != nil {
		return err
	}
	path := filepath.Join(e.cfg.Dir, "MANIFEST.json")
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Seal forces every partition's active segment to disk.
func (e *Engine) Seal() (int, error) {
	e.mu.RLock()
	var ps []*partition
	for _, p := range e.parts {
		if p.active != nil && p.active.Rows() > 0 {
			ps = append(ps, p)
		}
	}
	e.mu.RUnlock()
	for _, p := range ps {
		if err := e.sealPartition(p); err != nil {
			return 0, err
		}
	}
	return len(ps), nil
}

// Stats is a summary of the store.
type Stats struct {
	LastSeq       uint64 `json:"last_seq"`
	SealedThrough uint64 `json:"sealed_through"`
	Partitions    int    `json:"partitions"`
	Segments      int    `json:"segments"`
	SealedRows    int    `json:"sealed_rows"`
	ActiveRows    int    `json:"active_rows"`
	SegmentBytes  int64  `json:"segment_bytes"`
	Ingested      int64  `json:"ingested"`
	Rejected      int64  `json:"rejected"`
	BytesIn       int64  `json:"bytes_in"`
	Recovered     int64  `json:"recovered"`
	WALTorn       int    `json:"wal_torn"`
	FsyncPolicy   string `json:"fsync_policy"`
}

// Stats returns a snapshot of counters.
func (e *Engine) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	s := Stats{Partitions: len(e.parts), SealedThrough: e.manifest.SealedThrough, Ingested: e.ingested, Rejected: e.rejected, BytesIn: e.bytesIn, Recovered: e.recovered}
	if e.wal != nil {
		s.LastSeq = e.wal.LastSeq()
		s.WALTorn = e.wal.Torn()
		s.FsyncPolicy = e.cfg.FsyncPolicy.String()
	}
	for _, p := range e.parts {
		for _, sg := range p.sealed {
			s.Segments++
			s.SealedRows += sg.entry.Rows
			s.SegmentBytes += sg.entry.Bytes
		}
		if p.active != nil {
			s.ActiveRows += p.active.Rows()
		}
		for _, b := range p.sealing {
			s.ActiveRows += b.Rows()
		}
	}
	return s
}

// Manifest returns a copy of the current manifest.
func (e *Engine) Manifest() Manifest {
	e.mu.RLock()
	defer e.mu.RUnlock()
	m := e.manifest
	m.Segments = append([]SegmentEntry(nil), e.manifest.Segments...)
	sort.Slice(m.Segments, func(i, j int) bool { return m.Segments[i].Path < m.Segments[j].Path })
	return m
}

// Dir is the data directory.
func (e *Engine) Dir() string { return e.cfg.Dir }

// Close seals nothing (the WAL holds the tail) and releases files.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	e.mu.Unlock()
	var err error
	if e.wal != nil {
		err = e.wal.Close()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, p := range e.parts {
		for _, s := range p.sealed {
			s.reader.Close()
		}
	}
	return err
}
