// Package engine ties the WAL, partitions, segments and planner together.
package engine

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/parallel"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/segment"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// Config configures an Engine.
type Config struct {
	Dir           string
	TSField       string        // default "ts"
	KeyField      string        // default "service"
	PartitionSpan time.Duration // time covered by one partition, in whole hours; default 1h
	FsyncPolicy   wal.Policy    // default always
	FsyncInterval time.Duration // for SyncInterval
	SegmentBytes  int64         // seal the active segment past this many bytes (compressed blocks + open rows); default 32 MiB
	ActiveBytes   int64         // seal the oldest active segments once all of them together pass this; default 64 MiB
	BlockRows     int           // rows per block; default 8192
	WALFileBytes  int64         // start a new WAL file past this many bytes; default 64 MiB
	WALRetain     int           // WAL files kept beyond what sealed segments cover; default 4
	FS            vfs.FS        // where files live; default the operating system's
	Without       index.Set     // kinds of index not to build (for measuring what each is worth)
}

func (c Config) withDefaults() Config {
	if c.FS == nil {
		c.FS = vfs.OS
	}
	if c.TSField == "" {
		c.TSField = "ts"
	}
	if c.KeyField == "" {
		c.KeyField = "service"
	}
	c.PartitionSpan = max(c.PartitionSpan.Truncate(time.Hour), time.Hour)
	if c.SegmentBytes <= 0 {
		c.SegmentBytes = 32 << 20
	}
	if c.ActiveBytes <= 0 {
		c.ActiveBytes = 64 << 20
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
	from, to  int64 // first and last millisecond of the period
	dir       string
	active    *segment.Builder
	sealing   []*segment.Builder // finished and waiting for their file, still queryable
	sealed    []*sealedSeg
	nextID    int
	dirSafe   bool // dir exists and its name is durable
}

type sealedSeg struct {
	entry  SegmentEntry
	reader *segment.Reader
}

// Engine is one log store.
type Engine struct {
	cfg Config
	wal *wal.WAL

	lock *os.File // held for as long as the directory is open

	// ingestMu makes sequence order and row order the same: it is held from
	// taking a sequence number until the row is in its active segment. Lock
	// order is sealMu or ingestMu first, then mu.
	ingestMu sync.Mutex
	sealMu   sync.Mutex // serialises seals and manifest writes

	sealWake chan struct{} // there may be something to seal
	sealQuit chan struct{}
	sealDone chan struct{} // sealLoop has ended; nil if it never ran
	sealed   *sync.Cond    // on mu: a seal has ended, or the engine closed

	mu       sync.RWMutex
	parts    map[string]*partition
	order    []*partition // the same, sorted by key and period
	manifest Manifest
	added    uint64 // last sequence whose row is in a segment
	storeID  string

	closed  bool
	sealErr error // why the last seal failed, nil if it did not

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
	e := &Engine{cfg: cfg, parts: map[string]*partition{}, sealWake: make(chan struct{}, 1), sealQuit: make(chan struct{})}
	e.sealed = sync.NewCond(&e.mu)
	if cfg.FS == vfs.OS {
		if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
			return nil, err
		}
		if err := vfs.OS.SyncDir(filepath.Dir(cfg.Dir)); err != nil {
			return nil, err
		}
		lock, err := lockDir(cfg.Dir)
		if err != nil {
			return nil, fmt.Errorf("engine: %s is in use by another process (query a running server with --addr): %w", cfg.Dir, err)
		}
		e.lock = lock
	}
	if err := e.recover(); err != nil {
		e.Close()
		return nil, err
	}
	e.sealDone = make(chan struct{})
	go e.sealLoop()
	e.wakeSealer() // the log may hold more than the limits allow
	return e, nil
}

func (e *Engine) recover() error {
	if err := e.loadStoreID(); err != nil {
		return err
	}
	if err := e.loadManifest(); err != nil {
		return err
	}
	// Both files may have been renamed into place just before a crash.
	if err := e.cfg.FS.SyncDir(e.cfg.Dir); err != nil {
		return err
	}
	next := e.manifest.SealedThrough + 1
	for _, s := range e.manifest.Segments {
		next = max(next, s.MaxSeq+1)
	}
	cfg := e.cfg
	w, err := wal.Open(wal.Options{FS: cfg.FS, Dir: filepath.Join(cfg.Dir, "wal"), Policy: cfg.FsyncPolicy, Interval: cfg.FsyncInterval, NextSeq: next, FileBytes: cfg.WALFileBytes})
	if err != nil {
		return err
	}
	e.wal = w
	e.added = w.LastSeq()
	return e.replayWAL()
}

// Config returns the effective configuration.
func (e *Engine) Config() Config { return e.cfg }

// WAL exposes the log for replication.
func (e *Engine) WAL() *wal.WAL { return e.wal }

func (e *Engine) partitionID(key, hour string) string { return key + "/" + hour }

func (e *Engine) loadManifest() error {
	data, err := vfs.ReadFile(e.cfg.FS, filepath.Join(e.cfg.Dir, "MANIFEST.json"))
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
		r, err := segment.OpenFS(e.cfg.FS, filepath.Join(e.cfg.Dir, filepath.FromSlash(se.Path)))
		if err != nil {
			// Its rows may be gone from the WAL already, so carrying on
			// would serve answers with rows silently missing.
			return fmt.Errorf("manifest lists %s: %w", se.Path, err)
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
		p = &partition{key: key, hour: hour, dir: filepath.Join(e.cfg.Dir, "segments", dirName(key), hour), nextID: 1}
		p.from, p.to = periodRange(hour)
		e.parts[id] = p
		i, _ := slices.BinarySearchFunc(e.order, p, func(a, b *partition) int {
			return cmp.Or(cmp.Compare(a.key, b.key), cmp.Compare(a.hour, b.hour))
		})
		e.order = slices.Insert(e.order, i, p)
	}
	return p
}

// dirName turns a partition key into a directory name. The hash keeps apart
// keys that look alike to the file system: "a/b" and "a_b" after replacing
// characters, "API" and "api" on Windows and macOS.
func dirName(key string) string {
	var b strings.Builder
	for _, r := range key {
		if b.Len() >= 48 {
			break
		}
		if r < 128 && (r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return fmt.Sprintf("%s-%08x", b.String(), uint32(index.Hash64(key)))
}

func (e *Engine) replayWAL() error {
	from := e.manifest.SealedThrough + 1
	if e.wal.OldestSeq() > from {
		// the WAL was pruned past the manifest: cannot happen through this
		// code, but say so instead of silently losing the tail
		return fmt.Errorf("engine: WAL starts at %d but manifest sealed through %d", e.wal.OldestSeq(), e.manifest.SealedThrough)
	}
	// A partition takes rows in sequence order, so each sealed segment holds
	// every row of its partition between its first and last sequence.
	return e.wal.Replay(from, func(rec wal.Record) error {
		row, err := segment.ParseLine(rec.Line, segment.ParseOptions{TSField: e.cfg.TSField, KeyField: e.cfg.KeyField, Now: func() time.Time { return time.UnixMilli(rec.TS) }})
		if err != nil {
			return fmt.Errorf("engine: WAL record %d: %w", rec.Seq, err)
		}
		p := e.part(row.Key, periodOf(row.TS, e.cfg.PartitionSpan))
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

// ErrGap means replicated records do not follow the ones already here.
var ErrGap = errors.New("engine: replicated records leave a gap")

// Apply stores records that already have sequence numbers, as a replica
// does. They must continue exactly where this engine stops.
func (e *Engine) Apply(recs []wal.Record) error {
	if len(recs) == 0 {
		return nil
	}
	e.mu.RLock()
	next := e.added + 1
	e.mu.RUnlock()
	for i, rec := range recs {
		if rec.Seq != next+uint64(i) {
			return fmt.Errorf("%w: want sequence %d, got %d", ErrGap, next+uint64(i), rec.Seq)
		}
	}
	// The primary parses on as many cores as it has writers. One core here
	// would not keep up with it.
	const chunk = 1000
	rows := make([]segment.Row, len(recs))
	err := parallel.Each((len(recs)+chunk-1)/chunk, runtime.GOMAXPROCS(0), func(c int) error {
		for i := c * chunk; i < min((c+1)*chunk, len(recs)); i++ {
			row, err := segment.ParseLine(recs[i].Line, segment.ParseOptions{TSField: e.cfg.TSField, KeyField: e.cfg.KeyField, Now: func() time.Time { return time.UnixMilli(recs[i].TS) }})
			if err != nil {
				return fmt.Errorf("engine: replicated record %d: %w", recs[i].Seq, err)
			}
			rows[i] = row
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, err := e.store(recs, rows); err != nil {
		return err
	}
	e.makeRoom()
	return nil
}

// AppliedSeq is the last sequence this engine holds.
func (e *Engine) AppliedSeq() uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.added
}

// addRow appends to a partition's active builder. Caller holds mu.
func (e *Engine) addRow(p *partition, row segment.Row, seq uint64) {
	if p.active == nil {
		p.active = segment.NewBuilder(segment.Options{FS: e.cfg.FS, Key: p.key, Hour: p.hour, TSField: e.cfg.TSField, BlockRows: e.cfg.BlockRows, Without: e.cfg.Without})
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
		recs = append(recs, wal.Record{TS: row.TS, Key: row.Key, Line: row.Raw})
	}
	if len(rows) == 0 {
		return res, nil
	}
	last, err := e.store(recs, rows)
	if err != nil {
		return res, err
	}
	res.Accepted = len(rows)
	res.LastSeq = last
	e.mu.Lock()
	e.rejected += int64(res.Rejected)
	e.mu.Unlock()
	e.makeRoom()
	return res, nil
}

func (e *Engine) wakeSealer() {
	select {
	case e.sealWake <- struct{}{}:
	default: // it has yet to look, and will see this too
	}
}

// makeRoom has the sealer look at what was just added, and waits while there
// is twice as much unsealed as there should be. Without the wait, writers
// faster than the disk would fill the memory.
func (e *Engine) makeRoom() {
	e.wakeSealer()
	e.mu.Lock()
	defer e.mu.Unlock()
	for !e.closed && e.sealErr == nil && e.unsealedLocked() > 2*e.cfg.ActiveBytes {
		e.sealed.Wait()
	}
}

// unsealedLocked is the size of all rows that are in no segment file yet.
func (e *Engine) unsealedLocked() (n int64) {
	for _, p := range e.parts {
		if p.active != nil {
			n += p.active.Bytes()
		}
		for _, b := range p.sealing {
			n += b.Bytes()
		}
	}
	return n
}

// sealLoop seals whatever grows past the limits. Only this loop does so, and
// it decides anew before each seal: writers that each sealed what they had
// found full would, by their turn, seal segments that had only just begun.
func (e *Engine) sealLoop() {
	defer close(e.sealDone)
	for {
		select {
		case <-e.sealQuit:
			return
		case <-e.sealWake:
		}
		for e.sealFull() {
		}
	}
}

// sealFull seals the partitions past a limit and reports whether it is worth
// looking again.
func (e *Engine) sealFull() bool {
	select {
	case <-e.sealQuit:
		return false
	default:
	}
	e.sealMu.Lock()
	defer e.sealMu.Unlock()
	pinned := e.wal.KeptFrom(e.cfg.WALRetain)
	e.mu.RLock()
	full := e.fullLocked(pinned)
	e.mu.RUnlock()
	if len(full) == 0 {
		return false
	}
	err := e.seal(full)
	if err != nil {
		// The lines are durable in the WAL and still served from memory, so
		// their writers' acknowledgements stand. The next line retries.
		fmt.Fprintf(os.Stderr, "engine: seal: %v\n", err)
	}
	e.mu.Lock()
	e.sealErr = err
	e.sealed.Broadcast()
	e.mu.Unlock()
	return err == nil
}

// store logs the records, adds the rows to their active segments, and
// returns once the log is durable. Queries can see a row slightly before its
// writer is told it is safe.
func (e *Engine) store(recs []wal.Record, rows []segment.Row) (uint64, error) {
	e.ingestMu.Lock()
	seqs, err := e.wal.Enqueue(recs)
	if err != nil {
		e.ingestMu.Unlock()
		return 0, err
	}
	last := seqs[len(seqs)-1]
	e.mu.Lock()
	for i, row := range rows {
		e.addRow(e.part(row.Key, periodOf(row.TS, e.cfg.PartitionSpan)), row, seqs[i])
		e.bytesIn += int64(len(row.Raw))
	}
	e.ingested += int64(len(rows))
	e.added = last
	e.mu.Unlock()
	e.ingestMu.Unlock()
	return last, e.wal.WaitDurable(last)
}

// fullLocked lists the partitions to seal:
//
//   - any past the segment size, or left over from a seal that failed;
//   - any with a row older than pinned, the first sequence the log needs to
//     keep, because that row alone would keep every log file after it;
//   - when all active segments together hold too much, those with the oldest
//     rows until half of the limit is free.
//
// Caller holds mu.
func (e *Engine) fullLocked(pinned uint64) []*partition {
	var full, rest []*partition
	var total int64
	for _, p := range e.parts {
		if len(p.sealing) > 0 {
			full = append(full, p)
			continue
		}
		if p.active == nil || p.active.Rows() == 0 {
			continue
		}
		if lo, _ := p.active.SeqRange(); lo < pinned || p.active.Bytes() >= e.cfg.SegmentBytes {
			full = append(full, p)
			continue
		}
		rest = append(rest, p)
		total += p.active.Bytes()
	}
	if total < e.cfg.ActiveBytes {
		return full
	}
	first := func(p *partition) uint64 { lo, _ := p.active.SeqRange(); return lo }
	sort.Slice(rest, func(i, j int) bool { return first(rest[i]) < first(rest[j]) })
	for _, p := range rest {
		if total < e.cfg.ActiveBytes/2 {
			break
		}
		total -= p.active.Bytes()
		full = append(full, p)
	}
	return full
}

// seal writes the active segments of ps, and any whose earlier seal failed,
// to segment files, then records them all in the manifest at once. A crash in
// between leaves files no manifest names; their rows are still in the WAL.
// Caller holds sealMu.
func (e *Engine) seal(ps []*partition) error {
	todo := make([][]*segment.Builder, len(ps))
	waiting := false
	e.mu.Lock()
	for i, p := range ps {
		p.finishActive()
		todo[i] = slices.Clone(p.sealing)
		waiting = waiting || len(todo[i]) > 0
	}
	e.mu.Unlock()
	if !waiting {
		return nil
	}
	// The manifest must never name a sequence the log could still lose, or
	// the number would be handed out twice after a power cut.
	if err := e.wal.Sync(); err != nil {
		return err
	}
	// Most of the time goes to waiting for the disk, so partitions overlap.
	err := parallel.Each(len(ps), sealWorkers, func(i int) error {
		for _, b := range todo[i] {
			if err := e.sealBuilder(ps[i], b); err != nil {
				return fmt.Errorf("%s/%s: %w", ps[i].key, ps[i].hour, err)
			}
		}
		return nil
	})
	// Whatever was written is recorded even if another partition failed.
	e.mu.Lock()
	e.manifest.SealedThrough = e.sealedThroughLocked()
	e.manifest.Updated = time.Now().UTC()
	snap := e.manifest
	snap.Segments = slices.Clone(e.manifest.Segments)
	e.mu.Unlock()
	if merr := WriteManifest(e.cfg.FS, e.cfg.Dir, snap); merr != nil {
		return errors.Join(err, merr)
	}
	// A file that cannot be deleted now, for example because a replica is
	// reading it on Windows, stays listed and goes at the next seal.
	e.wal.Prune(snap.SealedThrough, e.cfg.WALRetain)
	return err
}

const sealWorkers = 4

// finishActive moves the active segment to the ones waiting for their file.
// Caller holds mu.
func (p *partition) finishActive() {
	if p.active != nil && p.active.Rows() > 0 {
		p.active.Finish()
		p.sealing = append(p.sealing, p.active)
		p.active = nil
	}
}

// sealBuilder writes one finished builder. Only this function, called by one
// goroutine per partition under sealMu, changes p.nextID, p.dirSafe
// and p.sealed.
func (e *Engine) sealBuilder(p *partition, b *segment.Builder) error {
	path := filepath.Join(p.dir, fmt.Sprintf("seg-%06d.seg", p.nextID))
	if !p.dirSafe {
		if err := vfs.MkdirAll(e.cfg.FS, e.cfg.Dir, p.dir); err != nil {
			return err
		}
		p.dirSafe = true
	}
	m, err := b.Seal(path)
	if err != nil {
		return err
	}
	r, err := segment.OpenFS(e.cfg.FS, path)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(e.cfg.Dir, path)
	if err != nil {
		r.Close()
		return err
	}
	entry := SegmentEntry{Path: filepath.ToSlash(rel), Key: p.key, Hour: p.hour, Rows: m.Rows, MinSeq: m.MinSeq, MaxSeq: m.MaxSeq, Bytes: r.Size()}
	e.mu.Lock()
	defer e.mu.Unlock()
	p.nextID++
	p.sealing = slices.DeleteFunc(slices.Clone(p.sealing), func(x *segment.Builder) bool { return x == b })
	p.sealed = append(p.sealed, &sealedSeg{entry: entry, reader: r})
	e.manifest.Segments = append(e.manifest.Segments, entry)
	return nil
}

// sealedThroughLocked is the highest sequence below which every record is in
// a sealed segment: one less than the oldest unsealed record, or the last
// sequence added if nothing is unsealed. It must not use the WAL's last
// sequence, which can be ahead of the rows. Caller holds mu.
func (e *Engine) sealedThroughLocked() uint64 {
	through := e.added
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

// WriteManifest replaces the manifest in dir, atomically and durably.
func WriteManifest(fsys vfs.FS, dir string, m Manifest) error {
	data, err := json.MarshalIndent(m, "", " ")
	if err != nil {
		return err
	}
	return vfs.WriteFile(fsys, filepath.Join(dir, "MANIFEST.json"), data)
}

// Seal forces every partition's active segment to disk and returns how many
// partitions had one.
func (e *Engine) Seal() (int, error) {
	n, _, err := e.SealThrough()
	return n, err
}

// SealThrough seals everything ingested so far and returns the sequence it
// cut at. All partitions are cut at the same point, so the segments ending at
// or before it hold exactly the lines up to it, even with writers running.
func (e *Engine) SealThrough() (n int, through uint64, err error) {
	e.sealMu.Lock()
	defer e.sealMu.Unlock()
	e.ingestMu.Lock()
	e.mu.Lock()
	through = e.added
	var ps []*partition
	for _, p := range e.parts {
		p.finishActive()
		if len(p.sealing) > 0 {
			ps = append(ps, p)
		}
	}
	e.mu.Unlock()
	e.ingestMu.Unlock()
	err = e.seal(ps)
	e.mu.Lock()
	e.sealed.Broadcast()
	e.mu.Unlock()
	if err != nil {
		return 0, 0, err
	}
	return len(ps), through, nil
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
	e.sealed.Broadcast()
	e.mu.Unlock()
	close(e.sealQuit)
	if e.sealDone != nil {
		<-e.sealDone
	}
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
	if e.lock != nil {
		e.lock.Close()
	}
	return err
}
