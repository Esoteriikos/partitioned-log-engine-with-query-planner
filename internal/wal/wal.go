// Package wal is an append-only write-ahead log of log lines.
//
// Each record is written as
//
//	len u32 | crc32 u32 | seq u64 | ts i64 | keylen u16 | key | line
//
// where len counts every byte after itself and crc32 (IEEE) covers every byte
// after the crc field. Files rotate at a size limit and are named by the
// sequence number of their first record, so a reader can find the file that
// holds a given sequence without opening the others.
//
// Recovery reads each file until the first record whose length or checksum
// is wrong and truncates the file there. A torn tail record was never
// acknowledged, so dropping it loses nothing the caller was promised. The cut
// bytes are kept next to the log in a .cut file. What is left is fsynced
// before anyone reads it, so nothing recovered can disappear later. A bad record in any file but
// the newest is not a torn write, and Open refuses to continue.
//
// A failed write or fsync is final: every later call returns the same error,
// because the state of the file is unknown after it.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
)

// Policy says when Append returns relative to fsync.
type Policy int

const (
	// SyncAlways fsyncs before every acknowledgement (group committed).
	SyncAlways Policy = iota
	// SyncInterval fsyncs on a timer; Append waits for the next fsync.
	SyncInterval
	// SyncNever leaves durability to the operating system.
	SyncNever
)

// ParsePolicy maps "always", "interval" and "never" to a Policy.
func ParsePolicy(s string) (Policy, error) {
	switch strings.ToLower(s) {
	case "always":
		return SyncAlways, nil
	case "interval":
		return SyncInterval, nil
	case "never":
		return SyncNever, nil
	}
	return 0, fmt.Errorf("wal: unknown fsync policy %q (want always, interval or never)", s)
}

func (p Policy) String() string {
	switch p {
	case SyncAlways:
		return "always"
	case SyncInterval:
		return "interval"
	default:
		return "never"
	}
}

// Options configures Open.
type Options struct {
	Dir       string
	Policy    Policy
	Interval  time.Duration // for SyncInterval; default 50ms
	FileBytes int64         // rotate when a file passes this size; default 64 MiB
	FS        vfs.FS        // default the operating system's
	NextSeq   uint64        // lowest sequence to hand out, when the caller knows of later records than the log
}

// Record is one appended line with its partition key.
type Record struct {
	Seq  uint64
	TS   int64 // unix milliseconds, so replay files the line under the same hour
	Key  string
	Line []byte
}

const (
	headerSize = 4 + 4 + 8 + 8 + 2
	maxRecord  = 64 << 20
	filePrefix = "wal-"
	fileSuffix = ".log"
)

// ErrSeqGone is returned by Read when the requested sequence has been pruned.
var ErrSeqGone = errors.New("wal: requested sequence is no longer on disk")

// WAL is an open write-ahead log.
type WAL struct {
	opts Options
	fs   vfs.FS

	mu        sync.Mutex
	cond      *sync.Cond
	f         vfs.File
	buf       *bufio.Writer
	size      int64
	fileFirst uint64 // first seq of current file (0 if none written yet)
	nextSeq   uint64
	written   uint64 // last seq handed to the buffer
	synced    uint64 // last seq known durable
	syncing   bool   // syncLoop is in an fsync, without mu
	closed    bool
	err       error      // first write or fsync failure; sticky
	files     []fileInfo // all files, sorted by first seq, including current

	wake  chan struct{}
	done  chan struct{}
	torn  int   // records dropped during recovery
	bytes int64 // total bytes on disk at Open
}

type fileInfo struct {
	first uint64
	path  string
	marks []mark // a record start every markEvery bytes, ascending
}

// mark lets a reader start near the sequence it wants, so a replica that
// follows the tail does not reread the file on every poll.
type mark struct {
	seq uint64
	off int64
}

const markEvery = 1 << 20

func (f *fileInfo) note(seq uint64, off int64) {
	if n := len(f.marks); n == 0 || off-f.marks[n-1].off >= markEvery {
		f.marks = append(f.marks, mark{seq, off})
	}
}

// offsetFor is a position at or before the record with sequence seq.
func (f *fileInfo) offsetFor(seq uint64) int64 {
	i := sort.Search(len(f.marks), func(i int) bool { return f.marks[i].seq > seq })
	if i == 0 {
		return 0
	}
	return f.marks[i-1].off
}

// Open opens or creates the log in opts.Dir and recovers it.
func Open(opts Options) (*WAL, error) {
	if opts.Interval <= 0 {
		opts.Interval = 50 * time.Millisecond
	}
	if opts.FileBytes <= 0 {
		opts.FileBytes = 64 << 20
	}
	if opts.FS == nil {
		opts.FS = vfs.OS
	}
	if err := vfs.MkdirAll(opts.FS, filepath.Dir(opts.Dir), opts.Dir); err != nil {
		return nil, err
	}
	w := &WAL{opts: opts, fs: opts.FS, wake: make(chan struct{}, 1), done: make(chan struct{}), nextSeq: 1}
	w.cond = sync.NewCond(&w.mu)
	if err := w.recover(); err != nil {
		return nil, err
	}
	if opts.NextSeq > w.nextSeq {
		w.nextSeq = opts.NextSeq
		w.written, w.synced = w.nextSeq-1, w.nextSeq-1
	}
	go w.syncLoop()
	return w, nil
}

func (w *WAL) listFiles() ([]fileInfo, error) {
	names, err := w.fs.ReadDir(w.opts.Dir)
	if err != nil {
		return nil, err
	}
	var files []fileInfo
	for _, name := range names {
		if !strings.HasPrefix(name, filePrefix) || !strings.HasSuffix(name, fileSuffix) {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(name, filePrefix), fileSuffix), 10, 64)
		if err != nil {
			continue
		}
		files = append(files, fileInfo{first: n, path: filepath.Join(w.opts.Dir, name)})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].first < files[j].first })
	return files, nil
}

// recover scans every file, truncates torn tails, and positions the writer
// at the end of the newest file.
func (w *WAL) recover() error {
	files, err := w.listFiles()
	if err != nil {
		return err
	}
	w.files = files
	for i, fi := range files {
		last, goodEnd, torn, err := scanFile(w.fs, &files[i])
		if err != nil {
			return err
		}
		w.torn += torn
		if torn > 0 {
			if i != len(files)-1 {
				return fmt.Errorf("wal: %s is damaged at byte %d and is not the newest file", fi.path, goodEnd)
			}
			if err := saveCut(w.fs, fi.path, goodEnd); err != nil {
				return err
			}
			if err := w.fs.Truncate(fi.path, goodEnd); err != nil {
				return fmt.Errorf("wal: truncate %s: %w", fi.path, err)
			}
		}
		w.bytes += goodEnd
		if fi.first > w.nextSeq {
			w.nextSeq = fi.first // the file may hold no complete record
		}
		if last >= w.nextSeq {
			w.nextSeq = last + 1
		}
		if i == len(files)-1 {
			f, err := w.fs.OpenFile(fi.path, os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				return err
			}
			// Records can be here without ever having been synced, if only
			// the process died. They count as durable from now on.
			if err := f.Sync(); err != nil {
				f.Close()
				return err
			}
			w.f = f
			w.size = goodEnd
			w.fileFirst = fi.first
			w.buf = bufio.NewWriterSize(f, 256<<10)
		}
	}
	w.written = w.nextSeq - 1
	w.synced = w.written
	return w.fs.SyncDir(w.opts.Dir)
}

// saveCut copies everything after off to path.cut before it is truncated.
func saveCut(fsys vfs.FS, path string, off int64) error {
	data, err := vfs.ReadFile(fsys, path)
	if err != nil {
		return err
	}
	return vfs.WriteFile(fsys, path+".cut", data[off:])
}

// scanFile returns the last good sequence, the byte offset where good records
// end, and how many bytes were torn (0 or 1 records; anything after a bad one
// is unreadable anyway).
func scanFile(fsys vfs.FS, fi *fileInfo) (last uint64, goodEnd int64, torn int, err error) {
	f, err := vfs.Open(fsys, fi.path)
	if err != nil {
		return 0, 0, 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	var off int64
	for {
		rec, n, rerr := readRecord(r)
		if rerr != nil {
			if rerr == io.EOF {
				return last, off, 0, nil
			}
			// torn or corrupt tail
			return last, off, 1, nil
		}
		fi.note(rec.Seq, off)
		last = rec.Seq
		off += int64(n)
	}
}

var errCorrupt = errors.New("wal: corrupt record")

// readRecord reads one record; io.EOF only at a clean boundary.
func readRecord(r *bufio.Reader) (Record, int, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if err == io.ErrUnexpectedEOF {
			return Record{}, 0, errCorrupt
		}
		return Record{}, 0, err
	}
	n := binary.LittleEndian.Uint32(hdr[:])
	if n < headerSize-4 || n > maxRecord {
		return Record{}, 0, errCorrupt
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return Record{}, 0, errCorrupt
	}
	crc := binary.LittleEndian.Uint32(body[0:4])
	if crc32.ChecksumIEEE(body[4:]) != crc {
		return Record{}, 0, errCorrupt
	}
	seq := binary.LittleEndian.Uint64(body[4:12])
	ts := int64(binary.LittleEndian.Uint64(body[12:20]))
	kl := int(binary.LittleEndian.Uint16(body[20:22]))
	if 22+kl > len(body) {
		return Record{}, 0, errCorrupt
	}
	key := string(body[22 : 22+kl])
	line := body[22+kl:]
	return Record{Seq: seq, TS: ts, Key: key, Line: line}, 4 + int(n), nil
}

// StreamReader decodes records written one after another with EncodeRecord,
// which is how a replica receives them.
type StreamReader struct{ r *bufio.Reader }

// NewStreamReader reads records from r.
func NewStreamReader(r io.Reader) *StreamReader {
	return &StreamReader{r: bufio.NewReaderSize(r, 1<<20)}
}

// Next returns the next record, or io.EOF at a clean end.
func (s *StreamReader) Next() (Record, error) {
	rec, _, err := readRecord(s.r)
	return rec, err
}

// EncodeRecord appends rec in the on-disk format to dst.
func EncodeRecord(dst []byte, rec Record) []byte {
	key, line := rec.Key, rec.Line
	n := headerSize - 4 + len(key) + len(line)
	start := len(dst)
	dst = append(dst, make([]byte, 4+n)...)
	b := dst[start:]
	binary.LittleEndian.PutUint32(b[0:4], uint32(n))
	binary.LittleEndian.PutUint64(b[8:16], rec.Seq)
	binary.LittleEndian.PutUint64(b[16:24], uint64(rec.TS))
	binary.LittleEndian.PutUint16(b[24:26], uint16(len(key)))
	copy(b[26:], key)
	copy(b[26+len(key):], line)
	binary.LittleEndian.PutUint32(b[4:8], crc32.ChecksumIEEE(b[8:]))
	return dst
}

// Append writes one record and returns its sequence once it is durable
// according to the policy.
func (w *WAL) Append(key string, line []byte) (uint64, error) {
	seqs, err := w.AppendBatch([]Record{{Key: key, Line: line}})
	if err != nil {
		return 0, err
	}
	return seqs[0], nil
}

// AppendBatch writes several records and waits once for all of them.
func (w *WAL) AppendBatch(recs []Record) ([]uint64, error) {
	seqs, err := w.Enqueue(recs)
	if err != nil || len(seqs) == 0 {
		return nil, err
	}
	return seqs, w.WaitDurable(seqs[len(seqs)-1])
}

// Enqueue assigns sequence numbers and hands the records to the log without
// waiting for them to be durable. Nothing may be acknowledged until
// WaitDurable has returned nil for the last sequence.
func (w *WAL) Enqueue(recs []Record) ([]uint64, error) {
	if len(recs) == 0 {
		return nil, nil
	}
	for _, r := range recs {
		if len(r.Key) > 65535 {
			return nil, errors.New("wal: key too long")
		}
		if headerSize+len(r.Key)+len(r.Line) > maxRecord {
			return nil, errors.New("wal: line too long")
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for {
		if w.closed {
			return nil, errClosed
		}
		if w.err != nil {
			return nil, w.err
		}
		if w.f != nil && w.size < w.opts.FileBytes {
			break
		}
		if w.syncing {
			w.cond.Wait() // another writer may start the new file meanwhile
			continue
		}
		if err := w.rotateLocked(); err != nil {
			return nil, w.failLocked(err)
		}
	}
	seqs := make([]uint64, len(recs))
	var scratch []byte
	for i := range recs {
		recs[i].Seq = w.nextSeq
		seqs[i] = w.nextSeq
		w.nextSeq++
		w.files[len(w.files)-1].note(recs[i].Seq, w.size)
		scratch = EncodeRecord(scratch[:0], recs[i])
		if _, err := w.buf.Write(scratch); err != nil {
			return nil, w.failLocked(err)
		}
		w.size += int64(len(scratch))
	}
	w.written = seqs[len(seqs)-1]
	switch w.opts.Policy {
	case SyncNever:
		// hand it to the operating system so a process crash keeps it
		if err := w.buf.Flush(); err != nil {
			return nil, w.failLocked(err)
		}
		w.synced = w.written
	case SyncAlways:
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	return seqs, nil
}

var errClosed = errors.New("wal: closed")

// failLocked records the first failure and wakes every waiter.
func (w *WAL) failLocked(err error) error {
	if w.err == nil {
		w.err = fmt.Errorf("wal: log failed, reopen to continue: %w", err)
	}
	w.cond.Broadcast()
	return w.err
}

// WaitDurable blocks until seq is durable under the fsync policy.
func (w *WAL) WaitDurable(seq uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.synced < seq && w.err == nil && !w.closed {
		w.cond.Wait()
	}
	if w.synced >= seq {
		return nil
	}
	if w.err != nil {
		return w.err
	}
	return errClosed
}

// idleLocked waits until syncLoop is not in an fsync. When a write to the disk
// fails, Linux tells one fsync and lets others on the same file succeed, so
// two must never overlap: the one that succeeds would vouch for lines the
// other has just learned are lost. Called with mu held, which it may release.
func (w *WAL) idleLocked() {
	for w.syncing {
		w.cond.Wait()
	}
}

// rotateLocked finishes the current file and starts a new one. Called with
// mu held and no fsync under way.
func (w *WAL) rotateLocked() error {
	if w.f != nil {
		if err := w.buf.Flush(); err != nil {
			return err
		}
		// Whatever the policy: only the newest file may end in a torn record,
		// so the one before it has to be safe first.
		if err := w.f.Sync(); err != nil {
			return err
		}
		if err := w.f.Close(); err != nil {
			return err
		}
		w.synced = w.written
		w.cond.Broadcast()
	}
	first := w.nextSeq
	path := filepath.Join(w.opts.Dir, fmt.Sprintf("%s%020d%s", filePrefix, first, fileSuffix))
	f, err := w.fs.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if err := w.fs.SyncDir(w.opts.Dir); err != nil {
		f.Close()
		return err
	}
	w.f = f
	w.buf = bufio.NewWriterSize(f, 256<<10)
	w.size = 0
	w.fileFirst = first
	w.files = append(w.files, fileInfo{first: first, path: path})
	return nil
}

func (w *WAL) syncLoop() {
	defer close(w.done)
	var ticker *time.Ticker
	var tick <-chan time.Time
	if w.opts.Policy == SyncInterval {
		ticker = time.NewTicker(w.opts.Interval)
		defer ticker.Stop()
		tick = ticker.C
	}
	for {
		select {
		case <-w.wake:
		case <-tick:
		}
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return
		}
		if w.synced == w.written || w.f == nil {
			w.mu.Unlock()
			continue
		}
		target := w.written
		if w.err != nil {
			w.mu.Unlock()
			continue
		}
		if err := w.buf.Flush(); err != nil {
			w.failLocked(err)
			w.mu.Unlock()
			continue
		}
		f := w.f
		w.syncing = true
		w.mu.Unlock()
		err := f.Sync()
		w.mu.Lock()
		w.syncing = false
		if err != nil {
			w.failLocked(err)
		} else {
			w.synced = max(w.synced, target)
		}
		w.cond.Broadcast()
		w.mu.Unlock()
	}
}

// Sync forces a flush and fsync of everything written so far.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.idleLocked()
	if w.err != nil {
		return w.err
	}
	if w.f == nil || w.closed {
		return nil
	}
	if err := w.buf.Flush(); err != nil {
		return w.failLocked(err)
	}
	if err := w.f.Sync(); err != nil {
		return w.failLocked(err)
	}
	w.synced = w.written
	w.cond.Broadcast()
	return nil
}

// LastSeq is the sequence of the newest acknowledged record (0 if none).
func (w *WAL) LastSeq() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.synced
}

// Torn reports how many torn tail records recovery dropped at Open.
func (w *WAL) Torn() int { return w.torn }

// Bytes reports the size of the log on disk at Open.
func (w *WAL) Bytes() int64 { return w.bytes }

// Close flushes, fsyncs and closes the log.
func (w *WAL) Close() error {
	w.mu.Lock()
	w.idleLocked()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	var err error
	if w.f != nil {
		if e := w.buf.Flush(); e != nil {
			err = e
		}
		if e := w.f.Sync(); e != nil && err == nil {
			err = e
		}
		if e := w.f.Close(); e != nil && err == nil {
			err = e
		}
		if err == nil && w.err == nil {
			w.synced = w.written
		}
	}
	if err == nil {
		err = w.err
	}
	w.cond.Broadcast()
	select {
	case w.wake <- struct{}{}:
	default:
	}
	w.mu.Unlock()
	<-w.done
	return err
}

// Replay calls fn for every durable record with Seq >= from, in order.
func (w *WAL) Replay(from uint64, fn func(Record) error) error {
	_, err := w.Read(from, 0, fn)
	return err
}

// Read calls fn for records with Seq >= from, at most max of them (0 = all),
// and returns how many it delivered. It returns ErrSeqGone when from is older
// than the oldest file still on disk.
func (w *WAL) Read(from uint64, max int, fn func(Record) error) (int, error) {
	w.mu.Lock()
	if w.f != nil && !w.closed {
		if err := w.buf.Flush(); err != nil {
			w.mu.Unlock()
			return 0, err
		}
	}
	files := append([]fileInfo(nil), w.files...)
	limit := w.synced
	w.mu.Unlock()
	if from == 0 {
		from = 1
	}
	if len(files) == 0 || from > limit {
		return 0, nil
	}
	if from < files[0].first {
		return 0, ErrSeqGone
	}
	// pick the first file that could contain from
	start := 0
	for i, fi := range files {
		if fi.first <= from {
			start = i
		}
	}
	n := 0
	for _, fi := range files[start:] {
		f, err := vfs.Open(w.fs, fi.path)
		if errors.Is(err, os.ErrNotExist) {
			return n, ErrSeqGone // pruned since the file list was taken
		}
		if err != nil {
			return n, err
		}
		if _, err := f.Seek(fi.offsetFor(from), io.SeekStart); err != nil {
			f.Close()
			return n, err
		}
		r := bufio.NewReaderSize(f, 1<<20)
		for {
			rec, _, err := readRecord(r)
			if err != nil {
				break // EOF or torn tail: either way this file is done
			}
			if rec.Seq > limit {
				break
			}
			if rec.Seq < from {
				continue
			}
			if err := fn(rec); err != nil {
				f.Close()
				return n, err
			}
			n++
			if max > 0 && n >= max {
				f.Close()
				return n, nil
			}
		}
		f.Close()
	}
	return n, nil
}

// KeptFrom is the first sequence in the files Prune would leave if every
// record were sealed. A row older than that and still unsealed keeps files
// that nothing else needs.
func (w *WAL) KeptFrom(retain int) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if i := len(w.files) - 1 - retain; i > 0 {
		return w.files[i].first
	}
	return 0
}

// Prune deletes files whose every record has Seq <= through, except the
// current file and the newest `retain` files before it, which stay so a
// replica that paused briefly can still catch up.
func (w *WAL) Prune(through uint64, retain int) (deleted int, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.files) <= 1 {
		return 0, nil
	}
	// a file's records are all <= through if the next file starts at <= through+1
	keep := len(w.files) - 1 - retain
	var rest []fileInfo
	for i, fi := range w.files {
		if i < keep && i+1 < len(w.files) && w.files[i+1].first <= through+1 {
			if e := w.fs.Remove(fi.path); e != nil {
				err = e
				rest = append(rest, fi)
				continue
			}
			deleted++
			continue
		}
		rest = append(rest, fi)
	}
	w.files = rest
	return deleted, err
}

// OldestSeq is the first sequence still on disk (0 if the log is empty).
func (w *WAL) OldestSeq() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.files) == 0 {
		return 0
	}
	return w.files[0].first
}
