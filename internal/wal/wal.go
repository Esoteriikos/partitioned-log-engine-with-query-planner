// Package wal is an append-only write-ahead log of log lines.
//
// Each record is written as
//
//	len u32 | crc32 u32 | seq u64 | keylen u16 | key | line
//
// where len counts every byte after itself and crc32 (IEEE) covers every byte
// after the crc field. Files rotate at a size limit and are named by the
// sequence number of their first record, so a reader can find the file that
// holds a given sequence without opening the others.
//
// Recovery reads each file until the first record whose length or checksum
// is wrong and truncates the file there. A torn tail record was never
// acknowledged, so dropping it loses nothing the caller was promised.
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
}

// Record is one appended line with its partition key.
type Record struct {
	Seq  uint64
	Key  string
	Line []byte
}

const (
	headerSize = 4 + 4 + 8 + 2
	maxRecord  = 64 << 20
	filePrefix = "wal-"
	fileSuffix = ".log"
)

// ErrSeqGone is returned by Read when the requested sequence has been pruned.
var ErrSeqGone = errors.New("wal: requested sequence is no longer on disk")

// WAL is an open write-ahead log.
type WAL struct {
	opts Options

	mu        sync.Mutex
	cond      *sync.Cond
	f         *os.File
	buf       *bufio.Writer
	size      int64
	fileFirst uint64 // first seq of current file (0 if none written yet)
	nextSeq   uint64
	written   uint64 // last seq handed to the buffer
	synced    uint64 // last seq known durable
	closed    bool
	files     []fileInfo // all files, sorted by first seq, including current

	wake  chan struct{}
	done  chan struct{}
	torn  int   // records dropped during recovery
	bytes int64 // total bytes on disk at Open
}

type fileInfo struct {
	first uint64
	path  string
}

// Open opens or creates the log in opts.Dir and recovers it.
func Open(opts Options) (*WAL, error) {
	if opts.Interval <= 0 {
		opts.Interval = 50 * time.Millisecond
	}
	if opts.FileBytes <= 0 {
		opts.FileBytes = 64 << 20
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	w := &WAL{opts: opts, wake: make(chan struct{}, 1), done: make(chan struct{}), nextSeq: 1}
	w.cond = sync.NewCond(&w.mu)
	if err := w.recover(); err != nil {
		return nil, err
	}
	go w.syncLoop()
	return w, nil
}

func (w *WAL) listFiles() ([]fileInfo, error) {
	entries, err := os.ReadDir(w.opts.Dir)
	if err != nil {
		return nil, err
	}
	var files []fileInfo
	for _, e := range entries {
		name := e.Name()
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
		last, goodEnd, torn, err := scanFile(fi.path)
		if err != nil {
			return err
		}
		w.torn += torn
		if torn > 0 {
			if err := os.Truncate(fi.path, goodEnd); err != nil {
				return fmt.Errorf("wal: truncate %s: %w", fi.path, err)
			}
		}
		w.bytes += goodEnd
		if last >= w.nextSeq {
			w.nextSeq = last + 1
		}
		if i == len(files)-1 {
			f, err := os.OpenFile(fi.path, os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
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
	return nil
}

// scanFile returns the last good sequence, the byte offset where good records
// end, and how many bytes were torn (0 or 1 records; anything after a bad one
// is unreadable anyway).
func scanFile(path string) (last uint64, goodEnd int64, torn int, err error) {
	f, err := os.Open(path)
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
	kl := int(binary.LittleEndian.Uint16(body[12:14]))
	if 14+kl > len(body) {
		return Record{}, 0, errCorrupt
	}
	key := string(body[14 : 14+kl])
	line := body[14+kl:]
	return Record{Seq: seq, Key: key, Line: line}, 4 + int(n), nil
}

func encodeRecord(dst []byte, seq uint64, key string, line []byte) []byte {
	n := 4 + 8 + 2 + len(key) + len(line)
	start := len(dst)
	dst = append(dst, make([]byte, 4+n)...)
	b := dst[start:]
	binary.LittleEndian.PutUint32(b[0:4], uint32(n))
	binary.LittleEndian.PutUint64(b[8:16], seq)
	binary.LittleEndian.PutUint16(b[16:18], uint16(len(key)))
	copy(b[18:], key)
	copy(b[18+len(key):], line)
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

// AppendBatch writes several records with one lock acquisition and one wait.
// It fills in and returns the sequence numbers.
func (w *WAL) AppendBatch(recs []Record) ([]uint64, error) {
	if len(recs) == 0 {
		return nil, nil
	}
	if len(recs[0].Key) > 65535 {
		return nil, errors.New("wal: key too long")
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil, errors.New("wal: closed")
	}
	if w.f == nil || w.size >= w.opts.FileBytes {
		if err := w.rotateLocked(); err != nil {
			w.mu.Unlock()
			return nil, err
		}
	}
	seqs := make([]uint64, len(recs))
	var scratch []byte
	for i := range recs {
		seq := w.nextSeq
		w.nextSeq++
		recs[i].Seq = seq
		seqs[i] = seq
		scratch = encodeRecord(scratch[:0], seq, recs[i].Key, recs[i].Line)
		if _, err := w.buf.Write(scratch); err != nil {
			w.mu.Unlock()
			return nil, err
		}
		w.size += int64(len(scratch))
	}
	last := seqs[len(seqs)-1]
	w.written = last
	switch w.opts.Policy {
	case SyncNever:
		// flush to the OS so a process crash keeps it
		if err := w.buf.Flush(); err != nil {
			w.mu.Unlock()
			return nil, err
		}
		w.synced = last
		w.mu.Unlock()
		return seqs, nil
	case SyncAlways:
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
	for w.synced < last && !w.closed {
		w.cond.Wait()
	}
	w.mu.Unlock()
	return seqs, nil
}

// rotateLocked finishes the current file and starts a new one. Called with
// mu held.
func (w *WAL) rotateLocked() error {
	if w.f != nil {
		if err := w.buf.Flush(); err != nil {
			return err
		}
		if w.opts.Policy != SyncNever {
			if err := w.f.Sync(); err != nil {
				return err
			}
		}
		if err := w.f.Close(); err != nil {
			return err
		}
	}
	first := w.nextSeq
	path := filepath.Join(w.opts.Dir, fmt.Sprintf("%s%020d%s", filePrefix, first, fileSuffix))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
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
		if err := w.buf.Flush(); err != nil {
			w.mu.Unlock()
			continue
		}
		f := w.f
		w.mu.Unlock()
		if err := f.Sync(); err != nil {
			continue
		}
		w.mu.Lock()
		if target > w.synced {
			w.synced = target
		}
		w.cond.Broadcast()
		w.mu.Unlock()
	}
}

// Sync forces a flush and fsync of everything written so far.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	if err := w.buf.Flush(); err != nil {
		return err
	}
	if err := w.f.Sync(); err != nil {
		return err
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
	if w.f != nil {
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
	if len(files) == 0 {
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
		f, err := os.Open(fi.path)
		if err != nil {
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
			if e := os.Remove(fi.path); e != nil {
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
