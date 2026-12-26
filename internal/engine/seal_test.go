package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// settle waits until ok holds: sealing goes on beside the writers.
func settle(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("still waiting for %s", what)
		}
	}
}

// sealed waits until the sealer has nothing left to do.
func sealed(t *testing.T, e *Engine) {
	t.Helper()
	settle(t, "the sealer", func() bool {
		e.sealMu.Lock()
		defer e.sealMu.Unlock()
		pinned := e.wal.KeptFrom(e.cfg.WALRetain)
		e.mu.RLock()
		defer e.mu.RUnlock()
		return len(e.fullLocked(pinned)) == 0
	})
}

// TestQuietPartition gives one partition a single line and then fills
// another. The line must not hold on to the whole log.
func TestQuietPartition(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	e, err := Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever, SegmentBytes: 50 << 10, BlockRows: 100, WALFileBytes: 100 << 10, WALRetain: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if _, err := e.Ingest([][]byte{[]byte(`{"service":"quiet","ts":1798192800000}`)}); err != nil {
		t.Fatal(err)
	}
	var batch [][]byte
	for i := range 20000 { // about 2 MB of log, 20 files
		batch = append(batch, fmt.Appendf(nil, `{"service":"busy","ts":%d,"id":"%x"}`, 1798192800000+i, uint64(i)*0x9e3779b97f4a7c15))
		if len(batch) == 500 {
			if _, err := e.Ingest(batch); err != nil {
				t.Fatal(err)
			}
			batch = nil
		}
	}
	files := func() int { f, _ := filepath.Glob(filepath.Join(dir, "wal", "*.log")); return len(f) }
	settle(t, "old log files to go", func() bool { return files() <= 4 })
	if st := e.Stats(); st.SealedRows+st.ActiveRows != 20001 {
		t.Fatalf("lines lost: %+v", st)
	}
}

// TestManyWriters has writers find the same partitions full at the same
// time. Each must be sealed once, not once for every writer.
func TestManyWriters(t *testing.T) {
	t.Parallel()
	const writers, batches, size = 16, 40, 50
	e, err := Open(Config{Dir: t.TempDir(), FsyncPolicy: wal.SyncAlways, SegmentBytes: 1 << 30, ActiveBytes: 200 << 10, BlockRows: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for b := range batches {
				var lines [][]byte
				for i := range size {
					lines = append(lines, fmt.Appendf(nil, `{"service":"s%d","ts":%d,"id":"%x"}`, i%4, 1798192800000+b, uint64(w*1e6+b*1000+i)*0x9e3779b97f4a7c15))
				}
				if _, err := e.Ingest(lines); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	e.mu.RLock()
	unsealed := e.unsealedLocked()
	e.mu.RUnlock()
	if unsealed > 3*e.cfg.ActiveBytes { // twice the limit, and what 16 writers add before they wait
		t.Errorf("%d bytes are unsealed, with a limit of %d", unsealed, e.cfg.ActiveBytes)
	}
	st := e.Stats()
	if st.SealedRows+st.ActiveRows != writers*batches*size || st.Segments == 0 {
		t.Fatalf("%+v", st)
	}
	if per := st.SealedRows / st.Segments; per < 300 {
		t.Errorf("%d segments of only %d rows each", st.Segments, per)
	}
	t.Logf("%d rows in %d segments, %d rows not sealed", st.SealedRows, st.Segments, st.ActiveRows)
}

// TestFailedSealDoesNotBlock takes away the place for segments. Lines are
// safe in the log, so writers must go on, and the next seal must catch up.
func TestFailedSealDoesNotBlock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "segments"), nil, 0o644); err != nil { // a file where the directory should be
		t.Fatal(err)
	}
	e, err := Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever, SegmentBytes: 1 << 10, ActiveBytes: 2 << 10, BlockRows: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	done := make(chan error, 1)
	go func() {
		for i := range 20 {
			if _, err := e.Ingest(lines(100, i*100)); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("writers wait for a seal that cannot succeed")
	}
	if err := os.Remove(filepath.Join(dir, "segments")); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Ingest(lines(1, 5000)); err != nil {
		t.Fatal(err)
	}
	settle(t, "the seal that failed", func() bool { return e.Stats().Segments > 0 })
	if res, err := e.Query("*", QueryOptions{}); err != nil || res.Count != 2001 {
		t.Fatalf("%v, %v", res, err)
	}
}
