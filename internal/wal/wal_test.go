package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func collect(t *testing.T, w *WAL, from uint64) []Record {
	t.Helper()
	var out []Record
	if err := w.Replay(from, func(r Record) error {
		out = append(out, Record{Seq: r.Seq, Key: r.Key, Line: append([]byte(nil), r.Line...)})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestAppendReplay(t *testing.T) {
	t.Parallel()
	for _, p := range []Policy{SyncAlways, SyncInterval, SyncNever} {
		t.Run(p.String(), func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			w, err := Open(Options{Dir: dir, Policy: p, Interval: 5 * time.Millisecond, FileBytes: 2000})
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 100; i++ {
				seq, err := w.Append("svc", []byte(fmt.Sprintf(`{"i":%d}`, i)))
				if err != nil {
					t.Fatal(err)
				}
				if seq != uint64(i+1) {
					t.Fatalf("seq %d want %d", seq, i+1)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			w2, err := Open(Options{Dir: dir, Policy: p})
			if err != nil {
				t.Fatal(err)
			}
			defer w2.Close()
			recs := collect(t, w2, 1)
			if len(recs) != 100 {
				t.Fatalf("replayed %d records, want 100", len(recs))
			}
			for i, r := range recs {
				if r.Seq != uint64(i+1) || string(r.Line) != fmt.Sprintf(`{"i":%d}`, i) || r.Key != "svc" {
					t.Fatalf("record %d wrong: %+v", i, r)
				}
			}
			if got := collect(t, w2, 50); len(got) != 51 || got[0].Seq != 50 {
				t.Fatalf("from 50: got %d records first %d", len(got), got[0].Seq)
			}
			seq, _ := w2.Append("svc", []byte("after"))
			if seq != 101 {
				t.Fatalf("seq after reopen %d want 101", seq)
			}
			files, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
			if len(files) < 2 {
				t.Fatalf("expected rotation, got %d files", len(files))
			}
		})
	}
}

func TestTornTailDropped(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, err := Open(Options{Dir: dir, Policy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		w.Append("k", []byte("full line "+fmt.Sprint(i)))
	}
	w.Close()
	files, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	// append half a record
	f, _ := os.OpenFile(files[0], os.O_WRONLY|os.O_APPEND, 0o644)
	half := EncodeRecord(nil, Record{Seq: 11, Key: "k", Line: []byte("half written line")})
	f.Write(half[:len(half)/2])
	f.Close()
	before, _ := os.Stat(files[0])

	w2, err := Open(Options{Dir: dir, Policy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	if w2.Torn() != 1 {
		t.Fatalf("torn = %d want 1", w2.Torn())
	}
	recs := collect(t, w2, 1)
	if len(recs) != 10 {
		t.Fatalf("got %d records want 10", len(recs))
	}
	after, _ := os.Stat(files[0])
	if after.Size() >= before.Size() {
		t.Fatalf("file not truncated: %d -> %d", before.Size(), after.Size())
	}
	seq, _ := w2.Append("k", []byte("next"))
	if seq != 11 {
		t.Fatalf("next seq %d want 11", seq)
	}
}

func TestCorruptByteDropsTail(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, _ := Open(Options{Dir: dir, Policy: SyncNever})
	for i := 0; i < 5; i++ {
		w.Append("k", []byte(fmt.Sprintf("line %d", i)))
	}
	w.Close()
	files, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	data, _ := os.ReadFile(files[0])
	// flip a byte in the payload of record 4 (0-based 3)
	recLen := len(EncodeRecord(nil, Record{Seq: 1, Key: "k", Line: []byte("line 0")}))
	data[3*recLen+recLen-1] ^= 0xff
	os.WriteFile(files[0], data, 0o644)
	w2, err := Open(Options{Dir: dir, Policy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	recs := collect(t, w2, 1)
	if len(recs) != 3 {
		t.Fatalf("got %d records want 3 (corruption at record 4 drops it and after)", len(recs))
	}
}

func TestPrune(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, _ := Open(Options{Dir: dir, Policy: SyncNever, FileBytes: 500})
	defer w.Close()
	for i := 0; i < 200; i++ {
		w.Append("k", []byte("0123456789"))
	}
	files, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	if len(files) < 5 {
		t.Fatalf("want several files, got %d", len(files))
	}
	n, err := w.Prune(150, 1)
	if err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Fatal("pruned nothing")
	}
	if w.OldestSeq() <= 1 {
		t.Fatal("oldest seq did not move")
	}
	if _, err := w.Read(1, 0, func(Record) error { return nil }); err != ErrSeqGone {
		t.Fatalf("want ErrSeqGone, got %v", err)
	}
	// everything after 150 must still be readable
	cnt, err := w.Read(151, 0, func(Record) error { return nil })
	if err != nil || cnt != 50 {
		t.Fatalf("read from 151: %d %v", cnt, err)
	}
}

func TestConcurrentAppend(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, _ := Open(Options{Dir: dir, Policy: SyncInterval, Interval: 2 * time.Millisecond})
	done := make(chan bool)
	for g := 0; g < 8; g++ {
		go func() {
			for i := 0; i < 200; i++ {
				if _, err := w.Append("k", []byte("x")); err != nil {
					t.Error(err)
				}
			}
			done <- true
		}()
	}
	for g := 0; g < 8; g++ {
		<-done
	}
	if w.LastSeq() != 1600 {
		t.Fatalf("last seq %d want 1600", w.LastSeq())
	}
	w.Close()
	w2, _ := Open(Options{Dir: dir})
	defer w2.Close()
	if len(collect(t, w2, 1)) != 1600 {
		t.Fatal("lost records")
	}
}

// A crash can leave a file whose first record is torn. The sequence must
// carry on from the file name, not restart at 1.
func TestSequenceSurvivesEmptyNewestFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "wal-00000000000000000042.log"), []byte{9, 0}, 0o644); err != nil {
		t.Fatal(err)
	}
	w, err := Open(Options{Dir: dir, Policy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if seq, _ := w.Append("k", []byte("x")); seq != 42 {
		t.Fatalf("seq %d want 42", seq)
	}
}

func TestDamageInOlderFileIsAnError(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, _ := Open(Options{Dir: dir, Policy: SyncNever, FileBytes: 200})
	for i := 0; i < 50; i++ {
		w.Append("k", []byte("0123456789"))
	}
	w.Close()
	files, _ := filepath.Glob(filepath.Join(dir, "wal-*.log"))
	data, _ := os.ReadFile(files[0])
	data[len(data)-1] ^= 0xff
	os.WriteFile(files[0], data, 0o644)
	if w, err := Open(Options{Dir: dir, Policy: SyncNever}); err == nil {
		w.Close()
		t.Fatal("acknowledged records are gone and Open said nothing")
	}
}

// A failed fsync must reach the caller. The file is closed underneath the
// log to make the next flush fail.
func TestFailureReachesWaiters(t *testing.T) {
	t.Parallel()
	w, _ := Open(Options{Dir: t.TempDir(), Policy: SyncAlways})
	w.Append("k", []byte("ok"))
	w.mu.Lock()
	w.f.Close()
	w.mu.Unlock()
	done := make(chan error, 1)
	go func() { _, err := w.Append("k", []byte("lost")); done <- err }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("append acknowledged a line that was never written")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("append hung after a failed fsync")
	}
	if _, err := w.Append("k", []byte("later")); err == nil {
		t.Fatal("the failure must be sticky")
	}
	w.Close()
}
