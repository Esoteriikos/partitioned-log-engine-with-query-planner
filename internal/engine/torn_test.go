package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// TestEveryTornTail cuts the log at every byte of its last records, as a
// crash part way through a write would, and checks that recovery serves the
// complete records before the cut and nothing of the one it goes through.
func TestEveryTornTail(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	e, err := Open(Config{Dir: src, FsyncPolicy: wal.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	log := filepath.Join(src, "wal", "wal-00000000000000000001.log")
	var ends []int64 // ends[i] is the file size after line i
	for i := 0; i < 6; i++ {
		if _, err := e.Ingest([][]byte{[]byte(fmt.Sprintf(`{"service":"s","n":%d}`, i))}); err != nil {
			t.Fatal(err)
		}
		st, err := os.Stat(log)
		if err != nil {
			t.Fatal(err)
		}
		ends = append(ends, st.Size())
	}
	e.Close()
	data, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	// Each cut waits on the disk several times, so the cuts run side by side.
	const workers = 16
	for w := int64(0); w < workers; w++ {
		t.Run(fmt.Sprint(w), func(t *testing.T) {
			t.Parallel()
			for cut := ends[2] + w; cut <= ends[5]; cut += workers {
				tornAt(t, filepath.Base(log), data, ends, cut)
			}
		})
	}
}

func tornAt(t *testing.T, name string, data []byte, ends []int64, cut int64) {
	want := 0
	for _, end := range ends {
		if end <= cut {
			want++
		}
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "wal"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "wal", name), data[:cut], 0o644); err != nil {
		t.Fatal(err)
	}
	e, err := Open(Config{Dir: dir, FsyncPolicy: wal.SyncNever})
	if err != nil {
		t.Fatalf("cut at %d: %v", cut, err)
	}
	res, err := e.Query("*", QueryOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for i, l := range res.Lines {
		if string(l) != fmt.Sprintf(`{"service":"s","n":%d}`, i) {
			t.Fatalf("cut at %d: line %d is %q", cut, i, l)
		}
	}
	if len(res.Lines) != want {
		t.Fatalf("cut at %d: %d lines, want %d", cut, len(res.Lines), want)
	}
	// the next line takes the sequence after the last complete one
	r, err := e.Ingest([][]byte{[]byte(`{"service":"s"}`)})
	if err != nil || r.LastSeq != uint64(want+1) {
		t.Fatalf("cut at %d: next sequence %d, %v", cut, r.LastSeq, err)
	}
	e.Close()
}
