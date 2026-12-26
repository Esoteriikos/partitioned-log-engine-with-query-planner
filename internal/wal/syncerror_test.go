package wal

import (
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
)

var errDisk = errors.New("disk failed")

// oneError is a file system where the first fsync of a log file waits for
// release and then fails, and every other one succeeds. Linux does the same:
// when a write fails, one fsync hears of it and those beside it do not.
type oneError struct {
	vfs.FS
	calls            atomic.Int32
	started, release chan struct{}
}

type oneErrorFile struct {
	vfs.File
	fs *oneError
}

func (o *oneError) OpenFile(name string, flag int, perm os.FileMode) (vfs.File, error) {
	f, err := o.FS.OpenFile(name, flag, perm)
	if err != nil || !strings.HasSuffix(name, fileSuffix) || flag&os.O_WRONLY == 0 {
		return f, err
	}
	return &oneErrorFile{f, o}, nil
}

func (f *oneErrorFile) Sync() error {
	if f.fs.calls.Add(1) == 1 {
		close(f.fs.started)
		<-f.fs.release
		return errDisk
	}
	return f.File.Sync()
}

// TestFsyncErrorReachesEveryWriter starts a second fsync, by a seal or by a
// new log file, while the first is about to fail. No line may be
// acknowledged on the word of the second.
func TestFsyncErrorReachesEveryWriter(t *testing.T) {
	for _, second := range []string{"seal", "rotation"} {
		t.Run(second, func(t *testing.T) {
			fs := &oneError{FS: vfs.OS, started: make(chan struct{}), release: make(chan struct{})}
			w, err := Open(Options{Dir: t.TempDir() + "/wal", Policy: SyncAlways, FS: fs, FileBytes: 10})
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			first := make(chan error, 1)
			go func() { _, err := w.Append("k", []byte("first line")); first <- err }()
			<-fs.started
			other := make(chan error, 1)
			go func() {
				if second == "seal" {
					other <- w.Sync()
					return
				}
				_, err := w.Append("k", []byte("second line"))
				other <- err
			}()
			time.Sleep(100 * time.Millisecond) // let it get as far as it can
			close(fs.release)
			for name, c := range map[string]chan error{"first writer": first, second: other} {
				select {
				case err := <-c:
					if !errors.Is(err, errDisk) {
						t.Errorf("%s: got %v, want the disk's error", name, err)
					}
				case <-time.After(10 * time.Second):
					t.Fatalf("%s: no answer", name)
				}
			}
		})
	}
}
