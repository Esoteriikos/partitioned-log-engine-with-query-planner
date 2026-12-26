package snapshot

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/api"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/replica"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

// memStore is a bucket in memory, so the logic is tested without a server.
type memStore struct {
	mu   sync.Mutex
	objs map[string][]byte
}

func (m *memStore) Put(_ context.Context, key string, r io.Reader, _ int64) error {
	data, err := io.ReadAll(r)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objs[key] = data
	return err
}

func (m *memStore) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.objs[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (m *memStore) List(_ context.Context, prefix string) ([]string, error) {
	var out []string
	for k := range m.objs {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out, nil
}

func open(t *testing.T, dir string) *engine.Engine {
	t.Helper()
	e, err := engine.Open(engine.Config{Dir: dir, FsyncPolicy: wal.SyncNever, BlockRows: 100, WALFileBytes: 16 << 10, WALRetain: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	return e
}

func fill(t *testing.T, e *engine.Engine, from, n int) {
	t.Helper()
	var in [][]byte
	for i := from; i < from+n; i++ {
		in = append(in, []byte(fmt.Sprintf(`{"service":"s%d","id":"id-%d","v":%d}`, i%3, i, i)))
	}
	if _, err := e.Ingest(in); err != nil {
		t.Fatal(err)
	}
}

func count(t *testing.T, e *engine.Engine, q string) int {
	t.Helper()
	r, err := e.Query(q, engine.QueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return r.Count
}

func roundTrip(t *testing.T, s Store, prefix string) {
	ctx := context.Background()
	e := open(t, t.TempDir())
	fill(t, e, 0, 1000)
	if _, err := Create(ctx, e, s, prefix); err != nil {
		t.Fatal(err)
	}
	fill(t, e, 1000, 500)
	ix, err := Create(ctx, e, s, prefix)
	if err != nil {
		t.Fatal(err)
	}
	if ix.Rows != 1500 || ix.Through != 1500 {
		t.Fatalf("index %+v", ix)
	}
	fill(t, e, 1500, 100) // after the snapshot: not in it
	dir := filepath.Join(t.TempDir(), "restored")
	got, err := Restore(ctx, s, prefix, "", dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != ix.Name {
		t.Fatalf("restored %s, newest is %s", got.Name, ix.Name)
	}
	r := open(t, dir)
	for q, want := range map[string]int{"*": 1500, `service = "s1"`: 500, `id = "id-1234"`: 1, "v >= 1500": 0} {
		if n := count(t, r, q); n != want {
			t.Errorf("%s: %d want %d", q, n, want)
		}
	}
	// the restored store takes writes under fresh sequence numbers
	fill(t, r, 5000, 10)
	r.Close()
	r = open(t, dir)
	if n := count(t, r, "*"); n != 1510 || r.AppliedSeq() != 1510 {
		t.Fatalf("after restart: %d rows at sequence %d", n, r.AppliedSeq())
	}
}

func TestRoundTrip(t *testing.T) {
	t.Parallel()
	roundTrip(t, &memStore{objs: map[string][]byte{}}, "logs")
}

// Runs against a real server when PLOG_S3_ENDPOINT is set, as CI does.
func TestRoundTripS3(t *testing.T) {
	t.Parallel()
	ep := os.Getenv("PLOG_S3_ENDPOINT")
	if ep == "" {
		t.Skip("PLOG_S3_ENDPOINT is not set")
	}
	s, err := NewS3(context.Background(), S3Options{Endpoint: ep, Bucket: "plog-test", AccessKey: os.Getenv("PLOG_S3_ACCESS_KEY"), SecretKey: os.Getenv("PLOG_S3_SECRET_KEY")})
	if err != nil {
		t.Fatal(err)
	}
	roundTrip(t, s, fmt.Sprintf("run-%d", time.Now().UnixNano()))
}

func TestDamagedOrPartialSnapshots(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := &memStore{objs: map[string][]byte{}}
	e := open(t, t.TempDir())
	fill(t, e, 0, 300)
	ix, err := Create(ctx, e, s, "p")
	if err != nil {
		t.Fatal(err)
	}
	// an upload that stopped before its index is not a snapshot
	s.objs["p/29990101T000000Z/segments/x/seg-000001.seg"] = []byte("partial")
	if names, _ := List(ctx, s, "p"); len(names) != 1 || names[0] != ix.Name {
		t.Fatalf("listed %v", names)
	}
	if _, err := Restore(ctx, s, "p", "", e.Dir()); err == nil {
		t.Fatal("restored over a store that holds data")
	}
	key := "p/" + ix.Name + "/" + ix.Files[0].Path
	s.objs[key] = append([]byte(nil), s.objs[key]...)
	s.objs[key][20] ^= 1
	dir := filepath.Join(t.TempDir(), "r")
	if _, err := Restore(ctx, s, "p", "", dir); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("damaged object: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "MANIFEST.json")); err == nil {
		t.Fatal("a failed restore left a manifest")
	}
}

// With writers running, a snapshot holds exactly the lines up to its sequence.
func TestSnapshotDuringIngest(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := &memStore{objs: map[string][]byte{}}
	e := open(t, t.TempDir())
	stop, done := make(chan bool), make(chan bool)
	go func() {
		defer close(done)
		for i := 0; ; i += 10 {
			select {
			case <-stop:
				return
			default:
				fill(t, e, i, 10)
			}
		}
	}()
	for k := 0; k < 5; k++ {
		time.Sleep(20 * time.Millisecond)
		ix, err := Create(ctx, e, s, "p")
		if err != nil {
			t.Fatal(err)
		}
		if ix.Rows == 0 || uint64(ix.Rows) != ix.Through {
			t.Fatalf("%d rows for sequences 1 to %d", ix.Rows, ix.Through)
		}
	}
	close(stop)
	<-done
}

// A replica that fell too far behind recovers by restoring a snapshot and
// following from there.
func TestReplicaFromSnapshot(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &memStore{objs: map[string][]byte{}}
	primary := open(t, t.TempDir())
	for i := 0; i < 20; i++ {
		fill(t, primary, i*100, 100)
	}
	if _, err := Create(ctx, primary, s, "p"); err != nil {
		t.Fatal(err)
	}
	fill(t, primary, 2000, 50)
	if primary.WAL().OldestSeq() < 2 {
		t.Fatal("the primary still has its whole log, so this test shows nothing")
	}
	srv := httptest.NewServer(api.New(primary))
	defer srv.Close()
	dir := filepath.Join(t.TempDir(), "rep")
	if _, err := Restore(ctx, s, "p", "", dir); err != nil {
		t.Fatal(err)
	}
	rep := open(t, dir)
	f := replica.New(rep, replica.Options{Primary: srv.URL, Poll: 5 * time.Millisecond})
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	for end := time.Now().Add(20 * time.Second); rep.AppliedSeq() != 2050; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			_, why := f.Ready()
			t.Fatal(why)
		}
	}
	cancel()
	<-done
	if n := count(t, rep, "*"); n != 2050 {
		t.Fatalf("%d rows want 2050", n)
	}
}
