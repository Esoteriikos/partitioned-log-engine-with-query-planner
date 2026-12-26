package replica

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/api"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/engine"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/wal"
)

func open(t *testing.T, dir string) *engine.Engine {
	t.Helper()
	e, err := engine.Open(engine.Config{Dir: dir, FsyncPolicy: wal.SyncNever, SegmentBytes: 32 << 10, BlockRows: 128})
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
		// spacing and <tags> check that lines arrive byte for byte
		in = append(in, []byte(fmt.Sprintf(`{"service": "s%d",  "id":"id-%d", "msg":"<b>&"}`, i%3, i)))
	}
	if _, err := e.Ingest(in); err != nil {
		t.Fatal(err)
	}
}

func follow(t *testing.T, f *Follower) (stop func() error) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	return func() error { cancel(); return <-done }
}

func waitReady(t *testing.T, f *Follower, want uint64) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok, _ := f.Ready(); ok && f.e.AppliedSeq() == want {
			return
		}
	}
	_, why := f.Ready()
	t.Fatalf("not ready at %d: %s", want, why)
}

func same(t *testing.T, a, b *engine.Engine) {
	t.Helper()
	for _, q := range []string{"*", `service = "s1"`, `id = "id-77"`, `id CONTAINS "99"`} {
		ra, err := a.Query(q, engine.QueryOptions{Limit: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		rb, err := b.Query(q, engine.QueryOptions{Limit: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		lines := map[string]int{}
		for _, l := range ra.Lines {
			lines[string(l)]++
		}
		for _, l := range rb.Lines {
			lines[string(l)]--
		}
		for l, n := range lines {
			if n != 0 {
				t.Fatalf("%s: primary and replica differ by %d on %s", q, n, l)
			}
		}
	}
}

func TestFollowPauseAndCatchUp(t *testing.T) {
	t.Parallel()
	primary := open(t, t.TempDir())
	srv := httptest.NewServer(api.New(primary))
	defer srv.Close()
	fill(t, primary, 0, 3000)

	dir := t.TempDir()
	rep := open(t, dir)
	f := New(rep, Options{Primary: srv.URL, Poll: 5 * time.Millisecond, Batch: 700})
	if ok, _ := f.Ready(); ok {
		t.Fatal("ready before it ever spoke to the primary")
	}
	stop := follow(t, f)
	waitReady(t, f, 3000)
	same(t, primary, rep)

	// stop the replica completely, let the primary move on, start it again
	stop()
	rep.Close()
	fill(t, primary, 3000, 4000)
	rep = open(t, dir)
	f = New(rep, Options{Primary: srv.URL, Poll: 5 * time.Millisecond, Batch: 700})
	if rep.AppliedSeq() != 3000 {
		t.Fatalf("resumed at %d", rep.AppliedSeq())
	}
	stop = follow(t, f)
	waitReady(t, f, 7000)
	same(t, primary, rep)

	// and it follows live writes
	fill(t, primary, 7000, 10)
	waitReady(t, f, 7010)
	stop()
}

func TestNotReadyWithoutPrimary(t *testing.T) {
	t.Parallel()
	primary := open(t, t.TempDir())
	srv := httptest.NewServer(api.New(primary))
	fill(t, primary, 0, 10)
	f := New(open(t, t.TempDir()), Options{Primary: srv.URL, Poll: 5 * time.Millisecond, Stale: 200 * time.Millisecond})
	stop := follow(t, f)
	defer stop()
	waitReady(t, f, 10)
	srv.Close()
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if ok, _ := f.Ready(); !ok {
			return
		}
		if time.Now().After(end) {
			t.Fatal("still ready long after the primary went away")
		}
	}
}

func TestRefusesAnotherStore(t *testing.T) {
	t.Parallel()
	a, b := open(t, t.TempDir()), open(t, t.TempDir())
	fill(t, a, 0, 10)
	fill(t, b, 0, 50)
	sa, sb := httptest.NewServer(api.New(a)), httptest.NewServer(api.New(b))
	defer sa.Close()
	defer sb.Close()
	rep := open(t, t.TempDir())
	f := New(rep, Options{Primary: sa.URL, Poll: 5 * time.Millisecond})
	stop := follow(t, f)
	waitReady(t, f, 10)
	stop()
	err := New(rep, Options{Primary: sb.URL}).Run(context.Background())
	if !errors.Is(err, ErrDiverged) || rep.AppliedSeq() != 10 {
		t.Fatalf("followed another store: %v, at %d", err, rep.AppliedSeq())
	}
}

// A replica away for longer than the primary keeps its log must say so, not
// skip the missing records.
func TestLogPrunedPastReplica(t *testing.T) {
	t.Parallel()
	primary, err := engine.Open(engine.Config{Dir: t.TempDir(), FsyncPolicy: wal.SyncNever, WALFileBytes: 4 << 10, WALRetain: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { primary.Close() })
	srv := httptest.NewServer(api.New(primary))
	defer srv.Close()
	for i := 0; i < 10; i++ {
		fill(t, primary, i*100, 100)
	}
	if _, err := primary.Seal(); err != nil {
		t.Fatal(err)
	}
	rep := open(t, t.TempDir())
	f := New(rep, Options{Primary: srv.URL})
	if err := f.Run(context.Background()); !errors.Is(err, ErrDiverged) {
		t.Fatalf("want ErrDiverged, got %v", err)
	}
	if ok, why := f.Ready(); ok || rep.AppliedSeq() != 0 {
		t.Fatalf("ready=%v at %d: %s", ok, rep.AppliedSeq(), why)
	}
}
