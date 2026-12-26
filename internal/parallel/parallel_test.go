package parallel

import (
	"errors"
	"sync/atomic"
	"testing"
)

func TestEach(t *testing.T) {
	var seen [100]atomic.Int32
	var running, most atomic.Int32
	err := Each(len(seen), 4, func(i int) error {
		n := running.Add(1)
		for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
		}
		seen[i].Add(1)
		running.Add(-1)
		return nil
	})
	if err != nil || most.Load() > 4 {
		t.Fatalf("err %v, %d at once", err, most.Load())
	}
	for i := range seen {
		if seen[i].Load() != 1 {
			t.Fatalf("job %d ran %d times", i, seen[i].Load())
		}
	}
	boom := errors.New("boom")
	var ran atomic.Int32
	err = Each(1000, 2, func(i int) error {
		ran.Add(1)
		if i == 3 {
			return boom
		}
		return nil
	})
	if err != boom || ran.Load() == 1000 {
		t.Fatalf("err %v after %d jobs", err, ran.Load())
	}
	if err := Each(0, 4, func(int) error { return boom }); err != nil {
		t.Fatal(err)
	}
}
