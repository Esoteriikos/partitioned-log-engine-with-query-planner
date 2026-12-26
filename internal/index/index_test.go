package index

import (
	"fmt"
	"math"
	"testing"
)

func TestBitmapRanges(t *testing.T) {
	b := NewBitmap(10)
	b.Set(5)
	b.Set(130)
	b.Set(191)
	if b.Count() != 3 {
		t.Fatal("count")
	}
	cases := []struct {
		lo, hi int
		want   bool
	}{
		{0, 5, false}, {0, 6, true}, {6, 130, false}, {6, 131, true}, {131, 191, false}, {131, 192, true}, {192, 1000, false}, {0, 1000, true},
	}
	for _, c := range cases {
		if got := b.AnyInRange(c.lo, c.hi); got != c.want {
			t.Errorf("AnyInRange(%d,%d)=%v want %v", c.lo, c.hi, got, c.want)
		}
	}
	if b.CountInRange(0, 1000) != 3 || b.CountInRange(6, 191) != 1 {
		t.Fatal("CountInRange")
	}
	rt := BitmapFromBytes(b.Bytes())
	if !rt.Get(130) || rt.Get(129) || rt.Count() != 3 {
		t.Fatal("round trip")
	}
	o := NewBitmap(10)
	o.Set(5)
	o.Set(7)
	if b.Or(o).Count() != 4 || b.And(o).Count() != 1 {
		t.Fatal("or/and")
	}
}

func TestDictionaryCap(t *testing.T) {
	d := NewDictionary(3)
	for i := 0; i < 3; i++ {
		if !d.Add([]byte(fmt.Sprint("v", i)), i) {
			t.Fatal("rejected under cap")
		}
	}
	if d.Add([]byte("v0"), 3) != true {
		t.Fatal("existing value should still be accepted")
	}
	if d.Add([]byte("new"), 4) {
		t.Fatal("exceeded cap should be rejected")
	}
	if d.Lookup("v0").Count() != 2 || d.Lookup("missing") != nil {
		t.Fatal("lookup")
	}
}

func TestBloomRates(t *testing.T) {
	n := 20000
	b := NewBloom(n, 0.01)
	for i := 0; i < n; i++ {
		b.Add(fmt.Sprintf("req-%d", i))
	}
	for i := 0; i < n; i++ {
		if !b.MayContain(fmt.Sprintf("req-%d", i)) {
			t.Fatal("false negative")
		}
	}
	fp := 0
	for i := 0; i < n; i++ {
		if b.MayContain(fmt.Sprintf("other-%d", i)) {
			fp++
		}
	}
	rate := float64(fp) / float64(n)
	if rate > 0.02 {
		t.Fatalf("false positive rate %.3f too high", rate)
	}
	rt := BloomFromBytes(b.Bytes())
	if !rt.MayContain("req-7") || rt.m != b.m || rt.k != b.k {
		t.Fatal("round trip")
	}
}

func TestZone(t *testing.T) {
	var z Zone
	if z.Overlaps(math.Inf(-1), math.Inf(1)) {
		t.Fatal("empty zone must not overlap")
	}
	z.Observe(10)
	z.Observe(20)
	if !z.Overlaps(15, 15) || z.Overlaps(21, math.Inf(1)) || !z.Overlaps(math.Inf(-1), 10) || z.Overlaps(math.Inf(-1), 9.9) {
		t.Fatal("overlaps")
	}
	var o Zone
	o.Observe(-5)
	z.Merge(o)
	if z.Min != -5 || z.Max != 20 || z.Count != 3 {
		t.Fatal("merge")
	}
}
