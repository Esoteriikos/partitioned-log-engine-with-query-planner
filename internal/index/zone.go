package index

// Zone is a min/max pair for a numeric field over some range of rows.
// Both ints and floats are kept as float64; int64 values above 2^53 lose
// precision in the zone map but not in the stored column, so the map stays
// conservative only if callers widen the bounds, which Widen does.
type Zone struct {
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	Count int     `json:"n"` // rows that had a numeric value
}

// Observe folds v into the zone.
func (z *Zone) Observe(v float64) {
	if z.Count == 0 || v < z.Min {
		z.Min = v
	}
	if z.Count == 0 || v > z.Max {
		z.Max = v
	}
	z.Count++
}

// Merge folds another zone in.
func (z *Zone) Merge(o Zone) {
	if o.Count == 0 {
		return
	}
	if z.Count == 0 {
		*z = o
		return
	}
	if o.Min < z.Min {
		z.Min = o.Min
	}
	if o.Max > z.Max {
		z.Max = o.Max
	}
	z.Count += o.Count
}

// Overlaps reports whether any value in [lo, hi] (inclusive bounds; use
// ±Inf for open ends) could be inside the zone. An empty zone never overlaps.
func (z Zone) Overlaps(lo, hi float64) bool {
	if z.Count == 0 {
		return false
	}
	return z.Max >= lo && z.Min <= hi
}
