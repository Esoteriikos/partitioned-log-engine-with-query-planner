package engine

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// A period is the time a partition covers, written as its first hour in UTC,
// 2026122510, with the length appended when it is not one hour,
// 2026122500+24h. The length is part of the name because the setting can
// change between runs while the old partitions stay.

const periodLayout = "2006010215"

func periodOf(ms int64, span time.Duration) string {
	n := span.Milliseconds()
	start := ms / n * n
	if start > ms {
		start -= n // division rounds towards zero; times before 1970 are negative
	}
	s := time.UnixMilli(start).UTC().Format(periodLayout)
	if span != time.Hour {
		s += fmt.Sprintf("+%dh", int(span.Hours()))
	}
	return s
}

// periodRange returns the first and last millisecond of a period. A name it
// cannot read covers all time, so it is never skipped.
func periodRange(p string) (from, to int64) {
	start, length, spanned := strings.Cut(p, "+")
	span := time.Hour
	if spanned {
		d, err := time.ParseDuration(length)
		if err != nil {
			return math.MinInt64, math.MaxInt64
		}
		span = d
	}
	t, err := time.Parse(periodLayout, start)
	if err != nil {
		return math.MinInt64, math.MaxInt64
	}
	return t.UnixMilli(), t.UnixMilli() + span.Milliseconds() - 1
}
