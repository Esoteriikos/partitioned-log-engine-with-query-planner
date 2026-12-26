package index

import (
	"fmt"
	"strings"
)

// Set names kinds of index, so a store can be built without some of them and
// the difference measured.
type Set uint8

const (
	Bitmaps Set = 1 << iota
	Blooms
	Zones
	All = Bitmaps | Blooms | Zones
)

// Has reports whether every kind in o is in s.
func (s Set) Has(o Set) bool { return s&o == o }

var setNames = []struct {
	name string
	kind Set
}{{"bitmap", Bitmaps}, {"bloom", Blooms}, {"zone", Zones}}

// ParseSet reads a comma-separated list of bitmap, bloom and zone, or all.
func ParseSet(s string) (Set, error) {
	var out Set
	for _, f := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' }) {
		if f == "all" {
			out |= All
			continue
		}
		found := false
		for _, n := range setNames {
			if n.name == f {
				out, found = out|n.kind, true
			}
		}
		if !found {
			return 0, fmt.Errorf("index: unknown kind %q (want bitmap, bloom, zone or all)", f)
		}
	}
	return out, nil
}
