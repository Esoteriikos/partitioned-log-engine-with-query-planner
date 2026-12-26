// Package index holds the per-segment index structures: bitmaps over row
// ids, bloom filters over hashed values, and min/max zone maps.
package index

import (
	"encoding/binary"
	"math/bits"
)

// Bitmap is a plain bitset over row ids within one segment. Segments hold at
// most a few hundred thousand rows, so a dense bitset (one bit per row) is
// small enough and faster than a compressed one for AND/OR and range checks.
type Bitmap struct {
	words []uint64
}

// NewBitmap returns an empty bitmap able to hold n rows.
func NewBitmap(n int) *Bitmap {
	return &Bitmap{words: make([]uint64, (n+63)/64)}
}

// Set marks row i.
func (b *Bitmap) Set(i int) {
	w := i >> 6
	for w >= len(b.words) {
		b.words = append(b.words, 0)
	}
	b.words[w] |= 1 << (uint(i) & 63)
}

// Get reports whether row i is set.
func (b *Bitmap) Get(i int) bool {
	w := i >> 6
	if w >= len(b.words) {
		return false
	}
	return b.words[w]&(1<<(uint(i)&63)) != 0
}

// Count returns the number of set rows.
func (b *Bitmap) Count() int {
	n := 0
	for _, w := range b.words {
		n += bits.OnesCount64(w)
	}
	return n
}

// AnyInRange reports whether any row in [lo, hi) is set.
func (b *Bitmap) AnyInRange(lo, hi int) bool {
	if lo >= hi {
		return false
	}
	for i := lo; i < hi; {
		w := i >> 6
		if w >= len(b.words) {
			return false
		}
		word := b.words[w]
		// mask off bits below i
		word &= ^uint64(0) << (uint(i) & 63)
		// mask off bits at or above hi if in the same word
		if (hi-1)>>6 == w {
			word &= ^uint64(0) >> (63 - (uint(hi-1) & 63))
		}
		if word != 0 {
			return true
		}
		i = (w + 1) << 6
	}
	return false
}

// CountInRange counts set rows in [lo, hi).
func (b *Bitmap) CountInRange(lo, hi int) int {
	n := 0
	for i := lo; i < hi; {
		w := i >> 6
		if w >= len(b.words) {
			return n
		}
		word := b.words[w]
		word &= ^uint64(0) << (uint(i) & 63)
		if (hi-1)>>6 == w {
			word &= ^uint64(0) >> (63 - (uint(hi-1) & 63))
		}
		n += bits.OnesCount64(word)
		i = (w + 1) << 6
	}
	return n
}

// Or returns a new bitmap b | o.
func (b *Bitmap) Or(o *Bitmap) *Bitmap {
	n := max(len(b.words), len(o.words))
	out := &Bitmap{words: make([]uint64, n)}
	copy(out.words, b.words)
	for i, w := range o.words {
		out.words[i] |= w
	}
	return out
}

// And returns a new bitmap b & o.
func (b *Bitmap) And(o *Bitmap) *Bitmap {
	n := min(len(b.words), len(o.words))
	out := &Bitmap{words: make([]uint64, n)}
	for i := 0; i < n; i++ {
		out.words[i] = b.words[i] & o.words[i]
	}
	return out
}

// Bytes serialises the bitmap (little-endian words).
func (b *Bitmap) Bytes() []byte {
	out := make([]byte, 8*len(b.words))
	for i, w := range b.words {
		binary.LittleEndian.PutUint64(out[i*8:], w)
	}
	return out
}

// BitmapFromBytes is the inverse of Bytes.
func BitmapFromBytes(data []byte) *Bitmap {
	b := &Bitmap{words: make([]uint64, len(data)/8)}
	for i := range b.words {
		b.words[i] = binary.LittleEndian.Uint64(data[i*8:])
	}
	return b
}

// Dictionary maps the distinct values (as typed keys, see segment.Value.AppendKey)
// of a low-cardinality field to the
// bitmap of rows holding each value.
type Dictionary struct {
	Values  []string
	Bitmaps []*Bitmap
	idx     map[string]int
	Cap     int // max distinct values before the field is deemed high cardinality
}

// NewDictionary makes an empty dictionary with the given cardinality cap.
func NewDictionary(capacity int) *Dictionary {
	return &Dictionary{idx: map[string]int{}, Cap: capacity}
}

// Add records that row holds value. It returns false once the dictionary
// has exceeded its cap, at which point the caller should stop using it.
func (d *Dictionary) Add(value []byte, row int) bool {
	i, ok := d.idx[string(value)] // no allocation for a map lookup
	if !ok {
		if len(d.Values) >= d.Cap {
			return false
		}
		i = len(d.Values)
		v := string(value)
		d.idx[v] = i
		d.Values = append(d.Values, v)
		d.Bitmaps = append(d.Bitmaps, NewBitmap(row+1))
	}
	d.Bitmaps[i].Set(row)
	return true
}

// Lookup returns the bitmap for value, or nil if it never occurred.
func (d *Dictionary) Lookup(value string) *Bitmap {
	if d.idx == nil {
		d.idx = make(map[string]int, len(d.Values))
		for i, v := range d.Values {
			d.idx[v] = i
		}
	}
	i, ok := d.idx[value]
	if !ok {
		return nil
	}
	return d.Bitmaps[i]
}

// Len is the number of distinct values.
func (d *Dictionary) Len() int { return len(d.Values) }
