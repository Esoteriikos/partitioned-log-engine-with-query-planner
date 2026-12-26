package index

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// Bloom is a plain bloom filter with k hash functions derived from one
// 64-bit hash (Kirsch and Mitzenmacher). It answers "definitely absent" or
// "maybe present" for a value.
type Bloom struct {
	bits []uint64
	m    uint64 // number of bits
	k    uint32
}

// Hash64 is the hash every bloom uses, so callers can pre-hash values once.
func Hash64(s string) uint64 {
	x := uint64(14695981039346656037) // FNV-1a
	for i := 0; i < len(s); i++ {
		x = (x ^ uint64(s[i])) * 1099511628211
	}
	// finaliser mix (splitmix64) so the two halves used by the k-hash scheme
	// are independent enough
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// NewBloom sizes a filter for n items at the given false-positive rate.
func NewBloom(n int, fpRate float64) *Bloom {
	if n < 1 {
		n = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}
	m := uint64(math.Ceil(-float64(n) * math.Log(fpRate) / (math.Ln2 * math.Ln2)))
	if m < 64 {
		m = 64
	}
	k := uint32(math.Round(float64(m) / float64(n) * math.Ln2))
	if k < 1 {
		k = 1
	}
	if k > 16 {
		k = 16
	}
	return &Bloom{bits: make([]uint64, (m+63)/64), m: m, k: k}
}

// AddHash inserts a pre-hashed value.
func (b *Bloom) AddHash(h uint64) {
	h1, h2 := uint32(h), uint32(h>>32)
	for i := uint32(0); i < b.k; i++ {
		pos := uint64(h1+i*h2) % b.m
		b.bits[pos>>6] |= 1 << (pos & 63)
	}
}

// Add inserts a string value.
func (b *Bloom) Add(s string) { b.AddHash(Hash64(s)) }

// MayContainHash reports whether a pre-hashed value may be present.
func (b *Bloom) MayContainHash(h uint64) bool {
	h1, h2 := uint32(h), uint32(h>>32)
	for i := uint32(0); i < b.k; i++ {
		pos := uint64(h1+i*h2) % b.m
		if b.bits[pos>>6]&(1<<(pos&63)) == 0 {
			return false
		}
	}
	return true
}

// MayContain reports whether s may be present.
func (b *Bloom) MayContain(s string) bool { return b.MayContainHash(Hash64(s)) }

// Distinct estimates how many different values were added, from the share of
// bits that are set.
func (b *Bloom) Distinct() float64 {
	set := 0
	for _, w := range b.bits {
		set += bits.OnesCount64(w)
	}
	if uint64(set) >= b.m {
		return math.Inf(1)
	}
	return -float64(b.m) / float64(b.k) * math.Log(1-float64(set)/float64(b.m))
}

// Bytes serialises the filter: m u64 | k u32 | words.
func (b *Bloom) Bytes() []byte {
	out := make([]byte, 12+8*len(b.bits))
	binary.LittleEndian.PutUint64(out[0:], b.m)
	binary.LittleEndian.PutUint32(out[8:], b.k)
	for i, w := range b.bits {
		binary.LittleEndian.PutUint64(out[12+i*8:], w)
	}
	return out
}

// BloomFromBytes is the inverse of Bytes, or nil if data is not a filter.
func BloomFromBytes(data []byte) *Bloom {
	if len(data) < 12 {
		return nil
	}
	b := &Bloom{m: binary.LittleEndian.Uint64(data[0:]), k: binary.LittleEndian.Uint32(data[8:])}
	b.bits = make([]uint64, (len(data)-12)/8)
	for i := range b.bits {
		b.bits[i] = binary.LittleEndian.Uint64(data[12+i*8:])
	}
	if b.m == 0 || b.m > 64*uint64(len(b.bits)) || b.k == 0 || b.k > 16 {
		return nil
	}
	return b
}

// SizeBytes is the serialised size.
func (b *Bloom) SizeBytes() int { return 12 + 8*len(b.bits) }
