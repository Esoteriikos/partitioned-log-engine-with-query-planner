package segment

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
)

const (
	magic   = "PLSG"
	version = 1
	// DictCap is the most distinct values a field may have and still get a
	// dictionary with bitmaps; above it a string field gets a bloom filter.
	DictCap = 64
	// BloomFP is the bloom filter's target false-positive rate.
	BloomFP = 0.01
)

// ColumnMeta locates one compressed column inside the file.
type ColumnMeta struct {
	Name string `json:"name"`
	Off  int64  `json:"off"`
	CLen uint32 `json:"clen"`
	RLen uint32 `json:"rlen"`
}

// BlockMeta describes one block.
type BlockMeta struct {
	FirstRow int                   `json:"first"`
	Rows     int                   `json:"rows"`
	Columns  []ColumnMeta          `json:"cols"`
	Raw      ColumnMeta            `json:"raw"`
	Zones    map[string]index.Zone `json:"zones"` // numeric fields including the timestamp
}

// DictMeta is a serialised dictionary.
type DictMeta struct {
	Values  []string `json:"values"`
	Bitmaps [][]byte `json:"bitmaps"`
}

// FieldStats summarises a field over the segment.
type FieldStats struct {
	Rows     int  `json:"rows"`     // rows where the field is present
	Numeric  int  `json:"numeric"`  // rows where it is a number
	Strings  int  `json:"strings"`  // rows where it is a string
	Distinct int  `json:"distinct"` // exact if HasDict, else a lower bound (-1 unknown)
	HasDict  bool `json:"dict"`
	HasBloom bool `json:"bloom"`
}

// Meta is the segment footer.
type Meta struct {
	Version   int                    `json:"version"`
	Key       string                 `json:"key"`
	Hour      string                 `json:"hour"`
	Rows      int                    `json:"rows"`
	Blocks    []BlockMeta            `json:"blocks"`
	Zones     map[string]index.Zone  `json:"zones"`
	Dicts     map[string]DictMeta    `json:"dicts"`
	Blooms    map[string][]byte      `json:"blooms"`
	Fields    map[string]*FieldStats `json:"fields"`
	TSField   string                 `json:"ts_field"`
	MinSeq    uint64                 `json:"min_seq"`
	MaxSeq    uint64                 `json:"max_seq"`
	Created   time.Time              `json:"created"`
	DataBytes int64                  `json:"data_bytes"` // bytes of blocks (excluding footer)
	RawBytes  int64                  `json:"raw_bytes"`  // uncompressed bytes of the raw lines
}

// TSZone returns the timestamp zone of the whole segment.
func (m *Meta) TSZone() index.Zone { return m.Zones[m.TSField] }

var (
	encoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
	decoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
)

func compress(b []byte) []byte { return encoder.EncodeAll(b, make([]byte, 0, len(b)/3+64)) }
func decompress(b []byte, rlen int) ([]byte, error) {
	return decoder.DecodeAll(b, make([]byte, 0, rlen))
}

// Options configures a Builder.
type Options struct {
	Key       string
	Hour      string
	TSField   string
	BlockRows int // rows per block; default 8192
	NoIndexes bool
}

// Builder accumulates rows for one segment in memory. Blocks are encoded as
// they fill, so memory holds compressed blocks plus the open block's rows;
// indexes are built incrementally and finalised at Seal.
type Builder struct {
	opts   Options
	buf    bytes.Buffer
	blocks []BlockMeta
	cur    []Row
	rows   int
	minSeq uint64
	maxSeq uint64
	raw    int64

	zones  map[string]*index.Zone
	dicts  map[string]*index.Dictionary
	hashes map[string][]uint64 // for fields that outgrew their dictionary
	stats  map[string]*FieldStats
	order  []string // field names in first-seen order
}

// NewBuilder starts an empty segment.
func NewBuilder(opts Options) *Builder {
	if opts.BlockRows <= 0 {
		opts.BlockRows = 8192
	}
	if opts.TSField == "" {
		opts.TSField = "ts"
	}
	return &Builder{
		opts:   opts,
		zones:  map[string]*index.Zone{},
		dicts:  map[string]*index.Dictionary{},
		hashes: map[string][]uint64{},
		stats:  map[string]*FieldStats{},
	}
}

// Rows is the number of rows added so far.
func (b *Builder) Rows() int { return b.rows }

// Bytes estimates the segment's size: encoded blocks plus the open block's
// raw bytes.
func (b *Builder) Bytes() int64 {
	n := int64(b.buf.Len())
	for _, r := range b.cur {
		n += int64(len(r.Raw))
	}
	return n
}

// SeqRange is the WAL sequence range the rows came from.
func (b *Builder) SeqRange() (uint64, uint64) { return b.minSeq, b.maxSeq }

// Add appends a row that came from WAL record seq.
func (b *Builder) Add(r Row, seq uint64) {
	rowID := b.rows
	b.rows++
	b.raw += int64(len(r.Raw))
	if b.minSeq == 0 || seq < b.minSeq {
		b.minSeq = seq
	}
	if seq > b.maxSeq {
		b.maxSeq = seq
	}
	if !b.opts.NoIndexes {
		for _, f := range r.Fields {
			b.observe(f.Name, f.Value, rowID)
		}
	} else {
		for _, f := range r.Fields {
			if _, ok := b.stats[f.Name]; !ok {
				b.stats[f.Name] = &FieldStats{Distinct: -1}
				b.order = append(b.order, f.Name)
			}
			b.stats[f.Name].Rows++
		}
	}
	b.cur = append(b.cur, r)
	if len(b.cur) >= b.opts.BlockRows {
		b.flushBlock()
	}
}

func (b *Builder) observe(name string, v Value, rowID int) {
	st, ok := b.stats[name]
	if !ok {
		st = &FieldStats{}
		b.stats[name] = st
		b.order = append(b.order, name)
		if v.Kind != KindMissing && v.Kind != KindNull {
			b.dicts[name] = index.NewDictionary(DictCap)
		}
	}
	if v.Kind == KindMissing {
		return
	}
	st.Rows++
	if v.IsNumeric() {
		st.Numeric++
		z := b.zones[name]
		if z == nil {
			z = &index.Zone{}
			b.zones[name] = z
		}
		z.Observe(v.Num())
	}
	if v.Kind == KindString {
		st.Strings++
	}
	if v.Kind == KindNull {
		return
	}
	key := v.Canonical()
	if d, ok := b.dicts[name]; ok {
		if d.Add(key, rowID) {
			return
		}
		// outgrew the dictionary: switch to hashes for a bloom filter,
		// seeding them with every value seen so far
		delete(b.dicts, name)
		hs := make([]uint64, 0, len(d.Values)*2)
		for _, val := range d.Values {
			hs = append(hs, index.Hash64(val))
		}
		b.hashes[name] = hs
	}
	if hs, ok := b.hashes[name]; ok {
		b.hashes[name] = append(hs, index.Hash64(key))
		return
	}
	if _, ok := b.dicts[name]; !ok {
		// first non-null value arrived after the field was seen as null only
		d := index.NewDictionary(DictCap)
		d.Add(key, rowID)
		b.dicts[name] = d
	}
}

// flushBlock encodes the open block into buf.
func (b *Builder) flushBlock() {
	if len(b.cur) == 0 {
		return
	}
	n := len(b.cur)
	// collect columns in first-seen order within the block
	cols := map[string][]Value{}
	var order []string
	for i, r := range b.cur {
		for _, f := range r.Fields {
			c, ok := cols[f.Name]
			if !ok {
				c = make([]Value, n)
				cols[f.Name] = c
				order = append(order, f.Name)
			}
			c[i] = f.Value
		}
	}
	bm := BlockMeta{FirstRow: b.rows - n, Rows: n, Zones: map[string]index.Zone{}}
	for _, name := range order {
		vals := cols[name]
		var z index.Zone
		for _, v := range vals {
			if v.IsNumeric() {
				z.Observe(v.Num())
			}
		}
		if z.Count > 0 {
			bm.Zones[name] = z
		}
		enc := EncodeColumn(vals)
		comp := compress(enc)
		bm.Columns = append(bm.Columns, ColumnMeta{Name: name, Off: int64(b.buf.Len()), CLen: uint32(len(comp)), RLen: uint32(len(enc))})
		b.buf.Write(comp)
	}
	lines := make([][]byte, n)
	for i, r := range b.cur {
		lines[i] = r.Raw
	}
	enc := EncodeRaw(lines)
	comp := compress(enc)
	bm.Raw = ColumnMeta{Name: "_raw", Off: int64(b.buf.Len()), CLen: uint32(len(comp)), RLen: uint32(len(enc))}
	b.buf.Write(comp)
	b.blocks = append(b.blocks, bm)
	b.cur = b.cur[:0:0]
}

func (b *Builder) meta() *Meta {
	m := &Meta{
		Version: version, Key: b.opts.Key, Hour: b.opts.Hour, Rows: b.rows,
		Blocks: b.blocks, Zones: map[string]index.Zone{}, Dicts: map[string]DictMeta{},
		Blooms: map[string][]byte{}, Fields: map[string]*FieldStats{}, TSField: b.opts.TSField,
		MinSeq: b.minSeq, MaxSeq: b.maxSeq, Created: time.Now().UTC(), DataBytes: int64(b.buf.Len()), RawBytes: b.raw,
	}
	for name, z := range b.zones {
		m.Zones[name] = *z
	}
	for name, st := range b.stats {
		cp := *st
		if d, ok := b.dicts[name]; ok {
			cp.HasDict = true
			cp.Distinct = d.Len()
			dm := DictMeta{Values: d.Values}
			for _, bmp := range d.Bitmaps {
				dm.Bitmaps = append(dm.Bitmaps, bmp.Bytes())
			}
			m.Dicts[name] = dm
		} else if hs, ok := b.hashes[name]; ok && st.Strings > 0 {
			cp.HasBloom = true
			cp.Distinct = -1
			bl := index.NewBloom(len(hs), BloomFP)
			for _, h := range hs {
				bl.AddHash(h)
			}
			m.Blooms[name] = bl.Bytes()
		} else if !cp.HasDict {
			cp.Distinct = -1
		}
		m.Fields[name] = &cp
	}
	return m
}

// Seal flushes the open block, writes the segment to path via a temporary
// file, fsyncs and renames it, and returns the footer.
func (b *Builder) Seal(path string) (*Meta, error) {
	b.flushBlock()
	m := b.meta()
	footer, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	cf := compress(footer)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	w := f
	hdr := make([]byte, 6)
	copy(hdr, magic)
	binary.LittleEndian.PutUint16(hdr[4:], version)
	if _, err := w.Write(hdr); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := w.Write(b.buf.Bytes()); err != nil {
		f.Close()
		return nil, err
	}
	if _, err := w.Write(cf); err != nil {
		f.Close()
		return nil, err
	}
	tail := make([]byte, 16)
	binary.LittleEndian.PutUint32(tail[0:], uint32(len(cf)))
	binary.LittleEndian.PutUint32(tail[4:], uint32(len(footer)))
	binary.LittleEndian.PutUint32(tail[8:], crc32.ChecksumIEEE(cf))
	copy(tail[12:], magic)
	if _, err := w.Write(tail); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Close(); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return nil, err
	}
	return m, nil
}

// headerLen is the fixed prefix before block data.
const headerLen = 6

// View returns a read-only view of what has been added so far: the encoded
// blocks and the rows of the still-open block. Used to query the active
// segment. The view stays valid after further Adds.
func (b *Builder) View() (*Reader, []Row) {
	data := b.buf.Bytes()
	blocks := append([]BlockMeta(nil), b.blocks...)
	m := &Meta{Version: version, Key: b.opts.Key, Hour: b.opts.Hour, Rows: b.rows - len(b.cur), Blocks: blocks, TSField: b.opts.TSField, Zones: map[string]index.Zone{}}
	r := &Reader{meta: m, r: bytes.NewReader(data), base: 0}
	return r, b.cur
}

// Reader reads columns of an open segment (file or memory).
type Reader struct {
	meta  *Meta
	r     io.ReaderAt
	base  int64 // offset of block data start (headerLen for files, 0 for memory)
	f     *os.File
	path  string
	size  int64
	dicts map[string]*index.Dictionary
	bloom map[string]*index.Bloom
}

// ErrBadSegment marks a file that failed its footer checks.
var ErrBadSegment = errors.New("segment: bad file")

// Open opens a sealed segment and verifies its header and footer.
func Open(path string) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	size := st.Size()
	if size < headerLen+16 {
		f.Close()
		return nil, fmt.Errorf("%w: %s too short", ErrBadSegment, path)
	}
	hdr := make([]byte, headerLen)
	if _, err := f.ReadAt(hdr, 0); err != nil || string(hdr[:4]) != magic {
		f.Close()
		return nil, fmt.Errorf("%w: %s bad header", ErrBadSegment, path)
	}
	tail := make([]byte, 16)
	if _, err := f.ReadAt(tail, size-16); err != nil || string(tail[12:]) != magic {
		f.Close()
		return nil, fmt.Errorf("%w: %s bad trailer", ErrBadSegment, path)
	}
	clen := int64(binary.LittleEndian.Uint32(tail[0:]))
	rlen := int(binary.LittleEndian.Uint32(tail[4:]))
	crc := binary.LittleEndian.Uint32(tail[8:])
	if clen > size-16-headerLen {
		f.Close()
		return nil, fmt.Errorf("%w: %s footer length", ErrBadSegment, path)
	}
	cf := make([]byte, clen)
	if _, err := f.ReadAt(cf, size-16-clen); err != nil {
		f.Close()
		return nil, err
	}
	if crc32.ChecksumIEEE(cf) != crc {
		f.Close()
		return nil, fmt.Errorf("%w: %s footer checksum", ErrBadSegment, path)
	}
	fb, err := decompress(cf, rlen)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %s footer: %v", ErrBadSegment, path, err)
	}
	var m Meta
	if err := json.Unmarshal(fb, &m); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %s footer json: %v", ErrBadSegment, path, err)
	}
	return &Reader{meta: &m, r: f, f: f, base: headerLen, path: path, size: size}, nil
}

// Meta returns the footer.
func (r *Reader) Meta() *Meta { return r.meta }

// Path is the file path (empty for a memory view).
func (r *Reader) Path() string { return r.path }

// Size is the file size on disk (0 for a memory view).
func (r *Reader) Size() int64 { return r.size }

// Close releases the file.
func (r *Reader) Close() error {
	if r.f != nil {
		return r.f.Close()
	}
	return nil
}

// Dict returns the dictionary for a field, or nil.
func (r *Reader) Dict(field string) *index.Dictionary {
	if r.dicts == nil {
		r.dicts = map[string]*index.Dictionary{}
	}
	if d, ok := r.dicts[field]; ok {
		return d
	}
	dm, ok := r.meta.Dicts[field]
	if !ok {
		r.dicts[field] = nil
		return nil
	}
	d := &index.Dictionary{Values: dm.Values, Cap: DictCap}
	for _, bb := range dm.Bitmaps {
		d.Bitmaps = append(d.Bitmaps, index.BitmapFromBytes(bb))
	}
	r.dicts[field] = d
	return d
}

// Bloom returns the bloom filter for a field, or nil.
func (r *Reader) Bloom(field string) *index.Bloom {
	if r.bloom == nil {
		r.bloom = map[string]*index.Bloom{}
	}
	if b, ok := r.bloom[field]; ok {
		return b
	}
	bb, ok := r.meta.Blooms[field]
	if !ok {
		r.bloom[field] = nil
		return nil
	}
	b := index.BloomFromBytes(bb)
	r.bloom[field] = b
	return b
}

func (r *Reader) readColumn(cm ColumnMeta) ([]byte, error) {
	buf := make([]byte, cm.CLen)
	if _, err := r.r.ReadAt(buf, r.base+cm.Off); err != nil {
		return nil, err
	}
	return decompress(buf, int(cm.RLen))
}

// Column decodes one field's column of block bi. ok is false if the block
// has no such column (every row lacks the field).
func (r *Reader) Column(bi int, field string) (vals []Value, bytesRead int, ok bool, err error) {
	bm := &r.meta.Blocks[bi]
	for _, cm := range bm.Columns {
		if cm.Name == field {
			data, err := r.readColumn(cm)
			if err != nil {
				return nil, 0, true, err
			}
			vals, err := DecodeColumn(data)
			return vals, int(cm.CLen), true, err
		}
	}
	return nil, 0, false, nil
}

// Raw decodes the raw lines of block bi.
func (r *Reader) Raw(bi int) (lines [][]byte, bytesRead int, err error) {
	bm := &r.meta.Blocks[bi]
	data, err := r.readColumn(bm.Raw)
	if err != nil {
		return nil, 0, err
	}
	lines, err = DecodeRaw(data)
	return lines, int(bm.Raw.CLen), err
}

// FieldNames lists the fields in the footer, sorted.
func (m *Meta) FieldNames() []string {
	out := make([]string, 0, len(m.Fields))
	for k := range m.Fields {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
