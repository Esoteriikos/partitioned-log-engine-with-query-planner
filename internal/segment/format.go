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
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/vfs"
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

// Size is the size of a field's column in the block after decompression.
func (b *BlockMeta) Size(field string) uint32 {
	for i := range b.Columns {
		if b.Columns[i].Name == field {
			return b.Columns[i].RLen
		}
	}
	return 0
}

// DictMeta is a serialised dictionary.
type DictMeta struct {
	Values  [][]byte `json:"values"` // bytes, because a log value need not be valid UTF-8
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
	Without   index.Set              `json:"without,omitempty"`    // kinds of index not built
	NoIndexes bool                   `json:"no_indexes,omitempty"` // older files: none were built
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
	decoder, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(maxColumnSize))
)

func compress(b []byte) []byte { return encoder.EncodeAll(b, make([]byte, 0, len(b)/3+64)) }

// decompress expects rlen bytes, but does not set them all aside on the word
// of a length field alone.
func decompress(b []byte, rlen int) ([]byte, error) {
	out, err := decoder.DecodeAll(b, make([]byte, 0, min(rlen, 64*len(b)+1024)))
	if err == nil && len(out) != rlen {
		err = fmt.Errorf("segment: %d bytes after decompression, expected %d", len(out), rlen)
	}
	return out, err
}

// Options configures a Builder.
type Options struct {
	Key       string
	Hour      string
	TSField   string
	BlockRows int       // rows per block; default 8192
	Without   index.Set // kinds of index not to build
	FS        vfs.FS    // default the operating system's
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
	open   int64 // raw bytes of the open block
	fields map[string]*fieldState
	key    []byte // scratch for dictionary keys
}

// fieldState is what the builder knows about one field so far.
type fieldState struct {
	stats  FieldStats
	zone   index.Zone
	dict   *index.Dictionary // nil once the field has too many values
	hashes []uint64          // of its string values, once dict is gone
}

// NewBuilder starts an empty segment.
func NewBuilder(opts Options) *Builder {
	if opts.BlockRows <= 0 {
		opts.BlockRows = 8192
	}
	if opts.TSField == "" {
		opts.TSField = "ts"
	}
	if opts.FS == nil {
		opts.FS = vfs.OS
	}
	return &Builder{opts: opts, fields: map[string]*fieldState{}}
}

// Rows is the number of rows added so far.
func (b *Builder) Rows() int { return b.rows }

// Bytes estimates the segment's size: encoded blocks plus the open block's
// raw bytes.
func (b *Builder) Bytes() int64 { return int64(b.buf.Len()) + b.open }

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
	b.open += int64(len(r.Raw))
	for _, f := range r.Fields {
		b.observe(f.Name, f.Value, rowID)
	}
	b.cur = append(b.cur, r)
	if len(b.cur) >= b.opts.BlockRows {
		b.flushBlock()
	}
}

func (b *Builder) observe(name string, v Value, rowID int) {
	st := b.fields[name]
	if st == nil {
		st = &fieldState{}
		if !b.opts.Without.Has(index.Bitmaps) {
			st.dict = index.NewDictionary(DictCap)
		}
		b.fields[strings.Clone(name)] = st
	}
	st.stats.Rows++
	if v.IsNumeric() {
		st.stats.Numeric++
	}
	if v.Kind == KindString {
		st.stats.Strings++
	}
	if v.Kind == KindNull {
		return
	}
	if v.IsNumeric() && !b.opts.Without.Has(index.Zones) {
		st.zone.Observe(v.Num())
	}
	if st.dict != nil {
		b.key = v.AppendKey(b.key[:0])
		if st.dict.Add(b.key, rowID) {
			return
		}
		// Too many values for bitmaps. Strings fall back to a bloom filter,
		// which must also hold every value the dictionary had.
		for _, k := range st.dict.Values {
			if k[0] == 's' && !b.opts.Without.Has(index.Blooms) {
				st.hashes = append(st.hashes, index.Hash64(k[1:]))
			}
		}
		st.dict = nil
	}
	if v.Kind == KindString && !b.opts.Without.Has(index.Blooms) {
		st.hashes = append(st.hashes, index.Hash64(v.S))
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
		if z.Count > 0 && !b.opts.Without.Has(index.Zones) {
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
	b.cur = nil // a View may still hold the old slice
	b.open = 0
}

func (b *Builder) meta() *Meta {
	m := &Meta{
		Version: version, Key: b.opts.Key, Hour: b.opts.Hour, Rows: b.rows,
		Blocks: b.blocks, Zones: map[string]index.Zone{}, Dicts: map[string]DictMeta{},
		Blooms: map[string][]byte{}, Fields: map[string]*FieldStats{}, TSField: b.opts.TSField, Without: b.opts.Without,
		MinSeq: b.minSeq, MaxSeq: b.maxSeq, Created: time.Now().UTC(), DataBytes: int64(b.buf.Len()), RawBytes: b.raw,
	}
	for name, f := range b.fields {
		st := f.stats
		st.Distinct = -1
		if f.zone.Count > 0 {
			m.Zones[name] = f.zone
		}
		if f.dict != nil {
			st.HasDict = true
			st.Distinct = f.dict.Len()
			dm := DictMeta{Values: make([][]byte, 0, f.dict.Len())}
			for i, bmp := range f.dict.Bitmaps {
				dm.Values = append(dm.Values, []byte(f.dict.Values[i]))
				dm.Bitmaps = append(dm.Bitmaps, bmp.Bytes())
			}
			m.Dicts[name] = dm
		} else if len(f.hashes) > 0 {
			st.HasBloom = true
			hs := slices.Clone(f.hashes)
			slices.Sort(hs)
			hs = slices.Compact(hs) // size the filter for distinct values
			bl := index.NewBloom(len(hs), BloomFP)
			for _, h := range hs {
				bl.AddHash(h)
			}
			m.Blooms[name] = bl.Bytes()
		}
		m.Fields[name] = &st
	}
	return m
}

// Finish encodes the open block. After it, and with no further Adds, Seal
// only reads the builder, so it can run while Views are in use.
func (b *Builder) Finish() { b.flushBlock() }

// Seal flushes the open block, writes the segment to path via a temporary
// file, fsyncs and renames it, and returns the footer. The directory must
// exist.
func (b *Builder) Seal(path string) (*Meta, error) {
	b.flushBlock()
	m := b.meta()
	footer, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	cf := compress(footer)
	tmp := path + ".tmp"
	f, err := b.opts.FS.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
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
	if err := b.opts.FS.Rename(tmp, path); err != nil {
		return nil, err
	}
	return m, b.opts.FS.SyncDir(filepath.Dir(path))
}

// headerLen is the fixed prefix before block data.
const headerLen = 6

// View returns a read-only view of what has been added so far: the encoded
// blocks and the rows of the still-open block. Used to query the active
// segment. The view stays valid after further Adds. Its Meta has no field
// statistics or segment-wide indexes (Fields is nil), only per-block zones.
func (b *Builder) View() (*Reader, []Row) {
	data := b.buf.Bytes()
	blocks := append([]BlockMeta(nil), b.blocks...)
	m := &Meta{Version: version, Key: b.opts.Key, Hour: b.opts.Hour, Rows: b.rows - len(b.cur), Blocks: blocks, TSField: b.opts.TSField, Without: b.opts.Without, DataBytes: int64(len(data))}
	r := &Reader{meta: m, r: bytes.NewReader(data), base: 0}
	return r, b.cur
}

// Reader reads columns of an open segment (file or memory).
type Reader struct {
	meta   *Meta
	fields map[string]*FieldInfo // nil for a memory view
	r      io.ReaderAt
	base   int64 // offset of block data start (headerLen for files, 0 for memory)
	f      vfs.File
	path   string
	size   int64
}

// FieldInfo is everything the footer says about one field, in one place, so the
// planner looks a field up once per segment. The dictionary and the bloom
// filter are decoded on first use.
type FieldInfo struct {
	Stats FieldStats
	Zone  index.Zone

	dictOnce  sync.Once
	dictMeta  DictMeta
	dict      *Dict
	bloomOnce sync.Once
	bloomData []byte
	bloom     *index.Bloom
}

// Dict is a decoded dictionary: Values[i] occurs in exactly the rows of
// Bitmaps[i], and every non-null value of the field is listed.
type Dict struct {
	Values  []Value
	Bitmaps []*index.Bitmap
}

// ErrBadSegment marks a file that failed its footer checks.
var ErrBadSegment = errors.New("segment: bad file")

// Open opens a sealed segment and verifies its header and footer.
func Open(path string) (*Reader, error) { return OpenFS(vfs.OS, path) }

// OpenFS is Open on another file system.
func OpenFS(fsys vfs.FS, path string) (*Reader, error) {
	f, err := vfs.Open(fsys, path)
	if err != nil {
		return nil, err
	}
	size, err := f.Size()
	if err != nil {
		f.Close()
		return nil, err
	}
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
	if v := binary.LittleEndian.Uint16(hdr[4:]); int(v) != m.Version {
		f.Close()
		return nil, fmt.Errorf("%w: %s header version %d, footer version %d", ErrBadSegment, path, v, m.Version)
	}
	if err := m.check(size - 16 - clen - headerLen); err != nil {
		f.Close()
		return nil, fmt.Errorf("%w: %s: %v", ErrBadSegment, path, err)
	}
	if m.NoIndexes {
		m.Without = index.All
	}
	r := &Reader{meta: &m, r: f, f: f, base: headerLen, path: path, size: size, fields: make(map[string]*FieldInfo, len(m.Fields))}
	for name, st := range m.Fields {
		r.fields[name] = &FieldInfo{Stats: *st, Zone: m.Zones[name], dictMeta: m.Dicts[name], bloomData: m.Blooms[name]}
	}
	return r, nil
}

// Field returns what the footer records about a field, or nil if no row has
// it. For a memory view it is always nil; see HasFields.
func (r *Reader) Field(name string) *FieldInfo { return r.fields[name] }

// HasFields is false for a memory view, which records nothing about fields
// over the whole segment.
func (r *Reader) HasFields() bool { return r.fields != nil }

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

// Dict returns the field's dictionary, or nil if it has none.
func (f *FieldInfo) Dict() *Dict {
	if f == nil || !f.Stats.HasDict {
		return nil
	}
	f.dictOnce.Do(func() {
		d := &Dict{}
		for i, k := range f.dictMeta.Values {
			v, err := ValueFromKey(string(k))
			if err != nil {
				return // unreadable: scan instead of trusting it
			}
			d.Values = append(d.Values, v)
			d.Bitmaps = append(d.Bitmaps, index.BitmapFromBytes(f.dictMeta.Bitmaps[i]))
		}
		f.dict = d
	})
	return f.dict
}

// Bloom returns the field's bloom filter, or nil if it has none.
func (f *FieldInfo) Bloom() *index.Bloom {
	if f == nil || !f.Stats.HasBloom {
		return nil
	}
	f.bloomOnce.Do(func() { f.bloom = index.BloomFromBytes(f.bloomData) })
	return f.bloom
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
			if err == nil && len(vals) != bm.Rows {
				err = fmt.Errorf("segment: column %q has %d values for %d rows", field, len(vals), bm.Rows)
			}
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
	if err == nil && len(lines) != bm.Rows {
		err = fmt.Errorf("segment: %d lines for %d rows", len(lines), bm.Rows)
	}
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
