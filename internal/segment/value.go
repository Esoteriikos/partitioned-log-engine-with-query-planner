// Package segment implements the on-disk segment format: blocks of rows
// where each top-level JSON field is its own zstd-compressed column, next to
// a column of the raw lines, with a footer holding block metadata and the
// per-segment indexes.
package segment

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
)

// Kind tags a Value.
type Kind uint8

const (
	KindMissing Kind = iota // the row has no such field
	KindNull
	KindBool
	KindInt
	KindFloat
	KindString
)

// Value is one cell: a tagged variant.
type Value struct {
	Kind Kind
	I    int64
	F    float64
	S    string
	B    bool
}

// Missing is the Value for a field the row does not have.
var Missing = Value{}

// IsNumeric reports whether the value is an int or float.
func (v Value) IsNumeric() bool { return v.Kind == KindInt || v.Kind == KindFloat }

// Num returns the value as float64 (0 if not numeric).
func (v Value) Num() float64 {
	switch v.Kind {
	case KindInt:
		return float64(v.I)
	case KindFloat:
		return v.F
	}
	return 0
}

// AppendKey appends the dictionary key for v: a type tag and the value. The
// tag keeps the string "500" and the number 500 apart, as the query language
// does.
func (v Value) AppendKey(dst []byte) []byte {
	switch v.Kind {
	case KindString:
		return append(append(dst, 's'), v.S...)
	case KindInt:
		return strconv.AppendInt(append(dst, 'i'), v.I, 10)
	case KindFloat:
		return strconv.AppendFloat(append(dst, 'f'), v.F, 'g', -1, 64)
	case KindBool:
		return strconv.AppendBool(append(dst, 'b'), v.B)
	}
	return dst
}

// ValueFromKey is the inverse of AppendKey.
func ValueFromKey(k string) (Value, error) {
	if k == "" {
		return Value{}, errors.New("segment: empty dictionary key")
	}
	rest := k[1:]
	switch k[0] {
	case 's':
		return Value{Kind: KindString, S: rest}, nil
	case 'i':
		i, err := strconv.ParseInt(rest, 10, 64)
		return Value{Kind: KindInt, I: i}, err
	case 'f':
		f, err := strconv.ParseFloat(rest, 64)
		return Value{Kind: KindFloat, F: f}, err
	case 'b':
		return Value{Kind: KindBool, B: rest == "true"}, nil
	}
	return Value{}, errors.New("segment: bad dictionary key")
}

// Canonical is the plain string form, used as the partition key.
func (v Value) Canonical() string {
	switch v.Kind {
	case KindString:
		return v.S
	case KindInt:
		return strconv.FormatInt(v.I, 10)
	case KindFloat:
		if v.F == math.Trunc(v.F) && math.Abs(v.F) < 1e15 {
			return strconv.FormatInt(int64(v.F), 10)
		}
		return strconv.FormatFloat(v.F, 'g', -1, 64)
	case KindBool:
		if v.B {
			return "true"
		}
		return "false"
	case KindNull:
		return "null"
	}
	return ""
}

// Field is a named value in a row.
type Field struct {
	Name  string
	Value Value
}

// Row is a parsed log line.
type Row struct {
	TS     int64 // unix milliseconds
	Key    string
	Fields []Field
	Raw    []byte
}

// ParseOptions says which fields carry the timestamp and partition key.
type ParseOptions struct {
	TSField  string // default "ts"
	KeyField string // default "service"
	Now      func() time.Time
}

func (o ParseOptions) withDefaults() ParseOptions {
	if o.TSField == "" {
		o.TSField = "ts"
	}
	if o.KeyField == "" {
		o.KeyField = "service"
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return o
}

// ErrNotObject is returned for a line that is not a JSON object.
var ErrNotObject = errors.New("line is not a JSON object")

// ParseLine turns one JSON line into a Row. The timestamp field is replaced
// in Fields by its millisecond value (the raw line is kept unchanged). A line
// without a readable timestamp gets opts.Now. Nested objects and arrays are
// stored as their JSON text, and the last of a repeated field wins.
func ParseLine(line []byte, opts ParseOptions) (Row, error) {
	opts = opts.withDefaults()
	raw := bytes.TrimSpace(line)
	if len(raw) == 0 || raw[0] != '{' {
		return Row{}, ErrNotObject
	}
	if !json.Valid(raw) {
		return Row{}, errors.New("line is not valid JSON")
	}
	// One copy of the line backs the raw bytes, one string backs the fields.
	src := string(raw)
	row := Row{Raw: append([]byte(nil), raw...), Fields: make([]Field, 0, 16)}
	p := objectScanner{s: src, i: 1}
	for {
		name, val, ok := p.next()
		if !ok {
			break
		}
		row.set(validName(name), toValue(val))
	}
	haveTS := false
	for i := range row.Fields {
		f := &row.Fields[i]
		if f.Name == opts.TSField {
			if ms, ok := parseTS(f.Value); ok {
				row.TS, haveTS = ms, true
			}
		}
		if f.Name == opts.KeyField {
			row.Key = PartitionKey(f.Value.Canonical())
		}
	}
	if !haveTS {
		row.TS = opts.Now().UnixMilli()
	}
	row.set(opts.TSField, Value{Kind: KindInt, I: row.TS})
	if row.Key == "" {
		row.Key = NoKey
	}
	return row, nil
}

// NoKey is the partition of lines whose key field is missing or empty.
const NoKey = "_"

// PartitionKey is the key of the partition for lines whose key field holds v.
func PartitionKey(v string) string {
	if v == "" {
		return NoKey
	}
	return validName(v)
}

// validName replaces bytes that are not UTF-8. Names and keys are kept in
// JSON, which would replace them too, and then no longer match.
func validName(s string) string { return strings.ToValidUTF8(s, "\uFFFD") }

// set adds a field or replaces an earlier one of the same name.
func (r *Row) set(name string, v Value) {
	for i := range r.Fields {
		if r.Fields[i].Name == name {
			r.Fields[i].Value = v
			return
		}
	}
	r.Fields = append(r.Fields, Field{Name: name, Value: v})
}

// objectScanner walks the top level of a JSON object already known to be
// valid, returning each name and the text of each value.
type objectScanner struct {
	s string
	i int
}

func (p *objectScanner) space() {
	for p.s[p.i] == ' ' || p.s[p.i] == '\t' || p.s[p.i] == '\n' || p.s[p.i] == '\r' || p.s[p.i] == ',' || p.s[p.i] == ':' {
		p.i++
	}
}

// skipString moves past the string starting at i.
func (p *objectScanner) skipString() {
	for p.i++; p.s[p.i] != '"'; p.i++ {
		if p.s[p.i] == '\\' {
			p.i++
		}
	}
	p.i++
}

func (p *objectScanner) next() (name, val string, ok bool) {
	p.space()
	if p.s[p.i] == '}' {
		return "", "", false
	}
	start := p.i
	p.skipString()
	name = unquote(p.s[start:p.i])
	p.space()
	start = p.i
	switch p.s[p.i] {
	case '"':
		p.skipString()
	case '{', '[':
		depth := 0
		for {
			c := p.s[p.i]
			if c == '"' {
				p.skipString()
				continue
			}
			p.i++
			if c == '{' || c == '[' {
				depth++
			} else if c == '}' || c == ']' {
				if depth--; depth == 0 {
					break
				}
			}
		}
	default:
		for c := p.s[p.i]; c != ',' && c != '}' && c > ' '; c = p.s[p.i] {
			p.i++
		}
	}
	return name, p.s[start:p.i], true
}

func unquote(q string) string {
	if strings.IndexByte(q, '\\') < 0 {
		return q[1 : len(q)-1]
	}
	var s string
	if err := json.Unmarshal([]byte(q), &s); err != nil {
		return q[1 : len(q)-1]
	}
	return s
}

func toValue(s string) Value {
	switch s[0] {
	case '"':
		return Value{Kind: KindString, S: unquote(s)}
	case 'n':
		return Value{Kind: KindNull}
	case 't', 'f':
		return Value{Kind: KindBool, B: s[0] == 't'}
	case '{', '[':
		return Value{Kind: KindString, S: s}
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		return Value{Kind: KindInt, I: i}
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return Value{Kind: KindFloat, F: f}
	}
	return Value{Kind: KindString, S: s} // a number outside float64
}

// parseTS accepts RFC 3339 strings and numbers in seconds, milliseconds,
// microseconds or nanoseconds (told apart by magnitude).
func parseTS(v Value) (int64, bool) {
	switch v.Kind {
	case KindString:
		if t, err := time.Parse(time.RFC3339Nano, v.S); err == nil {
			return t.UnixMilli(), true
		}
		if t, err := time.Parse("2006-01-02 15:04:05", v.S); err == nil {
			return t.UnixMilli(), true
		}
		return 0, false
	case KindInt:
		return numToMillis(float64(v.I)), true
	case KindFloat:
		return numToMillis(v.F), true
	}
	return 0, false
}

func numToMillis(n float64) int64 {
	a := math.Abs(n)
	switch {
	case a < 1e11: // seconds
		return int64(n * 1000)
	case a < 1e14: // milliseconds
		return int64(n)
	case a < 1e17: // microseconds
		return int64(n / 1000)
	default: // nanoseconds
		return int64(n / 1e6)
	}
}

// ParseTimeLiteral parses a query time literal to milliseconds: RFC 3339,
// a date, a bare number (same magnitude rules as parseTS), or now±duration.
func ParseTimeLiteral(s string, now time.Time) (int64, bool) {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UnixMilli(), true
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.UnixMilli(), true
	}
	if t, err := time.Parse("2006-01-02 15:04:05", s); err == nil {
		return t.UnixMilli(), true
	}
	if strings.HasPrefix(s, "now") {
		rest := s[3:]
		if rest == "" {
			return now.UnixMilli(), true
		}
		sign := int64(1)
		if rest[0] == '-' {
			sign = -1
		} else if rest[0] != '+' {
			return 0, false
		}
		d, err := time.ParseDuration(rest[1:])
		if err != nil {
			// allow d suffix
			if strings.HasSuffix(rest, "d") {
				if n, err2 := strconv.Atoi(rest[1 : len(rest)-1]); err2 == nil {
					d = time.Duration(n) * 24 * time.Hour
					return now.Add(time.Duration(sign) * d).UnixMilli(), true
				}
			}
			return 0, false
		}
		return now.Add(time.Duration(sign) * d).UnixMilli(), true
	}
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		return numToMillis(f), true
	}
	return 0, false
}

// --- column encoding -------------------------------------------------------

// EncodeColumn serialises values: count u32, then kind byte + payload each.
func EncodeColumn(vals []Value) []byte {
	out := make([]byte, 4, 4+len(vals)*4)
	binary.LittleEndian.PutUint32(out, uint32(len(vals)))
	var tmp [binary.MaxVarintLen64]byte
	for _, v := range vals {
		out = append(out, byte(v.Kind))
		switch v.Kind {
		case KindBool:
			if v.B {
				out = append(out, 1)
			} else {
				out = append(out, 0)
			}
		case KindInt:
			n := binary.PutVarint(tmp[:], v.I)
			out = append(out, tmp[:n]...)
		case KindFloat:
			binary.LittleEndian.PutUint64(tmp[:8], math.Float64bits(v.F))
			out = append(out, tmp[:8]...)
		case KindString:
			n := binary.PutUvarint(tmp[:], uint64(len(v.S)))
			out = append(out, tmp[:n]...)
			out = append(out, v.S...)
		}
	}
	return out
}

var errShort = errors.New("segment: short column")

// DecodeColumn is the inverse of EncodeColumn.
func DecodeColumn(data []byte) ([]Value, error) {
	if len(data) < 4 {
		return nil, errShort
	}
	n := int(binary.LittleEndian.Uint32(data))
	data = data[4:]
	if n > len(data) {
		return nil, errShort // every value takes at least one byte
	}
	vals := make([]Value, n)
	for i := 0; i < n; i++ {
		if len(data) < 1 {
			return nil, errShort
		}
		k := Kind(data[0])
		data = data[1:]
		switch k {
		case KindMissing, KindNull:
			vals[i].Kind = k
		case KindBool:
			if len(data) < 1 {
				return nil, errShort
			}
			vals[i] = Value{Kind: KindBool, B: data[0] == 1}
			data = data[1:]
		case KindInt:
			x, m := binary.Varint(data)
			if m <= 0 {
				return nil, errShort
			}
			vals[i] = Value{Kind: KindInt, I: x}
			data = data[m:]
		case KindFloat:
			if len(data) < 8 {
				return nil, errShort
			}
			vals[i] = Value{Kind: KindFloat, F: math.Float64frombits(binary.LittleEndian.Uint64(data))}
			data = data[8:]
		case KindString:
			l, m := binary.Uvarint(data)
			if m <= 0 || uint64(len(data)-m) < l {
				return nil, errShort
			}
			vals[i] = Value{Kind: KindString, S: string(data[m : m+int(l)])}
			data = data[m+int(l):]
		default:
			return nil, errors.New("segment: bad value kind")
		}
	}
	return vals, nil
}

// EncodeRaw serialises raw lines: count u32, then uvarint len + bytes each.
func EncodeRaw(lines [][]byte) []byte {
	size := 4
	for _, l := range lines {
		size += len(l) + 5
	}
	out := make([]byte, 4, size)
	binary.LittleEndian.PutUint32(out, uint32(len(lines)))
	var tmp [binary.MaxVarintLen64]byte
	for _, l := range lines {
		n := binary.PutUvarint(tmp[:], uint64(len(l)))
		out = append(out, tmp[:n]...)
		out = append(out, l...)
	}
	return out
}

// DecodeRaw is the inverse of EncodeRaw. The returned slices alias data.
func DecodeRaw(data []byte) ([][]byte, error) {
	if len(data) < 4 {
		return nil, errShort
	}
	n := int(binary.LittleEndian.Uint32(data))
	data = data[4:]
	if n > len(data) {
		return nil, errShort
	}
	out := make([][]byte, n)
	for i := 0; i < n; i++ {
		l, m := binary.Uvarint(data)
		if m <= 0 || uint64(len(data)-m) < l {
			return nil, errShort
		}
		out[i] = data[m : m+int(l)]
		data = data[m+int(l):]
	}
	return out, nil
}
