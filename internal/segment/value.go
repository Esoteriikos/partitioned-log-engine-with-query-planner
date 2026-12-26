// Package segment implements the on-disk segment format: blocks of rows
// where each top-level JSON field is its own zstd-compressed column, next to
// a column of the raw lines, with a footer holding block metadata and the
// per-segment indexes.
package segment

import (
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

// Canonical is the string form used as a dictionary key, so that the query
// literal 500 and the stored int 500 meet in the same bitmap.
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
// in Fields by its millisecond value (the raw line is kept unchanged).
// Nested objects and arrays are stored as their JSON text.
func ParseLine(line []byte, opts ParseOptions) (Row, error) {
	opts = opts.withDefaults()
	trimmed := strings.TrimSpace(string(line))
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return Row{}, ErrNotObject
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(trimmed), &m); err != nil {
		return Row{}, err
	}
	row := Row{Raw: []byte(trimmed), Fields: make([]Field, 0, len(m))}
	haveTS := false
	for name, raw := range m {
		v := rawToValue(raw)
		if name == opts.TSField {
			if ms, ok := parseTS(v); ok {
				v = Value{Kind: KindInt, I: ms}
				row.TS = ms
				haveTS = true
			}
		}
		if name == opts.KeyField {
			row.Key = v.Canonical()
		}
		row.Fields = append(row.Fields, Field{Name: name, Value: v})
	}
	if !haveTS {
		row.TS = opts.Now().UnixMilli()
		row.Fields = append(row.Fields, Field{Name: opts.TSField, Value: Value{Kind: KindInt, I: row.TS}})
	}
	if row.Key == "" {
		row.Key = "_"
	}
	return row, nil
}

func rawToValue(raw json.RawMessage) Value {
	if len(raw) == 0 {
		return Value{Kind: KindNull}
	}
	switch raw[0] {
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return Value{Kind: KindString, S: string(raw)}
		}
		return Value{Kind: KindString, S: s}
	case 'n':
		return Value{Kind: KindNull}
	case 't':
		return Value{Kind: KindBool, B: true}
	case 'f':
		return Value{Kind: KindBool, B: false}
	case '{', '[':
		return Value{Kind: KindString, S: string(raw)}
	default:
		s := string(raw)
		if i, err := strconv.ParseInt(s, 10, 64); err == nil {
			return Value{Kind: KindInt, I: i}
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil {
			return Value{Kind: KindFloat, F: f}
		}
		return Value{Kind: KindString, S: s}
	}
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
