package segment

import (
	"fmt"

	"github.com/Esoteriikos/partitioned-log-engine-with-query-planner/internal/index"
)

const (
	maxBlockRows  = 1 << 24
	maxColumnSize = 1 << 30 // decoded
)

// check makes sure that everything the footer says can be acted on: offsets
// inside the file, row ids inside the segment, indexes of the right size.
// The checksum already proves the footer is what was written; this keeps a
// bug or a forged file from becoming a panic or a wrong answer later.
func (m *Meta) check(dataLen int64) error {
	if m.Version != version {
		return fmt.Errorf("version %d, this program reads %d", m.Version, version)
	}
	column := func(c ColumnMeta) error {
		if c.Off < 0 || c.Off > dataLen || int64(c.CLen) > dataLen-c.Off || c.RLen > maxColumnSize {
			return fmt.Errorf("column %q lies outside the file", c.Name)
		}
		return nil
	}
	rows := 0
	for i, b := range m.Blocks {
		if b.FirstRow != rows || b.Rows <= 0 || b.Rows > maxBlockRows {
			return fmt.Errorf("block %d has rows %d+%d after row %d", i, b.FirstRow, b.Rows, rows)
		}
		rows += b.Rows
		for _, c := range append(b.Columns[:len(b.Columns):len(b.Columns)], b.Raw) {
			if err := column(c); err != nil {
				return fmt.Errorf("block %d: %w", i, err)
			}
		}
	}
	if rows != m.Rows {
		return fmt.Errorf("%d rows in blocks, %d in all", rows, m.Rows)
	}
	for name, st := range m.Fields {
		if st == nil {
			return fmt.Errorf("field %q has no statistics", name)
		}
		d, b := m.Dicts[name], m.Blooms[name]
		if st.HasDict && (len(d.Values) == 0 && st.Rows > 0 && st.Distinct != 0 || len(d.Values) != len(d.Bitmaps)) {
			return fmt.Errorf("field %q has a broken dictionary", name)
		}
		for i, v := range d.Values {
			if _, err := ValueFromKey(string(v)); err != nil {
				return fmt.Errorf("field %q: %w", name, err)
			}
			if len(d.Bitmaps[i])%8 != 0 || len(d.Bitmaps[i]) > (rows+63)/64*8 {
				return fmt.Errorf("field %q has a bitmap of %d bytes for %d rows", name, len(d.Bitmaps[i]), rows)
			}
		}
		if st.HasBloom && index.BloomFromBytes(b) == nil {
			return fmt.Errorf("field %q has a broken bloom filter", name)
		}
	}
	return nil
}
