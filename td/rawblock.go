package td

import (
	"context"
	"fmt"

	"github.com/maczh/td-go/v3/rawblock"
	"github.com/maczh/td-go/v3/types"
)

// WriteRawBlock writes a serialized SSDataBlock to an existing table. Columns
// names the destination columns in block order; empty means the full schema.
// Timestamp integers retain the destination database's precision.
func (c *Client) WriteRawBlock(ctx context.Context, db, table string, columns []string, data []byte) (int64, error) {
	b, err := rawblock.Parse(data)
	if err != nil {
		return 0, err
	}
	if len(columns) != 0 && len(columns) != b.Cols() {
		return 0, ErrRowLength
	}
	if c == nil || c.native == nil {
		return 0, ErrNoNative
	}
	if db == "" {
		db = c.DB()
	}
	n := c.native
	n.mu.Lock()
	err = n.checkRawBlock(ctx, db, table, columns, b)
	n.mu.Unlock()
	if err != nil {
		return 0, err
	}
	rows := make([]Row, b.Rows())
	for i := range rows {
		v, err := b.Row(i)
		if err != nil {
			return 0, err
		}
		for j := range v {
			col, _ := b.Col(j)
			if col.Type() == types.Decimal || col.Type() == types.Decimal64 {
				raw, e := col.DecimalMantissa(i)
				if e != nil {
					return 0, e
				}
				if raw == nil {
					v[j] = nil
				} else {
					v[j] = raw
				}
			}
		}
		rows[i] = Row(v)
	}
	return c.WriteRows(ctx, db, Batch{Table: table, Columns: columns, Rows: rows})
}

func (n *nativeSession) checkRawBlock(ctx context.Context, db, table string, names []string, b *rawblock.Block) error {
	if db == "" || table == "" {
		return fmt.Errorf("td: raw block needs database and table names")
	}
	if err := n.ensure(ctx); err != nil {
		return err
	}
	l, err := n.layout(ctx, db)
	if err != nil {
		return err
	}
	m, err := n.metaOf(ctx, l, table)
	if err != nil {
		return err
	}
	idx, err := columnSet(m, names)
	if err != nil {
		return err
	}
	if len(idx) != b.Cols() {
		return ErrRowLength
	}
	for j, i := range idx {
		col, _ := b.Col(j)
		if col.Type() != m.Columns[i].Type {
			return fmt.Errorf("td: raw block column %d: %w", j, ErrType)
		}
	}
	return nil
}
