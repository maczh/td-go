package driver

import (
	"context"
	"fmt"
	"io"
	"reflect"
	"time"

	"github.com/maczh/td-go/v2/td"
	"github.com/maczh/td-go/v2/types"

	sqlDriver "database/sql/driver"
)

// cursor is the part of a result set a rows walks. Naming it, rather than holding
// *td.Rows, is what lets the mapping below be tested without a server: a wrong Go type in
// a slot is silently wrong in production, and TD_LIVE is not a CI gate. td.Rows still
// satisfies it by construction, which the assertion below turns into a compile error the
// moment a getter's signature moves.
type cursor interface {
	Next(ctx context.Context) bool
	Err() error
	Close() error
	IsNull(i int) bool
	Value(i int) (any, error)
	Time(i int) (time.Time, error)
	Bytes(i int) ([]byte, error)
}

var (
	_ cursor                                   = (*td.Rows)(nil)
	_ sqlDriver.Rows                           = (*rows)(nil)
	_ sqlDriver.RowsColumnTypeScanType         = (*rows)(nil)
	_ sqlDriver.RowsColumnTypeDatabaseTypeName = (*rows)(nil)
	_ sqlDriver.RowsColumnTypeLength           = (*rows)(nil)
	_ sqlDriver.RowsColumnTypePrecisionScale   = (*rows)(nil)
)

// rows is a td result set wearing the database/sql interface.
//
// The values keep the Go type the block holds: int8 for a TINYINT, uint64 for a BIGINT
// UNSIGNED, time.Time for a TIMESTAMP, string for a DECIMAL, []byte for JSON. That is
// what the official WebSocket driver returns, so a Scan that works there works here, and
// it is more information than flattening everything to int64 and float64 would give a
// caller scanning into an any.
type rows struct {
	ctx    context.Context
	r      cursor
	fields []td.Field
}

func (x *rows) Columns() []string {
	out := make([]string, len(x.fields))
	for i, f := range x.fields {
		out[i] = f.Name
	}
	return out
}

func (x *rows) Close() error { return x.r.Close() }

// Next fills dest with the current row, or reports io.EOF when the result is spent.
//
// Blocks are pulled one fetch at a time from here, so a result larger than a block costs
// a round trip per block and nothing per row.
func (x *rows) Next(dest []sqlDriver.Value) error {
	if len(dest) != len(x.fields) {
		return fmt.Errorf("driver: %d destination slots for %d columns", len(dest), len(x.fields))
	}
	if !x.r.Next(x.ctx) {
		if err := x.r.Err(); err != nil {
			return err
		}
		return io.EOF
	}
	for i := range x.fields {
		v, err := x.value(i)
		if err != nil {
			return err
		}
		dest[i] = v
	}
	return nil
}

// value reads one cell in the Go type its column declares.
func (x *rows) value(i int) (sqlDriver.Value, error) {
	if x.r.IsNull(i) {
		return nil, nil
	}
	switch x.fields[i].Type {
	case types.Timestamp:
		// The block holds an offset-free count; Time applies the unit the result
		// metadata reported, which is the only place it is written down.
		return x.r.Time(i)
	case types.JSON:
		// JSON is text on the wire and []byte to a scanner, matching the official
		// driver: a caller who wants the string asks for it.
		return x.r.Bytes(i)
	default:
		return x.r.Value(i)
	}
}

// ColumnTypeDatabaseTypeName is TDengine's own name for the column, which is what
// sql.ColumnTypes reports and what a code generator keys on.
func (x *rows) ColumnTypeDatabaseTypeName(i int) string { return x.field(i).Type.String() }

// ColumnTypeLength is the declared width: characters for NCHAR, bytes for the others,
// which is what a caller sizing a buffer needs to know the difference is.
func (x *rows) ColumnTypeLength(i int) (int64, bool) {
	f := x.field(i)
	if !f.Type.IsVarLen() {
		return 0, false
	}
	return f.Bytes, true
}

// ColumnTypePrecisionScale answers only for the decimals, whose scale is the whole
// meaning of the value.
func (x *rows) ColumnTypePrecisionScale(i int) (int64, int64, bool) {
	f := x.field(i)
	if f.Type != types.Decimal && f.Type != types.Decimal64 {
		return 0, 0, false
	}
	return f.Precision, f.Scale, true
}

// ColumnTypeScanType is the Go type Next puts in the slot, so a caller can allocate the
// right pointer before it has seen a row.
func (x *rows) ColumnTypeScanType(i int) reflect.Type { return scanType(x.field(i).Type) }

func (x *rows) field(i int) td.Field {
	if i < 0 || i >= len(x.fields) {
		// database/sql only asks for a column it was told about, so this is a bug in the
		// caller rather than data; panicking is what makes it findable.
		panic(fmt.Sprintf("driver: column %d of %d", i, len(x.fields)))
	}
	return x.fields[i]
}

// scanType is the Go type of a non-NULL value of this column, which is the type a Scan
// into a pointer of it cannot fail for range.
func scanType(t types.Type) reflect.Type {
	switch t {
	case types.Bool:
		return reflect.TypeOf(true)
	case types.TinyInt:
		return reflect.TypeOf(int8(0))
	case types.SmallInt:
		return reflect.TypeOf(int16(0))
	case types.Int:
		return reflect.TypeOf(int32(0))
	case types.BigInt:
		return reflect.TypeOf(int64(0))
	case types.UTinyInt:
		return reflect.TypeOf(uint8(0))
	case types.USmallInt:
		return reflect.TypeOf(uint16(0))
	case types.UInt:
		return reflect.TypeOf(uint32(0))
	case types.UBigInt:
		return reflect.TypeOf(uint64(0))
	case types.Float:
		return reflect.TypeOf(float32(0))
	case types.Double:
		return reflect.TypeOf(float64(0))
	case types.Timestamp:
		return reflect.TypeOf(time.Time{})
	case types.VarChar, types.NChar:
		return reflect.TypeOf("")
	case types.JSON, types.VarBinary, types.Geometry, types.Blob, types.MediumBlob:
		return reflect.TypeOf([]byte(nil))
	case types.Decimal, types.Decimal64:
		// Text, because an int128 mantissa has no Go integer type to live in.
		return reflect.TypeOf("")
	default:
		return reflect.TypeOf((*any)(nil)).Elem()
	}
}
