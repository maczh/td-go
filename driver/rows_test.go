package driver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/td"
	"github.com/maczh/td-go/v3/types"

	sqlDriver "database/sql/driver"
)

// fakeCursor is a td.Rows stand-in: a scripted set of rows, each a slice whose nil entry is
// a NULL. It exists so the type mapping in rows.value -- the part a caller cannot see and
// database/sql cannot check -- is tested without a server.
type fakeCursor struct {
	data   [][]any
	at     int // the row the next Next lands on
	cur    []any
	err    error
	closes int
	gotCtx []context.Context
}

func (f *fakeCursor) Next(ctx context.Context) bool {
	f.gotCtx = append(f.gotCtx, ctx)
	if f.err != nil || f.at >= len(f.data) {
		return false
	}
	f.cur = f.data[f.at]
	f.at++
	return true
}

func (f *fakeCursor) Err() error { return f.err }

func (f *fakeCursor) Close() error {
	f.closes++
	return nil
}

func (f *fakeCursor) cell(i int) any {
	if f.cur == nil || i < 0 || i >= len(f.cur) {
		return nil
	}
	return f.cur[i]
}

func (f *fakeCursor) IsNull(i int) bool { return f.cell(i) == nil }

func (f *fakeCursor) Value(i int) (any, error) {
	v := f.cell(i)
	if v == nil {
		return nil, fmt.Errorf("%w: column %d", td.ErrNull, i)
	}
	return v, nil
}

func (f *fakeCursor) Time(i int) (time.Time, error) {
	v, ok := f.cell(i).(time.Time)
	if !ok {
		return time.Time{}, fmt.Errorf("%w: Time of %T", td.ErrType, f.cell(i))
	}
	return v, nil
}

func (f *fakeCursor) Bytes(i int) ([]byte, error) {
	// The real getter copies text out of the block, which is how JSON arrives here too.
	switch v := f.cell(i).(type) {
	case []byte:
		return v, nil
	case string:
		return []byte(v), nil
	default:
		return nil, fmt.Errorf("%w: Bytes of %T", td.ErrType, v)
	}
}

var _ cursor = (*fakeCursor)(nil)

// everyType is one column per type the server can report, with the value a block holds for
// it. The list is what makes adding a type to the table above a test failure rather than a
// caller seeing an `any` where a scanner wanted a string.
var everyType = []struct {
	typ types.Type
	val any
}{
	{types.Bool, true},
	{types.TinyInt, int8(-8)},
	{types.SmallInt, int16(-4000)},
	{types.Int, int32(-70000)},
	{types.BigInt, int64(-1)},
	{types.Float, float32(1.5)},
	{types.Double, float64(2.5)},
	{types.VarChar, "sh"},
	{types.NChar, "上海"},
	{types.Timestamp, time.Unix(1700000000, 0)},
	{types.UTinyInt, uint8(255)},
	{types.USmallInt, uint16(65535)},
	{types.UInt, uint32(4294967295)},
	{types.UBigInt, ^uint64(0)},
	{types.JSON, `{"a":1}`},
	{types.VarBinary, []byte{1, 2, 3}},
	{types.Geometry, []byte{0, 1, 2}},
	{types.Blob, []byte("blob")},
	{types.MediumBlob, []byte("medium")},
	{types.Decimal, "123456.7891"},
	{types.Decimal64, "1.5"},
	{types.Null, nil},
}

func TestRowsHandsOutTheGoTypeEachColumnDeclares(t *testing.T) {
	fields := make([]td.Field, len(everyType))
	row := make([]any, len(everyType))
	for i, c := range everyType {
		fields[i] = td.Field{Name: fmt.Sprintf("c%d", i), Type: c.typ, Bytes: int64(c.typ.Size())}
		row[i] = c.val
	}
	x := &rows{ctx: context.Background(), r: &fakeCursor{data: [][]any{row, nil}}, fields: fields}
	if got := x.Columns(); len(got) != len(fields) {
		t.Fatalf("%d column names, want %d", len(got), len(fields))
	}
	for i, f := range fields {
		if got := x.Columns()[i]; got != f.Name {
			t.Errorf("column %d name = %q, want %q", i, got, f.Name)
		}
	}

	dest := makeDest(len(fields))
	if err := x.Next(dest); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	for i, c := range everyType {
		if c.val == nil {
			continue // the declared NULL type has no value to compare
		}
		want := c.val
		if c.typ == types.JSON {
			want = []byte(`{"a":1}`)
		}
		if !reflect.DeepEqual(dest[i], want) {
			t.Errorf("%s column %d = %#v, want %#v", c.typ, i, dest[i], want)
		}
	}
	if err := x.Next(dest); err != nil {
		t.Fatalf("second Next: %v", err)
	}
	// The second row is all NULLs, which is the only way to see that a NULL costs no
	// getter call and lands as an untyped nil.
	for i := range fields {
		if dest[i] != nil {
			t.Errorf("NULL column %d = %#v, want nil", i, dest[i])
		}
	}
	if err := x.Next(dest); !errors.Is(err, io.EOF) {
		t.Errorf("Next past the end = %v, want io.EOF", err)
	}
}

// TestRowsValueTable is the mapping itself, checked one column at a time: the slot has to
// hold exactly the type ColumnTypeScanType promises, because that is the pointer a caller
// allocates before it has seen a row.
func TestRowsValueTable(t *testing.T) {
	for _, c := range everyType {
		f := td.Field{Name: "c", Type: c.typ, Bytes: int64(c.typ.Size())}
		cur := &fakeCursor{data: [][]any{{c.val}}}
		x := &rows{ctx: context.Background(), r: cur, fields: []td.Field{f}}
		dest := makeDest(1)
		if err := x.Next(dest); err != nil {
			t.Errorf("%s: Next: %v", c.typ, err)
			continue
		}
		got := dest[0]
		if got == nil {
			continue // a NULL has no type to compare, which the walk test covers
		}
		want := scanType(c.typ)
		// JSON is the one column whose driver type differs from the block's: text on the
		// wire, []byte to a scanner.
		if c.typ == types.JSON {
			want = reflect.TypeOf([]byte(nil))
		}
		if rt := reflect.TypeOf(got); rt != want {
			t.Errorf("%s: cell holds %s, scanType says %s", c.typ, rt, want)
		}
	}
}

func TestRowsNextUsesTheQueryContextAndReportsAFetchFault(t *testing.T) {
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "the query's")
	f := &fakeCursor{data: [][]any{{int64(1)}}, err: errors.New("socket died mid-result")}
	x := &rows{ctx: ctx, r: f, fields: []td.Field{{Name: "i", Type: types.BigInt}}}

	if err := x.Next(makeDest(1)); !errors.Is(err, f.err) {
		t.Errorf("Next = %v, want the fault %v rather than io.EOF", err, f.err)
	}
	if len(f.gotCtx) != 1 || f.gotCtx[0] != ctx {
		t.Errorf("fetch happened with %v, want the context QueryContext was given", f.gotCtx)
	}
	// A truncated result must not read like an empty one, which is what returning io.EOF
	// here would do.
	if errors.Is(x.Next(makeDest(1)), io.EOF) {
		t.Error("a fault was reported as the end of the result")
	}
}

func TestRowsNextChecksTheDestinationWidth(t *testing.T) {
	x := &rows{ctx: context.Background(), r: &fakeCursor{data: [][]any{{int64(1), int64(2)}}},
		fields: []td.Field{{Name: "a", Type: types.BigInt}, {Name: "b", Type: types.BigInt}}}
	if err := x.Next(makeDest(1)); err == nil {
		t.Error("a one-slot destination for two columns was accepted")
	}
}

func TestRowsCloseReachesTheResult(t *testing.T) {
	f := &fakeCursor{}
	x := &rows{ctx: context.Background(), r: f, fields: []td.Field{{Name: "a", Type: types.BigInt}}}
	if err := x.Close(); err != nil {
		t.Fatal(err)
	}
	if f.closes != 1 {
		t.Errorf("%d closes, want the one database/sql asked for -- a leaked handle is server-side", f.closes)
	}
}

func TestRowsColumnMetadata(t *testing.T) {
	f := []td.Field{
		{Name: "ts", Type: types.Timestamp, Bytes: 8},
		{Name: "s", Type: types.VarChar, Bytes: 64},
		{Name: "n", Type: types.NChar, Bytes: 100},
		{Name: "d", Type: types.Decimal, Bytes: 16, Precision: 20, Scale: 4},
		{Name: "d64", Type: types.Decimal64, Bytes: 8, Precision: 18, Scale: 2},
		{Name: "i", Type: types.Int, Bytes: 4},
	}
	x := &rows{fields: f}

	for i, want := range []string{"TIMESTAMP", "VARCHAR", "NCHAR", "DECIMAL", "DECIMAL64", "INT"} {
		if got := x.ColumnTypeDatabaseTypeName(i); got != want {
			t.Errorf("column %d type name = %q, want %q", i, got, want)
		}
	}
	// Length answers only where a width was declared; a fixed column has nothing to size.
	for i, want := range []struct {
		n    int64
		ok   bool
		name string
	}{{0, false, "timestamp"}, {64, true, "varchar"}, {100, true, "nchar"},
		{0, false, "decimal"}, {0, false, "decimal64"}, {0, false, "int"}} {
		n, ok := x.ColumnTypeLength(i)
		if n != want.n || ok != want.ok {
			t.Errorf("ColumnTypeLength(%d) (%s) = %d, %v, want %d, %v", i, want.name, n, ok, want.n, want.ok)
		}
	}
	for i, want := range []struct {
		p, s int64
		ok   bool
	}{
		{0, 0, false}, {0, 0, false}, {0, 0, false},
		{20, 4, true}, {18, 2, true}, {0, 0, false},
	} {
		p, s, ok := x.ColumnTypePrecisionScale(i)
		if p != want.p || s != want.s || ok != want.ok {
			t.Errorf("ColumnTypePrecisionScale(%d) = %d, %d, %v, want %d, %d, %v", i, p, s, ok, want.p, want.s, want.ok)
		}
	}
	if got := x.ColumnTypeScanType(1); got != reflect.TypeOf("") {
		t.Errorf("VARCHAR scan type = %v", got)
	}
	if got := x.ColumnTypeScanType(0); got != reflect.TypeOf(time.Time{}) {
		t.Errorf("TIMESTAMP scan type = %v", got)
	}
}

// database/sql only asks about a column it was handed, so an out-of-range index is a bug in
// this package or in a caller holding the rows -- which is why the accessors panic instead
// of returning a zero Field that would print as a NULL column.
func TestRowsFieldIndexPanicsOnABug(t *testing.T) {
	x := &rows{fields: []td.Field{{Name: "a", Type: types.Int}}}
	for _, i := range []int{-1, 1} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("ColumnTypeDatabaseTypeName(%d) did not panic", i)
				}
			}()
			_ = x.ColumnTypeDatabaseTypeName(i)
		}()
	}
}

func makeDest(n int) []sqlDriver.Value { return make([]sqlDriver.Value, n) }
