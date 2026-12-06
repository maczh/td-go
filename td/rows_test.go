package td

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/rawblock"
	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/types"
)

// These tests drive the row walker with blocks a real server produced, which rawblock/testdata
// holds: the same 398 bytes 3.3.6.0 and 3.4.4.2 sent for a fifteen-column query are what Rows
// decodes here. Reusing those captures instead of a second fixture of my own means a getter test
// and a decoder test cannot drift apart into agreeing about a format nobody sends.
//
// A fake block source stands in for the transport, because the failures worth testing are the
// ones a live server will not produce on demand: a fetch that dies mid-result, a block whose
// column count disagrees with the metadata, a result set closed while it is being walked.

// capture reads one of rawblock's wire fixtures. The path reaches into that package's testdata on
// purpose: a second copy of a capture would be a second thing to keep true.
func capture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "rawblock", "testdata", name))
	if err != nil {
		t.Fatalf("read capture %s: %v", name, err)
	}
	return b
}

// captureFields is the metadata that came back with capture-344-ms-0.bin: the fifteen columns of
// the table the capture tool creates, in the order the query lists them.
func captureFields() []Field {
	return []Field{
		{Name: "ts", Type: types.Timestamp, Bytes: 8},
		{Name: "b", Type: types.Bool, Bytes: 1},
		{Name: "t1", Type: types.TinyInt, Bytes: 1},
		{Name: "t2", Type: types.SmallInt, Bytes: 2},
		{Name: "t3", Type: types.Int, Bytes: 4},
		{Name: "t4", Type: types.BigInt, Bytes: 8},
		{Name: "u1", Type: types.UTinyInt, Bytes: 1},
		{Name: "u2", Type: types.USmallInt, Bytes: 2},
		{Name: "u3", Type: types.UInt, Bytes: 4},
		{Name: "u4", Type: types.UBigInt, Bytes: 8},
		{Name: "f", Type: types.Float, Bytes: 4},
		{Name: "d", Type: types.Double, Bytes: 8},
		{Name: "s", Type: types.VarChar, Bytes: 26},
		{Name: "n", Type: types.NChar, Bytes: 98},
		{Name: "v", Type: types.VarBinary, Bytes: 18},
	}
}

// fakeSource is a block source a test scripts: the blocks in order, then done.
type fakeSource struct {
	blocks  [][]byte
	idx     int
	fetches int
	closes  int
	err     error
}

func (f *fakeSource) NextBlock(context.Context) ([]byte, bool, error) {
	f.fetches++
	if f.err != nil {
		return nil, false, f.err
	}
	if f.idx >= len(f.blocks) {
		return nil, true, nil
	}
	b := f.blocks[f.idx]
	f.idx++
	return b, false, nil
}

func (f *fakeSource) Close() error {
	f.closes++
	return nil
}

func rowsFrom(blocks [][]byte, fields []Field, p types.Precision) (*Rows, *fakeSource) {
	src := &fakeSource{blocks: blocks}
	return &Rows{src: src, fields: fields, precision: p, row: -1}, src
}

func TestRowsWalksEveryRowOfEveryBlock(t *testing.T) {
	blk := capture(t, "capture-344-ms-0.bin")
	r, src := rowsFrom([][]byte{blk, blk}, captureFields(), types.Milli)
	defer r.Close()

	var seen int
	for r.Next(context.Background()) {
		seen++
		// The capture is three rows a millisecond apart, and the second block repeats it, so
		// a row count alone would pass for a cursor that never advanced.
		n, err := r.Int(0)
		if err != nil {
			t.Fatalf("row %d: Int(0): %v", seen, err)
		}
		if want := int64(1699993119488 + (seen-1)%3); n != want {
			t.Errorf("row %d: ts = %d, want %d", seen, n, want)
		}
	}
	if err := r.Err(); err != nil {
		t.Fatalf("Err after a full walk: %v", err)
	}
	if seen != 6 {
		t.Errorf("walked %d rows, want 6", seen)
	}
	if src.fetches != 3 {
		t.Errorf("fetches = %d, want 3: two blocks plus the one that reported the end", src.fetches)
	}
	if r.IsUpdate() {
		t.Errorf("IsUpdate on a SELECT")
	}
}

func TestRowsSkipsAnEmptyBlock(t *testing.T) {
	// A server can hand over a block with a header and no rows. Ending on it instead of
	// skipping it is the bug this test exists to keep fixed: the rows behind it would vanish
	// without an error to show they were ever there.
	r, _ := rowsFrom([][]byte{
		intBlock(t),
		intBlock(t, 7, 8),
		intBlock(t),
		intBlock(t, 9),
	}, []Field{{Name: "i", Type: types.Int, Bytes: 4}}, types.Milli)
	defer r.Close()

	var got []int64
	for r.Next(context.Background()) {
		n, err := r.Int(0)
		if err != nil {
			t.Fatalf("Int: %v", err)
		}
		got = append(got, n)
	}
	if err := r.Err(); err != nil {
		t.Fatalf("Err: %v", err)
	}
	if len(got) != 3 || got[0] != 7 || got[1] != 8 || got[2] != 9 {
		t.Errorf("values = %v, want [7 8 9]", got)
	}
}

func TestRowsReadsThePopulatedRow(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	ctx := context.Background()
	if !r.Next(ctx) {
		t.Fatalf("Next: %v", r.Err())
	}

	// Row 0 holds a value in every column, so each type is read against what the server was
	// given. The Go type matters as much as the number: a BIGINT that arrives as int64 is what
	// lets a caller type-assert, and one arriving as uint64 would break on the first negative.
	if got, err := r.Bool(1); err != nil || !got {
		t.Errorf("Bool(1) = %v, %v; want true", got, err)
	}
	if got, err := r.Int(2); err != nil || got != 1 {
		t.Errorf("Int(2) = %d, %v; want 1", got, err)
	}
	if got, err := r.UInt(6); err != nil || got != 5 {
		t.Errorf("UInt(6) = %d, %v; want 5", got, err)
	}
	if got, err := r.Double(10); err != nil || got != 1.5 {
		t.Errorf("Double(10) = %v, %v; want 1.5", got, err)
	}
	if got, err := r.Double(11); err != nil || got != 2.5 {
		t.Errorf("Double(11) = %v, %v; want 2.5", got, err)
	}
	if got, err := r.Str(12); err != nil || got != "abc" {
		t.Errorf("Str(12) = %q, %v; want abc", got, err)
	}
	if got, err := r.Str(13); err != nil || got != "中文x" {
		t.Errorf("Str(13) = %q, %v; want 中文x", got, err)
	}
	// The server kept the six characters of the VARBINARY literal as written, so reading it as
	// hex would hand back three bytes the database never stored.
	if got, err := r.Bytes(14); err != nil || string(got) != "0102ff" {
		t.Errorf("Bytes(14) = %q, %v; want the stored bytes", got, err)
	}
	tm, err := r.Time(0)
	if err != nil {
		t.Fatalf("Time(0): %v", err)
	}
	// The +08:00 the INSERT used was normalised server-side, so the instant is 20:18:39.488 UTC.
	// Applying the client's zone on top is eight hours of drift with no error to show for it.
	if got := tm.UTC().Format(time.RFC3339Nano); got != "2023-11-14T20:18:39.488Z" {
		t.Errorf("Time(0) = %s, want 2023-11-14T20:18:39.488Z", got)
	}
	// Each type must arrive as the Go type the column declares, since that is what a caller
	// type-asserts on: a BIGINT answering uint64 would break on the first negative.
	for _, tc := range []struct {
		col    int
		sample any
	}{{0, int64(0)}, {1, false}, {2, int8(0)}, {3, int16(0)}, {4, int32(0)}, {5, int64(0)},
		{6, uint8(0)}, {7, uint16(0)}, {8, uint32(0)}, {9, uint64(0)},
		{10, float32(0)}, {11, float64(0)}, {12, ""}, {13, ""}, {14, []byte(nil)}} {
		v, err := r.Value(tc.col)
		if err != nil {
			t.Fatalf("Value(%d): %v", tc.col, err)
		}
		if got, want := typeOf(v), typeOf(tc.sample); got != want {
			t.Errorf("Value(%d) is %s, want %s", tc.col, got, want)
		}
	}
	for i := range captureFields() {
		if r.IsNull(i) {
			t.Errorf("column %d row 0: IsNull = true, want false", i)
		}
	}
}

func TestRowsReadsNullsOfTheCapture(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if !r.Next(ctx) {
			t.Fatalf("Next to row 1: %v", r.Err())
		}
	}
	// Row 1 is the NULL row the capture was built with: every column but the timestamp.
	if r.IsNull(0) {
		t.Errorf("a timestamp read as NULL, which TDengine does not allow")
	}
	if got, err := r.Time(0); err != nil || got.UnixMilli() != 1699993119489 {
		t.Errorf("Time(0) = %v, %v; want the next millisecond", got, err)
	}
	for i := 1; i < len(captureFields()); i++ {
		if !r.IsNull(i) {
			t.Errorf("column %d row 1: IsNull = false, want true", i)
		}
		// A NULL must not read as a zero value through any getter, or a missing counter becomes
		// a counter at zero.
		if v, err := r.Value(i); v != nil || err != nil {
			t.Errorf("Value(%d) = %#v, %v; want nil, nil", i, v, err)
		}
		for _, call := range []func() error{
			func() error { _, err := r.Bool(i); return err },
			func() error { _, err := r.Int(i); return err },
			func() error { _, err := r.UInt(i); return err },
			func() error { _, err := r.Double(i); return err },
			func() error { _, err := r.Str(i); return err },
			func() error { _, err := r.Bytes(i); return err },
		} {
			if err := call(); !errors.Is(err, ErrNull) {
				t.Errorf("getter %d on a NULL err = %v, want ErrNull", i, err)
			}
		}
	}
}

func TestRowsReadsExtremesOfTheCapture(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if !r.Next(ctx) {
			t.Fatalf("Next to row 2: %v", r.Err())
		}
	}
	if got, err := r.Bool(1); err != nil || got {
		t.Errorf("Bool(1) = %v, %v; want false", got, err)
	}
	// The signed extremes.
	for _, tc := range []struct {
		col  int
		want int64
	}{{2, math.MinInt8}, {3, math.MinInt16}, {4, math.MinInt32}, {5, math.MinInt64}} {
		if got, err := r.Int(tc.col); err != nil || got != tc.want {
			t.Errorf("Int(%d) = %d, %v; want %d", tc.col, got, err, tc.want)
		}
	}
	// The unsigned extremes, each in its own width.
	for _, tc := range []struct {
		col  int
		want uint64
	}{{6, math.MaxUint8}, {7, math.MaxUint16}, {8, math.MaxUint32}, {9, math.MaxUint64}} {
		if got, err := r.UInt(tc.col); err != nil || got != tc.want {
			t.Errorf("UInt(%d) = %d, %v; want %d", tc.col, got, err, tc.want)
		}
	}
	// BIGINT UNSIGNED's top value is not an int64. Wrapping it turns 18.4 quintillion into -1,
	// which is the kind of wrong that ships as a plausible number.
	if _, err := r.Int(9); !errors.Is(err, ErrRange) {
		t.Errorf("Int(9) on MaxUint64 err = %v, want ErrRange", err)
	}
	// MaxUint32 does fit, and refusing it would be its own bug.
	if got, err := r.Int(8); err != nil || got != math.MaxUint32 {
		t.Errorf("Int(8) = %d, %v; want MaxUint32", got, err)
	}
	// The mirror image: a negative count read as unsigned would become a huge positive one.
	if _, err := r.UInt(4); !errors.Is(err, ErrRange) {
		t.Errorf("UInt(4) on MinInt32 err = %v, want ErrRange", err)
	}
	if got, err := r.Str(3); err != nil || got != "-32768" {
		t.Errorf("Str(3) = %q, %v; want -32768", got, err)
	}
	if got, err := r.Double(10); err != nil || got != -0.25 {
		t.Errorf("Double(10) = %v, %v; want -0.25", got, err)
	}
	if got, err := r.Double(11); err != nil || got >= -1e299 {
		t.Errorf("Double(11) = %v, %v; want about -1e300", got, err)
	}
	// An empty string and an empty blob are present values, not NULL: the two are different
	// facts and a caller must be able to tell them apart.
	if r.IsNull(12) || r.IsNull(14) {
		t.Errorf("empty VARCHAR or VARBINARY read as NULL")
	}
	if got, err := r.Str(12); err != nil || got != "" {
		t.Errorf("Str(12) = %q, %v; want the empty string", got, err)
	}
	if got, err := r.Bytes(14); err != nil || len(got) != 0 {
		t.Errorf("Bytes(14) = %v, %v; want zero bytes", got, err)
	}
	if r.Next(ctx) {
		t.Errorf("a fourth row appeared; the capture holds three")
	}
	if err := r.Err(); err != nil {
		t.Errorf("Err at the end of a clean walk: %v", err)
	}
	// Reading past the end must stay refused rather than re-showing the last row.
	if _, err := r.Int(0); err == nil || errors.Is(err, ErrNull) {
		t.Errorf("Int after the end = %v, want a refusal", err)
	}
}

func TestRowsStrRefusesBinaryColumns(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	// A VARBINARY rendered as a string is bytes pretending to be text; the error has to say
	// which getter to use instead, because "invalid UTF-8" would send a caller elsewhere.
	err := func() error { _, e := r.Str(14); return e }()
	if err == nil || !strings.Contains(err.Error(), "Bytes") {
		t.Errorf("Str(14) err = %v, want a refusal that names Bytes", err)
	}
}

func TestRowsRefuseTheWrongGetter(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	// A BIGINT is an integer count. Reading it as a time is what a driver that assumed every
	// int64 column is a timestamp does, and it invents a date nobody asked for.
	if _, err := r.Time(5); !errors.Is(err, ErrType) {
		t.Errorf("Time(5) on BIGINT err = %v, want ErrType", err)
	}
	if _, err := r.Decimal(4); !errors.Is(err, ErrType) {
		t.Errorf("Decimal(4) on INT err = %v, want ErrType", err)
	}
	if _, err := r.Decimal(0); !errors.Is(err, ErrType) {
		t.Errorf("Decimal(0) on TIMESTAMP err = %v, want ErrType", err)
	}
	// Text that is not a number cannot become one, and text that is not a flag cannot become a
	// bool: a getter that guessed turned a typo into false.
	if _, err := r.Double(12); !errors.Is(err, ErrType) {
		t.Errorf("Double(12) on VARCHAR \"abc\" err = %v, want ErrType", err)
	}
	if _, err := r.Bool(13); !errors.Is(err, ErrType) {
		t.Errorf("Bool(13) on NCHAR err = %v, want ErrType", err)
	}
	// Columns outside the result are refused, not wrapped into another column's value.
	for _, call := range []func() error{
		func() error { _, err := r.Int(15); return err },
		func() error { _, err := r.Str(-1); return err },
		func() error { _, err := r.Value(99); return err },
		func() error { _, err := r.Field(20); return err },
		func() error { _, err := r.Type(-3); return err },
	} {
		if err := call(); !errors.Is(err, ErrColumn) {
			t.Errorf("err = %v, want ErrColumn", err)
		}
	}
	if r.IsNull(99) {
		t.Errorf("IsNull out of range = true")
	}
}

func TestRowsIndexFieldsAndPrecision(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	if got := r.Index("u4"); got != 9 {
		t.Errorf("Index(u4) = %d, want 9", got)
	}
	if got := r.Index("nope"); got != -1 {
		t.Errorf("Index(nope) = %d, want -1", got)
	}
	f, err := r.Field(13)
	if err != nil {
		t.Fatalf("Field(13): %v", err)
	}
	if f.Name != "n" || f.Type != types.NChar || f.Bytes != 98 {
		t.Errorf("Field(13) = %+v, want NCHAR(24) declaring 98 bytes", f)
	}
	if tp, err := r.Type(12); err != nil || tp != types.VarChar {
		t.Errorf("Type(12) = %s, %v; want VARCHAR", tp, err)
	}
	if len(r.Fields()) != 15 {
		t.Errorf("Fields has %d entries, want 15", len(r.Fields()))
	}
	if r.Precision() != types.Milli {
		t.Errorf("Precision = %s, want milli", r.Precision())
	}
}

func TestRowsTimestampUnitComesFromTheResult(t *testing.T) {
	// A block says nothing about its own unit, so the result's precision is the only thing that
	// can place a timestamp. Each unit's own plausible digits land on the same afternoon.
	for _, tc := range []struct {
		p     types.Precision
		digit int64
		want  string
	}{
		{types.Nano, 1700000000123456789, "2023-11-14T22:13:20.123456789Z"},
		{types.Micro, 1700000000123456, "2023-11-14T22:13:20.123456Z"},
		{types.Milli, 1700000000123, "2023-11-14T22:13:20.123Z"},
		{types.UnknownPrecision, 1700000000123, "2023-11-14T22:13:20.123Z"},
	} {
		blk := fixedBlock(t, types.Timestamp, []int64{tc.digit})
		r, _ := rowsFrom([][]byte{blk}, []Field{{Name: "ts", Type: types.Timestamp, Bytes: 8}}, tc.p)
		if !r.Next(context.Background()) {
			t.Fatalf("%s: Next: %v", tc.p, r.Err())
		}
		tm, err := r.Time(0)
		if err != nil {
			t.Fatalf("%s: Time: %v", tc.p, err)
		}
		if got := tm.UTC().Format(time.RFC3339Nano); got != tc.want {
			t.Errorf("%s: Time = %s, want %s", tc.p, got, tc.want)
		}
		r.Close()
	}

	// Nanosecond digits read as milliseconds reach the end of int64 and wrap. The failure has
	// to surface as an error, because the alternative is a date in 2061 that nothing else in the
	// row contradicts.
	ns := fixedBlock(t, types.Timestamp, []int64{1700000000123456789})
	r, _ := rowsFrom([][]byte{ns}, []Field{{Name: "ts", Type: types.Timestamp, Bytes: 8}}, types.Milli)
	defer r.Close()
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	if _, err := r.Time(0); !errors.Is(err, rawblock.ErrCorrupt) {
		t.Errorf("Time with the wrong unit err = %v, want the decoder's range fault", err)
	}
}

func TestRowsNullsThatNoCaptureHolds(t *testing.T) {
	// A NULL timestamp and a NULL blob are shapes the fifteen-column capture cannot contain --
	// TDengine will not accept a missing timestamp -- so these blocks are built here to the
	// measured layout instead.
	tr, _ := rowsFrom([][]byte{fixedBlock(t, types.Timestamp, []int64{1699993119488, 0}, 1)},
		[]Field{{Name: "ts", Type: types.Timestamp, Bytes: 8}}, types.Milli)
	defer tr.Close()
	if !tr.Next(context.Background()) {
		t.Fatalf("row 0: %v", tr.Err())
	}
	if _, err := tr.Time(0); err != nil {
		t.Fatalf("Time on a present row: %v", err)
	}
	if !tr.Next(context.Background()) {
		t.Fatalf("row 1: %v", tr.Err())
	}
	if !tr.IsNull(0) {
		t.Errorf("row 1: IsNull = false, want the bitmap bit read")
	}
	if _, err := tr.Time(0); !errors.Is(err, ErrNull) {
		t.Errorf("Time on a NULL err = %v, want ErrNull", err)
	}
	if v, err := tr.Value(0); v != nil || err != nil {
		t.Errorf("Value on a NULL = %#v, %v; want nil, nil", v, err)
	}

	// A variable-length column marks NULL with an offset of -1 rather than with a bit, which is
	// a different code path in both the decoder and these getters.
	vr, _ := rowsFrom([][]byte{varBlock(t, types.VarChar, []byte("keep"), nil, []byte{})},
		[]Field{{Name: "s", Type: types.VarChar, Bytes: 26}}, types.Milli)
	defer vr.Close()
	if !vr.Next(context.Background()) {
		t.Fatalf("Next: %v", vr.Err())
	}
	if got, err := vr.Str(0); err != nil || got != "keep" {
		t.Fatalf("Str(0) = %q, %v", got, err)
	}
	if !vr.Next(context.Background()) {
		t.Fatalf("Next to the NULL row: %v", vr.Err())
	}
	if !vr.IsNull(0) {
		t.Errorf("a -1 offset read as a present value")
	}
	if _, err := vr.Str(0); !errors.Is(err, ErrNull) {
		t.Errorf("Str on a NULL err = %v, want ErrNull", err)
	}
	if !vr.Next(context.Background()) {
		t.Fatalf("Next to the empty row: %v", vr.Err())
	}
	if vr.IsNull(0) {
		t.Errorf("an empty VARCHAR read as NULL")
	}
	if got, err := vr.Str(0); err != nil || got != "" {
		t.Errorf("Str on an empty value = %q, %v; want the empty string", got, err)
	}
}

func TestRowsDecimalGetter(t *testing.T) {
	// DECIMAL64 as both generations send it, with the field metadata the adapter reported
	// alongside: precision 12, scale 4, eight bytes of mantissa.
	r, _ := rowsFrom([][]byte{capture(t, "optional-344-decimal-0.bin")},
		[]Field{
			{Name: "ts", Type: types.Timestamp, Bytes: 8},
			{Name: "d", Type: types.Decimal64, Bytes: 8, Precision: 12, Scale: 4},
		}, types.Milli)
	defer r.Close()
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	// Exactly the text that was inserted, because nothing in the path goes near a float.
	if got, err := r.Decimal(1); err != nil || got != "123456.7891" {
		t.Errorf("Decimal(1) = %q, %v; want 123456.7891", got, err)
	}
	if got, err := r.Str(1); err != nil || got != "123456.7891" {
		t.Errorf("Str(1) = %q, %v; want the same text", got, err)
	}
	if got, err := r.Double(1); err != nil || got != 123456.7891 {
		t.Errorf("Double(1) = %v, %v; want 123456.7891", got, err)
	}
	// A decimal has an exact integer reading only when its scale is empty, and this one does
	// not, so Int refuses instead of truncating.
	if got, err := r.Int(1); err == nil {
		t.Errorf("Int(1) on DECIMAL(12,4) = %d, want a refusal", got)
	}
}

func TestRowsGeometryAsBytes(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "optional-344-geometry-0.bin")},
		[]Field{
			{Name: "ts", Type: types.Timestamp, Bytes: 8},
			{Name: "g", Type: types.Geometry, Bytes: 66},
		}, types.Milli)
	defer r.Close()
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	b, err := r.Bytes(1)
	if err != nil {
		t.Fatalf("Bytes(1): %v", err)
	}
	// WKB untouched: order byte, type, then two little-endian doubles. td-go does not invent a
	// geometry type a caller has to convert back before handing it to anything else.
	if len(b) != 21 || b[0] != 1 || binary.LittleEndian.Uint32(b[1:]) != 1 {
		t.Fatalf("geometry = %v, want 21 bytes of little-endian WKB POINT", b)
	}
	if x := math.Float64frombits(binary.LittleEndian.Uint64(b[5:])); x != 1 {
		t.Errorf("x = %v, want 1", x)
	}
	if y := math.Float64frombits(binary.LittleEndian.Uint64(b[13:])); y != 2 {
		t.Errorf("y = %v, want 2", y)
	}
	if _, err := r.Str(1); err == nil {
		t.Errorf("Str on GEOMETRY succeeded, want a refusal that points at Bytes")
	}
}

func TestRowsBlobUsesTheWidePrefix(t *testing.T) {
	// BLOB exists only on 3.4.4.2 and prefixes its length with four bytes where every other
	// variable type uses two, so the same payload must decode to six bytes and not four.
	r, _ := rowsFrom([][]byte{varBlock(t, types.Blob, []byte("0102ff"))},
		[]Field{{Name: "b", Type: types.Blob, Bytes: 16}}, types.Milli)
	defer r.Close()
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	if got, err := r.Bytes(0); err != nil || string(got) != "0102ff" {
		t.Errorf("Bytes(0) = %q, %v; want the six stored bytes", got, err)
	}
}

func TestRowsColumnCountMustMatchMetadata(t *testing.T) {
	// A block holding a different number of columns than the result described means the framing
	// below was wrong somewhere. Decoding it would read column 3 as column 9, which is the class
	// of bug that ships as bad data rather than as an error.
	r, src := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")},
		[]Field{{Name: "ts", Type: types.Timestamp, Bytes: 8}}, types.Milli)
	defer r.Close()
	if r.Next(context.Background()) {
		t.Fatal("a fifteen-column block walked as a one-column result")
	}
	err := r.Err()
	if err == nil || !strings.Contains(err.Error(), "columns") {
		t.Fatalf("Err = %v, want the column count mismatch", err)
	}
	if src.fetches != 1 {
		t.Errorf("fetches = %d, want the walk to stop at the bad block", src.fetches)
	}
	// A failed walk stays failed. A second Next that skipped past the bad block would hand a
	// later row back as if nothing had happened.
	if r.Next(context.Background()) {
		t.Errorf("Next after a failure reported a row")
	}
}

func TestRowsUndecodableBlockIsAnError(t *testing.T) {
	// The first 40 bytes of a real block: the header says 398 and the buffer does not have them,
	// which is what a frame reader that lost a tail hands over.
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")[:40]}, captureFields(), types.Milli)
	defer r.Close()
	if r.Next(context.Background()) {
		t.Fatal("a truncated block produced a row")
	}
	if !errors.Is(r.Err(), rawblock.ErrShort) {
		t.Errorf("Err = %v, want the decoder's truncation fault", r.Err())
	}
}

func TestRowsFetchErrorIsReported(t *testing.T) {
	want := errors.New("wsx: connection reset")
	r, src := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	src.err = want
	defer r.Close()

	if r.Next(context.Background()) {
		t.Fatal("Next reported a row through a transport fault")
	}
	if !errors.Is(r.Err(), want) {
		t.Errorf("Err = %v, want the transport fault", r.Err())
	}
	// The getters report the same fault rather than ErrNull or a zero value, so a caller that
	// ignores Next's return still cannot read half a result as data.
	if _, err := r.Int(0); !errors.Is(err, want) {
		t.Errorf("Int err = %v, want the transport fault", err)
	}
	if _, err := r.Values(); !errors.Is(err, want) {
		t.Errorf("Values err = %v, want the transport fault", err)
	}
}

func TestRowsCloseIsIdempotentAndFinal(t *testing.T) {
	r, src := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if src.closes != 1 {
		t.Errorf("source closed %d times, want 1", src.closes)
	}
	if err := r.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if src.closes != 1 {
		t.Errorf("source closed %d times, want the second Close to be a no-op", src.closes)
	}
	if r.Next(context.Background()) {
		t.Errorf("Next after Close reported a row")
	}
	if !errors.Is(r.Err(), ErrClosed) {
		t.Errorf("Err after Close = %v, want ErrClosed", r.Err())
	}
	for _, call := range []func() error{
		func() error { _, err := r.Int(0); return err },
		func() error { _, err := r.Str(12); return err },
		func() error { _, err := r.Values(); return err },
		func() error { _, err := r.Time(0); return err },
	} {
		if err := call(); !errors.Is(err, ErrClosed) {
			t.Errorf("getter after Close err = %v, want ErrClosed", err)
		}
	}
	if r.IsNull(0) {
		t.Errorf("IsNull after Close = true")
	}
}

func TestRowsBeforeFirstNext(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	if _, err := r.Int(0); err == nil || errors.Is(err, ErrNull) {
		t.Errorf("Int before Next = %v, want a refusal to read an unpositioned cursor", err)
	}
	// A write statement has no rows at all, and its count is still the answer.
	w, _ := rowsFrom(nil, nil, types.Milli)
	w.isUpdate = true
	w.affected = 3
	if w.Next(context.Background()) {
		t.Errorf("an update reported a row")
	}
	if !w.IsUpdate() || w.Affected() != 3 {
		t.Errorf("IsUpdate/Affected = %v/%d, want true/3", w.IsUpdate(), w.Affected())
	}
	if err := w.Err(); err != nil {
		t.Errorf("Err on a clean update: %v", err)
	}
}

func TestValuesReturnsWholeRow(t *testing.T) {
	r, _ := rowsFrom([][]byte{capture(t, "capture-344-ms-0.bin")}, captureFields(), types.Milli)
	defer r.Close()
	if !r.Next(context.Background()) {
		t.Fatalf("Next: %v", r.Err())
	}
	v, err := r.Values()
	if err != nil {
		t.Fatalf("Values: %v", err)
	}
	if len(v) != 15 {
		t.Fatalf("Values has %d entries, want 15", len(v))
	}
	if v[0] != int64(1699993119488) || v[1] != true || v[13] != "中文x" {
		t.Errorf("Values = %#v", v[:14])
	}
	// The values have to outlive the block they came from, since a caller keeps them while the
	// next fetch recycles the buffer. Dropping the block is the way to notice a getter that
	// borrowed instead of copied.
	r.blk = nil
	if v[13] != "中文x" {
		t.Errorf("a string changed after its block was released")
	}
}

func TestQuoteIdent(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"weather", "`weather`"},
		{"Weath er", "`Weath er`"},
		{"db.one", "`db.one`"},
		{"select", "`select`"},
		{"中文", "`中文`"},
	} {
		got, err := quoteIdent(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("quoteIdent(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
	}
	// A backtick inside a name would close the quoting, and TDengine has no escape for one
	// inside a quoted identifier, so the name is not addressable and must be refused.
	for _, bad := range []string{"", "a`b", "nul\x00", "a\x00b"} {
		if got, err := quoteIdent(bad); err == nil {
			t.Errorf("quoteIdent(%q) = %q, want a refusal", bad, got)
		}
	}
}

func TestOpenRequiresAnEndpoint(t *testing.T) {
	// Endpoints is the only field a Config cannot default, and a Pool is what says so.
	if _, err := Open(context.Background(), Config{}); err == nil {
		t.Fatal("Open with no Endpoints succeeded")
	}
	// An unreachable adapter is a dial error, and nothing is left running behind it. One
	// retry, because the default policy would sleep between passes over the list and this
	// test is about the error, not about the patience of that policy.
	c, err := Open(context.Background(), Config{
		Endpoints:   []string{"127.0.0.1:1"},
		Dial:        transport.DialPolicy{AutoReconnect: true, Retries: 1},
		DialTimeout: 2 * time.Second,
	})
	if err == nil {
		_ = c.Close()
		t.Fatal("Open against a closed port succeeded")
	}
	if c != nil {
		t.Errorf("Open returned a client alongside its error")
	}
	if !errors.Is(err, transport.ErrAllEndpointsDown) {
		t.Errorf("Open err = %v, want it to report the whole list as down", err)
	}
}

func TestZeroClientReportsClosed(t *testing.T) {
	// A Client with no transport is what a failed Open leaves behind, and every call on it has
	// to say so rather than panic on the nil connection.
	c := &Client{}
	if err := c.Close(); err != nil {
		t.Errorf("Close on an empty client: %v", err)
	}
	if !c.IsClosed() {
		t.Error("IsClosed on a client with no transport = false")
	}
	if c.ServerVersion() != "" || c.Addr() != "" {
		t.Errorf("an empty client reports %q at %q", c.ServerVersion(), c.Addr())
	}
	if _, err := c.Query(context.Background(), "SELECT 1"); !errors.Is(err, ErrClosed) {
		t.Errorf("Query err = %v, want ErrClosed", err)
	}
	if _, err := c.Exec(context.Background(), "USE information_schema"); !errors.Is(err, ErrClosed) {
		t.Errorf("Exec err = %v, want ErrClosed", err)
	}
	if err := c.Use(context.Background(), "d"); !errors.Is(err, ErrClosed) {
		t.Errorf("Use err = %v, want ErrClosed", err)
	}
	if err := c.Err(); !errors.Is(err, ErrClosed) {
		t.Errorf("Err = %v, want ErrClosed", err)
	}
	if c.DB() != "" {
		t.Errorf("DB = %q, want empty", c.DB())
	}
	var nilClient *Client
	if !nilClient.IsClosed() || nilClient.DB() != "" {
		t.Errorf("a nil client claims to be usable")
	}
}

func TestConfigMapsOntoTheTransport(t *testing.T) {
	cfg := Config{
		Endpoints: []string{"127.0.0.1:6041", "127.0.0.1:6042"},
		User:      "jane", Password: "pw", DB: "weather",
		Timezone: "Asia/Shanghai", App: "probe", TLS: true,
		Token: "tok", TOTPCode: "123456", BearerToken: "b", AdapterHA: true,
		DialTimeout: time.Second, WriteTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second,
		MaxFrameBytes: 1 << 20,
	}
	// The transport carries one socket, so it gets the one address this session is dialled at
	// rather than the list Pool sweeps.
	w := cfg.wsx("127.0.0.1:6042")
	if w.Addr != "127.0.0.1:6042" || w.User != cfg.User || w.Password != cfg.Password || w.DB != cfg.DB {
		t.Errorf("wsx.Config lost the session fields: %+v", w)
	}
	if w.Timezone != cfg.Timezone || w.App != cfg.App || !w.TLS {
		t.Errorf("wsx.Config lost the connection fields: %+v", w)
	}
	if w.Token != cfg.Token || w.TOTPCode != cfg.TOTPCode || w.BearerToken != cfg.BearerToken ||
		!w.ListInstances {
		t.Errorf("wsx.Config lost the authentication fields: %+v", w)
	}
	if w.DialTimeout != time.Second || w.WriteTimeout != 2*time.Second ||
		w.ReadTimeout != 3*time.Second || w.MaxFrameBytes != 1<<20 {
		t.Errorf("wsx.Config lost the limits: %+v", w)
	}
	// The connector name is the transport's own default, so a session identifies itself in
	// SHOW CONNECTIONS without the caller having to say so.
	if w.Connector != "" {
		t.Errorf("Config should not override the connector name, got %q", w.Connector)
	}
}

func typeOf(v any) string { return reflect.TypeOf(v).String() }

// intBlock writes a one-column INT block, which is all the iteration tests need. It is built
// here, rather than reused from rawblock's own builders, so that an empty block and a two-row one
// differ in exactly the rows they carry and nothing else.
func intBlock(t *testing.T, vals ...int32) []byte {
	t.Helper()
	return fixedBlock(t, types.Int, widen(vals))
}

// fixedBlock writes a one-column block of a fixed-width type, the listed rows NULL. The values
// say nothing about nulls: a NULL keeps its stride slot, so the bitmap is the only difference
// between a missing row and a zero one, which is exactly the point these blocks test.
func fixedBlock(t *testing.T, typ types.Type, vals []int64, nulls ...int) []byte {
	t.Helper()
	rows := len(vals)
	w := typ.Size()
	b := blockHead(rows, typ, rows*w)
	bits := make([]byte, rawblock.BitmapLen(rows))
	for _, r := range nulls {
		bits[r/8] |= 1 << (7 - r%8)
	}
	b = append(b, bits...)
	for _, v := range vals {
		for i := 0; i < w; i++ {
			b = append(b, byte(uint64(v)>>(8*i)))
		}
	}
	return blockTail(b)
}

// varBlock writes a one-column block of a variable-length type, where a nil payload is a NULL
// row -- an offset of -1 rather than a bit, which is the other way this format marks a gap. The
// length prefix follows the server's rule: two bytes for the text and binary types, four for the
// blobs.
func varBlock(t *testing.T, typ types.Type, vals ...[]byte) []byte {
	t.Helper()
	prefix := 2
	if typ == types.Blob || typ == types.MediumBlob {
		prefix = 4
	}
	var payloads []byte
	offsets := make([]byte, 0, len(vals)*4)
	for _, v := range vals {
		var off int32
		if v == nil {
			off = -1
		} else {
			off = int32(len(payloads))
			if prefix == 2 {
				payloads = append(payloads, byte(len(v)), byte(len(v)>>8))
			} else {
				payloads = append(payloads, u32(len(v))...)
			}
			payloads = append(payloads, v...)
		}
		offsets = append(offsets, u32(int(off))...)
	}
	b := blockHead(len(vals), typ, len(payloads))
	b = append(b, offsets...)
	b = append(b, payloads...)
	return blockTail(b)
}

// blockHead writes the header, the one schema entry, and that column's length, which is the
// prefix every synthetic block in this file starts with.
func blockHead(rows int, typ types.Type, colLen int) []byte {
	b := make([]byte, rawblock.HeaderSize)
	binary.LittleEndian.PutUint32(b[rawblock.VersionOffset:], 1)
	binary.LittleEndian.PutUint32(b[rawblock.RowsOffset:], uint32(rows))
	binary.LittleEndian.PutUint32(b[rawblock.ColsOffset:], 1)
	binary.LittleEndian.PutUint32(b[rawblock.FlagsOffset:], 1<<31)
	declared := typ.Size()
	if typ.IsVarLen() {
		declared = 64
	}
	b = append(b, byte(typ), byte(declared), byte(declared>>8), 0, 0)
	return append(b, u32(colLen)...)
}

// blockTail closes a block: the header's length counts the blankFill byte the C encoder appends
// after the last column, which is why it reads one larger than the regions a caller walks.
func blockTail(b []byte) []byte {
	binary.LittleEndian.PutUint32(b[rawblock.LengthOffset:], uint32(len(b)+1))
	return append(b, 0)
}

func u32(v int) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, uint32(v))
	return b
}

func widen(vals []int32) []int64 {
	out := make([]int64, len(vals))
	for i, v := range vals {
		out[i] = int64(v)
	}
	return out
}
