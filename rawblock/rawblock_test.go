// Copyright (c) 2026 Macro Zhang
//
// This file is part of td-go and derives from taosdata/driver-go v3.9.0
// (common/parser/block.go), which is MIT licensed -- see THIRD-PARTY-NOTICES.md.
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package rawblock

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/types"
)

// The blocks in testdata were captured from running servers, which is the only honest way to
// pin a wire format down: capture_live_test.go regenerates them against both supported
// generations, and every byte they produce is replayed here value by value.
//
// capture-336-ms-0.bin and capture-344-ms-0.bin are the same fifteen-column query run against
// 3.3.6.0 and 3.4.4.2 -- three rows, the middle one NULL in every column but the timestamp,
// the last holding each type's extremes. optional-*.bin cover the types a plain table will not
// take, and select-9cols-3rows-ms.bin predates the capture tool.

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return b
}

func parseFixture(t *testing.T, name string) *Block {
	t.Helper()
	blk, err := Parse(readFixture(t, name))
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	return blk
}

func column(t *testing.T, blk *Block, i int) *Column {
	t.Helper()
	c, err := blk.Col(i)
	if err != nil {
		t.Fatalf("Col(%d): %v", i, err)
	}
	return c
}

func value(t *testing.T, blk *Block, coli, row int) any {
	t.Helper()
	v, err := column(t, blk, coli).Value(row)
	if err != nil {
		t.Fatalf("col %d row %d: %v", coli, row, err)
	}
	return v
}

// equal compares a decoded value with an expected one, treating the byte slices the binary
// columns return by content.
func equal(got, want any) bool {
	gb, gok := got.([]byte)
	wb, wok := want.([]byte)
	if gok || wok {
		return gok && wok && bytes.Equal(gb, wb)
	}
	return got == want
}

func TestBothGenerationsFramedTheSameResultIdentically(t *testing.T) {
	a := readFixture(t, "capture-336-ms-0.bin")
	b := readFixture(t, "capture-344-ms-0.bin")
	if !bytes.Equal(a, b) {
		t.Fatalf("3.3.6.0 and 3.4.4.2 sent different bytes for the same rows: %d vs %d", len(a), len(b))
	}
	// 398 bytes for a block whose regions sum to 397: the extra byte is the C encoder's
	// blankFill flag, which the header's length counts and a caller must tolerate.
	if len(a) != 398 {
		t.Errorf("capture length = %d, want 398", len(a))
	}
}

func TestCaptureStructure(t *testing.T) {
	blk := parseFixture(t, "capture-344-ms-0.bin")
	if blk.Version() != 1 {
		t.Errorf("Version = %d, want 1", blk.Version())
	}
	if blk.Rows() != 3 || blk.Cols() != 15 {
		t.Fatalf("Rows/Cols = %d/%d, want 3/15", blk.Rows(), blk.Cols())
	}
	if blk.GroupID() != 0 {
		t.Errorf("GroupID = %d, want 0 for a plain query", blk.GroupID())
	}

	want := []types.Type{
		types.Timestamp, types.Bool, types.TinyInt, types.SmallInt, types.Int, types.BigInt,
		types.UTinyInt, types.USmallInt, types.UInt, types.UBigInt, types.Float, types.Double,
		types.VarChar, types.NChar, types.VarBinary,
	}
	for i, w := range want {
		if got := column(t, blk, i).Type(); got != w {
			t.Errorf("col %d type = %s, want %s", i, got, w)
		}
	}

	// The declared widths are the schema's, so VARCHAR(24) reports 26 -- the two-byte length
	// prefix included -- and NCHAR(24) reports 98, which is 24 characters at four bytes each
	// plus that prefix. That arithmetic is why NCHAR costs four times the character count.
	for _, tc := range []struct {
		col  int
		want int32
	}{{0, 8}, {1, 1}, {10, 4}, {12, 26}, {13, 98}, {14, 18}} {
		if got := column(t, blk, tc.col).Bytes(); got != tc.want {
			t.Errorf("col %d Bytes = %d, want %d", tc.col, got, tc.want)
		}
	}

	// Only the decimals describe themselves with a scale, so every other column reports zero
	// rather than a stray byte from the schema entry -- an INT whose Scale() returned 4 would
	// look like a fact about the data instead of a misread field.
	for i := 0; i < blk.Cols(); i++ {
		c := column(t, blk, i)
		if c.Scale() != 0 || c.Precision() != 0 {
			t.Errorf("col %d (%s) scale/precision = %d/%d, want 0/0", i, c.Type(), c.Scale(), c.Precision())
		}
	}

	if _, err := blk.Col(15); !errors.Is(err, ErrColRange) {
		t.Errorf("Col(15) err = %v, want ErrColRange", err)
	}
	if _, err := blk.Col(-1); !errors.Is(err, ErrColRange) {
		t.Errorf("Col(-1) err = %v, want ErrColRange", err)
	}
}

func TestCaptureValues(t *testing.T) {
	blk := parseFixture(t, "capture-344-ms-0.bin")
	for _, tc := range []struct {
		col, row int
		want     any
	}{
		{0, 0, int64(1699993119488)}, // 2023-11-15 04:18:39.488+08:00
		{0, 1, int64(1699993119489)},
		{0, 2, int64(1699993119490)},
		{1, 0, true},
		{1, 2, false},
		{2, 0, int8(1)},
		{2, 2, int8(math.MinInt8)},
		{3, 2, int16(math.MinInt16)},
		{4, 2, int32(math.MinInt32)},
		{5, 2, int64(math.MinInt64)},
		{6, 0, uint8(5)},
		{6, 2, uint8(math.MaxUint8)},
		{7, 2, uint16(math.MaxUint16)},
		{8, 2, uint32(math.MaxUint32)},
		{9, 2, uint64(math.MaxUint64)},
		{10, 0, float32(1.5)},
		{10, 2, float32(-0.25)},
		{11, 0, float64(2.5)},
		{12, 0, "abc"},
		{12, 2, ""},
		{13, 0, "中文x"},
		{13, 2, ""},
		{14, 0, []byte("0102ff")},
		{14, 2, []byte{}},
	} {
		// The unsigned columns must come back unsigned: an int64 whose bits are
		// MaxUint64 equals -1, which a driver that read BIGINT UNSIGNED as signed would
		// report as a plausible negative number.
		got := value(t, blk, tc.col, tc.row)
		if !equal(got, tc.want) {
			t.Errorf("col %d row %d = %#v (%T), want %#v (%T)", tc.col, tc.row, got, got, tc.want, tc.want)
		}
	}
	if got, ok := value(t, blk, 11, 2).(float64); !ok || got > -1e299 {
		t.Errorf("col 11 row 2 = %v, want about -1e300", value(t, blk, 11, 2))
	}
}

func TestCaptureNulls(t *testing.T) {
	blk := parseFixture(t, "capture-344-ms-0.bin")
	for i := 0; i < blk.Cols(); i++ {
		c := column(t, blk, i)
		if !c.IsNull(1) && c.Type() != types.Timestamp {
			t.Errorf("col %d (%s) row 1: IsNull = false, want true", i, c.Type())
		}
		if v, err := c.Value(1); err != nil || (v != nil && c.Type() != types.Timestamp) {
			t.Errorf("col %d (%s) row 1: Value = %#v, %v; want nil, nil", i, c.Type(), v, err)
		}
		// Row 0 holds a real value in every column, including the variable ones, whose NULL
		// marker is an offset of -1 rather than a bitmap bit.
		if c.IsNull(0) {
			t.Errorf("col %d (%s) row 0: IsNull = true, want false", i, c.Type())
		}
	}

	// A row outside the block must not alias into the bitmap: bit arithmetic on row 8 of a
	// one-byte bitmap is row 0, so a wrapping read would report the first row's nulls.
	for _, c := range []*Column{column(t, blk, 1), column(t, blk, 12)} {
		for _, row := range []int{3, 8, 64, -1} {
			if c.IsNull(row) {
				t.Errorf("%s IsNull(%d) = true, want false outside the block", c.Type(), row)
			}
			if _, err := c.Value(row); err == nil {
				t.Errorf("%s Value(%d) succeeded; a row outside the block is an error", c.Type(), row)
			}
		}
	}
}

func TestCaptureRowSlice(t *testing.T) {
	blk := parseFixture(t, "capture-344-ms-0.bin")
	row, err := blk.Row(0)
	if err != nil {
		t.Fatalf("Row(0): %v", err)
	}
	if len(row) != blk.Cols() {
		t.Fatalf("Row(0) has %d values, want %d", len(row), blk.Cols())
	}
	if row[0] != int64(1699993119488) || row[1] != true || row[13] != "中文x" {
		t.Errorf("Row(0) = %#v", row)
	}
	if !equal(row[14], []byte("0102ff")) {
		t.Errorf("Row(0) VARBINARY = %#v", row[14])
	}
	mid, err := blk.Row(1)
	if err != nil {
		t.Fatalf("Row(1): %v", err)
	}
	for i, v := range mid {
		if tp := column(t, blk, i).Type(); tp != types.Timestamp && v != nil {
			t.Errorf("Row(1) col %d (%s) = %#v, want nil", i, tp, v)
		}
	}
	for _, row := range []int{3, -1} {
		if _, err := blk.Row(row); !errors.Is(err, ErrRowRange) {
			t.Errorf("Row(%d) err = %v, want ErrRowRange", row, err)
		}
	}
}

func TestCaptureTimestampIsUTCCountedFromEpoch(t *testing.T) {
	// The block carries an offset-free count of milliseconds; the +08:00 the INSERT used is
	// already normalised, so the instant is 20:18:39.488 UTC. A driver that applied the
	// client's zone on top would be eight hours off without any error to show for it.
	blk := parseFixture(t, "capture-344-ms-0.bin")
	tm, err := column(t, blk, 0).Time(0, types.Milli)
	if err != nil {
		t.Fatalf("Time: %v", err)
	}
	if got := tm.UTC().Format(time.RFC3339Nano); got != "2023-11-14T20:18:39.488Z" {
		t.Errorf("Time(0) = %s, want 2023-11-14T20:18:39.488Z", got)
	}
	// One millisecond apart, which is the finest unit this database was created with.
	t2, err := column(t, blk, 0).Time(1, types.Milli)
	if err != nil {
		t.Fatalf("Time(1): %v", err)
	}
	if d := t2.Sub(tm); d != time.Millisecond {
		t.Errorf("rows 0 and 1 are %v apart, want 1ms", d)
	}
}

func TestLegacyCapture(t *testing.T) {
	// Round values, so a column shifted by a wrong offset is obvious rather than subtle. The
	// file name says nine columns and the block holds ten; the tenth is a COUNT, which the
	// server adds without a schema width to declare.
	blk := parseFixture(t, "select-9cols-3rows-ms.bin")
	if blk.Rows() != 3 || blk.Cols() != 10 {
		t.Fatalf("rows/cols = %d/%d, want 3/10", blk.Rows(), blk.Cols())
	}
	want := map[int][]any{
		0: {int64(1700000000000), int64(1700000000001), int64(1700000000002)},
		1: {int32(7), nil, int32(-2)},
		2: {true, false, true},
		3: {"你好", nil, "x"},
		4: {"ab", nil, "cd"},
		5: {1.5, nil, -0.25},
		6: {int64(123), nil, int64(456789)},
		7: {int16(9), nil, int16(-9)},
		8: {int8(3), nil, int8(-1)},
		9: {int32(1), int32(1), int32(1)},
	}
	for colIdx, vals := range want {
		c := column(t, blk, colIdx)
		for row, w := range vals {
			if w == nil {
				if !c.IsNull(row) {
					t.Errorf("col %d row %d: IsNull = false, want true", colIdx, row)
				}
				continue
			}
			if got := value(t, blk, colIdx, row); !equal(got, w) {
				t.Errorf("col %d (%s) row %d = %#v (%T), want %#v (%T)", colIdx, c.Type(), row, got, got, w, w)
			}
		}
	}
	// NCHAR(10) declares 42 bytes: ten characters at four bytes plus the u16 prefix.
	if got := column(t, blk, 3).Bytes(); got != 42 {
		t.Errorf("NCHAR Bytes = %d, want 42", got)
	}
}

func TestGeometryCapture(t *testing.T) {
	// GEOMETRY is length-prefixed WKB, and the decoder hands the bytes over untouched: a
	// geometry is a structure, and inventing a Go type for it is the td layer's call.
	for _, name := range []string{"optional-336-geometry-0.bin", "optional-344-geometry-0.bin"} {
		blk := parseFixture(t, name)
		c := column(t, blk, 1)
		if c.Type() != types.Geometry {
			t.Fatalf("%s: type = %s, want GEOMETRY", name, c.Type())
		}
		// POINT (1 2) as WKB: byte order, type, then two little-endian doubles.
		want := concat([]byte{1}, u32b(1), u64b(math.Float64bits(1)), u64b(math.Float64bits(2)))
		if got := value(t, blk, 1, 0); !equal(got, want) {
			t.Errorf("%s: POINT (1 2) = %#v, want %v", name, got, want)
		}
	}
}

func TestDecimalCaptures(t *testing.T) {
	// DECIMAL is the type that cannot be decoded by guesswork: the schema slot is packed, so
	// reading it as an int32 length yields a huge number that shifts every following column,
	// and reading the value as a float loses the digits the type exists to keep.
	for _, name := range []string{"optional-336-decimal-0.bin", "optional-344-decimal-0.bin"} {
		blk := parseFixture(t, name)
		c := column(t, blk, 1)
		if c.Type() != types.Decimal64 {
			t.Fatalf("%s: type = %s, want DECIMAL64", name, c.Type())
		}
		if c.Scale() != 4 || c.Precision() != 12 || c.Bytes() != 8 {
			t.Errorf("%s: scale/precision/bytes = %d/%d/%d, want 4/12/8",
				name, c.Scale(), c.Precision(), c.Bytes())
		}
		// Exactly the text that was inserted, because nothing in the path is a float.
		if got := value(t, blk, 1, 0); got != "123456.7891" {
			t.Errorf("%s: value = %#v, want 123456.7891", name, got)
		}
	}
}

func TestBlobCapture(t *testing.T) {
	// BLOB exists only on 3.4.4.2, and it is the one variable type whose payload carries a
	// 32-bit length, which is what this capture is evidence for. The server kept the six
	// characters as written, so a driver that hex-decoded them would return three bytes.
	blk := parseFixture(t, "optional-344-blob-0.bin")
	c := column(t, blk, 1)
	if c.Type() != types.Blob {
		t.Fatalf("type = %s, want BLOB", c.Type())
	}
	if got := value(t, blk, 1, 0); !equal(got, []byte("0102ff")) {
		t.Errorf("blob value = %#v, want the six bytes of \"0102ff\"", got)
	}
}

func TestParseRejections(t *testing.T) {
	good := readFixture(t, "capture-344-ms-0.bin")
	patch := func(at int, v uint32) []byte {
		b := append([]byte(nil), good...)
		binary.LittleEndian.PutUint32(b[at:], v)
		return b
	}
	setType := func(at int, v byte) []byte {
		b := append([]byte(nil), good...)
		b[at] = v
		return b
	}

	// lengthOff is where the 15 column lengths start, so these cases reach into the array
	// itself rather than relying on a hand-written offset.
	lengthOff := ColInfoOffset + 15*ColInfoSize

	cases := []struct {
		name  string
		build func() []byte
		want  error
	}{
		{"empty", func() []byte { return nil }, ErrShort},
		{"header partial", func() []byte { return good[:HeaderSize-1] }, ErrShort},
		// The header still claims 398 bytes while the buffer holds 100, which is what a
		// frame reader that lost the tail hands over.
		{"body short of length", func() []byte { return good[:100] }, ErrShort},
		{"column data cut", func() []byte { return good[:250] }, ErrShort},
		{"zero length", func() []byte { return patch(LengthOffset, 0) }, ErrBadLength},
		{"length beyond buffer", func() []byte { return patch(LengthOffset, 1<<20) }, ErrShort},
		{"version 0", func() []byte { return patch(VersionOffset, 0) }, ErrBadVersion},
		{"version 3", func() []byte { return patch(VersionOffset, 3) }, ErrBadVersion},
		{"negative version", func() []byte { return patch(VersionOffset, 0xffffffff) }, ErrBadVersion},
		{"negative rows", func() []byte { return patch(RowsOffset, 0xffffffff) }, ErrCorrupt},
		{"negative cols", func() []byte { return patch(ColsOffset, 0xffffffff) }, ErrCorrupt},
		{"cols beyond block", func() []byte { return patch(ColsOffset, 100000) }, ErrTooWide},
		{"unknown type", func() []byte { return setType(ColInfoOffset, 200) }, ErrBadType},
		{"negative column length", func() []byte { return patch(lengthOff, 0xffffffff) }, ErrCorrupt},
		// A length large enough to run past the end is the classic corrupt-frame case: without
		// the bound the walk indexes outside the buffer and returns plausible garbage.
		{"column length past end", func() []byte { return patch(lengthOff+14*4, 1<<24) }, ErrShort},
		// A fixed column whose declared length cannot hold rows times its stride is the
		// signature of a big-endian length array read little-endian, so it must not pass.
		{"column short of its stride", func() []byte { return patch(lengthOff+5*4, 8) }, ErrCorrupt},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(tc.build()); !errors.Is(err, tc.want) {
				t.Fatalf("Parse err = %v, want %v", err, tc.want)
			}
		})
	}

	// Truncating a valid block at any length below its own must fail rather than decode
	// partially: a caller reading rows from a block whose columns are cut in half would see
	// the wrong values instead of an error.
	for n := HeaderSize; n < len(good); n++ {
		if _, err := Parse(good[:n]); err == nil {
			t.Fatalf("Parse of %d bytes succeeded; only the whole %d-byte block is valid", n, len(good))
		}
	}

	// The flags word is inert. Bit 31 says the column metadata follows, which every block
	// td-go reads has, and bits 29-30 carry a stream's scan phase; setting any of them must
	// neither shift the columns nor look like a format change.
	for _, flags := range []uint32{0, 1 << 31, 3 << 29, 1<<31 | 2<<29, 1, math.MaxUint32} {
		blk, err := Parse(patch(FlagsOffset, flags))
		if err != nil {
			t.Fatalf("flags %#x: %v", flags, err)
		}
		if blk.Rows() != 3 || blk.Cols() != 15 {
			t.Errorf("flags %#x decoded as %d rows, %d cols", flags, blk.Rows(), blk.Cols())
		}
		if got := value(t, blk, 13, 0); got != "中文x" {
			t.Errorf("flags %#x: NCHAR = %#v, want 中文x", flags, got)
		}
	}

	// The group id is an ordinary uint64, which stream and join blocks use.
	if blk, err := Parse(patch(GroupIDOffset, 7)); err != nil {
		t.Errorf("group id: %v", err)
	} else if blk.GroupID() != 7 {
		t.Errorf("GroupID = %d, want 7", blk.GroupID())
	}

	// Version 2 is the other layout the C decoder accepts, and it shares these offsets.
	if blk, err := Parse(patch(VersionOffset, 2)); err != nil {
		t.Errorf("version 2: %v", err)
	} else if blk.Rows() != 3 {
		t.Errorf("version 2 rows = %d, want 3", blk.Rows())
	}

	// A buffer longer than the block is the normal case: a frame reader hands over a buffer
	// that still holds the next message, and only the first length bytes are examined.
	long := append(append([]byte(nil), good...), bytes.Repeat([]byte{0xAB}, 64)...)
	blk, err := Parse(long)
	if err != nil {
		t.Fatalf("buffer with trailing message: %v", err)
	}
	if !equal(value(t, blk, 14, 0), []byte("0102ff")) {
		t.Errorf("trailing bytes changed the last column: %#v", value(t, blk, 14, 0))
	}
}

// TestSyntheticBlock covers what no reachable server can be made to send: DECIMAL's 128-bit
// form, MEDIUMBLOB, and a null bitmap that spans two bytes. It proves the readers, not the
// rules -- the rules belong to the captures above.
func TestSyntheticWideBitmap(t *testing.T) {
	// Nine rows is the first block needing two bitmap bytes, which is where a driver that
	// forgot the high-bit-first order across a byte boundary starts disagreeing: row 8 is bit
	// 0 of the second byte.
	blk := mustParse(t, build(t, 9,
		fx(types.Timestamp, 1, 2, 3, 4, 5, 6, 7, 8, 9),
		fx(types.Bool, nil, true, false, true, false, true, false, true, nil),
		fx(types.Int, 10, 20, 30, 40, 50, 60, 70, nil, 90),
		str(types.VarChar, 8, "a", nil, "c", "d", "e", "f", "g", "h", nil),
	))
	if blk.Rows() != 9 || blk.Cols() != 4 {
		t.Fatalf("rows/cols = %d/%d, want 9/4", blk.Rows(), blk.Cols())
	}
	if got := column(t, blk, 1).Bytes(); got != 1 {
		t.Errorf("BOOL Bytes = %d, want 1", got)
	}
	for _, tc := range []struct {
		col, row int
		want     any
	}{
		{1, 0, nil}, {1, 1, true}, {1, 2, false}, {1, 8, nil},
		{2, 0, int32(10)}, {2, 7, nil}, {2, 8, int32(90)},
		{3, 0, "a"}, {3, 1, nil}, {3, 7, "h"}, {3, 8, nil},
	} {
		if got := value(t, blk, tc.col, tc.row); !equal(got, tc.want) {
			t.Errorf("col %d row %d = %#v, want %#v", tc.col, tc.row, got, tc.want)
		}
	}
	// A NULL keeps its stride in a fixed column, so row 8 of the INT column sits at byte 32
	// of the values rather than being packed after row 6.
	if got := column(t, blk, 2).Bytes(); got != 4 {
		t.Errorf("INT Bytes = %d, want 4", got)
	}
}

func TestSyntheticDecimals(t *testing.T) {
	// 10^24 + 5, past int64's range, which is the point of DECIMAL(20) being sixteen bytes.
	big128, ok := new(big.Int).SetString("1000000000000000000000005", 10)
	if !ok {
		t.Fatal("bad test constant")
	}
	blk := mustParse(t, build(t, 4,
		fx(types.Timestamp, 1, 2, 3, 4),
		decimal(types.Decimal, 16, 20, 4, big128, int64(-123456789), int64(5), nil),
		decimal(types.Decimal64, 8, 12, 6, int64(-7), int64(123456789012), nil, int64(1000)),
	))
	for _, tc := range []struct {
		col, row int
		want     string
	}{
		{1, 0, "100000000000000000000.0005"},
		{1, 1, "-12345.6789"},
		{1, 2, "0.0005"}, // a mantissa shorter than its own scale gets leading zeros
		{2, 0, "-0.000007"},
		{2, 1, "123456.789012"},
		{2, 3, "0.001000"},
	} {
		if got := value(t, blk, tc.col, tc.row); got != tc.want {
			t.Errorf("col %d row %d = %#v, want %s", tc.col, tc.row, got, tc.want)
		}
	}
	// A DECIMAL is text, never a float: 0.1 plus 0.2 has to stay 0.3, which is the only
	// reason the type exists.
	if v, err := column(t, blk, 1).Value(3); v != nil || err != nil {
		t.Errorf("DECIMAL NULL = %#v, %v; want nil, nil", v, err)
	}
	for _, tc := range []struct {
		col, width, scale, precision int
	}{
		{1, 16, 4, 20}, {2, 8, 6, 12},
	} {
		c := column(t, blk, tc.col)
		if c.Bytes() != int32(tc.width) || c.Scale() != tc.scale || c.Precision() != tc.precision {
			t.Errorf("col %d: bytes/scale/precision = %d/%d/%d, want %d/%d/%d",
				tc.col, c.Bytes(), c.Scale(), c.Precision(), tc.width, tc.scale, tc.precision)
		}
	}
}

func TestSyntheticVariableTypes(t *testing.T) {
	blk := mustParse(t, build(t, 3,
		fx(types.Timestamp, 1, 2, 3),
		str(types.MediumBlob, 1<<20, []byte{1, 2, 3, 4, 5}, nil, []byte{}),
		str(types.JSON, 64, `{"a":1}`, nil, `{}`),
		str(types.NChar, 4, "日本語", "", nil),
		str(types.VarBinary, 4, []byte{0, 1, 2}, nil, []byte{255}),
		fx(types.Null, nil, nil, nil),
	))
	// MEDIUMBLOB takes the 32-bit prefix, so its value is the five bytes and not the four a
	// u16 read would find at the same place.
	if got := value(t, blk, 1, 0); !equal(got, []byte{1, 2, 3, 4, 5}) {
		t.Errorf("MEDIUMBLOB = %#v, want 5 bytes", got)
	}
	if got := value(t, blk, 1, 2); !equal(got, []byte{}) {
		t.Errorf("empty MEDIUMBLOB = %#v, want zero bytes", got)
	}
	if got := value(t, blk, 2, 0); got != `{"a":1}` {
		t.Errorf("JSON = %#v, want the object text", got)
	}
	// A NCHAR payload is four bytes per character, and an empty string is a present offset
	// with a zero length rather than a NULL.
	if got := value(t, blk, 3, 0); got != "日本語" {
		t.Errorf("NCHAR = %#v, want 日本語", got)
	}
	if c := column(t, blk, 3); c.IsNull(1) || value(t, blk, 3, 1) != "" {
		t.Errorf("NCHAR empty row: IsNull=%v value=%#v", c.IsNull(1), value(t, blk, 3, 1))
	}
	if got := value(t, blk, 4, 2); !equal(got, []byte{255}) {
		t.Errorf("VARBINARY = %#v, want the single byte ff", got)
	}
	// A NULL_TYPE column carries a bitmap and nothing else, and every row is NULL.
	for r := 0; r < 3; r++ {
		if v, err := column(t, blk, 5).Value(r); v != nil || err != nil {
			t.Errorf("NULL column row %d = %#v, %v", r, v, err)
		}
	}
}

func TestSyntheticTimestampPrecision(t *testing.T) {
	// The block says nothing about the unit, so the same digits mean three different instants
	// depending on the result's precision -- which is why Time takes it as an argument instead
	// of defaulting to milliseconds everywhere.
	blk := mustParse(t, build(t, 4,
		fx(types.Timestamp, int64(1700000000123), int64(1700000000123456), int64(1700000000123456789), int64(-1000)),
		fx(types.Int, 1, 2, 3, 4),
	))
	ts := column(t, blk, 0)
	for _, tc := range []struct {
		name string
		p    types.Precision
		row  int
		want string
	}{
		{"milli", types.Milli, 0, "2023-11-14T22:13:20.123Z"},
		{"micro", types.Micro, 1, "2023-11-14T22:13:20.123456Z"},
		{"nano", types.Nano, 2, "2023-11-14T22:13:20.123456789Z"},
		{"unknown reads as milli", types.UnknownPrecision, 0, "2023-11-14T22:13:20.123Z"},
		{"before the epoch", types.Milli, 3, "1969-12-31T23:59:59Z"},
	} {
		tm, err := ts.Time(tc.row, tc.p)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := tm.UTC().Format(time.RFC3339Nano); got != tc.want {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.want)
		}
		// An offset-free count lands in the caller's zone, which is the client's choice and
		// not something the server decided.
		if tm.Location() != time.Local {
			t.Errorf("%s: zone = %v, want the local zone", tc.name, tm.Location())
		}
	}
	if _, err := column(t, blk, 1).Time(0, types.Milli); !errors.Is(err, ErrTypeMismatch) {
		t.Errorf("Time on INT err = %v, want ErrTypeMismatch", err)
	}
	if _, err := column(t, blk, 1).Value(9); err == nil {
		t.Errorf("Value on a row outside the block succeeded")
	}

	// The unit multiplies into nanoseconds, so a count that is plausible in one unit overflows
	// int64 in a coarser one: the nanosecond digits above become 2061 read as milliseconds and
	// the year 55000 read as microseconds. A wrong date that nothing else contradicts is worse
	// than an error. The bound is Go's own time range -- int64 nanoseconds, which runs to 2262
	// -- and not a limit the server imposes.
	over := mustParse(t, build(t, 3, fx(types.Timestamp, int64(1700000000123456789), int64(math.MaxInt64), int64(math.MinInt64))))
	wide := column(t, over, 0)
	if _, err := wide.Time(0, types.Milli); !errors.Is(err, ErrCorrupt) {
		t.Errorf("nanosecond digits as milliseconds err = %v, want ErrCorrupt", err)
	}
	if _, err := wide.Time(0, types.Nano); err != nil {
		t.Errorf("the same digits at their own unit: %v", err)
	}
	// MaxInt64 and MinInt64 are nanoseconds apart from the ends of the range, so they are legal
	// only as nanoseconds.
	for _, row := range []int{1, 2} {
		if _, err := wide.Time(row, types.Micro); !errors.Is(err, ErrCorrupt) {
			t.Errorf("row %d as microseconds err = %v, want ErrCorrupt", row, err)
		}
	}
	if _, err := wide.Time(1, types.Nano); err != nil {
		t.Errorf("MaxInt64 nanoseconds: %v", err)
	}
	// A microsecond database's widest legal count stays well inside the range.
	ms := mustParse(t, build(t, 1, fx(types.Timestamp, int64(9223372036854))))
	if tm, err := column(t, ms, 0).Time(0, types.Milli); err != nil {
		t.Errorf("the top of the millisecond range: %v", err)
	} else if got := tm.UTC().Format(time.RFC3339); got != "2262-04-11T23:47:16Z" {
		t.Errorf("top of the millisecond range = %s, want 2262-04-11T23:47:16Z", got)
	}
}

func TestSyntheticCorruptInteriors(t *testing.T) {
	// These are blocks whose outer framing is fine and whose contents are not, which is the
	// class that yields plausible values rather than an error when a decoder trusts the data.
	cases := []struct {
		name string
		blk  func(t *testing.T) []byte
	}{
		{"varchar offset past the payload", func(t *testing.T) []byte {
			// Two rows, offsets 9 and 0, and a payload area of two bytes: the first row
			// points outside it.
			return build(t, 2, rawCol(types.VarChar, 8, []byte{9, 0, 0, 0, 0, 0, 0, 0, 'x', 'y'}))
		}},
		{"varchar prefix longer than the region", func(t *testing.T) []byte {
			return build(t, 1, rawCol(types.VarChar, 8, concat(u32b(0), u16b(40), []byte("ab"))))
		}},
		{"nchar payload not a whole character", func(t *testing.T) []byte {
			return build(t, 1, rawCol(types.NChar, 8, concat(u32b(0), u16b(3), []byte{1, 2, 3})))
		}},
		{"nchar code point past a Go rune", func(t *testing.T) []byte {
			payload := append(u16b(4), 0xff, 0xff, 0xff, 0xff)
			return build(t, 1, rawCol(types.NChar, 8, append(u32b(0), payload...)))
		}},
		{"blob offset outside the block", func(t *testing.T) []byte {
			return build(t, 1, rawCol(types.Blob, 16, u32b(1)))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			blk := mustParse(t, tc.blk(t))
			c, err := blk.Col(0)
			if err != nil {
				t.Fatalf("Col: %v", err)
			}
			if v, err := c.Value(0); err == nil {
				t.Fatalf("Value returned %#v with no error from a corrupt column", v)
			} else if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
		})
	}
}

func TestSyntheticEmptyShapes(t *testing.T) {
	// A result that matched nothing still arrives as a block: header, metadata, no rows. The
	// walk has to cross zero-length regions without complaining.
	blk := mustParse(t, build(t, 0,
		fx(types.Timestamp),
		str(types.VarChar, 8),
		fx(types.Bool),
	))
	if blk.Rows() != 0 || blk.Cols() != 3 {
		t.Fatalf("rows/cols = %d/%d, want 0/3", blk.Rows(), blk.Cols())
	}
	if _, err := blk.Row(0); !errors.Is(err, ErrRowRange) {
		t.Errorf("Row(0) on an empty block err = %v, want ErrRowRange", err)
	}
	if _, err := mustParse(t, build(t, 2)).Col(0); !errors.Is(err, ErrColRange) {
		t.Errorf("Col(0) on a columnless block err = %v, want ErrColRange", err)
	}
	// A row count the block's own bytes cannot hold is refused before any column is walked:
	// three rows of BIGINT whose header claims a thousand would otherwise hand back a bitmap
	// and a stride that no longer agree.
	many := append([]byte(nil), build(t, 3, fx(types.BigInt, 1, 2, 3))...)
	binary.LittleEndian.PutUint32(many[LengthOffset:], uint32(len(many)))
	binary.LittleEndian.PutUint32(many[RowsOffset:], 1000)
	if _, err := Parse(many); !errors.Is(err, ErrShort) && !errors.Is(err, ErrCorrupt) {
		t.Errorf("1000 rows in a %d-byte block: err = %v, want a refusal", len(many), err)
	}
}

func TestBitmapLen(t *testing.T) {
	for _, tc := range []struct{ rows, want int }{
		{0, 0}, {1, 1}, {7, 1}, {8, 1}, {9, 2}, {16, 2}, {17, 3}, {64, 8}, {65, 9},
	} {
		if got := BitmapLen(tc.rows); got != tc.want {
			t.Errorf("BitmapLen(%d) = %d, want %d", tc.rows, got, tc.want)
		}
	}
}
