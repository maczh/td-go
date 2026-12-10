package proto

import (
	"encoding/binary"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/pierrec/lz4/v4"
)

func TestDecodeLegacyProjectionRowsCompressedColumns(t *testing.T) {
	intWord := uint64(14) | uint64(6)<<4 | uint64(2)<<34 // values 3, 4 via simple8b
	var intCol [9]byte
	intCol[0] = 0
	binary.LittleEndian.PutUint64(intCol[1:], intWord)
	compressedCols := [][]byte{
		{0x09}, // bool values true, NULL in two 2-bit slots
		intCol[:],
		{1, 0x22, 0xd0, 0x07, 0xd0, 0x07},       // timestamps 1000, 2000
		{0, 0x03, 0x00, 0x00, 0x80, 0x3f, 0x00}, // float values 1, 1
		{0, 0x07, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, 0},      // doubles 1, 1
		{0, 2, 0, 'a', 'b', 0, 0, 2, 0, 'c', 'd', 0, 0}, // raw VARSTR column
	}
	cols := []LegacyQueryCol{
		{Type: int16(LegacyTypeBool), Bytes: 1},
		{Type: int16(LegacyTypeInt), Bytes: 4},
		{Type: int16(LegacyTypeTime), Bytes: 8},
		{Type: int16(LegacyTypeFloat), Bytes: 4},
		{Type: int16(LegacyTypeDouble), Bytes: 8},
		{Type: int16(LegacyTypeBinary), Bytes: 6},
	}
	var data []byte
	sizes := make([]byte, 4*len(compressedCols))
	for i, col := range compressedCols {
		data = append(data, col...)
		binary.BigEndian.PutUint32(sizes[i*4:], uint32(len(col)))
	}
	compLen := len(data)
	data = append(data, sizes...)
	data = binary.BigEndian.AppendUint32(data, 0) // zero STableIdInfo entries
	rows, _, err := DecodeLegacyProjectionRows(LegacyRetrieveRsp{
		Rows: 2, Compressed: 1, CompLen: int32(compLen), Data: data,
	}, cols)
	if err != nil {
		t.Fatal(err)
	}
	want := []LegacyTableRow{
		{true, int32(3), int64(1000), float32(1), float64(1), "ab"},
		{nil, int32(4), int64(2000), float32(1), float64(1), "cd"},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("rows = %#v, want %#v", rows, want)
	}
}

func TestDecodeLegacyCompressedStableAggregateInterResult(t *testing.T) {
	// Stable SUM exposes an 8-byte SQL result but the vnode sends the 16-byte
	// SSumInfo partial. Compression must use the interResult width so the
	// existing fan-out decoder can inspect DATA_SET_FLAG.
	raw := binary.LittleEndian.AppendUint64(nil, math.Float64bits(3.5))
	raw = append(raw, sSumInfoTail()...)
	col := append([]byte{1}, raw...)
	data := append([]byte(nil), col...)
	sizes := make([]byte, 4)
	binary.BigEndian.PutUint32(sizes, uint32(len(col)))
	data = append(data, sizes...)
	data = binary.BigEndian.AppendUint32(data, 0)
	rows, _, err := DecodeLegacyProjectionRows(LegacyRetrieveRsp{
		Rows: 1, Compressed: 1, CompLen: int32(len(col)), Data: data,
	}, []LegacyQueryCol{sumDoubleCol})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0][0] != 3.5 {
		t.Fatalf("rows = %#v, want one SUM row 3.5", rows)
	}
}

func TestDecompressLegacyColumnRowCounts(t *testing.T) {
	// The packed codecs emit a complete final word/flag group even when the
	// result row count is smaller than that group's capacity.
	t.Run("integer selector padding", func(t *testing.T) {
		word := uint64(14) | uint64(6)<<4 | uint64(2)<<34 // signed deltas +3,+1
		src := make([]byte, 9)
		src[0] = 0
		binary.LittleEndian.PutUint64(src[1:], word)
		got, err := decompressLegacyColumn(src, LegacyTypeInt, 2, 8)
		if err != nil {
			t.Fatal(err)
		}
		if a, b := int32(binary.LittleEndian.Uint32(got)), int32(binary.LittleEndian.Uint32(got[4:])); a != 3 || b != 4 {
			t.Fatalf("decoded integers = %d,%d, want 3,4", a, b)
		}
	})
	t.Run("timestamp odd count", func(t *testing.T) {
		// The first encoded delta becomes the initial timestamp; following
		// zero deltas keep the next values at 1.
		got, err := decompressLegacyColumn([]byte{1, 2, 2, 0, 0}, LegacyTypeTime, 3, 24)
		if err != nil {
			t.Fatal(err)
		}
		for i, want := range []int64{1, 1, 1} {
			if v := int64(binary.LittleEndian.Uint64(got[i*8:])); v != want {
				t.Fatalf("timestamp[%d] = %d, want %d", i, v, want)
			}
		}
	})
	t.Run("float odd count", func(t *testing.T) {
		// One packed flag byte carries two nibbles, including the unused
		// second value emitted for odd row counts by the C compressor.
		got, err := decompressLegacyColumn([]byte{0, 0x03, 0x00, 0x00, 0x80, 0x3f, 0x00}, LegacyTypeFloat, 1, 4)
		if err != nil {
			t.Fatal(err)
		}
		if v := math.Float32frombits(binary.LittleEndian.Uint32(got)); v != 1 {
			t.Fatalf("float = %v, want 1", v)
		}
	})
}

func TestDecompressLegacyColumnStringLZ4(t *testing.T) {
	want := make([]byte, 4096)
	for i := range want {
		want[i] = byte('a' + i%4)
	}
	packed := make([]byte, lz4.CompressBlockBound(len(want)))
	n, err := lz4.CompressBlock(want, packed, nil)
	if err != nil || n == 0 {
		t.Fatalf("CompressBlock = %d, %v", n, err)
	}
	src := append([]byte{1}, packed[:n]...)
	got, err := decompressLegacyColumn(src, LegacyTypeBinary, 1, len(want))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatal("decompressed bytes differ")
	}
}

func TestDecodeLegacyProjectionRowsCompressedRejectsMalformed(t *testing.T) {
	cases := []struct {
		name string
		rsp  LegacyRetrieveRsp
		cols []LegacyQueryCol
	}{
		{"size table truncated", LegacyRetrieveRsp{Rows: 1, Compressed: 1, CompLen: 1, Data: []byte{0}}, []LegacyQueryCol{{Type: int16(LegacyTypeInt), Bytes: 4}}},
		{"size exceeds region", LegacyRetrieveRsp{Rows: 1, Compressed: 1, CompLen: 1, Data: []byte{0, 0, 0, 0, 2}}, []LegacyQueryCol{{Type: int16(LegacyTypeInt), Bytes: 4}}},
		{"unsupported compression flag", LegacyRetrieveRsp{Rows: 1, Compressed: 2, CompLen: 0}, []LegacyQueryCol{{Type: int16(LegacyTypeInt), Bytes: 4}}},
		{"truncated simple8b", LegacyRetrieveRsp{Rows: 1, Compressed: 1, CompLen: 1, Data: []byte{0, 0, 0, 0, 0}}, []LegacyQueryCol{{Type: int16(LegacyTypeInt), Bytes: 4}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := DecodeLegacyProjectionRows(tc.rsp, tc.cols)
			if !errors.Is(err, ErrBadLegacyCompressedFetch) {
				t.Fatalf("error = %v, want ErrBadLegacyCompressedFetch", err)
			}
		})
	}
}

func TestDecompressLegacyIntegerRawFallback(t *testing.T) {
	want := []byte{0, 0, 0, 0, 0xff, 0xff, 0xff, 0x7f}
	got, err := decompressLegacyColumn(append([]byte{1}, want...), LegacyTypeUInt, 2, len(want))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %x, want %x", got, want)
	}
}

func TestDecompressLegacyBoolNullAndStringRawFallback(t *testing.T) {
	bools, err := decompressLegacyColumn([]byte{0x09}, LegacyTypeBool, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(bools, []byte{1, 2}) {
		t.Fatalf("bool values = %v, want [1 2]", bools)
	}
	want := []byte{2, 0, 'o', 'k'}
	got, err := decompressLegacyColumn(append([]byte{0}, want...), LegacyTypeBinary, 1, len(want))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("raw string bytes = %x, want %x", got, want)
	}
}
