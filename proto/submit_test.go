package proto

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

// The golden frames below were derived from TDengine's encoders a second time, in Python, straight
// from tEncodeColDataVersion0/1 (tdataformat.c:6505, :6634), tEncodeSSubmitTbData (tmsg.c:24087)
// and tEncodeSubmitReq plus its SSubmitReq2Msg header (tmsg.c:24254, parInsertUtil.c:1238-1240) --
// not from this package's Go code, so agreement means two transcriptions of the C agree. The
// transcriptions live in gen/golden_submit.py and gen/golden_create.py; `make golden` refreshes the
// fixtures this file asserts against.

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.Join(strings.Fields(s), ""))
	if err != nil {
		t.Fatalf("bad hex fixture: %v", err)
	}
	return b
}

func ts(ms int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(ms))
	return b
}

func i16(v int16) []byte {
	b := make([]byte, 2)
	binary.LittleEndian.PutUint16(b, uint16(v))
	return b
}

func i32(v int32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, uint32(v))
	return b
}

// ucs4 is how TDengine stores an NCHAR value: one int32 per character, little-endian, with no
// terminator (tdef.h:63, osString.h:30).
func ucs4(s string) []byte {
	b := make([]byte, 0, 4*len(s))
	for _, r := range s {
		var u [4]byte
		binary.LittleEndian.PutUint32(u[:], uint32(r))
		b = append(b, u[:]...)
	}
	return b
}

func val(b []byte) Cell { return Cell{Kind: CellValue, Val: b} }

func TestSubmitEncodeGolden(t *testing.T) {
	tests := []struct {
		name string
		req  SubmitReq
		vgID int32
		hex  string
	}{
		{
			// One child table, timestamp plus INT, three rows with a NULL in the middle. The header
			// is big-endian -- 00000064 contLen (100 bytes), 00000007 vgId, 0000000000000001 version
			// -- then the little-endian message: 50000000 outer scope of 80, 01 table count,
			// 4b000000 table scope of 75, 8404 for flags = SUBMIT_REQ_COLUMN_DATA_FORMAT | 1 << 8.
			// Column 1 is 02 09 06 04 = cid 1, TIMESTAMP, three rows, HAS_VALUE, then 24 bytes of
			// stamps and cflag 01. Column 2 is 04 04 06 06 05 = cid 2, INT, three rows,
			// HAS_VALUE|HAS_NULL, bitmap 0b101 -- row 1 unset -- and the NULL row still occupies
			// four zero bytes.
			name: "fixed_columns_with_null",
			vgID: 7,
			req: SubmitReq{Tables: []TableData{{
				SUID: 256, UID: 512, SVer: 3,
				Columns: []Column{
					{CID: 1, Type: types.Timestamp, CFlag: 1, Cells: []Cell{
						val(ts(1700000000000)), val(ts(1700000001000)), val(ts(1700000002000)),
					}},
					{CID: 2, Type: types.Int, Cells: []Cell{
						val(i32(7)), {Kind: CellNull}, val(i32(9)),
					}},
				},
			}}},
			hex: "00000064 00000007 0000000000000001" + // header
				"50000000 01 4b000000 8404" + // scope, table count, table scope, flags
				"0001000000000000 0002000000000000 06 02" + // suid, uid, sver, column count
				"02090604 0068e5cf8b010000 e86be5cf8b010000 d06fe5cf8b010000 01" + // column 1
				"04040606 05 07000000 00000000 09000000 00" + // column 2
				"0000000000000000", // ctimeMs
		},
		{
			// A VARCHAR column whose first, middle and last rows are NULL. One int32 per row, so the
			// offsets are 0,0,2,2,5 -- an empty row repeats the offset its successor starts at --
			// then nData of 0a, then the five bytes that exist.
			name: "var_column_with_empty_rows",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				UID: 3, SVer: 1,
				Columns: []Column{{
					CID: 1, Type: types.VarChar,
					Cells: []Cell{{Kind: CellNull}, val([]byte("ab")), {Kind: CellNull},
						val([]byte("cde")), {Kind: CellNull}},
				}},
			}}},
			hex: "00000055 00000001 0000000000000001" +
				"41000000 01 3c000000 8404" +
				"0000000000000000 0300000000000000 02 01" +
				"02 08 0a 06 0a" +
				"00000000 00000000 02000000 02000000 05000000" +
				"0a 6162636465 00" +
				"0000000000000000",
		},
		{
			// All three kinds present, so two bits per row: 92 00 = 0b01_00_10_10 in the first byte
			// and the fifth row's pair in the second, read LSB-first as VALUE(2), NONE(0),
			// NULL(1), VALUE(2), NONE(0). Every fixed slot exists regardless.
			name: "three_kinds_bitmap",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				UID: 4, SVer: 1,
				Columns: []Column{{
					CID: 1, Type: types.Int,
					Cells: []Cell{val(i32(1)), {Kind: CellNone}, {Kind: CellNull},
						val(i32(4)), {Kind: CellNone}},
				}},
			}}},
			hex: "00000050 00000001 0000000000000001" +
				"3c000000 01 37000000 8404" +
				"0000000000000000 0400000000000000 02 01" +
				"02 04 0a 07 92 00" +
				"01000000 00000000 00000000 04000000 00000000 00" +
				"0000000000000000",
		},
		{
			// A column of nothing but NULLs is the layout's cheapest shape: flag 02 says which kind
			// every row is, so there is neither a bitmap nor a value area, and only cflag follows.
			name: "only_nulls",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				UID: 6, SVer: 2,
				Columns: []Column{{
					CID: 1, Type: types.Int, CFlag: 2,
					Cells: []Cell{{Kind: CellNull}, {Kind: CellNull}, {Kind: CellNull},
						{Kind: CellNull}, {Kind: CellNull}},
				}},
			}}},
			hex: "0000003a 00000001 0000000000000001" +
				"26000000 01 21000000 8404" +
				"0000000000000000 0600000000000000 04 01" +
				"02 04 0a 02 02" +
				"0000000000000000",
		},
		{
			// NONE on a variable-width column: no offsets and no value area either, because the value
			// arm is gated on HAS_VALUE (tdataformat.c:6530) rather than on the type.
			name: "only_none_var_column",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				UID: 7, SVer: 1,
				Columns: []Column{{
					CID: 2, Type: types.VarChar,
					Cells: []Cell{{Kind: CellNone}, {Kind: CellNone}},
				}},
			}}},
			hex: "0000003a 00000001 0000000000000001" +
				"26000000 01 21000000 8404" +
				"0000000000000000 0700000000000000 02 01" +
				"04 08 04 01 00" +
				"0000000000000000",
		},
		{
			// NCHAR is UCS-4 -- four bytes per character, no terminator (tdef.h:63 with
			// TSDB_NCHAR_SIZE, osString.h:30) -- and the NULL row's offset repeats the one its
			// successor starts at, exactly as on a VARCHAR column.
			name: "nchar_is_ucs4",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				UID: 8, SVer: 1,
				Columns: []Column{{
					CID: 1, Type: types.NChar,
					Cells: []Cell{val(ucs4("ab")), {Kind: CellNull}, val(ucs4("c"))},
				}},
			}}},
			hex: "00000054 00000001 0000000000000001" +
				"40000000 01 3b000000 8404" +
				"0000000000000000 0800000000000000 02 01" +
				"02 0a 06 06 05" +
				"00000000 08000000 08000000 18" +
				"61000000 62000000 63000000 00" +
				"0000000000000000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want := mustHex(t, tt.hex)
			got, err := tt.req.Encode(tt.vgID)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if !bytes.Equal(got, want) {
				t.Errorf("frame mismatch\n got %s\nwant %s", hex.EncodeToString(got), hex.EncodeToString(want))
			}
			if n := int(binary.BigEndian.Uint32(got[:4])); n != len(got) {
				t.Errorf("contLen = %d, frame is %d bytes", n, len(got))
			}
		})
	}
}

// TestSubmitVersionGate pins protocol gate 4: the per-column layout version rides in the table
// flags, and 3.3.6.0's tEncodeColData has no case for version 2 -- its version switch ends in
// TSDB_CODE_INVALID_PARA (tag tdataformat.c:3799). Sending 1 is what lets one driver write to both
// generations.
func TestSubmitVersionGate(t *testing.T) {
	req := SubmitReq{Tables: []TableData{{UID: 1, Columns: []Column{
		{CID: 1, Type: types.BigInt, Cells: []Cell{val(ts(1))}},
	}}}}
	frame, err := req.Encode(1)
	if err != nil {
		t.Fatal(err)
	}

	d := wire.NewDecoder(frame[submitHeaderLen:])
	d.Start()
	if d.U64v() != 1 {
		t.Fatal("table count")
	}
	d.Start()
	flags := d.I32v()
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}
	var want int32 = submitColumnData | submitVersion<<8
	if flags != want {
		t.Errorf("flags = %#x, want %#x (version %d in bits 8..15)", flags, want, submitVersion)
	}
}

// TestSubmitBitmapSizes checks the ceil rounding of BIT1_SIZE and BIT2_SIZE (tdataformat.h:79, :80)
// across the byte boundary: a short bitmap silently loses the rows past it, and a long one desyncs
// every column after it.
//
// The size is measured off the frame rather than read back through a decoder written beside the
// encoder: the same column with every row set to NONE costs five bytes and nothing else (no bitmap,
// no value area), so whatever a mixed frame has beyond it is its bitmap plus its one value.
func TestSubmitBitmapSizes(t *testing.T) {
	tests := []struct {
		rows   int
		kinds  int // row 0 is a value, the rest cycle through the other kinds
		bitmap int
	}{
		{rows: 2, kinds: 2, bitmap: 1},
		{rows: 7, kinds: 2, bitmap: 1},
		{rows: 8, kinds: 2, bitmap: 1},
		{rows: 9, kinds: 2, bitmap: 2},
		{rows: 16, kinds: 2, bitmap: 2},
		{rows: 17, kinds: 2, bitmap: 3},
		{rows: 3, kinds: 3, bitmap: 1},
		{rows: 4, kinds: 3, bitmap: 1},
		{rows: 5, kinds: 3, bitmap: 2},
		{rows: 9, kinds: 3, bitmap: 3},
	}
	encode := func(cells []Cell) []byte {
		t.Helper()
		req := SubmitReq{Tables: []TableData{{Columns: []Column{
			{CID: 1, Type: types.SmallInt, Cells: cells},
		}}}}
		frame, err := req.Encode(1)
		if err != nil {
			t.Fatal(err)
		}
		return frame
	}

	for _, tt := range tests {
		cells := make([]Cell, tt.rows)
		cells[0] = val(i16(3))
		others := []CellKind{CellNull}
		if tt.kinds == 3 {
			others = append(others, CellNone)
		}
		for i := 1; i < tt.rows; i++ {
			cells[i] = Cell{Kind: others[(i-1)%len(others)]}
		}
		frame := encode(cells)

		none := make([]Cell, tt.rows)
		for i := range none {
			none[i] = Cell{Kind: CellNone}
		}
		// The two frames differ by the bitmap plus the value area, which a fixed-width column carries
		// one slot per row for whether or not the row holds anything (tdataformat.c:6622).
		bitmap := len(frame) - len(encode(none)) - types.SmallInt.Size()*tt.rows
		if bitmap != tt.bitmap {
			t.Errorf("%d rows/%d kinds: bitmap is %d bytes, want %d", tt.rows, tt.kinds, bitmap, tt.bitmap)
		}

		col := mustDecodeSubmit(t, frame).Tables[0].Columns[0]
		if len(col.Cells) != tt.rows {
			t.Fatalf("%d rows/%d kinds: %d cells decoded", tt.rows, tt.kinds, len(col.Cells))
		}
		// The padding bits in the last byte sit past nVal, so they must not shift a row.
		for i, want := range cells {
			if got := col.Cells[i]; got.Kind != want.Kind || !bytes.Equal(got.Val, want.Val) {
				t.Fatalf("%d rows/%d kinds: row %d decoded as %v %q, want %v %q",
					tt.rows, tt.kinds, i, got.Kind, got.Val, want.Kind, want.Val)
			}
		}
	}
}

// TestSubmitKindsWithoutValues checks the layout's cheapest case: a column that holds no values at
// all carries neither a bitmap nor a value area, because the C encoder writes values only when
// HAS_VALUE is set and a bitmap only for two or three kinds (tdataformat.c:6514, :6530).
func TestSubmitKindsWithoutValues(t *testing.T) {
	tests := []struct {
		name string
		kind CellKind
		flag uint8
	}{
		{"all null", CellNull, hasNull},
		{"all none", CellNone, hasNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cells := make([]Cell, 5)
			for i := range cells {
				cells[i] = Cell{Kind: tt.kind}
			}
			req := SubmitReq{Tables: []TableData{{UID: 9, SVer: 1, Columns: []Column{
				{CID: 3, Type: types.Int, Cells: cells},
			}}}}
			frame, err := req.Encode(2)
			if err != nil {
				t.Fatal(err)
			}
			// A column's own header is four bytes -- cid, type, nVal, flag, each one byte at these
			// values -- and version 1 adds cflag, so five bytes is all this frame spends on it: the
			// last eight are ctimeMs and the flag sits two from the end of the column.
			if got := frame[len(frame)-10]; got != tt.flag {
				t.Errorf("flag byte = %#x, want %#x", got, tt.flag)
			}
			col := mustDecodeSubmit(t, frame).Tables[0].Columns[0]
			for i, c := range col.Cells {
				if c.Kind != tt.kind || c.Val != nil {
					t.Errorf("row %d = %v %q", i, c.Kind, c.Val)
				}
			}

			// What a NULL column saves is the value area: five INTs would add twenty bytes here.
			values := SubmitReq{Tables: []TableData{{UID: 9, SVer: 1, Columns: []Column{
				{CID: 3, Type: types.Int, Cells: []Cell{
					val(i32(1)), val(i32(2)), val(i32(3)), val(i32(4)), val(i32(5)),
				}},
			}}}}
			withValues, err := values.Encode(2)
			if err != nil {
				t.Fatal(err)
			}
			if diff := len(withValues) - len(frame); diff != 5*types.Int.Size() {
				t.Errorf("five NULL INTs cost %d bytes fewer than five values, want %d", diff, 5*types.Int.Size())
			}
		})
	}
}

func TestSubmitChecksCells(t *testing.T) {
	tests := []struct {
		name string
		err  error
		req  SubmitReq
	}{
		{"no tables", ErrNoTables, SubmitReq{}},
		{"blob column", ErrBlobColumn, SubmitReq{Tables: []TableData{{Columns: []Column{
			{CID: 2, Type: types.Blob, Cells: []Cell{val(ts(1))}},
		}}}}},
		{"mediumblob column", ErrBlobColumn, SubmitReq{Tables: []TableData{{Columns: []Column{
			{CID: 2, Type: types.MediumBlob, Cells: []Cell{val(ts(1))}},
		}}}}},
		{"short int value", ErrBadCell, SubmitReq{Tables: []TableData{{Columns: []Column{
			{CID: 2, Type: types.Int, Cells: []Cell{val([]byte{1, 2, 3})}},
		}}}}},
		{"missing value bytes", ErrBadCell, SubmitReq{Tables: []TableData{{Columns: []Column{
			{CID: 2, Type: types.BigInt, Cells: []Cell{{Kind: CellValue}}},
		}}}}},
		{"unknown kind", ErrBadCell, SubmitReq{Tables: []TableData{{Columns: []Column{
			{CID: 2, Type: types.Int, Cells: []Cell{{Kind: 9}, val(i32(1))}},
		}}}}},
		{"type past the table", ErrBadColumn, SubmitReq{Tables: []TableData{{Columns: []Column{
			{CID: 2, Type: types.Max, Cells: []Cell{{Kind: CellNull}}},
		}}}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.req.Encode(1)
			if !errors.Is(err, tt.err) {
				t.Fatalf("Encode error = %v, want %v", err, tt.err)
			}
			// The frame is built per vgroup, so a caller with several requests in flight needs to
			// know which table was wrong. ErrNoTables is the request-level case, which has none.
			if !errors.Is(err, ErrNoTables) && !strings.Contains(err.Error(), "table 0") {
				t.Errorf("error does not name the table: %v", err)
			}
		})
	}
}

// The two auto-create fixtures come from `./gen/golden_create.py` the same way the create-table
// ones do; `./gen/golden_apply.py` is what keeps them in place of a paste.
const goldSubmitAutoCreate = "000000be000000090000000000000001aa00000001a500000086046200000000" +
	"03743100000000000000000000000000000000000000000002ffffffff037374" +
	"000200010000000000001a001a00020001000000000508080273660a052a0000" +
	"0000000000020000000467696400046c6f630000000000000000000000000000" +
	"00000100000000000000000000000000000a02020904040068e5cf8b010000e8" +
	"6be5cf8b0100000104040406010700000000000000000000000000000000" // 190 bytes

const goldSubmitRspAutoCreate = "c70000000402b100000000000000010000000374310003737400026400640000" +
	"0000000000020000000300000000020500000001000000000100000000000000" +
	"0200000000000007000000090010020374730006000804046375720008002006" +
	"056e6f7465000801100804676964000501100a046c6f63000200010000000000" +
	"0004000100000000000006000100000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000030000000c00000001" +
	"0200000000000000000000" // 203 bytes

// goldSubmitRspAutoCreate336 is the same answer from a 3.3.6.0 vnode. The wrapper is identical and each
// entry is shorter: no metadata tail fields and no index after the metadata.
const goldSubmitRspAutoCreate336 = "a000000004028e00000000000000010000000374310003737400026400640000" +
	"0000000000020000000300000000020500000001000000000100000000000000" +
	"0200000000000007000000090010020374730006000804046375720008002006" +
	"056e6f7465000801100804676964000501100a046c6f63000200010000000000" +
	"0004000100000000000006000100000000000000000000000800000001020000" +
	"00000000" // 164 bytes

func TestDecodeSubmitRsp(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		tail bool
		want SubmitRsp
	}{
		{
			// 02000000 scope, 06 = zigzag 3 rows, 00 = no auto-create answers.
			name: "no_auto_create",
			hex:  "02000000 0600",
			tail: true,
			want: SubmitRsp{AffectedRows: 3},
		},
		{
			// A write that created two tables, one of which the vnode answered with its metadata:
			// 04 = zigzag 2 rows, 02 = two entries, the first code 0 with an inline STableMetaRsp and
			// index 3, the second code 513 with no metadata and index 0. The metadata is the reason
			// this case matters -- an auto-create write learns the uid and schema version from it, so
			// a reply it cannot read is a table the driver still does not know.
			name: "two_created_tables",
			hex:  goldSubmitRspAutoCreate,
			tail: true,
			want: SubmitRsp{
				AffectedRows: 2,
				CreatedTables: []CreateTableRsp{
					{Code: 0, Index: 3, Meta: wantMeta()},
					{Code: 513, Index: 0},
				},
			},
		},
		{
			// The same write answered by a 3.3.6.0 vnode: tEncodeSSubmitRsp2 is the same bytes in both
			// releases (compare tmsg.c:24420 with ver-3.3.6.0's tmsg.c:12684), so the whole difference
			// sits inside each entry -- a metadata without the 3.4 tail fields and no index after it.
			// This is the reply a 3.3.6.0 server sent td-go before the flag existed, which the driver
			// then failed to read.
			name: "two_created_tables_336",
			hex:  goldSubmitRspAutoCreate336,
			tail: false,
			want: SubmitRsp{
				AffectedRows: 2,
				CreatedTables: []CreateTableRsp{
					{Code: 0, Index: 0, Meta: wantMeta()},
					{Code: 513, Index: 0},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DecodeSubmitRsp(mustHex(t, tt.hex), tt.tail)
			if err != nil {
				t.Fatalf("DecodeSubmitRsp: %v", err)
			}
			if got.AffectedRows != tt.want.AffectedRows {
				t.Errorf("AffectedRows = %d, want %d", got.AffectedRows, tt.want.AffectedRows)
			}
			if len(got.CreatedTables) != len(tt.want.CreatedTables) {
				t.Fatalf("%d create responses decoded, want %d", len(got.CreatedTables), len(tt.want.CreatedTables))
			}
			for i := range got.CreatedTables {
				// Meta is a pointer, so the structs only compare by value with DeepEqual.
				if !reflect.DeepEqual(got.CreatedTables[i], tt.want.CreatedTables[i]) {
					t.Errorf("CreatedTables[%d] =\n%+v\nwant\n%+v", i, got.CreatedTables[i], tt.want.CreatedTables[i])
				}
			}
		})
	}
}

func TestDecodeSubmitRspRefusesShortMessages(t *testing.T) {
	// A reply cut short, including in the middle of an embedded table metadata: the row count is read
	// before the entries, so a truncated reply must fail rather than report fewer tables created.
	full := mustHex(t, goldSubmitRspAutoCreate)
	for _, cut := range []int{0, 1, 4, 5, 6, 10, 100, 190, 202} {
		if _, err := DecodeSubmitRsp(full[:cut], true); err == nil {
			t.Errorf("truncating to %d bytes decoded without error", cut)
		}
	}
	// Two entries promised, one supplied: the count is a wire number, so it has to be bounded by
	// what is left rather than trusted.
	one := mustHex(t, goldCreateRspNoMeta)
	bad := append([]byte{0x00, 0x00, 0x00, 0x00, 0x04, 0x02}, one...)
	binary.LittleEndian.PutUint32(bad, uint32(len(bad)-4))
	if _, err := DecodeSubmitRsp(bad, true); err == nil {
		t.Error("decoded fewer entries than the message counted without complaining")
	}
}

// TestSubmitAutoCreateFrame is the one-round-trip write: the create request rides inside the submit
// rather than ahead of it, between the flags and the table identity (tmsg.c:24105-24110). The frame is
// golden-checked first, so the embedded request is pinned as bytes; reading it back then shows the
// scope does not shift the columns behind it.
func TestSubmitAutoCreateFrame(t *testing.T) {
	tags := childTags(t)
	req := childCreateReq(tags)
	sub := SubmitReq{Tables: []TableData{{
		AutoCreate: &req, SUID: 256, SVer: 5,
		Columns: []Column{
			{CID: 1, Type: types.Timestamp, CFlag: 1, Cells: []Cell{
				val(ts(1700000000000)), val(ts(1700000001000)),
			}},
			{CID: 2, Type: types.Int, Cells: []Cell{val(i32(7)), {Kind: CellNull}}},
		},
	}}}

	got, err := sub.Encode(9)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if want := mustHex(t, goldSubmitAutoCreate); !bytes.Equal(got, want) {
		t.Errorf("Encode(9)\n got %x\nwant %x", got, want)
	}

	out := mustDecodeSubmit(t, got)
	if len(out.Tables) != 1 {
		t.Fatalf("%d tables in the frame, want 1", len(out.Tables))
	}
	tb := out.Tables[0]
	if tb.AutoCreate == nil {
		t.Fatal("the frame carries no create request")
	}
	if !reflect.DeepEqual(*tb.AutoCreate, req) {
		t.Errorf("embedded create request = %+v, want %+v", *tb.AutoCreate, req)
	}
	// Tags come back as the blob the server validates with tTagValidate (tmsg.c:21815), byte for
	// byte, which is what a fake needs in order to answer with the table it just made.
	if !bytes.Equal(tb.AutoCreate.Tags, tags) {
		t.Errorf("tag blob = %x, want %x", tb.AutoCreate.Tags, tags)
	}
	if tb.SUID != 256 || tb.UID != 0 || tb.SVer != 5 {
		t.Errorf("suid, uid, sver = %d, %d, %d, want 256, 0, 5", tb.SUID, tb.UID, tb.SVer)
	}
	if len(tb.Columns) != 2 || len(tb.Columns[0].Cells) != 2 || len(tb.Columns[1].Cells) != 2 {
		t.Fatalf("columns decoded as %+v", tb.Columns)
	}
	if tb.Columns[1].Cells[1].Kind != CellNull {
		t.Errorf("second INT row decoded as %+v, want NULL", tb.Columns[1].Cells[1])
	}
}

// TestSubmitAutoCreateRejectsIncompleteCreate is the same guard the batch path runs, reached through a
// write: a table the server would have to guess at must fail in the driver.
func TestSubmitAutoCreateRejectsIncompleteCreate(t *testing.T) {
	req := childCreateReq(nil)
	sub := SubmitReq{Tables: []TableData{{AutoCreate: &req, SUID: 256, Columns: []Column{
		{CID: 1, Type: types.Timestamp, Cells: []Cell{val(ts(1))}},
	}}}}
	if _, err := sub.Encode(1); !errors.Is(err, ErrNoTags) {
		t.Fatalf("Encode error = %v, want %v", err, ErrNoTags)
	}
}

// TestSubmitRoundTrip puts each shape through Encode and back through DecodeSubmit and
// compares cell by cell. This is the property the server relies on: the flag, the bitmap and the offset
// array together have to identify every row's value, including the rows that hold none.
func TestSubmitRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		vgID int32
		req  SubmitReq
	}{
		{
			name: "mixed_null",
			vgID: 7,
			req: SubmitReq{Tables: []TableData{{
				SUID: 256, UID: 512, SVer: 3, CTime: 1700000000000,
				Columns: []Column{
					{CID: 1, Type: types.Timestamp, CFlag: 1, Cells: []Cell{
						val(ts(1700000000000)), val(ts(1700000001000)), val(ts(1700000002000)),
					}},
					{CID: 2, Type: types.Int, Cells: []Cell{
						val(i32(7)), {Kind: CellNull}, val(i32(9)),
					}},
				},
			}}},
		},
		{
			name: "var_with_holes",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				UID: 3, SVer: 1,
				Columns: []Column{{
					CID: 1, Type: types.VarChar,
					Cells: []Cell{{Kind: CellNull}, val([]byte("ab")), {Kind: CellNull},
						val([]byte("cde")), {Kind: CellNull}},
				}},
			}}},
		},
		{
			name: "three_kinds",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				UID: 4, SVer: 1,
				Columns: []Column{{
					CID: 1, Type: types.Int,
					Cells: []Cell{val(i32(1)), {Kind: CellNone}, {Kind: CellNull},
						val(i32(4)), {Kind: CellNone}},
				}},
			}}},
		},
		{
			// An empty VARCHAR is a value rather than a NULL: TDengine stores zero bytes with the
			// row marked present, and a driver that conflates the two loses data. NCHAR is UCS-4, four
			// bytes per character with no terminator, so an empty one is zero bytes too (tdef.h:63).
			name: "empty_string_is_a_value",
			vgID: 5,
			req: SubmitReq{Tables: []TableData{{
				Columns: []Column{{
					CID: 1, Type: types.NChar,
					Cells: []Cell{val(nil), {Kind: CellNull}, val(ucs4("hi"))},
				}},
			}}},
		},
		{
			name: "columns_without_values",
			vgID: 5,
			req: SubmitReq{Tables: []TableData{{
				Columns: []Column{
					{CID: 1, Type: types.Timestamp, Cells: []Cell{{Kind: CellNull}, {Kind: CellNull}}},
					{CID: 2, Type: types.VarChar, Cells: []Cell{{Kind: CellNone}, {Kind: CellNone}}},
				},
			}}},
		},
		{
			// Several tables in one request is the normal case for a batch that lands in one
			// vgroup: the count is a u64v and each table carries its own scope length.
			name: "two_tables",
			vgID: 12,
			req: SubmitReq{Tables: []TableData{
				{UID: 1, Columns: []Column{{CID: 1, Type: types.Timestamp, Cells: []Cell{val(ts(1))}}}},
				{SUID: 9, UID: 2, SVer: 7, CTime: 1700000000000, Columns: []Column{
					{CID: 1, Type: types.Timestamp, Cells: []Cell{val(ts(2)), val(ts(3))}},
					{CID: 2, Type: types.Double, Cells: []Cell{
						val([]byte{1, 2, 3, 4, 5, 6, 7, 8}), {Kind: CellNull}},
					},
				}},
			}},
		},
		{
			// A column of one row past the byte boundary of nothing tests that nVal, not a
			// rounded-up bitmap, is what decides how many cells come back.
			name: "one_row",
			vgID: 1,
			req: SubmitReq{Tables: []TableData{{
				Columns: []Column{{CID: 1, Type: types.Bool, Cells: []Cell{val([]byte{1})}}},
			}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame, err := tt.req.Encode(tt.vgID)
			if err != nil {
				t.Fatal(err)
			}
			got := mustDecodeSubmit(t, frame)
			if got.Head.VGID != tt.vgID || got.Head.Version != 1 || got.Head.ContLen != int32(len(frame)) {
				t.Errorf("header = vgId %d version %d contLen %d, frame is %d bytes",
					got.Head.VGID, got.Head.Version, got.Head.ContLen, len(frame))
			}
			if len(got.Tables) != len(tt.req.Tables) {
				t.Fatalf("%d tables encoded, %d decoded", len(tt.req.Tables), len(got.Tables))
			}
			// The whole point of the round trip: what comes back has to be the value the caller
			// handed in, kinds and bytes included, or the flag, bitmap and offset array together fail
			// to describe a row the server will store.
			for i, want := range tt.req.Tables {
				if !reflect.DeepEqual(want, got.Tables[i]) {
					t.Errorf("table %d\n got %+v\nwant %+v", i, got.Tables[i], want)
				}
			}
			if rows := got.Rows(); len(rows) != len(tt.req.Tables) {
				t.Errorf("Rows() has %d entries, frame has %d tables", len(rows), len(tt.req.Tables))
			}
		})
	}
}

// TestSubmitScopesCoverTheFrame guards the two length prefixes: an outer scope that under-reports
// its content leaves bytes the server never reads, which is how a silently truncated write would
// arrive.
func TestSubmitScopesCoverTheFrame(t *testing.T) {
	req := SubmitReq{Tables: []TableData{{UID: 1, Columns: []Column{
		{CID: 1, Type: types.VarChar, Cells: []Cell{val([]byte("x")), {Kind: CellNull}, val([]byte("yz"))}},
	}}}}
	frame, err := req.Encode(3)
	if err != nil {
		t.Fatal(err)
	}
	d := wire.NewDecoder(frame[submitHeaderLen:])
	d.Start()
	_ = d.U64v()
	d.Start()
	d.End()
	d.End()
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}
	if !d.IsEnd() {
		t.Errorf("%d bytes left over after the request scope", d.Remaining())
	}
}

// TestEncodeSubmitRsp writes the answer a vnode gives a submit that auto-created tables, and checks it
// against the generator's transcription of tEncodeSSubmitRsp2 (tmsg.c:24420): a varint row count, a
// varint-of-uint64 entry count, then one SVCreateTbRsp scope each.
func TestEncodeSubmitRsp(t *testing.T) {
	full := mustHex(t, goldSubmitRspAutoCreate)
	rsp, err := DecodeSubmitRsp(full, true)
	if err != nil {
		t.Fatalf("DecodeSubmitRsp: %v", err)
	}
	if rsp.AffectedRows != 2 || len(rsp.CreatedTables) != 2 {
		t.Fatalf("decoded response = %d rows, %d tables", rsp.AffectedRows, len(rsp.CreatedTables))
	}
	got, err := EncodeSubmitRsp(rsp, true)
	if err != nil {
		t.Fatalf("EncodeSubmitRsp: %v", err)
	}
	if !bytes.Equal(got, full) {
		t.Errorf("EncodeSubmitRsp()\n got %x\nwant %x", got, full)
	}

	// The ordinary case has no create answers at all: the rows went to tables that already existed, so
	// the list is empty and the message is the count and nothing else (tmsg.c:24427).
	plain, err := EncodeSubmitRsp(&SubmitRsp{AffectedRows: 512}, true)
	if err != nil {
		t.Fatalf("EncodeSubmitRsp of a plain write: %v", err)
	}
	back, err := DecodeSubmitRsp(plain, true)
	if err != nil {
		t.Fatalf("DecodeSubmitRsp of a plain write: %v", err)
	}
	if back.AffectedRows != 512 || len(back.CreatedTables) != 0 {
		t.Errorf("a plain write round-trips as %+v", back)
	}

	// A row count below zero is a caller that has not counted, not a server's answer, so the encoder
	// refuses it instead of writing a reply that would report a negative write as a success.
	if _, err := EncodeSubmitRsp(&SubmitRsp{AffectedRows: -1}, true); !errors.Is(err, ErrBadSubmitRsp) {
		t.Errorf("EncodeSubmitRsp of a negative count: error = %v, want it to wrap %v", err, ErrBadSubmitRsp)
	}
	// An auto-create answer carries metadata, so a reply no server sends -- the 3.4 tail on a virtual
	// table -- is refused by name and by position rather than written out.
	if _, err := EncodeSubmitRsp(&SubmitRsp{
		CreatedTables: []CreateTableRsp{{Meta: mustDecode(t, goldMetaVirtual)}},
	}, true); !errors.Is(err, ErrUnencodableMeta) {
		t.Errorf("EncodeSubmitRsp of a virtual table's metadata: error = %v, want it to wrap %v",
			err, ErrUnencodableMeta)
	} else if !strings.Contains(err.Error(), "submit response: table 0") {
		t.Errorf("the refusal does not name the response: %v", err)
	}
}

// mustDecode reads a metadata golden so a test can state a reply shape without repeating the error
// handling.
func mustDecode(t *testing.T, hex string) *TableMeta {
	t.Helper()
	m, err := DecodeTableMeta(mustHex(t, hex))
	if err != nil {
		t.Fatalf("DecodeTableMeta: %v", err)
	}
	return m
}
