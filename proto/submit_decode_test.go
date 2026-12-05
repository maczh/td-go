package proto

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"reflect"
	"runtime"
	"testing"

	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

// The fixtures below come from gen/golden_submit.py, which transcribes the C encoders a second time in
// Python. Two of them are layouts td-go never emits -- the version-0 column body 3.3.6.0 writes and the
// version-2 one 3.4 does -- which is why the decoder covers more than the encoder does: a capture of a
// libtaos frame has to be readable, not just a frame td-go wrote.

// goldSubmitColVersion0 is one table with TIMESTAMP and INT columns whose bodies are in the version-0
// layout: the flags carry no version byte and no cflag follows the values.
const goldSubmitColVersion0 = "0000005500000004000000000000000141000000013c00000004000100000000" +
	"000000020000000000000602020904040068e5cf8b010000e86be5cf8b010000" +
	"040404060107000000000000000000000000000000" // 85 bytes

// goldSubmitColVersion2 is 3.4's layout: an int32 of its own length ahead of each version-1 column.
const goldSubmitColVersion2 = "0000005b00000002000000000000000147000000014200000084080900000000" +
	"000000090000000000000002021100000002040404feffffff03000000011500" +
	"000004080406020000000000000000046869000000000000000000" // 91 bytes

func mustDecodeSubmit(t *testing.T, frame []byte) *SubmitFrame {
	t.Helper()
	got, err := DecodeSubmit(frame)
	if err != nil {
		t.Fatalf("DecodeSubmit: %v", err)
	}
	return got
}

func TestDecodeSubmitColumnVersion0(t *testing.T) {
	frame := mustHex(t, goldSubmitColVersion0)
	got := mustDecodeSubmit(t, frame)

	if got.Head.ContLen != int32(len(frame)) || got.Head.VGID != 4 || got.Head.Version != 1 {
		t.Errorf("head = %+v, want contLen %d vgId 4 version 1", got.Head, len(frame))
	}
	if got.ColVersion != 0 {
		t.Errorf("ColVersion = %d, want 0", got.ColVersion)
	}
	want := []Column{
		{CID: 1, Type: types.Timestamp, Cells: []Cell{
			val(ts(1700000000000)), val(ts(1700000001000)),
		}},
		{CID: 2, Type: types.Int, Cells: []Cell{val(i32(7)), {Kind: CellNull}}},
	}
	tb := got.Tables[0]
	if !reflect.DeepEqual(tb.Columns, want) {
		t.Errorf("columns\n got %+v\nwant %+v", tb.Columns, want)
	}
	// Version 0 carries no cflag, so the decoder leaves it at zero the way the C does
	// (tdataformat.c:6630) rather than inventing a value.
	for i, c := range tb.Columns {
		if c.CFlag != 0 {
			t.Errorf("column %d cflag = %d, want 0", i, c.CFlag)
		}
	}
	if tb.SUID != 256 || tb.UID != 512 || tb.SVer != 3 || tb.CTime != 0 {
		t.Errorf("table = suid %d uid %d sver %d ctime %d, want 256/512/3 and 0",
			tb.SUID, tb.UID, tb.SVer, tb.CTime)
	}
}

func TestDecodeSubmitColumnVersion2(t *testing.T) {
	got := mustDecodeSubmit(t, mustHex(t, goldSubmitColVersion2))
	if got.ColVersion != 2 {
		t.Fatalf("ColVersion = %d, want 2", got.ColVersion)
	}
	want := TableData{SUID: 9, UID: 9, SVer: 1, Columns: []Column{
		{CID: 1, Type: types.Int, CFlag: 1, Cells: []Cell{val(i32(-2)), val(i32(3))}},
		{CID: 2, Type: types.VarChar, Cells: []Cell{{Kind: CellNull}, val([]byte("hi"))}},
	}}
	if !reflect.DeepEqual(got.Tables[0], want) {
		t.Errorf("table\n got %+v\nwant %+v", got.Tables[0], want)
	}
	// The int32 in front of each column is the only difference from version 1, so re-encoding turns the
	// frame into the layout td-go sends: shorter, and with no per-column length.
	again, err := got.Req().Encode(got.Head.VGID)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) >= len(mustHex(t, goldSubmitColVersion2)) {
		t.Errorf("the version-1 re-encoding is %d bytes, not shorter than the 91-byte input", len(again))
	}
	if !reflect.DeepEqual(mustDecodeSubmit(t, again).Tables, got.Tables) {
		t.Error("the version-1 re-encoding does not decode back to the same tables")
	}
}

// submitFrameOf assembles a whole payload from table scopes, which is how a test reaches the flags word
// and the column arm without going through the encoder's fixed choices.
func submitFrameOf(tables ...[]byte) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.U64v(uint64(len(tables)))
	for _, tb := range tables {
		e.Raw(tb)
	}
	e.End()
	body := e.Bytes()

	out := binary.BigEndian.AppendUint32(nil, uint32(submitHeaderLen+len(body)))
	out = binary.BigEndian.AppendUint32(out, 1)
	out = binary.BigEndian.AppendUint64(out, 1)
	return append(out, body...)
}

// submitTableOf writes one SSubmitTbData scope with the given flags and column-arm body.
func submitTableOf(flags int32, columns []byte) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(flags)
	e.I64(0) // suid
	e.I64(1) // uid
	e.I32v(1)
	e.Raw(columns)
	e.End()
	return e.Bytes()
}

// intColumnBody writes one SColData body in the version-0/1 layout: n rows, every one of them a value.
func intColumnBody(n int) []byte {
	e := wire.NewEncoder()
	e.I16v(1)
	e.U8(uint8(types.Int))
	e.I32v(int32(n))
	e.U8(hasValue)
	for i := 0; i < n; i++ {
		e.Raw(i32(int32(i)))
	}
	e.I8(0) // cflag, which version 1 writes and version 0 does not
	return e.Bytes()
}

// columnArm writes the column count, one INT column of n rows, and ctimeMs, in the layout the caller
// names. Version 2's int32 sits in front of the column body, inside that count (tdataformat.c:6651).
func columnArm(version uint8, n int) []byte {
	body := intColumnBody(n)
	if version == 2 {
		body = append(binary.LittleEndian.AppendUint32(nil, uint32(4+len(body))), body...)
	}

	e := wire.NewEncoder()
	e.U64v(1)
	e.Raw(body)
	e.I64(0)
	return e.Bytes()
}

// rowArm is the other side of the union (tmsg.c:24207): a count and then that many SRow records. Only
// the count matters to the decoder, which stops there.
func rowArm(n int) []byte {
	e := wire.NewEncoder()
	e.U64v(uint64(n))
	return e.Bytes()
}

// TestDecodeSubmitRejectsHostileFrames walks the guards the C decoders run, plus the ones td-go adds
// because it allocates from the counts it reads. A submit is the message whose body the server walks
// row by row, so a count that lies is the cheapest way to make a reader hurt itself.
func TestDecodeSubmitRejectsHostileFrames(t *testing.T) {
	base := submitFrameOf(submitTableOf(0x2|submitVersion<<8, columnArm(submitVersion, 2)))
	if got := mustDecodeSubmit(t, base).Tables[0].Columns[0]; len(got.Cells) != 2 {
		t.Fatalf("clean frame decodes to %+v", got)
	}

	tests := []struct {
		name  string
		frame []byte
		want  error
	}{
		{"too short for a header", base[:submitHeaderLen-1], ErrBadSubmitHead},
		{"contLen short", patchContLen(base, -1), ErrBadSubmitHead},
		{"contLen long", patchContLen(base, 1), ErrBadSubmitHead},
		{"header version 2", patchVersion(base, 2), ErrSubmitVersion},
		{"header version 0", patchVersion(base, 0), ErrSubmitVersion},
		{"column version 3", submitFrameOf(submitTableOf(0x2|3<<8, columnArm(3, 2))), ErrSubmitColVersion},
		{"column version 255", submitFrameOf(submitTableOf(0x2|255<<8, columnArm(255, 2))), ErrSubmitColVersion},
		{"row format", submitFrameOf(submitTableOf(0x0|submitVersion<<8, rowArm(3))), ErrSubmitRowFormat},
		{"blob flag", submitFrameOf(submitTableOf(0x1|submitBlob|submitColumnData|submitVersion<<8, columnArm(submitVersion, 2))), ErrBlobColumn},
		// Legal per message -- the layout lives in each table's flags -- but no client builds it, so a
		// frame that mixes them is rejected rather than decoded into a table list of two layouts.
		{"mixed column versions", submitFrameOf(
			submitTableOf(0x2|1<<8, columnArm(1, 1)),
			submitTableOf(0x2|2<<8, columnArm(2, 1))), ErrSubmitColVersion},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeSubmit(tt.frame); !errors.Is(err, tt.want) {
				t.Fatalf("error = %v, want it to wrap %v", err, tt.want)
			}
		})
	}

	// Every truncation of a valid frame has to be an error rather than a short read or a panic, which is
	// what the guards are written to guarantee.
	for n := 0; n < len(base); n++ {
		if _, err := DecodeSubmit(base[:n]); err == nil {
			t.Errorf("a frame cut to %d of %d bytes decoded as if it were whole", n, len(base))
		}
	}
}

func patchContLen(frame []byte, delta int32) []byte {
	b := append([]byte(nil), frame...)
	binary.BigEndian.PutUint32(b[:4], uint32(int32(len(b))+delta))
	return b
}

func patchVersion(frame []byte, v int64) []byte {
	b := append([]byte(nil), frame...)
	binary.BigEndian.PutUint64(b[8:16], uint64(v))
	return b
}

// TestDecodeSubmitColumnGuards covers the field checks tDecodeColDataVersion0 runs before it reads a
// bitmap (tdataformat.c:6571-6580), one column at a time so each guard is reached directly rather than
// through byte surgery that shifts the rest of the message.
func TestDecodeSubmitColumnGuards(t *testing.T) {
	nulls := func(n int) []CellKind {
		out := make([]CellKind, n)
		for i := range out {
			out[i] = CellNull
		}
		return out
	}

	tests := []struct {
		name  string
		typ   types.Type
		rows  int32
		flag  uint8
		tail  []byte
		want  error
		cells []CellKind
	}{
		{name: "type NULL", typ: types.Null, rows: 1, flag: hasValue, want: ErrBadColType},
		{name: "type at max", typ: types.Max, rows: 1, flag: hasValue, want: ErrBadColType},
		{name: "type 200", typ: types.Type(200), rows: 1, flag: hasValue, want: ErrBadColType},
		{name: "flag zero", typ: types.Int, rows: 1, flag: 0, want: ErrBadColFlag},
		{name: "flag eight", typ: types.Int, rows: 1, flag: 8, want: ErrBadColFlag},
		{name: "flag high byte", typ: types.Int, rows: 1, flag: 0x80, want: ErrBadColFlag},
		{name: "rows negative", typ: types.Int, rows: -1, flag: hasValue, want: ErrBadColFlag},
		{name: "rows past the bound", typ: types.Int, rows: MaxSubmitRows + 1, flag: hasValue, want: ErrBadColFlag},
		{name: "no data behind a value flag", typ: types.Int, rows: 2, flag: hasValue, want: wire.ErrOutOfRange},
		{
			// Rows 0 and 1 carry values, the rest NULL: the two low bits of one byte.
			name: "one bitmap byte", typ: types.Int, rows: 8, flag: hasValue | hasNull,
			tail:  append([]byte{0b0000_0011}, repeat(i32(4), 8)...),
			cells: []CellKind{CellValue, CellValue, CellNull, CellNull, CellNull, CellNull, CellNull, CellNull},
		},
		{
			// The ninth row's bit lives in the second byte (0b0000_0001_0000_0001 read LSB first), so a
			// bitmap rounded down to one byte would read the count field as part of the map.
			name: "rows past a bitmap byte", typ: types.Int, rows: 9, flag: hasValue | hasNull,
			tail:  append([]byte{0x01, 0x01}, repeat(i32(4), 9)...),
			cells: append(append([]CellKind{CellValue}, nulls(7)...), CellValue),
		},
		{
			// Two bits per row, and the pair for row i sits at bit 2*(i%4) -- so 0x98 is rows 0..3 read
			// as 00, 10, 01, 10 (tdataformat.c:4800). Nine rows need three bytes, which is one more than
			// the eight rows a byte of pairs would cover.
			name: "three kinds across the byte", typ: types.Int, rows: 9, flag: hasValue | hasNull | hasNone,
			tail:  append([]byte{0x98, 0x24, 0x01}, repeat(i32(1), 9)...),
			cells: []CellKind{CellNone, CellValue, CellNull, CellValue, CellNone, CellNull, CellValue, CellNone, CellNull},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := wire.NewEncoder()
			e.I16v(1)
			e.U8(uint8(tt.typ))
			e.I32v(tt.rows)
			e.U8(tt.flag)
			e.Raw(tt.tail)
			e.I8(0) // cflag, which the version-1 body ends with

			col, err := decodeCol(e.Bytes())
			if tt.want != nil {
				if !errors.Is(err, tt.want) {
					t.Fatalf("error = %v, want it to wrap %v", err, tt.want)
				}
				return
			}
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if len(col.Cells) != len(tt.cells) {
				t.Fatalf("%d cells decoded, want %d", len(col.Cells), len(tt.cells))
			}
			for i, kind := range tt.cells {
				if col.Cells[i].Kind != kind {
					t.Errorf("row %d = %v, want %v", i, col.Cells[i].Kind, kind)
				}
			}
		})
	}

	// The count past the bound fails decodeColDataVersion0's guard rather than the read that follows it,
	// which is the point: the cells a lie about nVal would ask for are never allocated.
}

// repeat is the value area a hand-built column needs: the same bytes n times.
func repeat(b []byte, n int) []byte {
	out := make([]byte, 0, len(b)*n)
	for i := 0; i < n; i++ {
		out = append(out, b...)
	}
	return out
}

// TestDecodeSubmitVarOffsetsAreChecked covers the offset array, the one place a column's value area can
// point outside itself: an offset past nData, or one that walks backwards, would slice bytes belonging
// to the next field.
func TestDecodeSubmitVarOffsetsAreChecked(t *testing.T) {
	decode := func(offsets []int32, nData int32, data []byte) error {
		e := wire.NewEncoder()
		e.I16v(1)
		e.U8(uint8(types.VarChar))
		e.I32v(int32(len(offsets)))
		e.U8(hasValue)
		for _, o := range offsets {
			e.I32(o)
		}
		e.I32v(nData)
		e.Raw(data)
		e.I8(0)
		_, err := decodeCol(e.Bytes())
		return err
	}

	if err := decode([]int32{0, 2}, 4, []byte("abcd")); err != nil {
		t.Fatalf("a sound two-row column failed to decode: %v", err)
	}
	if err := decode([]int32{0, 9}, 4, []byte("abcd")); !errors.Is(err, ErrBadSubmitHead) {
		t.Errorf("offset past the value area: error = %v, want it to wrap %v", err, ErrBadSubmitHead)
	}
	if err := decode([]int32{3, 2}, 4, []byte("abcd")); !errors.Is(err, ErrBadSubmitHead) {
		t.Errorf("backwards offset pair: error = %v, want it to wrap %v", err, ErrBadSubmitHead)
	}
	if err := decode([]int32{0, 2}, 9, []byte("abcd")); !errors.Is(err, ErrBadSubmitHead) {
		t.Errorf("nData past the scope: error = %v, want it to wrap %v", err, ErrBadSubmitHead)
	}
	if err := decode([]int32{0, 2}, -1, []byte("abcd")); !errors.Is(err, ErrBadSubmitHead) {
		t.Errorf("negative nData: error = %v, want it to wrap %v", err, ErrBadSubmitHead)
	}

	// An empty value is legal and comes back as nil rather than a zero-length slice, so a decoded cell
	// looks like the one that was encoded.
	got, err := func() (*Column, error) {
		e := wire.NewEncoder()
		e.I16v(1)
		e.U8(uint8(types.VarChar))
		e.I32v(2)
		e.U8(hasValue)
		e.I32(0)
		e.I32(0)
		e.I32v(0)
		e.I8(0)
		return decodeCol(e.Bytes())
	}()
	if err != nil {
		t.Fatalf("two empty VARCHARs: %v", err)
	}
	if len(got.Cells) != 2 || got.Cells[0].Kind != CellValue || got.Cells[0].Val != nil {
		t.Errorf("cells = %+v, want two values with no bytes", got.Cells)
	}
}

// TestDecodeSubmitTableCountIsBounded keeps the count that drives the loop from being larger than the
// bytes that could hold a table, which is the check the C skips (tmsg.c:24305).
func TestDecodeSubmitTableCountIsBounded(t *testing.T) {
	// u64v(4_000_000) followed by three bytes: all the room the message gives four million tables.
	inner := append([]byte{0x80, 0x92, 0xf4, 0x01}, 0x01, 0x02, 0x03)
	outer := binary.LittleEndian.AppendUint32(nil, uint32(len(inner)))
	outer = append(outer, inner...)

	out := binary.BigEndian.AppendUint32(nil, uint32(submitHeaderLen+len(outer)))
	out = binary.BigEndian.AppendUint32(out, 1)
	out = binary.BigEndian.AppendUint64(out, 1)
	out = append(out, outer...)

	if _, err := DecodeSubmit(out); !errors.Is(err, ErrBadSubmitHead) {
		t.Fatalf("error = %v, want it to wrap %v", err, ErrBadSubmitHead)
	}
}

// decodeCol reads one version-1 column body with the frame's whole cell budget, which is what
// TestDecodeSubmitColumnGuards and the offset cases want: they are about the column's own fields.
func decodeCol(body []byte) (*Column, error) {
	return decodeColWith(body, MaxSubmitCells)
}

func decodeColWith(body []byte, budget cellBudget) (*Column, error) {
	b := budget
	return decodeColData(wire.NewDecoder(body), 1, &b)
}

// TestDecodeSubmitCellBudgetIsSpentBeforeAllocating covers the one row count the message cannot be
// checked against. A column whose flag names a single non-value kind carries no bitmap and no values
// (tdataformat.c:6514, :6530), so 61 bytes of frame describe ten million rows -- 305 MB of Cell, which
// is what a decode used to hand out. The refusal has to happen before the slice exists, so the test
// measures the allocation rather than only the error.
func TestDecodeSubmitCellBudgetIsSpentBeforeAllocating(t *testing.T) {
	// A column of five NULLs, which costs nothing but the varint.
	col := func(rows int32) []byte {
		e := wire.NewEncoder()
		e.I16v(1)
		e.U8(uint8(types.Int))
		e.I32v(rows)
		e.U8(hasNull)
		e.I8(0)
		return e.Bytes()
	}
	if c, err := decodeColWith(col(5), 5); err != nil || len(c.Cells) != 5 {
		t.Fatalf("a column of exactly the budget: %d cells, err %v", len(c.Cells), err)
	}
	if _, err := decodeColWith(col(6), 5); !errors.Is(err, ErrSubmitTooBig) {
		t.Errorf("error = %v, want it to wrap %v", err, ErrSubmitTooBig)
	}

	// The same through DecodeSubmit, where the bound is the exported one.
	table := func(body []byte) []byte {
		e := wire.NewEncoder()
		e.Start()
		e.I32v(0x2 | (1 << 8))
		e.I64(1)
		e.I64(1)
		e.I32v(1)
		e.U64v(1) // one column
		e.Raw(body)
		e.I64(0) // ctimeMs
		e.End()
		return e.Bytes()
	}
	req := wire.NewEncoder()
	req.Start()
	req.U64v(1)
	req.Raw(table(col(MaxSubmitRows)))
	req.End()

	frame := binary.BigEndian.AppendUint32(nil, uint32(submitHeaderLen+len(req.Bytes())))
	frame = binary.BigEndian.AppendUint32(frame, 1)
	frame = binary.BigEndian.AppendUint64(frame, 1)
	frame = append(frame, req.Bytes()...)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := DecodeSubmit(frame)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrSubmitTooBig) {
		t.Fatalf("error = %v, want it to wrap %v", err, ErrSubmitTooBig)
	}
	// Ten million cells would be 320 MB; the guard exists to spend nothing, and an allocation this
	// small proves the count was refused before make([]Cell, rows) ran.
	if got := after.TotalAlloc - before.TotalAlloc; got > 16<<20 {
		t.Errorf("a refused frame allocated %d bytes, which means the budget is checked too late", got)
	}
}

// TestDecodeSubmitReEncodesAutoCreateFrame proves the whole one-round-trip write survives a read: the
// create request sits in its own scope between the flags and the table identity, which is exactly where
// a port loses track of how many bytes it has consumed. TestSubmitAutoCreateFrame checks the request's
// fields; this checks that everything behind it lands where it started.
func TestDecodeSubmitReEncodesAutoCreateFrame(t *testing.T) {
	frame := mustHex(t, goldSubmitAutoCreate)
	got := mustDecodeSubmit(t, frame)
	if got.Tables[0].AutoCreate == nil {
		t.Fatal("the frame carries no create request")
	}
	if rows := got.Rows(); len(rows) != 1 || rows[0] != 2 {
		t.Errorf("Rows() = %v, want one table of two rows", rows)
	}

	again, err := got.Req().Encode(got.Head.VGID)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(again, frame) {
		t.Errorf("round trip\n got %x\nwant %x", again, frame)
	}
}

// FuzzDecodeSubmit is the no-panic guarantee for a decoder that only ever sees bytes a peer chose, plus
// the round trip: any frame td-go itself could have written has to come back unchanged.
func FuzzDecodeSubmit(f *testing.F) {
	addHex := func(s string) {
		b, err := hex.DecodeString(s)
		if err != nil {
			f.Fatalf("seed fixture: %v", err)
		}
		f.Add(b)
	}
	addHex(goldSubmitAutoCreate)
	addHex(goldSubmitColVersion0)
	addHex(goldSubmitColVersion2)

	req := SubmitReq{Tables: []TableData{{
		UID: 1, SVer: 2,
		Columns: []Column{
			{CID: 1, Type: types.Timestamp, Cells: []Cell{val(ts(5)), {Kind: CellNull}, {Kind: CellNone}}},
			{CID: 2, Type: types.NChar, Cells: []Cell{val(ucs4("héllo")), val(nil), val(ucs4("x"))}},
		},
	}}}
	base, err := req.Encode(7)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(base)

	f.Fuzz(func(t *testing.T, frame []byte) {
		got, err := DecodeSubmit(frame)
		if err != nil {
			return
		}
		// The decoder's own contract, whatever the input: the head it reports describes the frame.
		if int(got.Head.ContLen) != len(frame) {
			t.Fatalf("decoded contLen %d from a %d-byte frame", got.Head.ContLen, len(frame))
		}
		if got.ColVersion != submitVersion {
			t.Skipf("column version %d is a layout td-go does not write", got.ColVersion)
		}
		again, err := got.Req().Encode(got.Head.VGID)
		if err != nil {
			// Encode refuses shapes a driver must not send -- a create without a stable uid, a BLOB
			// column -- and a message from a peer is allowed to contain them.
			if errors.Is(err, ErrBadCreateTb) || errors.Is(err, ErrNoTags) || errors.Is(err, ErrBlobColumn) {
				t.Skipf("decodable but not something td-go would write: %v", err)
			}
			t.Fatalf("a frame that decoded failed to re-encode: %v", err)
		}
		// The re-encoded frame is compared by decoding it, not by bytes: a column map from libtaos keeps
		// the bits past nVal set (tdataformat.c:3785), which td-go writes as zeroes, and a submit is
		// accepted by the server for what it means rather than for which unused bits are on.
		back := mustDecodeSubmit(t, again)
		if !reflect.DeepEqual(back.Tables, got.Tables) {
			t.Fatalf("round trip changed the tables\n got %+v\nwant %+v", back.Tables, got.Tables)
		}
		if back.Head.VGID != got.Head.VGID || back.ColVersion != got.ColVersion {
			t.Fatalf("round trip changed the head: %+v/%d from %+v/%d",
				back.Head, back.ColVersion, got.Head, got.ColVersion)
		}
	})
}
