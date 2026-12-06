// The write path has to be observable from the server's side, and the only way to know that a submit
// arrived as the client meant it is to read it back. This file is the inverse of submit.go's
// encoders: tDecodeSubmitReq and tDecodeSSubmitTbData (source/common/src/msg/tmsg.c:24287 and
// :24157) with tDecodeColDataVersion0/1 (source/common/src/tdataformat.c:6564, :6640) behind them.
//
// Decoding is not only for tests. 3.4's C client sends column layout version 2 rather than the 1
// td-go sends, and a fake that reads both can tell a driver bug apart from a protocol difference, so
// the version switch here follows the C's rather than only the layouts td-go emits.
//
// The cells alias the input buffer, which is safe because the caller owns that buffer for as long as
// it holds the frame.

package proto

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// submitBlob is SUBMIT_REQ_WITH_BLOB (tmsg.h:8089), the bit saying an SBlobSet follows the columns.
// td-go refuses to write one (ErrBlobColumn) and refuses to read one here too, so no caller mistakes
// a half-decoded table for a complete one.
const submitBlob = 0x10

// MaxSubmitRows bounds the rows one column of a submit may claim.
//
// The C decoder has no such number: tDecodeColDataVersion0 (tdataformat.c:6564) reads the row count
// and then only the bytes the message actually carries, so a lie about nVal costs a failed size check
// (tColDataCheckFieldSize, tdataformat.c:6555) rather than an allocation. TSDB_MAX_MAXROWS_FBLOCK
// (tdef.h:598) is the most rows TDengine will ever put in one file block, so a submit column claiming
// more is a corrupt message rather than a large batch.
const MaxSubmitRows = 10_000_000

// MaxSubmitCells bounds the cells one frame may materialise across all of its columns, which is the
// limit that actually protects the process: the wire can describe a row for free. A column whose flag
// names one kind carries no bitmap, and if that kind is not a value it carries no values either
// (tdataformat.c:6514, :6530), so 61 bytes of frame used to be able to ask for ten million cells --
// 305 MB, measured. The C never pays for that because an SColData stores one or two bits per row
// (tdataformat.h:62) where a Column stores a 32-byte Cell.
//
// One million cells is ~32 MB, which covers a full default block (TSDB_DEFAULT_MAXROWS_FBLOCK is 4096,
// tdef.h:599) of any table with up to 244 columns; wider than that, or more rows than the default, is
// a frame this decoder declines to hold rather than one the server rejects.
const MaxSubmitCells = 1_000_000

// colFlagLimit is the exclusive bound on a column's flag: HAS_VALUE|HAS_NULL|HAS_NONE is 0x7, and
// tDecodeColDataVersion0 rejects flag <= 0 || flag >= 8 (tdataformat.c:6571).
const colFlagLimit = 8

var (
	// ErrBadSubmitHead reports a submit whose 16-byte header is missing or contradicts the frame.
	ErrBadSubmitHead = errors.New("proto: submit header is malformed")
	// ErrSubmitVersion reports a header version other than 1, which is all a vnode accepts
	// (vnodeSvr.c:483).
	ErrSubmitVersion = errors.New("proto: submit request version is not 1")
	// ErrSubmitColVersion reports a per-table column layout past version 2, the last one
	// tDecodeColData has a branch for (tdataformat.c:6690).
	ErrSubmitColVersion = errors.New("proto: submit column version is unknown")
	// ErrSubmitColLen reports a version-2 column whose declared length does not match the fields.
	ErrSubmitColLen = errors.New("proto: submit column length disagrees with its body")
	// ErrSubmitRowFormat reports a table in the row format, whose SRow body td-go does not build
	// yet. The row count is named in the error so a caller can say how far it got.
	ErrSubmitRowFormat = errors.New("proto: row-format submit is not supported yet")
	// ErrBadColFlag reports a column flag outside the three kind bits, or a row count beyond
	// MaxSubmitRows.
	ErrBadColFlag = errors.New("proto: submit column flag is not a kind map")
	// ErrBadColType reports a column whose type the C decoder rejects before reading anything: zero
	// or at or past TSDB_DATA_TYPE_MAX (tdataformat.c:6571).
	ErrBadColType = errors.New("proto: submit column type is out of range")
	// ErrSubmitTooBig reports a frame that is well formed but would need more cells than
	// MaxSubmitCells. Distinct from the corruption errors because a caller cannot fix it by resending
	// the same rows more carefully -- it has to split the batch.
	ErrSubmitTooBig = errors.New("proto: submit carries more rows than the decoder will hold")
)

// cellBudget is the part of MaxSubmitCells a decode has not spent yet. It is threaded through the
// decode rather than checked at the end because the whole point is to refuse before the allocation.
type cellBudget int

// take spends n cells, reporting the frame that would not fit.
func (b *cellBudget) take(n int) error {
	if n > int(*b) {
		return fmt.Errorf("%w: %d cells in this column, %d of %d left in the frame",
			ErrSubmitTooBig, n, int(*b), MaxSubmitCells)
	}
	*b -= cellBudget(n)
	return nil
}

// SubmitHead is SMsgHead plus the int64 in front of a submit body (tmsg.h:8115-8120), all three
// fields in network order. ContLen counts the header itself, which is how a server finds the next
// boundary when several submits are pipelined into one frame.
type SubmitHead struct {
	ContLen int32
	VGID    int32
	Version int64
}

// SubmitFrame is one decoded TDMT_VND_SUBMIT payload. Tables holds the same TableData the encoder
// took, so Encode of a decoded frame reproduces it byte for byte -- except for a version-0 table,
// where Column.CFlag stays 0 the way the C decoder leaves it (tdataformat.c:6630).
type SubmitFrame struct {
	Head   SubmitHead
	Tables []TableData
	// ColVersion is the layout every table's flags named, kept because a version-0 frame and a
	// version-1 one differ by one byte per column and Encode always emits the latter.
	ColVersion uint8
}

// Req returns the tables as a request, which is what round-trips through Encode.
func (f *SubmitFrame) Req() *SubmitReq { return &SubmitReq{Tables: f.Tables} }

// Rows returns the number of rows the frame carries: the cells of its first column, per table, since
// every column of a table describes the same rows (tAppendColDataToRow's contract, tdataformat.c:6099).
func (f *SubmitFrame) Rows() []int {
	out := make([]int, len(f.Tables))
	for i := range f.Tables {
		if n := len(f.Tables[i].Columns); n > 0 {
			out[i] = len(f.Tables[i].Columns[0].Cells)
		}
	}
	return out
}

// DecodeSubmit reads a submit payload from the transport, header included.
func DecodeSubmit(frame []byte) (*SubmitFrame, error) {
	head, err := DecodeSubmitHead(frame)
	if err != nil {
		return nil, err
	}

	d := wire.NewDecoder(frame[submitHeaderLen:])
	d.Start()
	out := &SubmitFrame{Head: head}
	budget := cellBudget(MaxSubmitCells)
	n := int64(d.U64v())
	// Every table costs a scope length plus the flags varint, so a count larger than the bytes left
	// cannot be true. C allocates its array straight from the count (tmsg.c:24305), which is how a
	// corrupt submit used to be able to ask for a huge allocation.
	if n < 0 || n > int64(d.Remaining()) {
		return nil, fmt.Errorf("%w: %d tables in %d bytes", ErrBadSubmitHead, n, d.Remaining())
	}
	for i := int64(0); i < n; i++ {
		tb, version, err := decodeSubmitTbData(d, &budget)
		if err != nil {
			return nil, fmt.Errorf("proto: submit table %d: %w", i, err)
		}
		if i == 0 {
			out.ColVersion = version
		} else if version != out.ColVersion {
			// Legal per message -- the version lives in each table's flags -- but no client builds it,
			// so a mixed frame means a hand-written one worth rejecting loudly.
			return nil, fmt.Errorf("%w: table %d uses version %d, table 0 uses %d",
				ErrSubmitColVersion, i, version, out.ColVersion)
		}
		out.Tables = append(out.Tables, *tb)
	}
	// The tables are the whole message, so bytes left over mean the scope lengths and the contents
	// disagree -- which is exactly what a caller must not paper over before re-encoding.
	if !d.IsEnd() {
		return nil, fmt.Errorf("%w: %d bytes past the last table", ErrBadSubmitHead, d.Remaining())
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: submit body: %w", err)
	}
	return out, nil
}

// DecodeSubmitHead reads and checks the 16 bytes in front of a submit body, which is all a vnode needs
// before it decides whether to decode at all: the length has to describe the whole frame and the
// version has to be 1 (vnodeSvr.c:478-488).
func DecodeSubmitHead(frame []byte) (SubmitHead, error) {
	if len(frame) < submitHeaderLen {
		return SubmitHead{}, fmt.Errorf("%w: %d bytes, need %d", ErrBadSubmitHead, len(frame), submitHeaderLen)
	}
	h := SubmitHead{
		ContLen: int32(binary.BigEndian.Uint32(frame[:4])),
		VGID:    int32(binary.BigEndian.Uint32(frame[4:8])),
		Version: int64(binary.BigEndian.Uint64(frame[8:16])),
	}
	// contLen is the whole message including these 16 bytes -- parInsertUtil.c:1240 puts the length of
	// the finished buffer there -- so a smaller value means a frame the caller cut short.
	if int(h.ContLen) != len(frame) {
		return h, fmt.Errorf("%w: contLen %d, frame is %d", ErrBadSubmitHead, h.ContLen, len(frame))
	}
	// STREAM_CONDITIONAL_SUBMIT_VERSION (tmsg.h:8122) is a fourth value in this field, accepted only by
	// the admission worker. Anything but 1 is a message no vnode will apply.
	if h.Version != 1 {
		return h, fmt.Errorf("%w: %d", ErrSubmitVersion, h.Version)
	}
	return h, nil
}

// decodeSubmitTbData reads one SSubmitTbData scope (tmsg.c:24157) and reports the column layout
// version its flags named.
func decodeSubmitTbData(d *wire.Decoder, budget *cellBudget) (*TableData, uint8, error) {
	tb := &TableData{}
	d.Start()
	flags := d.I32v()
	// The low byte is the flags, the next is the column layout version (tmsg.c:24175-24176); the
	// encoder folds both into one varint, so decoding has to unfold them the same way.
	low := uint8(flags)
	colVersion := uint8((flags >> 8) & 0xff)
	if colVersion > 2 {
		return nil, 0, fmt.Errorf("%w: %d", ErrSubmitColVersion, colVersion)
	}
	if low&submitBlob != 0 {
		return nil, 0, ErrBlobColumn
	}
	if low&submitAutoCreate != 0 {
		req, err := decodeCreateTbReq(d)
		if err != nil {
			return nil, 0, fmt.Errorf("auto-create: %w", err)
		}
		tb.AutoCreate = req
	}
	tb.SUID = d.I64()
	tb.UID = d.I64()
	tb.SVer = d.I32v()

	if low&submitColumnData == 0 {
		// The other arm of the union (tmsg.c:24207-24220) is a count followed by that many SRow
		// records, which needs tDecodeRow. Nothing in this driver writes that arm -- a prepared insert
		// builds columnar data too -- so the error names
		// the row count instead of returning nothing.
		n := d.U64v()
		if d.Err() != nil {
			return nil, 0, d.Err()
		}
		return nil, 0, fmt.Errorf("%w: %d rows", ErrSubmitRowFormat, n)
	}
	ncols := int64(d.U64v())
	if ncols < 0 || ncols > int64(d.Remaining()) {
		return nil, 0, fmt.Errorf("%w: %d columns in %d bytes", ErrBadSubmitHead, ncols, d.Remaining())
	}
	for i := int64(0); i < ncols; i++ {
		col, err := decodeColData(d, colVersion, budget)
		if err != nil {
			return nil, 0, fmt.Errorf("column %d: %w", i, err)
		}
		tb.Columns = append(tb.Columns, *col)
	}
	// ctimeMs is optional on the wire: the C decoder reads it only when the scope has bytes left
	// (tmsg.c:24228-24230).
	if !d.IsEnd() {
		tb.CTime = d.I64()
	}
	// Nothing may follow ctimeMs except a blob set, and that is rejected at the flags above, so leftovers
	// here mean a frame whose lengths do not describe its contents. Skipping them would be the C's
	// tEndDecode behaviour and would make a decoded frame re-encode shorter than it arrived.
	if !d.IsEnd() {
		return nil, 0, fmt.Errorf("%w: %d bytes past the table", ErrBadSubmitHead, d.Remaining())
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, 0, err
	}
	return tb, colVersion, nil
}

// decodeColData reads one SColData, which is version 0's fields (tdataformat.c:6564) plus the cflag
// byte at version 1 (tdataformat.c:6640) plus, at version 2, an int32 saying how many bytes both
// together occupy (tdataformat.c:6651-6661).
func decodeColData(d *wire.Decoder, colVersion uint8, budget *cellBudget) (*Column, error) {
	var body, before int
	if colVersion == 2 {
		// tDecodeColData (tdataformat.c:6676-6682) requires the prefix itself and that the body fit in
		// what is left of the message.
		declared := int(d.I32())
		body = declared - 4
		if body < 0 || body > d.Remaining() {
			return nil, fmt.Errorf("%w: column claims %d bytes, %d left", ErrSubmitColLen, declared, d.Remaining()+4)
		}
		before = d.Remaining()
	}
	col, err := decodeColDataVersion0(d, budget)
	if err != nil {
		return nil, err
	}
	if colVersion >= 1 {
		col.CFlag = d.I8()
	}
	if err := d.Err(); err != nil {
		return nil, err
	}
	// tEncodeColData (tdataformat.c:6651-6661) writes the distance between two positions in the buffer
	// it just produced, so the prefix counts itself: declared = 4 + body. A mismatch means the sender
	// measured something else, and skipping by the declared length would hide it.
	if colVersion == 2 && before-body != d.Remaining() {
		return nil, fmt.Errorf("%w: body is %d bytes, prefix says %d", ErrSubmitColLen, before-d.Remaining(), body)
	}
	return col, nil
}

// decodeColDataVersion0 reads the body up to and excluding cflag, applying the four guards the C runs
// before it touches the bitmap (tdataformat.c:6571-6580).
func decodeColDataVersion0(d *wire.Decoder, budget *cellBudget) (*Column, error) {
	col := &Column{}
	col.CID = d.I16v()
	// The C reads type and flag as int8 and then rejects anything <= 0, so a high byte lands in the same
	// bucket as an unknown type; unsigned reads keep that equivalence for every value.
	col.Type = types.Type(d.U8())
	rows := int(d.I32v())
	flag := d.U8()
	if d.Err() != nil {
		return nil, d.Err()
	}
	// TSDB_DATA_TYPE_NULL is a legal schema type but not a legal column in a submit: the guard at
	// tdataformat.c:6571 is `type <= 0`, not `type < 0`.
	if col.Type == types.Null || !col.Type.Valid() {
		return nil, fmt.Errorf("%w: %d", ErrBadColType, col.Type)
	}
	if flag == 0 || flag >= colFlagLimit {
		return nil, fmt.Errorf("%w: %#x", ErrBadColFlag, flag)
	}
	if rows < 0 || rows > MaxSubmitRows {
		return nil, fmt.Errorf("%w: %d rows", ErrBadColFlag, rows)
	}
	// Ahead of the allocation, because a flag that names a single non-value kind describes its rows at
	// no cost in bytes -- every other bound here comes from the message, and this one cannot.
	if err := budget.take(rows); err != nil {
		return nil, err
	}

	cells := make([]Cell, rows)
	if err := colKinds(flag, rows, d, cells); err != nil {
		return nil, err
	}
	// The flag is the union of the kinds the map names -- tColDataSet builds it that way
	// (tdataformat.c:4748-4766) -- so a bit that no row carries describes a column the encoder could not
	// have written. Rejecting it is what makes a decoded column re-encode with the byte it read.
	if err := kindsMatchFlag(flag, cells); err != nil {
		return nil, err
	}
	if flag&hasValue != 0 {
		if err := colValues(col.Type, rows, d, cells); err != nil {
			return nil, err
		}
	}
	col.Cells = cells
	return col, nil
}

// kindsMatchFlag reports the kinds a column's flag promises but no row actually holds.
func kindsMatchFlag(flag uint8, cells []Cell) error {
	var seen uint8
	for _, c := range cells {
		switch c.Kind {
		case CellValue:
			seen |= hasValue
		case CellNull:
			seen |= hasNull
		case CellNone:
			seen |= hasNone
		}
	}
	if seen != flag {
		return fmt.Errorf("%w: %#x promises, %#x present", ErrBadColFlag, flag, seen)
	}
	return nil
}

// colKinds reads the bitmap and sets each row's kind, which is what tColDataGetBitValue answers from the
// flag and the map (tdataformat.c:4789-4807). A flag naming one kind carries no bitmap at all; the switch
// at tdataformat.c:6582-6597 says which flags carry one and of what width.
func colKinds(flag uint8, rows int, d *wire.Decoder, cells []Cell) error {
	var bm []byte
	bits := 0 // bits per row, zero when the flag alone names the kind
	switch flag {
	case hasNull | hasNone, hasValue | hasNone, hasValue | hasNull:
		bm, bits = d.Raw((rows+7)/8), 1
	case hasValue | hasNull | hasNone:
		bm, bits = d.Raw((rows+3)/4), 2
	case hasNone, hasNull, hasValue:
		// One kind for every row: the flag already says what it is.
		kind := CellNone
		if flag == hasNull {
			kind = CellNull
		}
		if flag == hasValue {
			kind = CellValue
		}
		for i := range cells {
			cells[i].Kind = kind
		}
	default:
		return fmt.Errorf("%w: %#x", ErrBadColFlag, flag)
	}
	if d.Err() != nil {
		return d.Err()
	}
	if bits == 0 {
		return nil
	}

	perByte := 8 / bits
	mask := uint8(1<<bits) - 1
	for i := range cells {
		code := (bm[i/perByte] >> uint((i%perByte)*bits)) & mask
		kind, ok := kindOfCode(flag, code)
		if !ok {
			return fmt.Errorf("%w: row %d of column flag %#x", ErrBadColFlag, i, code|flag)
		}
		cells[i].Kind = kind
	}
	// The codes past the last row mean nothing and are not checked, because the C leaves them set:
	// tColDataAppendValue21 fills the map with ones before clearing each row's bit (tdataformat.c:3785),
	// and the encoder writes BIT1_SIZE(nVal) bytes of it. A frame from libtaos can therefore carry
	// padding that td-go would write as zeroes, which is why the round trip is compared by structure.
	return nil
}

// kindOfCode turns one map entry into a kind. With a single bit the pair of kinds the flag names decides
// which is which, and the C's HAS_VALUE|HAS_NULL arm reads the bit as one less than the kind
// (tdataformat.c:4802), so a set bit is the value. Two bits spell the three kinds directly, and only
// three of the four codes name one -- an encoder never writes 11, so it is a corrupt map rather than a
// third reading of the column.
func kindOfCode(flag uint8, code uint8) (CellKind, bool) {
	switch flag {
	case hasNull | hasNone:
		if code == 0 {
			return CellNone, true
		}
		return CellNull, true
	case hasValue | hasNone:
		if code == 0 {
			return CellNone, true
		}
		return CellValue, true
	case hasValue | hasNull:
		if code == 0 {
			return CellNull, true
		}
		return CellValue, true
	default: // hasValue | hasNull | hasNone
		switch code {
		case 0:
			return CellNone, true
		case 1:
			return CellNull, true
		case 2:
			return CellValue, true
		}
	}
	return 0, false
}

// colValues reads the value area and fills the rows that hold a value, in the two shapes
// tDecodeColDataVersion0 separates with IS_VAR_DATA_TYPE (tdataformat.c:6600-6627).
func colValues(typ types.Type, rows int, d *wire.Decoder, cells []Cell) error {
	if !typ.IsVarLen() {
		// No byte count on the wire: the C computes size = TYPE_BYTES[type] * nVal and reads that many
		// (tdataformat.c:6622). A row that holds nothing still occupies a slot, which is what keeps the
		// stride regular.
		width := typ.Size()
		data := d.Raw(width * rows)
		if d.Err() != nil {
			return d.Err()
		}
		for i := range cells {
			if cells[i].Kind == CellValue {
				cells[i].Val = data[i*width : (i+1)*width]
			}
		}
		return nil
	}

	// One int32 per row -- every row, including the ones holding nothing, which is how a value of zero
	// length arises: it starts where its successor starts (tdataformat.c:6602-6605).
	off := d.Raw(4 * rows)
	nData := int(d.I32v())
	if d.Err() != nil {
		return d.Err()
	}
	if nData < 0 || nData > d.Remaining() {
		return fmt.Errorf("%w: %d value bytes, %d left", ErrBadSubmitHead, nData, d.Remaining())
	}
	data := d.Raw(nData)
	if d.Err() != nil {
		return d.Err()
	}
	// The offsets are a running total, so they never go backwards and the last row ends the area: the
	// encoder writes nData as the size of the data it just put behind them (tdataformat.c:6530-6544 with
	// data.size). A row that holds nothing shares its offset with its successor, which is how a NULL
	// value of zero length is spelled.
	for i := range cells {
		start := int(binary.LittleEndian.Uint32(off[4*i:]))
		end := nData
		if i+1 < rows {
			end = int(binary.LittleEndian.Uint32(off[4*(i+1):]))
		}
		// A row whose end runs backwards from its start, or past the area, is a table of offsets the
		// encoder cannot have produced. Checking each pair covers the whole array, since the next row's
		// start is this row's end.
		if end < start || end > nData {
			return fmt.Errorf("%w: value %d spans [%d,%d) of %d", ErrBadSubmitHead, i, start, end, nData)
		}
		if cells[i].Kind == CellValue {
			// A zero-length value is nil rather than an empty slice, so a decoded cell looks like the one
			// that was encoded: the wire says nothing about an empty VARCHAR either way.
			if start == end {
				cells[i].Val = nil
			} else {
				cells[i].Val = data[start:end]
			}
		} else if i == rows-1 && start != nData {
			// Nothing follows a row that holds no value, so its offset is the end of the area. Bytes past
			// it belong to no row, and re-encoding would drop them.
			return fmt.Errorf("%w: last row ends at %d of %d", ErrBadSubmitHead, start, nData)
		}
	}
	return nil
}
