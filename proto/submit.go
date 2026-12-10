// The submit request is the one write path the native protocol carries for every kind of INSERT,
// so it is ported here rather than routed through taosadapter the way a SQL string or schemaless
// text is. What follows translates tEncodeSubmitReq, tEncodeSSubmitTbData and
// tEncodeColDataVersion0/1 (source/common/src/msg/tmsg.c:24254, :24087 and
// source/common/src/tdataformat.c:6505, :6634), field for field, so that a frame td-go builds is
// byte-identical to one libtaos builds.
//
// Columnar bodies are used for raw blocks and default binds. SetRowFormat selects SRow bodies.

package proto

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

// submitVersion is the per-column layout td-go sends, carried in bits 8..15 of a table's flags
// (tmsg.c:24097). Protocol gate 4: 3.4's C client switched to version 2 (tmsg.h:8088), which
// prefixes every column with its own length, and 3.3.6.0's tEncodeColData has no branch for it --
// its version switch ends in TSDB_CODE_INVALID_PARA (tag tdataformat.c:3799). Version 1 is what
// 3.3.6.0 itself sends (tag tmsg.h:4755) and both generations decode it, so it is what a driver
// that works on either one emits.
const submitVersion = 1

// submitHeaderLen is sizeof(SSubmitReq2Msg) (tmsg.h:8119): an SMsgHead -- int32 contLen and int32
// vgId, both network order -- plus an int64 version, big-endian and always 1. That version is a
// separate field from submitVersion and does not track it: buildSubmitReq writes htobe64(1) on 3.4
// as well (parInsertUtil.c:1240, clientStmt2.c:1426). contLen counts these 16 bytes too.
const submitHeaderLen = 16

// SUBMIT_REQ_COLUMN_DATA_FORMAT (tmsg.h:8084) says the body is columns rather than rows. Its
// companion bit, SUBMIT_REQ_AUTO_CREATE_TABLE, is declared with the create request in createtb.go.
const submitColumnData = 0x2

// The kinds a column's rows can hold, from include/common/tdataformat.h:62. A column records which
// ones are present rather than tagging every row, which is why a column of only values costs no
// bitmap at all.
const (
	hasNone  uint8 = 0x1
	hasNull  uint8 = 0x2
	hasValue uint8 = 0x4
)

// zeroPad backs the slot a fixed-width column writes for a row that holds nothing. Raw copies what
// it is handed, so the buffer is never retained and can be shared.
var zeroPad = make([]byte, 16)

var (
	// ErrBlobColumn reports a BLOB or MEDIUMBLOB column. Those values do not sit in the column:
	// they go in an SBlobSet appended after it, under SUBMIT_REQ_WITH_BLOB (tmsg.c:24078,
	// :24145), a flag 3.3.6.0 does not have.
	ErrBlobColumn = errors.New("proto: writing a BLOB column is not supported yet")
	// ErrNoTables reports a request with nothing to write. An empty submit encodes fine and does
	// nothing, so td-go says so where the caller can still act on it.
	ErrNoTables = errors.New("proto: submit request has no tables")
	// ErrBadColumn reports a column whose type the server has no codec for.
	ErrBadColumn = errors.New("proto: submit column is not a TDengine column type")
	// ErrBadCell reports a cell that cannot be written: a fixed-width value of the wrong length,
	// or a kind the encoder has no bit for.
	ErrBadCell = errors.New("proto: submit cell does not match its column")
)

// CellKind is the state of one row of one column.
//
// NULL and NONE are kept apart because they mean different things at apply time: a NULL is stored,
// a NONE leaves the row silent so the column's default value takes effect. A write that only ever
// says "value" or "null" never needs the third state.
type CellKind uint8

const (
	// CellValue carries the bytes in Cell.Val.
	CellValue CellKind = iota
	// CellNull stores NULL.
	CellNull
	// CellNone says nothing about this column for this row, which is what a stmt2 bind of a
	// subset of columns leaves behind.
	CellNone
)

// Cell is one row of one column.
//
// Val holds the stored bytes, little-endian for the fixed-width types and with no length prefix of
// its own: the column's bitmap and offset array say where each value begins and ends. NCHAR holds
// one TdUcs4 -- int32, so four bytes -- per character (include/os/osString.h:30 with
// TSDB_NCHAR_SIZE at include/util/tdef.h:63), and a value whose byte length is not a multiple of
// four is refused by the server (tdataformat.c:5116).
type Cell struct {
	Kind CellKind
	Val  []byte
}

// Column is one SColData (include/common/tdataformat.h:399): the cells of a single column across
// one table's rows, encoded as cid, type, row count, a flag naming the kinds present, a bitmap of
// the rows, and the values.
type Column struct {
	CID  int16
	Type types.Type
	// CFlag carries the column's schema flags, which the C client copies straight from the table
	// schema (parInsertSql.c:2697 passes pSchema->flags). The vnode reads one bit of it,
	// COL_IS_KEY, counted against TD_MAX_PK_COLS (vnodeSvr.c:3763), so zero is safe for a write
	// and a real flag only matters when reproducing libtaos byte for byte. It is the trailing
	// byte that makes version 1 more than version 0 (tdataformat.c:6634).
	CFlag int8
	Cells []Cell
}

// TableData is one SSubmitTbData: every row being written to one table, plus what the server needs
// to place them.
type TableData struct {
	// AutoCreate asks the vnode to create the table before it applies the rows, which is how a write
	// to a child table of an existing stable works without a separate DDL round trip. Set, it puts an
	// SVCreateTbReq between the flags and the uids and raises the flag bit (tmsg.c:24105-24110). Nil
	// for a table the caller believes exists; a server whose meta cache just expired answers with a
	// code that says to refresh, and the write is retried with the fresh metadata.
	AutoCreate *CreateTbReq
	// SUID is the super table's uid, zero for a normal table. UID is the table's own. Both are
	// fixed-width int64s on the wire (tmsg.c:24114-24115).
	SUID int64
	UID  int64
	// SVer is the schema version the Columns were built against. A table whose schema moved on
	// answers with a code telling the client to refresh its meta cache, so a stale value costs a
	// round trip rather than corrupting the write.
	SVer int32
	// CTime is a millisecond timestamp written after the columns (tmsg.c:24142). The C client
	// puts the time the request was built there.
	CTime int64

	// Columns are the data columns, in the order the schema lists them. Their count is encoded,
	// so a column the rows say nothing about may be left out entirely.
	Columns []Column

	rows      []byte
	rowCount  int
	rowFormat bool
}

// SubmitReq is one vgroup's worth of writes, which is the unit the native protocol sends: the
// parser groups tables by vgId before encoding, because a submit message names one vgroup in its
// header (parInsertUtil.c:1224).
type SubmitReq struct {
	Tables []TableData
}

// Encode returns a complete TDMT_VND_SUBMIT payload: the 16-byte big-endian header, then the
// little-endian tEncodeSubmitReq body. contLen is the length of the result, which is how the
// server finds the end of one request when several are pipelined behind it.
func (r *SubmitReq) Encode(vgID int32) ([]byte, error) {
	return r.AppendEncode(nil, vgID)
}

// AppendEncode is Encode onto the end of dst, which a caller that writes often keeps warm: a submit is the
// biggest thing the write path builds, and encoding one into a buffer that already has the room for it costs
// no allocation and no copy, where building a fresh one pays for both the doubling series and the copy out.
//
// The bytes are the same either way. dst may be non-empty, in which case the message starts where dst ended,
// which is the only reason the length field is patched by offset rather than written outright.
func (r *SubmitReq) AppendEncode(dst []byte, vgID int32) ([]byte, error) {
	if len(r.Tables) == 0 {
		return nil, ErrNoTables
	}
	for i := range r.Tables {
		if err := r.Tables[i].check(); err != nil {
			return nil, fmt.Errorf("proto: submit table %d: %w", i, err)
		}
	}

	at := len(dst)
	dst = binary.BigEndian.AppendUint32(dst, 0) // contLen, patched below
	dst = binary.BigEndian.AppendUint32(dst, uint32(vgID))
	dst = binary.BigEndian.AppendUint64(dst, 1)

	body := wire.NewEncoderOn(dst)
	body.Start()
	body.U64v(uint64(len(r.Tables)))
	for i := range r.Tables {
		r.Tables[i].encode(body)
	}
	body.End()

	out := body.Bytes()
	binary.BigEndian.PutUint32(out[at:], uint32(len(out)-at))
	return out, nil
}

func (t *TableData) check() error {
	if t.AutoCreate != nil {
		if err := t.AutoCreate.check(); err != nil {
			return fmt.Errorf("auto-create: %w", err)
		}
	}
	for i := range t.Columns {
		if err := t.Columns[i].check(); err != nil {
			return fmt.Errorf("column %d: %w", i, err)
		}
	}
	return nil
}

func (c *Column) check() error {
	if !c.Type.Valid() {
		return fmt.Errorf("%w: %s", ErrBadColumn, c.Type)
	}
	if c.Type == types.Blob || c.Type == types.MediumBlob {
		return fmt.Errorf("%w: %s", ErrBlobColumn, c.Type)
	}
	width := c.Type.Size()
	for i := range c.Cells {
		switch c.Cells[i].Kind {
		case CellValue:
			if !c.Type.IsVarLen() && len(c.Cells[i].Val) != width {
				return fmt.Errorf("%w: %s value at row %d is %d bytes, wants %d",
					ErrBadCell, c.Type, i, len(c.Cells[i].Val), width)
			}
		case CellNull, CellNone:
		default:
			return fmt.Errorf("%w: row %d has unknown kind %d", ErrBadCell, i, c.Cells[i].Kind)
		}
	}
	return nil
}

// encode writes one SSubmitTbData scope: flags, the create request when one was asked for, the two
// uids and the schema version, the columns, then ctimeMs (tmsg.c:24087-24142).
func (t *TableData) encode(e *wire.Encoder) {
	e.Start()
	flags := int32(submitVersion << 8)
	if !t.rowFormat {
		flags |= submitColumnData
	}
	if t.AutoCreate != nil {
		flags |= submitAutoCreate
	}
	e.I32v(flags)
	// The bit is tested before the version byte is folded in (tmsg.c:24105), so the slot sits between
	// the flags and the uids rather than at either end of the scope.
	if t.AutoCreate != nil {
		t.AutoCreate.encode(e)
	}
	e.I64(t.SUID)
	e.I64(t.UID)
	e.I32v(t.SVer)
	if t.rowFormat {
		e.U64v(uint64(t.rowCount))
		e.Raw(t.rows)
	} else {
		e.U64v(uint64(len(t.Columns)))
		for i := range t.Columns {
			t.Columns[i].encode(e)
		}
	}
	e.I64(t.CTime)
	e.End()
}

// encode writes one SColData in the version-1 layout, which is version 0's field order with a
// trailing cflag byte (tdataformat.c:6634).
func (c *Column) encode(e *wire.Encoder) {
	var flag uint8
	for i := range c.Cells {
		switch c.Cells[i].Kind {
		case CellValue:
			flag |= hasValue
		case CellNull:
			flag |= hasNull
		case CellNone:
			flag |= hasNone
		}
	}

	e.I16v(c.CID)
	e.I8(int8(c.Type))
	e.I32v(int32(len(c.Cells)))
	e.I8(int8(flag))
	if bm := bitmap(flag, c.Cells); bm != nil {
		e.Raw(bm)
	}

	// The HAS_VALUE bit is what the C encoder tests before it writes a value area at all
	// (tdataformat.c:6530), so a column of only NULLs and NONEs ends here.
	if flag&hasValue != 0 {
		if c.Type.IsVarLen() {
			// One int32 per row -- nVal of them, rows that hold nothing included -- then the total
			// byte count, then the concatenated values (tdataformat.c:6532-6537). An empty row
			// repeats the offset its successor starts at, which is how it ends up zero long.
			var off int32
			for i := range c.Cells {
				e.I32(off)
				if c.Cells[i].Kind == CellValue {
					off += int32(len(c.Cells[i].Val))
				}
			}
			e.I32v(off)
			for i := range c.Cells {
				if c.Cells[i].Kind == CellValue {
					e.Raw(c.Cells[i].Val)
				}
			}
		} else {
			// A fixed-width column carries no byte count: the decoder computes nData as
			// TYPE_BYTES[type] * nVal and reads that many (tdataformat.c:6622). A row that holds
			// nothing still takes a full slot, which is what keeps the stride regular
			// (tdataformat.c:3621, :3659-3664).
			width := c.Type.Size()
			for i := range c.Cells {
				if c.Cells[i].Kind == CellValue {
					e.Raw(c.Cells[i].Val)
				} else if width <= len(zeroPad) {
					e.Raw(zeroPad[:width])
				} else {
					e.Raw(make([]byte, width))
				}
			}
		}
	}

	e.I8(c.CFlag)
}

// bitmap builds the per-row kind map, or nil when the flag makes it unnecessary.
//
// Two kinds present is one bit per row, three kinds is two (tdataformat.c:6514-6526), and the
// server reads them back through tColDataGetBitValue, which returns 0 for NONE, 1 for NULL and 2
// for VALUE (tdataformat.c:4788). Those branches are the contract this satisfies: for
// HAS_NULL|HAS_NONE the bit is returned as-is, so a set bit is NULL; for HAS_VALUE|HAS_NONE and
// HAS_VALUE|HAS_NULL a set bit is VALUE, the latter because the reader adds one to it. Bits fill
// each byte from the least significant end -- BIT1_MAP is the complement of 1<<i
// (tdataformat.h:68) -- and BIT1_SIZE/BIT2_SIZE round up to the byte, hence the ceil divisions.
func bitmap(flag uint8, cells []Cell) []byte {
	n := len(cells)
	if n == 0 {
		return nil
	}
	switch flag {
	case hasNull | hasNone, hasValue | hasNone, hasValue | hasNull:
		b := make([]byte, (n+7)/8)
		for i := range cells {
			set := cells[i].Kind == CellValue
			if flag == hasNull|hasNone {
				set = cells[i].Kind == CellNull
			}
			if set {
				b[i>>3] |= 1 << (i & 7)
			}
		}
		return b
	case hasValue | hasNull | hasNone:
		b := make([]byte, (n+3)/4)
		for i := range cells {
			var v uint8
			switch cells[i].Kind {
			case CellNone:
			case CellNull:
				v = 1
			case CellValue:
				v = 2
			}
			b[i>>2] |= v << ((i & 3) * 2)
		}
		return b
	default:
		// One kind present: the flag already says what every row is.
		return nil
	}
}

// ErrBadSubmitRsp reports a response td-go cannot write. A server answers with the rows it counted,
// so a negative count means the caller has not counted rather than that the write was odd.
var ErrBadSubmitRsp = errors.New("proto: submit response is not encodable")

// SubmitRsp is the SSubmitRsp2 body of a TDMT_VND_SUBMIT answer (tmsg.c:24438). The transport
// carries the protocol-level error, so a round trip that returned no error means the write was
// accepted; what is left here is how many rows landed and what auto-create said about each table.
type SubmitRsp struct {
	// AffectedRows is the number of rows the server wrote. It is an int32 on the wire.
	AffectedRows int32
	// CreatedTables has one entry per table whose auto-create ran, in request order, and is empty
	// for a write to tables that already exist.
	CreatedTables []CreateTableRsp
}

// DecodeSubmitRsp reads the body of a submit response. tail says which generation answered, which is what
// decides whether each auto-create entry ends with an index; see decodeCreateTbRsp.
func DecodeSubmitRsp(body []byte, tail bool) (*SubmitRsp, error) {
	d := wire.NewDecoder(body)
	d.Start()
	rsp := &SubmitRsp{AffectedRows: d.I32v()}
	n := int64(d.U64v())
	// Every entry costs a scope plus two int32s, so a count larger than the bytes left is a reply
	// this decoder should not walk. Without the bound a corrupt count means a long, empty loop.
	if n < 0 || n > int64(d.Remaining()) {
		return nil, fmt.Errorf("proto: submit response claims %d created tables", n)
	}
	for i := int64(0); i < n; i++ {
		cr, err := decodeCreateTbRsp(d, tail)
		if err != nil {
			return nil, fmt.Errorf("proto: submit response: table %d: %w", i, err)
		}
		rsp.CreatedTables = append(rsp.CreatedTables, cr)
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: submit response: %w", err)
	}
	return rsp, nil
}

// EncodeSubmitRsp returns the body of a TDMT_VND_SUBMIT answer, tEncodeSSubmitRsp2 (tmsg.c:24420): the
// row count, then one SVCreateTbRsp scope per table whose auto-create ran. It is the counterpart of
// DecodeSubmitRsp, and tail says which generation's metadata -- and index -- an auto-create answer carries.
func EncodeSubmitRsp(rsp *SubmitRsp, tail bool) ([]byte, error) {
	// A server counts rows it wrote, so the field is never negative; one that is means the caller has
	// not counted, and answering a write with a nonsense row count is worse than refusing to answer.
	if rsp.AffectedRows < 0 {
		return nil, fmt.Errorf("%w: %d rows", ErrBadSubmitRsp, rsp.AffectedRows)
	}
	e := wire.NewEncoder()
	e.Start()
	e.I32v(rsp.AffectedRows)
	e.U64v(uint64(len(rsp.CreatedTables)))
	for i := range rsp.CreatedTables {
		if err := encodeCreateTbRsp(e, &rsp.CreatedTables[i], tail); err != nil {
			return nil, fmt.Errorf("proto: submit response: table %d: %w", i, err)
		}
	}
	e.End()
	return e.Bytes(), nil
}
