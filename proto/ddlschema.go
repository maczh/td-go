// SPDX-License-Identifier: AGPL-3.0-or-later
// The parts every DDL message is built from: a column list, the type modifiers that trail it, the
// column references of a virtual table, and the roll-up parameters a stable stores between its schema
// and its tail. Ported from the inline codecs in include/common/tmsg.h and the file-local ones in
// source/common/src/msg/tmsg.c.

package proto

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// ErrBadDDL reports a DDL message that cannot be read. The C decoders answer every case below with
// TSDB_CODE_INVALID_MSG, so they share one sentinel here; tmq_get_json_meta turns any of them into a
// NULL string, which the driver reports as an error rather than as empty metadata.
var ErrBadDDL = errors.New("proto: DDL message is malformed")

// The destination capacities the C decoders enforce, from include/util/tdef.h: TSDB_COL_NAME_LEN
// (:343), TSDB_TABLE_NAME_LEN (:299) and TSDB_TABLE_FNAME_LEN (:338, which is 11 + 65 + 1 + 193 + 1).
// A capacity only bounds a name that C copies into a fixed char[]; the same field read through a char*
// is unbounded, which is why the helpers below take it as an argument.
const (
	colNameCap    = 65
	tableNameCap  = 193
	tableFNameCap = 271
)

// ColIsKey is COL_IS_KEY (tmsg.h:1617), the SSchema flag that marks a column as the primary key. The
// metadata renderer reports it as "isPrimarykey", so it belongs to the decoded schema rather than to
// the renderer.
const ColIsKey int8 = 0x4

func cutAtNUL(b []byte) string {
	if i := bytes.IndexByte(b, 0); i >= 0 {
		return string(b[:i])
	}
	return string(b)
}

// decodeTerminatedCStr is tDecodeCStrAllocChecked (tencode.h:635): the payload may be absent, which
// leaves the C caller a NULL it then walks with strlen(), but a payload that is present has to end with
// its own terminator, because the caller keeps the pointer into the message buffer. The value is cut at
// the first terminator, which is how every consumer reads it.
func decodeTerminatedCStr(d *wire.Decoder) (string, error) {
	b := d.Binary()
	if d.Err() != nil {
		return "", d.Err()
	}
	if len(b) > 0 && b[len(b)-1] != 0 {
		return "", fmt.Errorf("%w: string field is not terminated", ErrBadDDL)
	}
	return cutAtNUL(b), nil
}

// decodeNameCStr is tDecodeCStrAndLen with the `len == 0 || p[len] != '\0'` guard that
// tDecodeSVCreateStbReq (tmsg.c:21553-21556) and tDecodeSVDropStbReq apply to their name, that
// tDecodeSRSmaParam applies to its own (tmsg.c:20904), and that the child tag-name loop spells out by
// hand (tmsg.c:21832). len there is the payload length minus one, so the guard asks for a non-empty name
// whose last byte terminates it -- the create path never encodes an empty one, and the apply path both
// strlen()s and strcmp()s what it gets back. capacity is the sizeof() of the fixed array C copies into;
// 0 says the destination is a pointer, so only the terminator is checked.
func decodeNameCStr(d *wire.Decoder, capacity int) (string, error) {
	b := d.Binary()
	if d.Err() != nil {
		return "", d.Err()
	}
	n := len(b) - 1
	if n <= 0 {
		return "", fmt.Errorf("%w: name field is empty", ErrBadDDL)
	}
	if b[n] != 0 {
		return "", fmt.Errorf("%w: name field is not terminated", ErrBadDDL)
	}
	if capacity > 0 && n >= capacity {
		return "", fmt.Errorf("%w: name does not fit %d bytes", ErrBadDDL, capacity)
	}
	return cutAtNUL(b), nil
}

// decodeSchemaName is tDecodeSSchema's read of the column name (tmsg.h:1866-1882). It differs from
// decodeNameCStr in that an absent name is accepted: tEncodeCStr(NULL) emits a zero length and
// tEncodeCStr("") emits one terminator byte, both of which the decoder turns into an empty string and
// only the table-creation paths reject semantically. A name that is present must fit the 65-byte array
// and carry its terminator inside the payload.
func decodeSchemaName(d *wire.Decoder) (string, error) {
	b := d.Binary()
	if d.Err() != nil {
		return "", d.Err()
	}
	n := len(b) - 1
	if n <= 0 {
		return "", nil
	}
	if n >= colNameCap || b[n] != 0 {
		return "", fmt.Errorf("%w: column name %q does not fit %d bytes or is not terminated", ErrBadDDL, cutAtNUL(b), colNameCap)
	}
	return cutAtNUL(b), nil
}

// decodeDDLSchema reads one SSchema the way the DDL codecs do: type, flags, a varint width, a varint
// column id and the name (tEncodeSSchema/tDecodeSSchema, tmsg.h:1845-1882).
//
// It is deliberately laxer than the table-metadata reader next to it. That one rejects a type outside
// the table this driver knows because the reply has to become a usable schema; a DDL message only feeds
// the metadata JSON, which echoes the number it was given, so an unfamiliar type id must not throw the
// metadata away.
func decodeDDLSchema(d *wire.Decoder) (Schema, error) {
	s := Schema{
		Type:  types.Type(d.U8()),
		Flags: d.I8(),
		Bytes: d.I32v(),
		CID:   d.I16v(),
	}
	name, err := decodeSchemaName(d)
	if err != nil {
		return s, err
	}
	s.Name = name
	if d.Err() != nil {
		return s, d.Err()
	}
	return s, nil
}

// decodeDDLSchemaWrapper reads an SSchemaWrapper: the declared count, the schema version, then that many
// columns (tmsg.h:2035-2062). The count is bounded by what the scope can hold rather than trusted -- a
// corrupt nCols would otherwise turn one message into an arbitrary allocation, and a wrapper longer than
// the bytes cannot decode successfully in C either.
func decodeDDLSchemaWrapper(d *wire.Decoder) (*SchemaWrapper, error) {
	w := &SchemaWrapper{NCols: d.I32v(), Version: d.I32v()}
	if d.Err() != nil {
		return nil, d.Err()
	}
	if w.NCols < 0 || int(w.NCols) > d.Remaining()/schemaMinLen {
		return nil, fmt.Errorf("%w: %d columns in %d bytes", ErrBadDDL, w.NCols, d.Remaining())
	}
	if w.NCols > 0 {
		w.Cols = make([]Schema, 0, w.NCols)
	}
	for i := int32(0); i < w.NCols; i++ {
		s, err := decodeDDLSchema(d)
		if err != nil {
			return nil, fmt.Errorf("proto: column %d: %w", i, err)
		}
		w.Cols = append(w.Cols, s)
	}
	return w, nil
}

// decodeTypeMods reads the SExtSchema list that follows the hasExtSchema flag of a create request: one
// I32v type modifier per column, with no count of its own (tmsg.c:21440-21479). nCols comes from the
// schema wrapper the caller already read, which is what the C passes to the same loop.
func decodeTypeMods(d *wire.Decoder, nCols int32) ([]int32, error) {
	return walkTypeMods(d, nCols, false)
}

// decodeFixedTypeMods is the same list as SMAlterStbReq writes it: tSerializeSMAlterStbReq ends the request
// with tEncodeI32 per modifier (tmsg.c:1284, mirrored by tDecodeI32 at 1389), not the varint SExtSchema uses.
// The two widths are not interchangeable -- a fixed zero is four bytes where a varint zero is one -- and
// reading the short form leaves the rest of the blob misaligned, which is what makes the difference visible
// only at the tail.
func decodeFixedTypeMods(d *wire.Decoder, nCols int32) ([]int32, error) {
	return walkTypeMods(d, nCols, true)
}

func walkTypeMods(d *wire.Decoder, nCols int32, fixed bool) ([]int32, error) {
	if nCols <= 0 {
		return nil, nil
	}
	// A varint modifier is at least one byte, a fixed one exactly four, so the same bound covers both by
	// scaling. A count the payload cannot hold is corruption rather than a long list.
	per := 1
	if fixed {
		per = 4
	}
	if int(nCols)*per > d.Remaining() {
		return nil, fmt.Errorf("%w: %d type modifiers in %d bytes", ErrBadDDL, nCols, d.Remaining())
	}
	mods := make([]int32, 0, nCols)
	for i := int32(0); i < nCols; i++ {
		if fixed {
			mods = append(mods, d.I32())
		} else {
			mods = append(mods, d.I32v())
		}
		if d.Err() != nil {
			return nil, d.Err()
		}
	}
	return mods, nil
}

// decodeRSmaParam reads one SRSmaParam (tmsg.c:20879-20930 and the same pair in tag ver-3.3.7.9).
// TMQ metadata does not render it, so the values are dropped; the caller still has to walk the bytes to
// reach the rest of the message.
//
// The layout changed in 3.3.8.0, inside the 3.3 line this driver supports: up to 3.3.7 the entry was two
// (maxdelay, watermark, qmsg) triples, from 3.3.8 it is a name, a uid, an interval and a function list.
// Nothing in the message says which, so the caller's server version has to decide -- guessing from the
// bytes would read a name length out of a maxdelay varint and could well look valid.
func decodeRSmaParam(d *wire.Decoder, v Version) error {
	if !v.NewRSmaShape() {
		for i := 0; i < 2; i++ {
			d.I64v()
			d.I64v()
			if n := d.I32v(); d.Err() == nil && n > 0 {
				d.Binary()
			}
		}
		return d.Err()
	}
	// name: a non-empty, self-terminating string, which is what the mnode encodes and what 3.4's
	// tDecodeSRSmaParam rejects anything else as (the value later reaches tEncodeCStr -> strlen).
	if _, err := decodeNameCStr(d, 0); err != nil {
		return err
	}
	d.I64() // uid
	d.I64v()
	d.I64v() // the two interval boundaries
	nFuncs := d.I16v()
	if d.Err() != nil {
		return d.Err()
	}
	if nFuncs < 0 {
		return fmt.Errorf("%w: %d rsma functions", ErrBadDDL, nFuncs)
	}
	// Each function is two varints, so a count the scope cannot fill is corruption. The C allocates the
	// pair of arrays without checking the count and then reads the stream into them, which fails on the
	// first missing entry; bounding the loop here keeps one bad length from costing 2 billion no-ops.
	if n := min(int(nFuncs), d.Remaining()/2); n > 0 {
		for i := 0; i < n; i++ {
			d.I16v()
			d.I32v()
			if d.Err() != nil {
				return d.Err()
			}
		}
	}
	return nil
}

// DDLColRef is the SColRef of a virtual table column: which upstream column this one mirrors, and the
// name the column itself has in the child table. C keeps one struct for both the table-meta reply and
// the DDL messages; the two wire forms differ (the meta one uses a fixed int16 id, the DDL one a varint)
// so the reads are separate while the value is not.
type DDLColRef struct {
	HasRef   bool
	ID       int16
	ColName  string
	RefDB    string
	RefTable string
	RefCol   string
}

// decodeDDLColRef reads the base part of one SColRef as the DDL wrappers encode it: a presence byte, a
// varint id and, when referenced, the three upstream names into fixed arrays (tDecodeSColRefWrapperBase,
// tmsg.c:21218). colName is not part of that block -- for a virtual child table it arrives much later,
// after the user id, which is what the withColName argument models.
func decodeDDLColRef(d *wire.Decoder, withColName bool) DDLColRef {
	r := DDLColRef{HasRef: d.I8() != 0, ID: d.I16v()}
	if r.HasRef {
		r.RefDB = d.CStrTo(colNameCap)
		r.RefTable = d.CStrTo(tableNameCap)
		r.RefCol = d.CStrTo(colNameCap)
		if withColName {
			r.ColName = d.CStrTo(colNameCap)
		}
	}
	return r
}

// ColRefList is the SColRefWrapper of a virtual table: the count and version, then the column references
// and, in payloads new enough to have them, the tag references (tmsg.c:21287-21324).
type ColRefList struct {
	NCols    int32
	Version  int32
	ColRefs  []DDLColRef
	NTagRefs int32
	TagRefs  []DDLColRef
}

// decodeColRefList reads the legacy half of an SColRefWrapper, which is all the metadata renderer looks
// at: it prints refDbName/refTableName/refColName per column and nothing from the reference extensions,
// the series list or the filter conditions that follow. Those tails are gated on tDecodeIsEnd in C and
// skipped there too by the tEndDecode at the end of the message, so stopping here is what the C does for
// an older peer.
func decodeColRefList(d *wire.Decoder) (ColRefList, error) {
	w := ColRefList{NCols: d.I32v(), Version: d.I32v()}
	if d.Err() != nil {
		return w, d.Err()
	}
	if w.NCols < 0 || int(w.NCols) > d.Remaining()/4 {
		return w, fmt.Errorf("%w: %d column references in %d bytes", ErrBadDDL, w.NCols, d.Remaining())
	}
	if w.NCols > 0 {
		w.ColRefs = make([]DDLColRef, 0, w.NCols)
	}
	for i := int32(0); i < w.NCols; i++ {
		w.ColRefs = append(w.ColRefs, decodeDDLColRef(d, false))
		if d.Err() != nil {
			return w, d.Err()
		}
	}
	// The tag references were appended to this wrapper, so an older message simply ends here.
	if d.IsEnd() {
		return w, nil
	}
	w.NTagRefs = d.I32v()
	if d.Err() != nil {
		return w, d.Err()
	}
	if w.NTagRefs < 0 || int(w.NTagRefs) > d.Remaining()/4 {
		return w, fmt.Errorf("%w: %d tag references in %d bytes", ErrBadDDL, w.NTagRefs, d.Remaining())
	}
	if w.NTagRefs > 0 {
		w.TagRefs = make([]DDLColRef, 0, w.NTagRefs)
	}
	for i := int32(0); i < w.NTagRefs; i++ {
		w.TagRefs = append(w.TagRefs, decodeDDLColRef(d, false))
		if d.Err() != nil {
			return w, d.Err()
		}
	}
	return w, nil
}
