// SPDX-License-Identifier: AGPL-3.0-or-later
// SVCreateTbReq and SVCreateTbBatchReq as a vnode sends them, which is what a TMQ metadata record for a
// created table holds and what the auto-create list of a data answer carries. Ported from
// tDecodeSVCreateTbReq and tDecodeSVCreateTbBatchReq in source/common/src/msg/tmsg.c:21779-22094.
package proto

import (
	"bytes"
	"fmt"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// CreateTableMeta is SVCreateTbReq. Only the fields tmq_get_json_meta renders are kept: the tag values,
// the column list, the references of a virtual table and their names. A create request also carries the
// SQL that built it, the transaction marks and, for a virtual child, its own extension columns -- all of
// which the renderer never reads, so the walk stops at the last field it does, exactly as tEndDecode does.
type CreateTableMeta struct {
	Flags int32
	Name  string
	UID   int64
	Kind  types.TableType

	// Comment is the table comment. The renderer does not print it, but the field gates everything after
	// it, so it has to be walked.
	Comment string

	// The child and virtual-child arm.
	StbName  string
	TagNum   uint8
	SUID     int64
	TagData  []byte
	TagNames []string

	// The normal and virtual-normal arm. An owned-tag schema follows the columns in 3.4 and is not
	// rendered: processCreateTable passes NULL for the tag schema.
	Columns *SchemaWrapper

	// The virtual arms: which upstream column each one mirrors, and for a virtual child the name that
	// column has inside this table.
	ColRefs ColRefList

	// ExtTypeMods and ColCmpr describe Columns, by index.
	ExtTypeMods []int32
	ColCmpr     ColCmprWrapper
}

// DecodeCreateTableMeta reads one auto-created table request, which is what an element of a data answer's
// create-table list is: the blob tDecodeSTaosxRsp hands out still carries the int32 scope tStartDecode
// expects.
func DecodeCreateTableMeta(b []byte) (*CreateTableMeta, error) {
	return decodeCreateTableMeta(wire.NewDecoder(b))
}

// DecodeCreateTableMetas reads the body of a TDMT_VND_CREATE_TABLE metadata record: the int32 length
// tStartDecode opens, then the count and that many nested requests (tmsg.c:22069-22094).
//
// The renderer looks only at the first request to decide what the batch is -- child tables render every
// one of them, a normal table renders just the first -- but all of them have to be decoded, because each
// carries its own scope and the batch is one flat stream.
func DecodeCreateTableMetas(body []byte) ([]CreateTableMeta, error) {
	d := wire.NewDecoder(body)
	d.Start()
	n := d.I32v()
	if d.Err() != nil {
		return nil, d.Err()
	}
	// Each request is a scope of its own, so four bytes is the floor; without the bound a corrupt count
	// would be an allocation of that size before the first read failed.
	if n < 0 || int(n) > d.Remaining()/4 {
		return nil, fmt.Errorf("%w: %d create-table requests in %d bytes", ErrBadDDL, n, d.Remaining())
	}
	reqs := make([]CreateTableMeta, 0, n)
	for i := int32(0); i < n; i++ {
		r, err := decodeCreateTableMeta(d)
		if err != nil {
			return nil, fmt.Errorf("proto: create table %d: %w", i, err)
		}
		reqs = append(reqs, *r)
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, err
	}
	return reqs, nil
}

func decodeCreateTableMeta(d *wire.Decoder) (*CreateTableMeta, error) {
	d.Start()
	r := &CreateTableMeta{Flags: d.I32v()}
	var err error
	// name goes through tDecodeCStrAllocChecked (tmsg.c:21790): the payload may be absent, but a present
	// one has to end with its terminator, because the apply path walks it with strlen.
	if r.Name, err = decodeTerminatedCStr(d); err != nil {
		return nil, err
	}
	r.UID = d.I64()
	d.I64() // btime
	d.I32() // ttl
	r.Kind = types.TableType(d.I8())
	commentLen := d.I32()
	if d.Err() != nil {
		return nil, d.Err()
	}
	if commentLen > 0 {
		// tDecodeCStrToN(comment, commentLen + 1) plus the memchr guard that follows it
		// (tmsg.c:21801-21807): the comment is what the first terminator cuts, and a payload with none
		// inside the declared window is refused.
		if r.Comment, err = decodeBoundedComment(d, commentLen); err != nil {
			return nil, err
		}
	}

	switch r.Kind {
	case types.Child, types.VirtualCh:
		if r.StbName, err = decodeTerminatedCStr(d); err != nil {
			return nil, fmt.Errorf("proto: stable name: %w", err)
		}
		r.TagNum = d.U8()
		r.SUID = d.I64()
		r.TagData = d.Binary()
		if d.Err() != nil {
			return nil, d.Err()
		}
		// C validates the tag blob here with tTagValidate (tmsg.c:21818) and rejects the message if it
		// does not parse. This driver leaves that to the renderer, which walks the same bytes, so a bad
		// blob fails there instead.
		if r.TagNames, err = decodeTagNames(d); err != nil {
			return nil, err
		}
	case types.Normal, types.Virtual:
		if r.Columns, err = decodeDDLSchemaWrapper(d); err != nil {
			return nil, fmt.Errorf("proto: columns: %w", err)
		}
	default:
		return nil, fmt.Errorf("%w: table type %d", ErrBadDDL, r.Kind)
	}

	// ENCODESQL and everything after it is optional, so a payload that ends with the arm above decodes as
	// a request with no column options.
	if !d.IsEnd() {
		if n := d.I32(); d.Err() == nil && n > 0 {
			d.Binary() // the SQL text, which the metadata JSON does not render
		}
		if d.Err() != nil {
			return nil, d.Err()
		}
		switch r.Kind {
		case types.Normal, types.Super:
			if !d.IsEnd() {
				r.ColCmpr = decodeColCmprWrapper(d)
			}
		case types.Virtual, types.VirtualCh:
			if !d.IsEnd() {
				if r.ColRefs, err = decodeColRefList(d); err != nil {
					return nil, fmt.Errorf("proto: column references: %w", err)
				}
			}
		}
		if !d.IsEnd() && d.Bool() {
			nCols := int32(0)
			if r.Columns != nil {
				nCols = r.Columns.NCols
			}
			if r.ExtTypeMods, err = decodeTypeMods(d, nCols); err != nil {
				return nil, fmt.Errorf("proto: type modifiers: %w", err)
			}
		}
		if !d.IsEnd() {
			if r.Kind == types.Normal || r.Kind == types.Virtual {
				d.I64v() // ntb.userId
			}
		}
		if r.Kind == types.VirtualCh && !d.IsEnd() {
			// The name each referenced column has inside this table trails the request rather than sitting
			// in the reference list (tmsg.c:21880-21889); the renderer prints it as refs[].colName.
			for i := range r.ColRefs.ColRefs {
				if r.ColRefs.ColRefs[i].HasRef {
					r.ColRefs.ColRefs[i].ColName = d.CStrTo(colNameCap)
					if d.Err() != nil {
						return nil, d.Err()
					}
				}
			}
		}
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, err
	}
	return r, nil
}

// decodeBoundedComment is tDecodeCStrToN with an explicit capacity, followed by the terminator check the
// create-table decoder adds: the copy window is commentLen + 1 bytes, and the apply path re-encodes what
// it reads with strlen, so a terminator has to land inside that window.
func decodeBoundedComment(d *wire.Decoder, declared int32) (string, error) {
	b := d.Binary()
	if d.Err() != nil {
		return "", d.Err()
	}
	window := int(declared) + 1
	if window > len(b) {
		window = len(b)
	}
	i := bytes.IndexByte(b[:window], 0)
	if i < 0 {
		return "", fmt.Errorf("%w: comment has no terminator inside %d bytes", ErrBadDDL, window)
	}
	return string(b[:i]), nil
}

// decodeTagNames reads the tag-name list of a child table create: an int32 count, then one length-
// prefixed name per tag. Each payload must be non-empty and end with its terminator (tmsg.c:21825-21839),
// and tstrncpy then cuts it at TSDB_COL_NAME_LEN bytes, which is 64 characters plus the terminator.
func decodeTagNames(d *wire.Decoder) ([]string, error) {
	n := d.I32()
	if d.Err() != nil {
		return nil, d.Err()
	}
	if n < 0 || int(n) > d.Remaining()/2 {
		return nil, fmt.Errorf("%w: %d tag names in %d bytes", ErrBadDDL, n, d.Remaining())
	}
	if n == 0 {
		return nil, nil
	}
	names := make([]string, 0, n)
	for i := int32(0); i < n; i++ {
		// The capacity is not checked: the C copies what arrived into a 65-byte buffer with tstrncpy,
		// which truncates rather than rejects.
		name, err := decodeNameCStr(d, 0)
		if err != nil {
			return nil, fmt.Errorf("proto: tag %d: %w", i, err)
		}
		if len(name) > colNameCap-1 {
			name = name[:colNameCap-1]
		}
		names = append(names, name)
	}
	return names, nil
}
