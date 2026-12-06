// SPDX-License-Identifier: AGPL-3.0-or-later
// SVCreateStbReq as a vnode sends it, which is what a TMQ metadata record for a created super table
// holds. Ported from tDecodeSVCreateStbReq in source/common/src/msg/tmsg.c:21543-21640.
package proto

import (
	"fmt"

	"github.com/maczh/td-go/v3/wire"
)

// CreateStbReq is SVCreateStbReq (tmsg.h:2099 area). The fields the metadata renderer does not read --
// the roll-up parameters, the transaction marks -- are consumed but not kept: a tencode message is
// positional, so reaching the ones that matter means walking the ones that do not, and tEndDecode lets
// the walk stop at the last field that is used.
type CreateStbReq struct {
	// Name is the super table name as the mnode wrote it, which for a vnode message is the bare table
	// name rather than the acct.db.stb full name the mnode request carries.
	Name   string
	SUID   int64
	Rollup bool

	Columns *SchemaWrapper
	Tags    *SchemaWrapper

	// ExtTypeMods holds the type modifier of each column -- the (precision, scale) of a DECIMAL -- and is
	// empty unless the message carried the hasExtSchema flag. It lines up with Columns.Cols by index.
	ExtTypeMods []int32

	// AlterOriData is the SMAlterStbReq the mnode stored inside the create-stable meta for an ALTER STB.
	// For a plain create it is empty.
	AlterOriDataLen int32
	AlterOriData    []byte

	Source    int8
	ColCmpred int8
	ColCmpr   ColCmprWrapper
	Keep      int64

	VirtualStb    bool
	OwnerID       int64
	SecureDelete  bool
	SecurityLevel int8
	TxnID         uint64

	// VST inheritance: the stable this one is BASE ON, as up to TSDB_MAX_VST_PARENTS full names.
	NumParents      int8
	ParentSuids     []int64
	OwnColStart     int16
	OwnTagStart     int16
	ParentStbFNames []string
}

// DecodeCreateStbReq reads the body of a TDMT_VND_CREATE_STB metadata record.
//
// The record is a tencode message, so it begins with its own int32 length, and the message stops at the
// last field this decoder reads: everything after virtualStb, the parent list included, is optional and
// simply missing from an older server. v decides the roll-up layout, which changed inside the 3.3 line.
func DecodeCreateStbReq(body []byte, v Version) (*CreateStbReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	r := &CreateStbReq{}
	var err error
	if r.Name, err = decodeNameCStr(d, 0); err != nil {
		return nil, fmt.Errorf("proto: create stable: %w", err)
	}
	r.SUID = d.I64()
	r.Rollup = d.Bool()
	if r.Columns, err = decodeDDLSchemaWrapper(d); err != nil {
		return nil, fmt.Errorf("proto: create stable columns: %w", err)
	}
	if r.Tags, err = decodeDDLSchemaWrapper(d); err != nil {
		return nil, fmt.Errorf("proto: create stable tags: %w", err)
	}
	if r.Rollup {
		if err := decodeRSmaParam(d, v); err != nil {
			return nil, fmt.Errorf("proto: create stable rollup: %w", err)
		}
	}
	r.AlterOriDataLen = d.I32()
	if d.Err() != nil {
		return nil, d.Err()
	}
	if r.AlterOriDataLen > 0 {
		r.AlterOriData = d.Binary()
	} else if r.AlterOriDataLen < 0 {
		return nil, fmt.Errorf("%w: negative alter data length %d", ErrBadDDL, r.AlterOriDataLen)
	}
	if d.Err() != nil {
		return nil, d.Err()
	}

	// Everything from here is a tail field, absent in the order it was added. Reading them out of order
	// would invent values, so an exhausted scope ends the message the way tEndDecode does.
	if !d.IsEnd() {
		r.Source = d.I8()
		if !d.IsEnd() {
			r.ColCmpred = d.I8()
		}
		if !d.IsEnd() {
			r.ColCmpr = decodeColCmprWrapper(d)
		}
		if !d.IsEnd() {
			r.Keep = d.I64()
		}
		if !d.IsEnd() && d.Bool() {
			nCols := int32(0)
			if r.Columns != nil {
				nCols = r.Columns.NCols
			}
			if r.ExtTypeMods, err = decodeTypeMods(d, nCols); err != nil {
				return nil, fmt.Errorf("proto: create stable type modifiers: %w", err)
			}
		}
	}
	if !d.IsEnd() {
		r.VirtualStb = d.Bool()
	}
	if !d.IsEnd() {
		r.OwnerID = d.I64v()
	}
	if !d.IsEnd() {
		r.SecureDelete = d.Bool()
	}
	if !d.IsEnd() {
		r.SecurityLevel = d.I8()
	}
	if !d.IsEnd() {
		r.TxnID = d.U64v()
	}
	if !d.IsEnd() {
		if err := r.decodeParents(d); err != nil {
			return nil, err
		}
	}
	if err := d.Err(); err != nil {
		return nil, err
	}
	d.End()
	return r, nil
}

// decodeParents reads the BASE ON section: the count, one int64 per parent, the two own-column offsets,
// then the parent full names -- which the oldest writers leave out entirely, so each read is gated
// (tmsg.c:21614-21634).
func (r *CreateStbReq) decodeParents(d *wire.Decoder) error {
	r.NumParents = d.I8()
	if d.Err() != nil {
		return d.Err()
	}
	if r.NumParents < 0 || int(r.NumParents) > maxVSTParents {
		return fmt.Errorf("%w: %d parent tables", ErrBadDDL, r.NumParents)
	}
	for i := int8(0); i < r.NumParents; i++ {
		r.ParentSuids = append(r.ParentSuids, d.I64())
		if d.Err() != nil {
			return d.Err()
		}
	}
	r.OwnColStart = d.I16()
	r.OwnTagStart = d.I16()
	if d.Err() != nil {
		return d.Err()
	}
	for i := int8(0); i < r.NumParents && !d.IsEnd(); i++ {
		r.ParentStbFNames = append(r.ParentStbFNames, d.CStrTo(tableFNameCap))
	}
	return d.Err()
}

// maxVSTParents is TSDB_MAX_VST_PARENTS (include/util/tdef.h), the width of the parent arrays the server
// fills in. A larger count cannot have come from a writer that respects its own struct.
const maxVSTParents = 10
