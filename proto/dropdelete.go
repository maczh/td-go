// SPDX-License-Identifier: AGPL-3.0-or-later
// The drop and delete metadata records. Both are small, and both are read for one thing: the names the
// renderer prints. A dropped super table contributes a single table name, a dropped table batch a list of
// them, and a delete an SQL statement rebuilt from the range the vnode applied -- which is why the delete
// decoder has to keep the timestamp column name and both bounds rather than just the row count.
//
// One framing detail separates the delete record from every other message in this file: SDeleteRes has no
// scope of its own. tEncodeDeleteRes writes a flat field list with no tStartEncode, so tDecodeDeleteRes
// reads fields straight off the buffer, and the only way to find the tail it grew in 3.4 is to run out of
// bytes (tmsg.c:23662-23698).

package proto

import (
	"encoding/binary"
	"fmt"

	"github.com/maczh/td-go/v2/wire"
)

// DropStbReq is SVDropStbReq (tmsg.c:22271-22290). The renderer prints the name and nothing else, but the
// suid gates where the name ends, so the whole record is walked.
type DropStbReq struct {
	// Name goes through the non-empty, self-terminating check that the apply path needs for its strlen call
	// (tmsg.c:22277-22280), which is stricter than the plain string read elsewhere in this file.
	Name string
	SUID int64
}

// DecodeDropStbReq reads the body of a TDMT_VND_DROP_STB metadata record, SMsgHead excluded.
func DecodeDropStbReq(body []byte) (*DropStbReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	name, err := decodeNameCStr(d, 0)
	if err != nil {
		return nil, fmt.Errorf("proto: drop stable: %w", err)
	}
	r := &DropStbReq{Name: name, SUID: d.I64()}
	if !d.IsEnd() {
		d.U64() // txnId, which the metadata JSON does not print
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: drop stable: %w", err)
	}
	return r, nil
}

// DropTbBatchReq is SVDropTbBatchReq (tmsg.c:22219-22232): a count and that many nested drop-table scopes.
// The renderer walks it with `iReq < req.nReqs` over the array C allocated, so a record that decodes must
// have exactly nReqs names -- which is what DecodeDropTbBatchReq guarantees by returning an error otherwise.
type DropTbBatchReq struct {
	Names []string
}

// DecodeDropTbBatchReq reads the body of a TDMT_VND_DROP_TABLE metadata record, which is what a delete of
// several tables travels as.
func DecodeDropTbBatchReq(body []byte) (*DropTbBatchReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	n := d.I32v()
	if d.Err() != nil {
		return nil, fmt.Errorf("proto: drop table: %w", d.Err())
	}
	// Each request is a scope with a name in it, so six bytes is the floor: four of scope, one of name
	// length, one of terminator.
	if n < 0 || int(n) > d.Remaining()/6 {
		return nil, fmt.Errorf("%w: %d drop requests in %d bytes", ErrBadDDL, n, d.Remaining())
	}
	r := &DropTbBatchReq{}
	if n > 0 {
		r.Names = make([]string, 0, n)
	}
	for i := int32(0); i < n; i++ {
		name, err := decodeDropTbReq(d)
		if err != nil {
			return nil, fmt.Errorf("proto: drop table %d: %w", i, err)
		}
		r.Names = append(r.Names, name)
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: drop table: %w", err)
	}
	return r, nil
}

// decodeDropTbReq reads one SVDropTbReq (tmsg.c:22165-22188) and hands back the only field the renderer
// uses. suid, uid and the ignore flag are walked for their bytes and dropped.
func decodeDropTbReq(d *wire.Decoder) (string, error) {
	d.Start()
	name, err := decodeNameCStr(d, 0)
	if err != nil {
		return "", err
	}
	d.U64() // suid
	d.I64() // uid
	d.I8()  // igNotExists
	if !d.IsEnd() {
		d.I8() // isVirtual
	}
	if !d.IsEnd() {
		d.I64() // txnId
	}
	d.End()
	if err := d.Err(); err != nil {
		return "", err
	}
	return name, nil
}

// DeleteRes is SDeleteRes (tmsg.h:7979-8000) as a vnode reports it. The renderer turns it into an SQL
// statement quoting the table's full name and its timestamp column around the two bounds, so those four
// values are the point of the record; the affected-row count and the security flags travel with them and
// are not printed.
type DeleteRes struct {
	SUID         uint64
	AffectedRows int64
	CTimeMs      int64
	Source       int8
	// TableFName is named for a full name but stored in a TSDB_TABLE_NAME_LEN array, and the encoder is
	// symmetric -- 193 bytes of capacity, not 271 (tmsg.h:7984).
	TableFName string
	TsColName  string
	SKey       int64
	EKey       int64

	SecureDelete int8
}

// DecodeDeleteRes reads the body of a TDMT_VND_DELETE metadata record. There is no scope around these
// fields, so this decoder starts where every other one in the package starts after Start().
func DecodeDeleteRes(body []byte) (*DeleteRes, error) {
	d := wire.NewDecoder(body)
	r := &DeleteRes{SUID: d.U64()}
	nUid := d.I32v()
	if d.Err() != nil {
		return nil, fmt.Errorf("proto: delete: %w", d.Err())
	}
	// C reads the uid list into a NULL array -- the struct is zero-initialized and tDecodeDeleteRes only
	// pushes when uidList was allocated by the caller -- so the values are consumed and dropped here too.
	// Without the bound, a corrupt count would spin eight bytes at a time through a two billion iteration
	// loop before the read finally failed.
	if nUid < 0 || int(nUid) > d.Remaining()/8 {
		return nil, fmt.Errorf("%w: %d uids in %d bytes", ErrBadDDL, nUid, d.Remaining())
	}
	for i := int32(0); i < nUid; i++ {
		d.U64()
		if d.Err() != nil {
			return nil, fmt.Errorf("proto: delete: uid %d: %w", i, d.Err())
		}
	}
	r.SKey = d.I64()
	r.EKey = d.I64()
	r.AffectedRows = d.I64v()
	// Both names go into fixed arrays, so a too-long value is either cut at a terminator inside the
	// destination or refused -- tDecodeCStrToN's rule, not the plain read.
	r.TableFName = d.CStrTo(tableNameCap)
	r.TsColName = d.CStrTo(colNameCap)
	if d.Err() != nil {
		return nil, fmt.Errorf("proto: delete: %w", d.Err())
	}
	if !d.IsEnd() {
		r.CTimeMs = d.I64()
	}
	if !d.IsEnd() {
		r.Source = d.I8()
	}
	if !d.IsEnd() {
		r.SecureDelete = d.I8()
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: delete: %w", err)
	}
	return r, nil
}

// DeleteReq is the client-side SVDeleteReq, including the vnode execution
// plan. DeleteRes below is the distinct WAL record created by the vnode.
type DeleteReq struct {
	VGroupID                       int32
	SID, QueryID, TaskID, ClientID uint64
	SQL                            string
	Plan                           []byte
}

// Encode serializes the vnode delete request for the selected server version.
func (r DeleteReq) Encode(atLeast34 bool) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.U64(r.SID)
	e.U64(r.QueryID)
	e.U64(r.TaskID)
	e.U32(uint32(len(r.SQL)))
	e.CStr(r.SQL)
	e.Binary(r.Plan)
	e.I8(0) // source
	e.U64(r.ClientID)
	if atLeast34 {
		e.I8(0) // secureDelete
	}
	e.End()
	body := binary.BigEndian.AppendUint32(nil, uint32(8+len(e.Bytes())))
	body = binary.BigEndian.AppendUint32(body, uint32(r.VGroupID))
	return append(body, e.Bytes()...)
}

// DecodeDeleteRsp reads the affected-row count reported by the vnode.
func DecodeDeleteRsp(body []byte) (int64, error) {
	d := wire.NewDecoder(body)
	d.Start()
	affected := d.I64()
	d.End()
	return affected, d.Err()
}
