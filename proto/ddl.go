// SPDX-License-Identifier: AGPL-3.0-or-later
// Structured DDL translated from tmsg.c's SMCreateStbReq and SVDropTbBatchReq.
package proto

import (
	"fmt"
	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
	"strings"
)

// Field describes a DDL field. Bytes is storage width (including a variable
// value's length prefix); Compression is the server's packed codec setting.
type Field struct {
	Name        string
	Type        types.Type
	Bytes       int32
	Compression uint32
}
type CreateStableReq struct {
	Name          string
	Columns, Tags []Field
	IfNotExists   bool
}

func (r CreateStableReq) Encode() ([]byte, error) {
	if r.Name == "" || len(r.Name) > 270 || strings.ContainsRune(r.Name, 0) || len(r.Columns) < 2 || len(r.Tags) == 0 || len(r.Tags) > 128 || len(r.Columns)+len(r.Tags) > 4096 || r.Columns[0].Type != types.Timestamp {
		return nil, fmt.Errorf("proto: invalid stable definition")
	}
	seen := make(map[string]bool)
	for _, fields := range [][]Field{r.Columns, r.Tags} {
		for _, f := range fields {
			key := strings.ToLower(f.Name)
			if key == "" || len(f.Name) > 64 || strings.ContainsRune(f.Name, 0) || seen[key] || !f.Type.Valid() || f.Type == types.Null || f.Bytes <= 0 {
				return nil, fmt.Errorf("proto: invalid field %q", f.Name)
			}
			if w := f.Type.Size(); w > 0 && int32(w) != f.Bytes {
				return nil, fmt.Errorf("proto: invalid width for %s", f.Name)
			}
			seen[key] = true
		}
	}
	e := wire.NewEncoder()
	e.Start()
	e.CStr(r.Name)
	e.I8(boolByte(r.IfNotExists))
	e.I8(0)
	for i := 0; i < 6; i++ {
		e.I8(0)
	}
	for i := 0; i < 5; i++ {
		e.I64(0)
	} // suid, delays, watermarks
	e.I32(0)
	e.I32(1)
	e.I32(1)
	e.I32(int32(len(r.Columns)))
	e.I32(int32(len(r.Tags)))
	e.I32(0)
	e.I32(-1)
	e.I32(0)
	e.I32(0)
	for _, f := range r.Columns {
		e.I8(int8(f.Type))
		e.I8(0)
		e.I32(f.Bytes)
		e.CStr(f.Name)
		e.U32(f.Compression)
		e.I32(0)
	}
	for _, f := range r.Tags {
		e.I8(int8(f.Type))
		e.I8(0)
		e.I32(f.Bytes)
		e.CStr(f.Name)
	}
	e.I64(0)
	e.I64(0)
	e.I64(0)
	e.I32(0)
	e.I8(0) // delete marks, keep, SQL length, virtual
	e.End()
	return e.Bytes(), nil
}

func EncodeCreateTagIndex(db, stable, column, index string) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(db)
	e.CStr(stable)
	e.CStr(column)
	e.CStr(index)
	e.I8(0)
	e.End()
	return e.Bytes()
}
func EncodeDropStable(name string, ignore bool) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(name)
	e.I8(boolByte(ignore))
	e.I8(0)
	for i := 0; i < 6; i++ {
		e.I8(0)
	}
	e.I64(0)
	e.I32(0)
	e.End()
	return e.Bytes()
}

// EncodeDropTable frames the one-request SVDropTbBatchReq that a single-table drop sends straight to the
// vnode that owns the table.
//
// Both trailing fields have to be written even though the vnode ignores them: 3.3.6.0's
// vnodePreProcessDropTbMsg decodes the request, fills the uid from the local meta, and re-encodes the batch
// over the original body without touching contLen (vnodeSvr.c:548-552), so a request that is short of the
// bytes the encoder writes leaves the WAL record -- and therefore the TMQ metadata record a consumer reads --
// truncated by exactly the difference. 3.4.4.2 repaired that with a scratch buffer and vnodeRefillMsgBody,
// which is why the tail is what the generation's own encoder ends with rather than always.
func EncodeDropTable(vg int32, name string, uid, suid int64, ignore, withTxn bool) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(1)
	e.Start()
	e.CStr(name)
	e.U64(uint64(suid))
	e.I64(uid)
	e.I8(boolByte(ignore))
	// isVirtual: the mnode leaves it zero on the drop path, and no consumer of this record is a vnode.
	e.I8(0)
	if withTxn {
		e.I64(0) // txnId, which only a transaction written by the mnode carries
	}
	e.End()
	e.End()
	return msgHeadFrame(e.Bytes(), vg)
}
func DecodeDropTableRsp(b []byte) error {
	d := wire.NewDecoder(b)
	d.Start()
	n := d.I32v()
	if n != 1 {
		return fmt.Errorf("proto: expected one drop answer, got %d", n)
	}
	d.Start()
	code := d.I32()
	d.End()
	d.End()
	if err := d.Err(); err != nil {
		return err
	}
	if code != 0 {
		return errs.FromWire(uint32(code))
	}
	return nil
}
