package proto

import (
	"encoding/binary"
	"fmt"

	"github.com/maczh/td-go/v2/wire"
)

// SystemRetrieveReq is the SRetrieveTableReq sent to the mnode for a
// system-table result page.
type SystemRetrieveReq struct {
	Handle                uint64
	Database, Table, User string
}

func (r SystemRetrieveReq) Encode() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.U64(r.Handle)
	e.CStr(r.Database)
	e.CStr(r.Table)
	e.CStr("") // filterTb is used by ins_columns.
	e.CStr(r.User)
	e.I64(-1) // no compact id
	e.I8(0)   // withFull
	e.End()
	return e.Bytes()
}

// SystemRetrieveRsp is SRetrieveMetaTableRsp with its standalone result
// block. The prefixed schema describes the block's columns by id.
type SystemRetrieveRsp struct {
	Handle    uint64
	Completed bool
	Block     []byte
}

func DecodeSystemRetrieveRsp(body []byte) (SystemRetrieveRsp, error) {
	const header = 31
	const schemaWidth = 7
	if len(body) < header {
		return SystemRetrieveRsp{}, ErrBadRetrieveRsp
	}
	rsp := SystemRetrieveRsp{Handle: binary.BigEndian.Uint64(body), Completed: body[16] != 0}
	rows := binary.BigEndian.Uint32(body[23:])
	if rows == 0 {
		return rsp, nil
	}
	if body[18] != 0 || len(body) < header+4 {
		return SystemRetrieveRsp{}, fmt.Errorf("%w: system-table schema is missing or compressed", ErrBadRetrieveRsp)
	}
	cols := uint64(binary.BigEndian.Uint32(body[header:]))
	start := header + 4 + cols*schemaWidth
	if cols == 0 || start+16 > uint64(len(body)) {
		return SystemRetrieveRsp{}, fmt.Errorf("%w: system-table block is truncated", ErrBadRetrieveRsp)
	}
	block := body[start:]
	length := binary.LittleEndian.Uint32(block[4:8])
	if length < 28 || uint64(length) > uint64(len(block)) ||
		binary.LittleEndian.Uint32(block[8:12]) != rows || uint64(binary.LittleEndian.Uint32(block[12:16])) != cols {
		return SystemRetrieveRsp{}, fmt.Errorf("%w: system-table block does not match its dimensions", ErrBadRetrieveRsp)
	}
	rsp.Block = block[:length]
	return rsp, nil
}
