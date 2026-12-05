package proto

import (
	"encoding/binary"
	"fmt"
)

// LegacyQueryRsp is TDengine 2.x's SQueryTableRsp.
type LegacyQueryRsp struct {
	Extend  int8
	Code    int32
	QHandle uint64
}

const LegacyQueryRspLen = 1 + 4 + 8

// DecodeLegacyQueryRsp parses the query handle returned by a 2.x vnode.
func DecodeLegacyQueryRsp(b []byte) (LegacyQueryRsp, error) {
	if len(b) < LegacyQueryRspLen {
		return LegacyQueryRsp{}, fmt.Errorf("proto: legacy query response has %d bytes, want %d", len(b), LegacyQueryRspLen)
	}
	return LegacyQueryRsp{Extend: int8(b[0]), Code: int32(binary.BigEndian.Uint32(b[1:])), QHandle: binary.BigEndian.Uint64(b[5:])}, nil
}
