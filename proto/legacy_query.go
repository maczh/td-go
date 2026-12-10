package proto

import (
	"encoding/binary"
	"fmt"
)

// LegacyRetrieveReq is the fixed portion of TDengine 2.x SRetrieveTableMsg.
// The embedded SMsgHead is network-order and precedes the query handle.
type LegacyRetrieveReq struct {
	ContLen uint32
	VGroup  uint32
	Extend  int8
	QHandle uint64
	Free    uint16
}

const LegacyRetrieveReqLen = 8 + 1 + 8 + 2

// EncodeLegacyRetrieveReq serializes an old fetch request.
func EncodeLegacyRetrieveReq(r LegacyRetrieveReq) []byte {
	b := make([]byte, LegacyRetrieveReqLen)
	binary.BigEndian.PutUint32(b[0:], r.ContLen)
	binary.BigEndian.PutUint32(b[4:], r.VGroup)
	b[8] = byte(r.Extend)
	binary.BigEndian.PutUint64(b[9:], r.QHandle)
	binary.BigEndian.PutUint16(b[17:], r.Free)
	return b
}

// DecodeLegacyRetrieveReq parses an old fetch request.
func DecodeLegacyRetrieveReq(b []byte) (LegacyRetrieveReq, error) {
	if len(b) < LegacyRetrieveReqLen {
		return LegacyRetrieveReq{}, fmt.Errorf("proto: legacy retrieve request has %d bytes, want %d", len(b), LegacyRetrieveReqLen)
	}
	return LegacyRetrieveReq{ContLen: binary.BigEndian.Uint32(b), VGroup: binary.BigEndian.Uint32(b[4:]), Extend: int8(b[8]), QHandle: binary.BigEndian.Uint64(b[9:]), Free: binary.BigEndian.Uint16(b[17:])}, nil
}

// LegacyRetrieveRsp is the fixed prefix of TDengine 2.x SRetrieveTableRsp.
// Data contains the raw row/block payload following the prefix.
type LegacyRetrieveRsp struct {
	Extend     int8
	Rows       int32
	Completed  int8
	Precision  int16
	Offset     int64
	Useconds   int64
	Compressed int8
	CompLen    int32
	Data       []byte
}

const LegacyRetrieveRspLen = 1 + 4 + 1 + 2 + 8 + 8 + 1 + 4

// DecodeLegacyRetrieveRsp parses a retrieve response and retains its data body.
func DecodeLegacyRetrieveRsp(b []byte) (LegacyRetrieveRsp, error) {
	if len(b) < LegacyRetrieveRspLen {
		return LegacyRetrieveRsp{}, fmt.Errorf("proto: legacy retrieve response has %d bytes, want %d", len(b), LegacyRetrieveRspLen)
	}
	r := LegacyRetrieveRsp{Extend: int8(b[0]), Rows: int32(binary.BigEndian.Uint32(b[1:])), Completed: int8(b[5]), Precision: int16(binary.BigEndian.Uint16(b[6:])), Offset: int64(binary.BigEndian.Uint64(b[8:])), Useconds: int64(binary.BigEndian.Uint64(b[16:])), Compressed: int8(b[24]), CompLen: int32(binary.BigEndian.Uint32(b[25:]))}
	// For compressed responses compLen excludes the per-column size table,
	// which follows the compressed column bodies in data[] (tscServer.c).
	if r.CompLen < 0 || int64(r.CompLen) > int64(len(b)-LegacyRetrieveRspLen) {
		return LegacyRetrieveRsp{}, fmt.Errorf("proto: legacy retrieve compressed length %d exceeds data %d", r.CompLen, len(b)-LegacyRetrieveRspLen)
	}
	r.Data = append([]byte(nil), b[LegacyRetrieveRspLen:]...)
	return r, nil
}
