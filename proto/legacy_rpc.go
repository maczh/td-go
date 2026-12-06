package proto

import (
	"encoding/binary"
	"fmt"
)

// LegacyRPCHeader is TDengine 2.x's packed SRpcHead. Unlike the 3.x transport
// header, all scalar fields except the two flag bytes are network byte order.
// MsgLen includes LegacyRPCHeaderLen and the body.
type LegacyRPCHeader struct {
	Version  uint8
	Comp     uint8
	ResFlag  uint8
	SPI      uint8
	Encrypt  uint8
	TranID   uint16
	LinkUID  uint32
	AHandle  uint64
	SourceID uint32
	DestID   uint32
	DestIP   uint32
	User     [24]byte
	Port     uint16
	MsgType  uint8
	MsgLen   int32
	MsgVer   uint32
	Code     int32
}

// LegacyRPCHeaderLen is sizeof(SRpcHead) in TDengine 2.x with packed layout.
const LegacyRPCHeaderLen = 68

// EncodeLegacyRPCHeader serializes a 2.x SRpcHead without a body.
func EncodeLegacyRPCHeader(h LegacyRPCHeader) []byte {
	b := make([]byte, LegacyRPCHeaderLen)
	b[0] = h.Version&0x0f | (h.Comp&0x0f)<<4
	// TD2.6 rpcHead.h declares the packed bitfields as resflag:2, spi:3,
	// encrypt:3, and GCC allocates packed bitfields from the low bit, so SPI
	// sits at bits 2-4. Writing it at bit 0 makes the server read spi=0 and
	// answer TSDB_CODE_RPC_AUTH_REQUIRED.
	b[1] = h.ResFlag&0x03 | (h.SPI&0x07)<<2 | (h.Encrypt&0x07)<<5
	// The legacy client writes transaction/link/handle fields in host order; the
	// RPC layer only converts the explicitly network-order fields below.
	binary.LittleEndian.PutUint16(b[2:], h.TranID)
	binary.LittleEndian.PutUint32(b[4:], h.LinkUID)
	binary.LittleEndian.PutUint64(b[8:], h.AHandle)
	binary.BigEndian.PutUint32(b[16:], h.SourceID)
	binary.BigEndian.PutUint32(b[20:], h.DestID)
	binary.BigEndian.PutUint32(b[24:], h.DestIP)
	copy(b[28:52], h.User[:])
	binary.BigEndian.PutUint16(b[52:], h.Port)
	// SRpcHead has a one-byte reserved `empty` field after port (rpcHead.h).
	// Keeping it explicit is essential: all fields after port shift by one byte.
	b[54] = 0
	b[55] = h.MsgType
	binary.BigEndian.PutUint32(b[56:], uint32(h.MsgLen))
	binary.BigEndian.PutUint32(b[60:], h.MsgVer)
	binary.BigEndian.PutUint32(b[64:], uint32(h.Code))
	return b
}

// DecodeLegacyRPCHeader parses one packed 2.x SRpcHead.
func DecodeLegacyRPCHeader(b []byte) (LegacyRPCHeader, error) {
	if len(b) < LegacyRPCHeaderLen {
		return LegacyRPCHeader{}, fmt.Errorf("proto: legacy rpc header has %d bytes, want %d", len(b), LegacyRPCHeaderLen)
	}
	var h LegacyRPCHeader
	h.Version, h.Comp = b[0]&0x0f, b[0]>>4
	h.ResFlag, h.SPI, h.Encrypt = b[1]&0x03, (b[1]>>2)&0x07, b[1]>>5
	h.TranID = binary.LittleEndian.Uint16(b[2:])
	h.LinkUID = binary.LittleEndian.Uint32(b[4:])
	h.AHandle = binary.LittleEndian.Uint64(b[8:])
	h.SourceID = binary.BigEndian.Uint32(b[16:])
	h.DestID = binary.BigEndian.Uint32(b[20:])
	h.DestIP = binary.BigEndian.Uint32(b[24:])
	copy(h.User[:], b[28:52])
	h.Port = binary.BigEndian.Uint16(b[52:])
	h.MsgType = b[55]
	h.MsgLen = int32(binary.BigEndian.Uint32(b[56:]))
	h.MsgVer = binary.BigEndian.Uint32(b[60:])
	h.Code = int32(binary.BigEndian.Uint32(b[64:]))
	return h, nil
}
