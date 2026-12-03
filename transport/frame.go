// Package transport speaks TDengine's native TCP framing (STransMsgHead) and
// multiplexes requests over one pipelined connection.
//
// Ported from TDengine source/libs/transport (AGPLv3): inc/transComm.h defines
// the header layout, src/transComm.c the CRC seal and the comp==1 envelope, and
// src/transCli.c the seq pairing plus the first-frame user-info field.
//
// Endpoints and the policy that sweeps them (topology.go, dial.go) live here too, because both are
// facts about reaching a server rather than about how many sessions a caller keeps: the pool that
// counts sockets sits above, in td and database/sql.
package transport

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// HeaderLen is sizeof(STransMsgHead) under PACK_PUSH_MIN.
	HeaderLen = 62

	// PacketLimit is TRANS_PACKET_LIMIT (1024*1024*512).
	PacketLimit = 1 << 29
	// MsgLimit is TRANS_MSG_LIMIT: the largest content length the protocol accepts.
	MsgLimit = PacketLimit - HeaderLen
)

// Frame versions carried in Header.Version (TRANS_VER in each release).
const (
	// Version33 is the framing used by TDengine up to 3.3.x.
	Version33 = 2
	// Version34 is the framing used by TDengine 3.4.x.
	Version34 = 3
)

// magicV2 is TRANS_MAGIC_NUM, the fixed tag 3.3 writes to head.magicNum.
const magicV2 = 0x5f375a86

// Header field offsets, straight from STransMsgHead.
const (
	offBits0   = 0 // version:4 comp:2 noResp:2
	offBits1   = 1 // withUserInfo:2 isToken:2 spi:2 hasEpSet:2
	offStamp   = 2
	offCompat  = 10
	offMagic   = 14
	offTrace   = 18
	offQID     = 34
	offCode    = 42
	offMsgType = 46
	offMsgLen  = 50
	offSeqNum  = 54
)

var (
	ErrShortHeader = errors.New("transport: frame header truncated")
	ErrBadVersion  = errors.New("transport: unsupported frame version")
	ErrBadMsgLen   = errors.New("transport: frame length out of range")
	ErrBadMagic    = errors.New("transport: header magic mismatch")
	ErrBadChecksum = errors.New("transport: frame crc mismatch")
	ErrWrongType   = errors.New("transport: response msgType does not match request")
	ErrClosed      = errors.New("transport: connection closed")
	// ErrBadUserInfo reports a response that carries a user field, which only
	// happens when the peer thinks this connection was never identified.
	ErrBadUserInfo = errors.New("transport: response carries a user field")
)

// TraceID is STraceId: two int64s copied to the wire as-is, little endian.
type TraceID [16]byte

// Header is a decoded STransMsgHead.
//
// Byte order is mixed on purpose: every integer is big endian (the C code calls
// htonl on a little-endian host) except msgType, which is written raw, and
// traceId, which is a plain byte copy.
type Header struct {
	Version      uint8
	Compressed   bool // comp: 1 means STransCompMsg wraps the content
	NoResp       bool
	WithUserInfo bool // requests only: 24/128 user bytes follow the header
	IsToken      bool // WithUserInfo carries an identifier, not a user name
	SPI          uint8
	HasEpSet     bool // content starts with a serialized SEpSet

	Timestamp int64
	CompatVer int32
	Magic     uint32
	TraceID   TraceID
	QID       int64
	Code      uint32
	MsgType   uint32
	MsgLen    int32 // total frame length, header included
	Seq       int64
}

// Encode appends the 62 header bytes to dst. Magic is left at zero; seal it
// with Seal.Fill once the whole frame is assembled.
func (h Header) Encode(dst []byte) []byte {
	n := len(dst)
	dst = append(dst, make([]byte, HeaderLen)...)
	b := dst[n:]

	var b0 = h.Version & 0x0f
	if h.Compressed {
		b0 |= 1 << 4
	}
	if h.NoResp {
		b0 |= 1 << 6
	}
	var b1 = (h.SPI & 0x03) << 4
	if h.WithUserInfo {
		b1 |= 1 << 0
	}
	if h.IsToken {
		b1 |= 1 << 2
	}
	if h.HasEpSet {
		b1 |= 1 << 6
	}
	b[offBits0] = b0
	b[offBits1] = b1

	binary.BigEndian.PutUint64(b[offStamp:], uint64(h.Timestamp))
	binary.BigEndian.PutUint32(b[offCompat:], uint32(h.CompatVer))
	binary.BigEndian.PutUint32(b[offMagic:], h.Magic)
	copy(b[offTrace:offTrace+16], h.TraceID[:])
	binary.BigEndian.PutUint64(b[offQID:], uint64(h.QID))
	binary.BigEndian.PutUint32(b[offCode:], h.Code)
	binary.LittleEndian.PutUint32(b[offMsgType:], h.MsgType)
	binary.BigEndian.PutUint32(b[offMsgLen:], uint32(h.MsgLen))
	binary.BigEndian.PutUint64(b[offSeqNum:], uint64(h.Seq))
	return b
}

// DecodeHeader parses exactly HeaderLen bytes and rejects a frame length that
// the C peer would drop (transReadComplete marks msgLen >= TRANS_MSG_LIMIT
// invalid, and a length below the header cannot describe a message at all).
func DecodeHeader(b []byte) (Header, error) {
	var h Header
	if len(b) < HeaderLen {
		return h, ErrShortHeader
	}
	h.Version = b[offBits0] & 0x0f
	h.Compressed = b[offBits0]&(1<<4) != 0
	h.NoResp = b[offBits0]&(1<<6) != 0
	h.WithUserInfo = b[offBits1]&(1<<0) != 0
	h.IsToken = b[offBits1]&(1<<2) != 0
	h.SPI = (b[offBits1] >> 4) & 0x03
	h.HasEpSet = b[offBits1]&(1<<6) != 0

	if h.Version != Version33 && h.Version != Version34 {
		return h, fmt.Errorf("%w: %d", ErrBadVersion, h.Version)
	}

	h.Timestamp = int64(binary.BigEndian.Uint64(b[offStamp:]))
	h.CompatVer = int32(binary.BigEndian.Uint32(b[offCompat:]))
	h.Magic = binary.BigEndian.Uint32(b[offMagic:])
	copy(h.TraceID[:], b[offTrace:offTrace+16])
	h.QID = int64(binary.BigEndian.Uint64(b[offQID:]))
	h.Code = binary.BigEndian.Uint32(b[offCode:])
	h.MsgType = binary.LittleEndian.Uint32(b[offMsgType:])
	h.MsgLen = int32(binary.BigEndian.Uint32(b[offMsgLen:]))
	h.Seq = int64(binary.BigEndian.Uint64(b[offSeqNum:]))

	// transReadComplete marks a frame invalid when msgLen >= TRANS_MSG_LIMIT, so
	// a length at that value is dropped rather than read, and a negative or
	// sub-header length cannot describe a message at all.
	if h.MsgLen < HeaderLen || int64(h.MsgLen) >= MsgLimit {
		return h, fmt.Errorf("%w: %d", ErrBadMsgLen, h.MsgLen)
	}
	return h, nil
}

// Seal picks the framing generation and how head.magicNum is filled. It is
// protocol gate 1: TDengine <= 3.3 tags frames with a constant and computes no
// checksum, 3.4 defaults to a CRC32C over the whole frame.
type Seal uint8

const (
	// SealMagicV2 is version 2 with magicNum = 0x5f375a86 and no CRC.
	SealMagicV2 Seal = iota
	// SealCRC is version 3 with magicNum = crc32c(frame), the 3.4 default.
	SealCRC
	// SealNoCRC is version 3 with magicNum = 0, for a server built with
	// rpcCrcEnable=off (transDoCrc skips both directions when disabled).
	SealNoCRC
)

// Version is the header version number this seal implies.
func (s Seal) Version() uint8 {
	if s == SealMagicV2 {
		return Version33
	}
	return Version34
}

// SealFor is the inverse of Seal.Version: given the version a peer put in a header
// it returns the seal that peer's frames are sealed with. A server has to accept
// whatever generation the client is on rather than pick one up front, and reading
// head.version is exactly what transComm.c's transReadComplete does before it
// decides a frame is valid.
//
// crc-off is not distinguishable from the wire: such a peer writes magicNum = 0 and
// any checksum is possible for the other fields, so a caller that knows its own
// rpcCrcEnable setting should use SealNoCRC instead of trusting this.
func SealFor(version uint8) (Seal, error) {
	switch version {
	case Version33:
		return SealMagicV2, nil
	case Version34:
		return SealCRC, nil
	default:
		return SealMagicV2, fmt.Errorf("%w: %d", ErrBadVersion, version)
	}
}

func (s Seal) String() string {
	switch s {
	case SealMagicV2:
		return "v2+magic"
	case SealNoCRC:
		return "v3+no-crc"
	default:
		return "v3+crc"
	}
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// zero4 stands in for magicNum while a frame is hashed: transDoCrc clears the
// field before computing, and four zero bytes change the CRC state, so the
// ranges around it have to be chained through them rather than skipped.
var zero4 = [4]byte{}

// checksum is taosCalcChecksum over frame with head.magicNum treated as zero,
// without writing to the buffer.
func checksum(frame []byte) uint32 {
	sum := crc32.Update(0, crcTable, frame[:offMagic])
	sum = crc32.Update(sum, crcTable, zero4[:])
	return crc32.Update(sum, crcTable, frame[offMagic+4:])
}

// Fill writes head.magicNum over a complete frame (len(frame) == Header.MsgLen).
func (s Seal) Fill(frame []byte) {
	switch s {
	case SealMagicV2:
		binary.BigEndian.PutUint32(frame[offMagic:], magicV2)
	case SealCRC:
		binary.BigEndian.PutUint32(frame[offMagic:], checksum(frame))
	case SealNoCRC:
		binary.BigEndian.PutUint32(frame[offMagic:], 0)
	}
}

// Verify checks a complete frame. A peer with CRC disabled sends magicNum = 0
// and the C receiver skips the comparison, so SealNoCRC accepts anything.
func (s Seal) Verify(frame []byte) error {
	switch s {
	case SealMagicV2:
		if got := binary.BigEndian.Uint32(frame[offMagic:]); got != magicV2 {
			return fmt.Errorf("%w: %#08x", ErrBadMagic, got)
		}
	case SealCRC:
		want := binary.BigEndian.Uint32(frame[offMagic:])
		if got := checksum(frame); got != want {
			return fmt.Errorf("%w: computed %#08x, header %#08x", ErrBadChecksum, got, want)
		}
	}
	return nil
}
