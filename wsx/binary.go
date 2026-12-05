package wsx

import (
	"encoding/binary"
	"fmt"
)

// Binary message types, i.e. the "message type" field of a binary frame. The
// numbers are taosadapter's own (driver-go ws/unified/proto/actions.go), not
// TDengine's msgtype values.
const (
	msgFetchRawBlock uint64 = 7
	msgBinaryQuery   uint64 = 6

	// protoVersion is the protocol version field both builders write and the
	// parser requires. Adapter and client negotiate nothing else.
	protoVersion uint16 = 1
)

// Request layout, little endian, with no marker field:
//
//	[0:8]   req id
//	[8:16]  argument: 0 for a query, the result handle for a fetch
//	[16:24] message type
//	[24:26] protocol version
//	[26:30] payload length (query only)
//	[30:..] payload
const (
	reqArgOffset  = 8
	reqTypeOffset = 16
	reqVerOffset  = 24

	// reqHeadLen is the header every request carries, and reqQueryHeadLen the same
	// header plus the payload length a query writes. They differ because a fetch names
	// its argument in the header and sends nothing after it.
	reqHeadLen       = 26
	reqPayloadLenOff = 26
	reqQueryHeadLen  = 30
)

// Response layout, little endian. The adapter prefixes a marker so a reader can
// tell this generation apart from the one where the req id sits at [8:16]:
//
//	[0:8]    marker, all ones
//	[8:16]   message type
//	[16:18]  protocol version
//	[18:26]  timing, microseconds the server spent
//	[26:34]  req id
//	[34:38]  code, 16 bits of a TDengine code or 65535
//	[38:42]  message length
//	[..]     message
//	[..+8]   result handle
//	[..+1]   completed flag
//	[..+4]   block length
//	[..]     the raw block
//
// Both offsets and the eight byte field between the message and the completed
// flag were measured against taosadapter 3.3.6.0 and 3.4.4.2; the handle is the
// result id the request named, and driver-go skips the same eight bytes without
// reading them.
const (
	respMarkerLen = 8 // width of the marker field, at offset 0
	respType      = 8
	respVersion   = 16
	respTiming    = 18
	respReqID     = 26
	respCode      = 34
	respMsgLen    = 38
	respMsgStart  = 42
	respMinTail   = 9  // the eight byte handle plus the completed flag
	respFixedTail = 13 // handle, completed, block length
	// respMinLen is the smallest frame the layout can describe: header, no
	// message, handle, completed flag.
	respMinLen = respMsgStart + respMinTail
)

// extendedMarker is the value that says a response carries the header above.
const extendedMarker = ^uint64(0)

// binaryQueryRequest appends a binary_query frame for sql to dst.
func binaryQueryRequest(dst []byte, reqID uint64, sql string) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, reqQueryHeadLen+len(sql))...)
	b := dst[start:]
	binary.LittleEndian.PutUint64(b[0:], reqID)
	binary.LittleEndian.PutUint64(b[reqArgOffset:], 0)
	binary.LittleEndian.PutUint64(b[reqTypeOffset:], msgBinaryQuery)
	binary.LittleEndian.PutUint16(b[reqVerOffset:], protoVersion)
	binary.LittleEndian.PutUint32(b[reqPayloadLenOff:], uint32(len(sql)))
	copy(b[reqQueryHeadLen:], sql)
	return dst
}

// fetchRawBlockRequest appends a fetch_raw_block frame for one result handle.
func fetchRawBlockRequest(dst []byte, reqID, resultID uint64) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, reqHeadLen)...)
	b := dst[start:]
	binary.LittleEndian.PutUint64(b[0:], reqID)
	binary.LittleEndian.PutUint64(b[reqArgOffset:], resultID)
	binary.LittleEndian.PutUint64(b[reqTypeOffset:], msgFetchRawBlock)
	binary.LittleEndian.PutUint16(b[reqVerOffset:], protoVersion)
	return dst
}

// binaryResp is one decoded binary response frame. Block aliases the receive
// buffer, so a caller that keeps it past the next read must copy.
type binaryResp struct {
	MsgType   uint64
	Version   uint16
	Timing    uint64
	ReqID     uint64
	Code      uint32
	Msg       string
	ID        uint64
	Completed bool
	Block     []byte
}

// reqIDOfBinary finds the request a binary frame answers, which is all the router
// needs before it decides whether anybody is still waiting.
//
// A frame without the marker is the older layout, where the req id sits at
// [8:16]. Neither adapter generation measured here sends one, but routing it
// costs two lines and failing to route it would look like a lost response.
func reqIDOfBinary(b []byte) (uint64, bool) {
	if len(b) >= respReqID+8 && binary.LittleEndian.Uint64(b[0:respMarkerLen]) == extendedMarker {
		return binary.LittleEndian.Uint64(b[respReqID:]), true
	}
	if len(b) >= reqTypeOffset {
		return binary.LittleEndian.Uint64(b[reqArgOffset:]), true
	}
	return 0, false
}

// decodeBinaryResp parses a fetch_raw_block response.
//
// Only the marker form is understood: the tail offsets of the older layout have
// not been observed, and guessing where the completed flag sits in a block stream
// would mean reading a truncated block as a whole one.
func decodeBinaryResp(b []byte, wantType uint64) (*binaryResp, error) {
	if len(b) < respMinLen {
		return nil, fmt.Errorf("%w: %d bytes, need at least %d", ErrShortBinaryFrame, len(b), respMinLen)
	}
	if binary.LittleEndian.Uint64(b[0:respMarkerLen]) != extendedMarker {
		return nil, ErrNoBinaryMarker
	}
	r := &binaryResp{
		MsgType: binary.LittleEndian.Uint64(b[respType:]),
		Version: binary.LittleEndian.Uint16(b[respVersion:]),
		Timing:  binary.LittleEndian.Uint64(b[respTiming:]),
		ReqID:   binary.LittleEndian.Uint64(b[respReqID:]),
		Code:    binary.LittleEndian.Uint32(b[respCode:]),
	}
	if r.Version != protoVersion {
		return r, fmt.Errorf("%w: response protocol %d", ErrBadBinaryVersion, r.Version)
	}
	if wantType != 0 && r.MsgType != wantType {
		return r, fmt.Errorf("%w: frame is type %d, wanted %d", ErrWrongMessageType, r.MsgType, wantType)
	}

	// A length the frame cannot hold would index past it. int64 keeps the
	// comparison away from overflow on a 32-bit host.
	mlen := int64(binary.LittleEndian.Uint32(b[respMsgLen:]))
	if mlen > int64(len(b)-respMsgStart) {
		return r, fmt.Errorf("%w: message length %d in a %d byte frame", ErrBadBinaryFrame, mlen, len(b))
	}
	r.Msg = string(b[respMsgStart : respMsgStart+int(mlen)])

	tail := respMsgStart + int(mlen)
	if len(b) < tail+respMinTail {
		return r, fmt.Errorf("%w: %d bytes, need %d for the result fields", ErrShortBinaryFrame, len(b), tail+respMinTail)
	}
	r.ID = binary.LittleEndian.Uint64(b[tail:])
	r.Completed = b[tail+8] == 1
	if r.Completed {
		return r, nil
	}
	if len(b) < tail+respFixedTail {
		return r, fmt.Errorf("%w: %d bytes, need %d for the block length", ErrShortBinaryFrame, len(b), tail+respFixedTail)
	}

	blen := int64(binary.LittleEndian.Uint32(b[tail+9:]))
	blockStart := tail + respFixedTail
	if blen > int64(len(b)-blockStart) {
		return r, fmt.Errorf("%w: block length %d leaves %d bytes", ErrBadBinaryFrame, blen, len(b)-blockStart)
	}
	r.Block = b[blockStart : blockStart+int(blen)]
	return r, nil
}
