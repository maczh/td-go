package transport

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/pierrec/lz4/v4"
)

// compHdrLen is sizeof(STransCompMsg), the envelope that replaces the content
// when head.comp == 1: a zero reserved int32 and the big-endian length of the
// uncompressed content, followed by one LZ4 block.
const compHdrLen = 8

// ErrBadCompressed reports a comp==1 frame whose declared sizes contradict the
// frame length, which is what transValidateCompMsg rejects.
var ErrBadCompressed = errors.New("transport: malformed compressed frame")

// DecompressContent expands a compressed content buffer. Internal/faked reads a
// client frame the same way. The peer only sets
// comp when compression actually shrank the message, so an LZ4 block that does
// not yield the declared original length is corrupt.
func DecompressContent(body []byte) ([]byte, error) {
	if len(body) < compHdrLen+1 {
		return nil, fmt.Errorf("%w: content %d bytes", ErrBadCompressed, len(body))
	}
	orig := int32(binary.BigEndian.Uint32(body[4:]))
	if orig <= 0 || int64(orig) >= MsgLimit {
		return nil, fmt.Errorf("%w: original length %d", ErrBadCompressed, orig)
	}
	out := make([]byte, orig)
	n, err := lz4.UncompressBlock(body[compHdrLen:], out)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadCompressed, err)
	}
	if n != int(orig) {
		return nil, fmt.Errorf("%w: decoded %d bytes, header declares %d", ErrBadCompressed, n, orig)
	}
	return out, nil
}

// CompressContent builds the comp==1 envelope over raw, mirroring
// transCompressMsg: the payload is only replaced when the block gets smaller
// than the envelope it would sit inside.
func CompressContent(raw []byte) ([]byte, bool) {
	buf := make([]byte, lz4.CompressBlockBound(len(raw)))
	n, err := lz4.CompressBlock(raw, buf, nil)
	if err != nil || n == 0 || n >= len(raw)-compHdrLen {
		return nil, false
	}
	out := make([]byte, compHdrLen+n)
	binary.BigEndian.PutUint32(out[0:], 0)
	binary.BigEndian.PutUint32(out[4:], uint32(len(raw)))
	copy(out[compHdrLen:], buf[:n])
	return out, true
}
