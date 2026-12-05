package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strings"

	"github.com/pierrec/lz4/v4"
)

const (
	retrieveTableNameLen = 193 // TSDB_TABLE_NAME_LEN; SMsg structs are packed at this declaration.
	retrieveHeaderLen    = 72 + retrieveTableNameLen
	retrievePrefixLen    = 8
)

var ErrBadRetrieveRsp = errors.New("proto: malformed retrieve-table response")

// RetrieveTableRsp is SRetrieveTableRsp followed by one or more block-encoded
// payloads. Blocks are decompressed and split here so callers can feed each
// result directly to rawblock.Parse.
type RetrieveTableRsp struct {
	Useconds      int64
	Completed     bool
	Precision     int8
	Compressed    bool
	NumRows       int64
	NumCols       int64
	NumBlocks     int32
	Blocks        [][]byte
	ExtendedError string
}

// DecodeRetrieveTableRsp ports the common non-streaming response path in
// clientImpl.c:setQueryResultFromRsp and qworker.c:qwBuildFetchRsp. The C
// structure is packed, its scalar header is network byte order, and each block
// prefix is the host-order int32 pair written by qworker (TDengine's native TCP
// clients and servers currently run little-endian targets).
func DecodeRetrieveTableRsp(b []byte) (*RetrieveTableRsp, error) {
	if len(b) < retrieveHeaderLen {
		return nil, fmt.Errorf("%w: header has %d bytes, need %d", ErrBadRetrieveRsp, len(b), retrieveHeaderLen)
	}
	r := &RetrieveTableRsp{
		Useconds:   int64(binary.BigEndian.Uint64(b[0:8])),
		Completed:  b[8] != 0,
		Precision:  int8(b[9]),
		Compressed: b[10] != 0,
		NumRows:    int64(binary.BigEndian.Uint64(b[24:32])),
		// qworker currently stores htonl(numOfCols) in the int64 C field.
		NumCols:   int64(binary.BigEndian.Uint32(b[32:36])),
		NumBlocks: int32(binary.BigEndian.Uint32(b[20:24])),
	}
	payloadLen := int64(int32(binary.BigEndian.Uint32(b[12:16])))
	compLen := int64(int32(binary.BigEndian.Uint32(b[16:20])))
	wireDataLen := int64(len(b) - retrieveHeaderLen)
	if payloadLen < 0 || compLen < 0 || compLen > wireDataLen {
		return nil, fmt.Errorf("%w: payload=%d compressed=%d body=%d", ErrBadRetrieveRsp, payloadLen, compLen, len(b)-retrieveHeaderLen)
	}
	if r.NumBlocks < 0 || int64(r.NumBlocks) > payloadLen/retrievePrefixLen {
		return nil, fmt.Errorf("%w: block count %d for payload %d", ErrBadRetrieveRsp, r.NumBlocks, payloadLen)
	}
	if r.NumBlocks == 0 {
		if payloadLen != 0 || compLen != 0 {
			return nil, fmt.Errorf("%w: empty response has payload bytes", ErrBadRetrieveRsp)
		}
		tail := b[retrieveHeaderLen:]
		if len(tail) > 0 {
			if tail[len(tail)-1] != 0 {
				return nil, fmt.Errorf("%w: unterminated extended error", ErrBadRetrieveRsp)
			}
			r.ExtendedError = strings.TrimSuffix(string(tail), "\x00")
		}
		return r, nil
	}
	if compLen != wireDataLen {
		return nil, fmt.Errorf("%w: compressed length %d, data length %d", ErrBadRetrieveRsp, compLen, wireDataLen)
	}

	data := b[retrieveHeaderLen:]
	r.Blocks = make([][]byte, 0, r.NumBlocks)
	var rawTotal int64
	for i := int32(0); i < r.NumBlocks; i++ {
		if len(data) < retrievePrefixLen {
			return nil, fmt.Errorf("%w: block %d prefix truncated", ErrBadRetrieveRsp, i)
		}
		blockComp := int64(int32(binary.LittleEndian.Uint32(data[:4])))
		blockRaw := int64(int32(binary.LittleEndian.Uint32(data[4:8])))
		data = data[retrievePrefixLen:]
		if blockComp < 0 || blockRaw < 0 || blockComp > int64(len(data)) || blockRaw > payloadLen-rawTotal-retrievePrefixLen {
			return nil, fmt.Errorf("%w: block %d lengths compressed=%d raw=%d", ErrBadRetrieveRsp, i, blockComp, blockRaw)
		}
		encoded := data[:int(blockComp)]
		data = data[int(blockComp):]
		var raw []byte
		if r.Compressed && blockComp < blockRaw {
			if len(encoded) < 2 || encoded[0] != 1 {
				return nil, fmt.Errorf("%w: block %d has invalid LZ4 indicator", ErrBadRetrieveRsp, i)
			}
			raw = make([]byte, int(blockRaw))
			n, err := lz4.UncompressBlock(encoded[1:], raw)
			if err != nil || n != len(raw) {
				return nil, fmt.Errorf("%w: block %d LZ4 decoded %d/%d bytes: %v", ErrBadRetrieveRsp, i, n, len(raw), err)
			}
		} else {
			if blockComp != blockRaw {
				return nil, fmt.Errorf("%w: block %d uncompressed lengths differ", ErrBadRetrieveRsp, i)
			}
			raw = append([]byte(nil), encoded...)
		}
		r.Blocks = append(r.Blocks, raw)
		rawTotal += retrievePrefixLen + blockRaw
	}
	if len(data) != 0 || rawTotal != payloadLen {
		return nil, fmt.Errorf("%w: trailing=%d raw payload=%d declared=%d", ErrBadRetrieveRsp, len(data), rawTotal, payloadLen)
	}
	return r, nil
}
