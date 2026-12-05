package tmq

import (
	"encoding/binary"
	"errors"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/rawblock"
	"github.com/maczh/td-go/v2/types"
)

func decodeBlock(retrieve []byte) (*rawblock.Block, types.Precision, error) {
	if len(retrieve) < 18 || binary.LittleEndian.Uint64(retrieve) != 1 {
		return nil, 0, proto.ErrBadTMQRsp
	}
	if retrieve[16] != 0 {
		return nil, 0, errors.New("tmq: compressed retrieve block is unsupported")
	}
	precision := types.Precision(retrieve[17])
	if !precision.Valid() {
		return nil, 0, proto.ErrBadTMQRsp
	}
	data := append([]byte(nil), retrieve[18:]...)
	if len(data) < rawblock.HeaderSize {
		return nil, 0, proto.ErrBadTMQRsp
	}
	// blockEncode writes network-order column lengths for TMQ, unlike WS.
	n := uint64(binary.LittleEndian.Uint32(data[rawblock.ColsOffset:]))
	at := uint64(rawblock.ColInfoOffset) + n*rawblock.ColInfoSize
	if at > uint64(len(data)) || n > (uint64(len(data))-at)/4 {
		return nil, 0, proto.ErrBadTMQRsp
	}
	for j := uint64(0); j < n; j++ {
		off := at + j*4
		v := binary.BigEndian.Uint32(data[off:])
		binary.LittleEndian.PutUint32(data[off:], v)
	}
	block, err := rawblock.Parse(data)
	if err != nil {
		return nil, 0, err
	}
	if uint64(block.Rows()) != binary.BigEndian.Uint64(retrieve[8:]) {
		return nil, 0, proto.ErrBadTMQRsp
	}
	return block, precision, nil
}
