// TMQ part 4: the metadata answers -- one message, and a batch of them.

package proto

import (
	"fmt"

	"github.com/maczh/td-go/v3/wire"
)

// MetaRsp is SMqMetaRsp (tmsg.h:7806-7812) as tEncodeMqMetaRsp writes it (tmsg.c:23708): the position the
// consumer has reached, what kind of metadata the body is, and the body.
//
// The head that a standalone answer wears is not part of this struct's encoding -- SMqMetaRsp.head is marked
// "not serialize" in the C -- so it travels beside the value rather than inside it.
type MetaRsp struct {
	// RspOffset is where the consumer should resume after applying this message. It advances through a
	// metadata answer exactly as it does through a data one, which is why a consumer that handles DDL must
	// still store the offset from it.
	RspOffset OffsetVal
	// ResMsgType is the TDMT_* number of the message in Meta (tmsgdef.h), and it is the only way to know how
	// to read those bytes: a create-table batch and a delete-table request arrive as the same three fields.
	// int16 rather than a message-type enum because that is the width the wire carries.
	ResMsgType int16
	// Meta is the encoded request, borrowed from the frame it arrived in.
	Meta []byte
}

// DecodeMetaRsp reads the body of a metadata answer -- the bytes behind an SMqRspHead whose type is
// MqPollMeta.
//
// A standalone answer is the one place the offset is the server's own: tqScan answers with
// tqOffsetResetToLog over the fetch version (tqScan.c:2931, 2999), so a type that has no encoding here means
// the frame was misframed or the server changed. Inside a batch that reasoning does not hold, which is why the
// walk calls decodeMeta instead -- see DecodeBatchMetaRsp.
func DecodeMetaRsp(body []byte) (*MetaRsp, error) {
	rsp, err := decodeMeta(body)
	if err != nil {
		return nil, err
	}
	if !rsp.RspOffset.Type.Valid() {
		return nil, fmt.Errorf("%w: offset type %d", ErrBadTMQRsp, rsp.RspOffset.Type)
	}
	return rsp, nil
}

// decodeMeta reads the three fields and nothing else, leaving the offset's meaning to the caller.
func decodeMeta(body []byte) (*MetaRsp, error) {
	d := wire.NewDecoder(body)
	rsp := &MetaRsp{RspOffset: decodeOffsetVal(d)}
	rsp.ResMsgType = d.I16()
	rsp.Meta = d.Binary()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq meta: %w", err)
	}
	return rsp, nil
}

// Encode writes the body DecodeMetaRsp reads, with no head in front of it.
func (r *MetaRsp) Encode() []byte {
	e := wire.NewEncoder()
	r.RspOffset.encode(e)
	e.I16(r.ResMsgType)
	e.Binary(r.Meta)
	return e.Bytes()
}

// BatchMetaRsp is SMqBatchMetaRsp (tmsg.h:7861-7868) as tEncodeMqBatchMetaRsp writes it (tmsg.c:25729): an
// offset, a count, and then one binary per metadata message.
//
// The client's own reader is deliberately half-hearted about this shape. tSemiDecodeMqBatchMetaRsp
// (tmsg.c:25782) decodes the offset and then copies the remaining bytes aside untouched, because a consumer
// that asked for msg.enable.batchmeta=1 may want the frames verbatim. Walking the elements is what
// processBatchMetaToJson does afterwards (clientRawBlockJson.c:1101), and it is what this port does here:
// each element is a 33-byte SMqRspHead followed by a SMqMetaRsp body, and the head of an element is all
// zeros -- tqBuildBatchMeta callocs it and never fills it in (tqScan.c:2778-2784) -- so nothing may be read
// from it. The body's offset is zeros for the same reason: tqBuildBatchMeta builds its element from
// `SMqMetaRsp tmpMetaRsp = {0}` and sets only resMsgType, metaRspLen and metaRsp (tqScan.c:2762-2766), which
// leaves rspOffset.type at the value no offset has. The batch's own RspOffset is the position, and a consumer
// that commits one commits them as one.
type BatchMetaRsp struct {
	// RspOffset is the position after the whole batch, not after any one element: a consumer that applies
	// them in order commits this value once.
	RspOffset OffsetVal
	Metas     []MetaRsp
	// Raw is the count-and-binaries tail, head bytes included, for a caller that wants the elements as they
	// arrived. It borrows the frame.
	Raw []byte
}

// DecodeBatchMetaRsp reads the body of a batched metadata answer from the bytes behind its SMqRspHead.
//
// An element whose own head claims more bytes than the binary holds is refused: the walk depends on that
// length, and a short one would silently misparse every later element.
func DecodeBatchMetaRsp(body []byte) (*BatchMetaRsp, error) {
	d := wire.NewDecoder(body)
	rsp := &BatchMetaRsp{RspOffset: decodeOffsetVal(d)}
	rawAt := len(body) - d.Remaining()
	n := int(d.I32())
	// An element is a head and a type and a body, so a count the payload cannot hold is corruption. The
	// floor is MqRspHeadLen plus the smallest meta body: an offset byte, two type bytes, one length byte.
	if n < 0 || n > d.Remaining()/metaElemMinLen {
		return nil, fmt.Errorf("%w: %d meta messages in %d bytes", ErrBadTMQRsp, n, d.Remaining())
	}
	if n > 0 {
		rsp.Metas = make([]MetaRsp, 0, n)
	}
	for i := 0; i < n; i++ {
		elem := d.Binary()
		if err := d.Err(); err != nil {
			return nil, fmt.Errorf("proto: tmq batch meta: %w", err)
		}
		if len(elem) < MqRspHeadLen {
			return nil, fmt.Errorf("%w: meta %d is %d bytes, the head alone is %d",
				ErrBadTMQRsp, i, len(elem), MqRspHeadLen)
		}
		m, err := decodeMeta(elem[MqRspHeadLen:])
		if err != nil {
			return nil, fmt.Errorf("proto: tmq batch meta %d: %w", i, err)
		}
		rsp.Metas = append(rsp.Metas, *m)
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq batch meta: %w", err)
	}
	rsp.Raw = body[rawAt:]
	return rsp, nil
}

// metaElemMinLen is the smallest batch element this decoder accepts: an SMqRspHead, then the shortest meta
// body -- one offset byte, two bytes of message type, one length byte -- plus the element's own length
// prefix. Shorter than this and the count cannot be honest.
const metaElemMinLen = MqRspHeadLen + 1 + 2 + 1 + 1

// Encode writes the body DecodeBatchMetaRsp reads. The head of each element is zeroed, as the server's is.
func (r *BatchMetaRsp) Encode() []byte {
	e := wire.NewEncoder()
	r.RspOffset.encode(e)
	e.I32(int32(len(r.Metas)))
	for i := range r.Metas {
		body := r.Metas[i].Encode()
		e.Binary(append(make([]byte, MqRspHeadLen), body...))
	}
	return e.Bytes()
}
