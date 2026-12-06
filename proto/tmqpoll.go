// TMQ part 3: the conversation with a vnode -- asking for records, and the answers that can come back.
//
// One request, five shapes of answer. TDMT_VND_TMQ_CONSUME is framed like every other vnode message -- an
// inner SMsgHead whose vgId names the vgroup, then a tencode scope (tSerializeSMqPollReq, tmsg.c:20075) --
// and the reply is a 33-byte SMqRspHead followed by a bare field list whose *meaning* is chosen by the
// header's mqMsgType field (clientTmq.c:1728-1751). Data, metadata, data plus auto-create requests, a batch
// of metadata, raw blocks: all of them arrive on the same message type, so a driver that reads the body
// before the header will misparse four fifths of what a consumer sees. The body is not a scope either --
// tqDoSendDataRsp reserves exactly tEncodeSize() bytes behind the head -- which is why every reader below
// looks for its optional tail by running out of bytes.
//
// The data-family readers overlap on purpose. SMqDataRsp is one C struct with a union at the end
// (tmsg.h:7820-7849): the plain answer adds a sleep time, the taosx answer adds create-table requests in
// the same bytes, the raw answer stops after the block count and hands the rest over untouched. The Go
// type below keeps all three groups as fields rather than as a union, with the reader that ran recorded in
// the message type the caller already has.
//
// Two fields of the plain reader are optional in the wire sense, not the semantic one: sleepTime and
// timeout are each behind a tDecodeIsEnd test (tmsg.c:23835-23845). 3.3.6.0 writes the first and not the
// second (ver-3.3.6.0's tmsg.c:12207), so one decoder covers both generations here without being told
// which one it is reading.

package proto

import (
	"encoding/binary"
	"fmt"

	"github.com/maczh/td-go/v3/wire"
)

// msgHeadLen is sizeof(SMsgHead) (tmsg.h:31): the int32 total length and the int32 vgroup id, both in
// network order. A vnode message wears it in front of its scope; an mnode message does not, which is why the
// poll encoder adds it and the subscribe encoder does not.
const msgHeadLen = 8

// msgHeadFrame puts that head on the front of body, filling contLen with the length it wraps. tSerializeSMqPollReq
// back-patches the two fields after encoding (tmsg.c:20112-20116); a self-delimiting scope means the total is
// known upfront, so this builds the buffer in one pass.
func msgHeadFrame(body []byte, vgID int32) []byte {
	total := uint32(msgHeadLen + len(body))
	out := make([]byte, 0, int(total))
	out = binary.BigEndian.AppendUint32(out, total)
	out = binary.BigEndian.AppendUint32(out, uint32(vgID))
	return append(out, body...)
}

// schemaMinLen is the shortest column a wrapper can hold: type, flags, a one-byte width varint, a one-byte
// colId varint and an empty name -- tEncodeCStr writes the length and the terminator, so even "" costs two
// bytes (tmsg.h:1860-1866).
const schemaMinLen = 1 + 1 + 1 + 1 + 2

// ReqFromTaoX is TD_REQ_FROM_TAOX (tmsg.h:8086), the value a poll's sourceExcluded field takes when
// msg.consume.excluded=1 asks a vnode to leave out the records that came from the taox connector.
const ReqFromTaoX int8 = 0x8

// PollReq is SMqPollReq (tmsg.h:7754-7770), the request for the next records of one vgroup.
//
// The struct declares rawData between sourceExcluded and minPollRows; the encoder writes it after
// enableBatchMeta (tmsg.c:20083-20096). Encode follows the encoder.
type PollReq struct {
	// VgID goes in the inner SMsgHead, the only field of SMsgHead a driver sets by hand -- contLen is
	// computed, as everywhere in this package.
	VgID int32
	// SubKey is groupID + ":" + topicFQN (SubKey), which is what a vnode matches the request against to find
	// the consumer's stream. An unknown key is refused with TSDB_CODE_TMQ_INVALID_MSG rather than answered
	// with an empty block.
	SubKey string
	// WithTbName makes the answer carry a table name per block; see DataBlock.TableName.
	WithTbName bool
	// UseSnapshot is the consumer's experimental.snapshot.enable, and it is what makes a vnode answer with
	// snapshot offsets (MqPollData with a SnapshotData rspOffset) instead of WAL versions only.
	UseSnapshot bool
	// Epoch is the consumer group generation the request was built under. The answer echoes it, and an
	// answer whose epoch the consumer no longer has is stale by construction.
	Epoch int32
	// ReqID ties the answer to this request. The C takes it from generateRequestId (clientTmq.c:1345); a
	// driver may use any counter, since the vnode does not interpret it.
	ReqID uint64
	// ConsumerID must match the subscription the subKey names, or the vnode has no stream to answer from.
	ConsumerID int64
	// Timeout is how long the vnode may hold the request open waiting for records, in milliseconds --
	// fetch.max.wait.ms, which is why an idle consumer polls at that interval rather than spinning.
	Timeout int64
	// ReqOffset is where to read from: usually the last position the consumer received (the C sends
	// pVg->endOffset, clientTmq.c:1341), and never a reset directive on a running consumer.
	ReqOffset       OffsetVal
	EnableReplay    bool
	SourceExcluded  int8
	EnableBatchMeta bool
	// RawData asks for the blocks exactly as they are stored, which is what msg.consume.rawdata=1 turns on
	// and what makes the answer MqPollRawData.
	RawData bool
	// MinPollRows is min.poll.rows: the vnode may keep the request until it has this many rows, which is how
	// a consumer trades latency for fewer, fuller answers.
	MinPollRows int32
	// StartTs is msg.consume.start.ts, a floor on the primary timestamp. 3.4 only: 3.3.6.0's serializer
	// stops after minPollRows (ver-3.3.6.0's tmsg.c:9699), so the field is written only behind the tail
	// flag. Zero means no floor, which is also how the C treats it (clientTmqConf.c:245-256).
	StartTs int64
}

// Encode returns the message body, inner SMsgHead included. tail says whether the consumer talks to 3.4 or
// later, which decides only whether startTs is written.
func (r *PollReq) Encode(tail bool) ([]byte, error) {
	if len(r.SubKey) > tmqSubKeyLen-1 {
		return nil, fmt.Errorf("%w: subKey %q is %d characters", ErrBadTMQReq, r.SubKey, len(r.SubKey))
	}
	if err := r.ReqOffset.check(); err != nil {
		return nil, err
	}
	e := wire.NewEncoder()
	e.Start()
	e.CStr(clamp(r.SubKey, tmqSubKeyLen))
	e.I8(boolByte(r.WithTbName))
	e.I8(boolByte(r.UseSnapshot))
	e.I32(r.Epoch)
	e.U64(r.ReqID)
	e.I64(r.ConsumerID)
	e.I64(r.Timeout)
	r.ReqOffset.encode(e)
	e.I8(boolByte(r.EnableReplay))
	e.I8(r.SourceExcluded)
	e.I8(boolByte(r.EnableBatchMeta))
	e.I8(boolByte(r.RawData))
	e.I32(r.MinPollRows)
	if tail {
		e.I64(r.StartTs)
	}
	e.End()
	return msgHeadFrame(e.Bytes(), r.VgID), nil
}

// DecodePollReq reads what PollReq.Encode writes, the field list of tDeserializeSMqPollReq (tmsg.c:20120).
// The inner SMsgHead is decoded rather than stepped over because a fake vnode needs its vgId to refuse a
// request that was routed to the wrong vgroup.
func DecodePollReq(body []byte, tail bool) (*PollReq, error) {
	if len(body) < msgHeadLen {
		return nil, fmt.Errorf("%w: %d bytes, the head alone is %d", ErrBadTMQReq, len(body), msgHeadLen)
	}
	if int32(binary.BigEndian.Uint32(body)) != int32(len(body)) {
		return nil, fmt.Errorf("%w: contLen %d for a %d byte message", ErrBadTMQReq, binary.BigEndian.Uint32(body), len(body))
	}
	req := &PollReq{VgID: int32(binary.BigEndian.Uint32(body[4:]))}
	d := wire.NewDecoder(body[msgHeadLen:])
	d.Start()
	req.SubKey = d.CStr()
	req.WithTbName = d.I8() != 0
	req.UseSnapshot = d.I8() != 0
	req.Epoch = d.I32()
	req.ReqID = d.U64()
	req.ConsumerID = d.I64()
	req.Timeout = d.I64()
	req.ReqOffset = decodeOffsetVal(d)
	req.EnableReplay = d.I8() != 0
	req.SourceExcluded = d.I8()
	req.EnableBatchMeta = d.I8() != 0
	req.RawData = d.I8() != 0
	req.MinPollRows = d.I32()
	if tail && !d.IsEnd() {
		req.StartTs = d.I64()
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq poll: %w", err)
	}
	if !req.ReqOffset.Type.Valid() {
		return nil, fmt.Errorf("%w: offset type %d", ErrBadTMQReq, req.ReqOffset.Type)
	}
	return req, nil
}

// SchemaWrapper is SSchemaWrapper (ttypes.h), the column list a metadata message or a data block travels
// with. Only nCols and version reach the wire (tEncodeSSchemaWrapper, tmsg.h:2022-2033) -- the struct's
// numOfCols, the capacity the server allocated, is not a stored fact.
type SchemaWrapper struct {
	NCols   int32
	Version int32
	Cols    []Schema
}

func (w *SchemaWrapper) encode(e *wire.Encoder) error {
	e.I32v(w.NCols)
	e.I32v(w.Version)
	if int(w.NCols) != len(w.Cols) {
		return fmt.Errorf("%w: %d columns declared, %d held", ErrBadTMQReq, w.NCols, len(w.Cols))
	}
	for i := range w.Cols {
		if err := encodeSchema(e, w.Cols[i]); err != nil {
			return fmt.Errorf("proto: column %d: %w", i, err)
		}
	}
	return nil
}

func decodeSchemaWrapper(d *wire.Decoder) (*SchemaWrapper, error) {
	w := &SchemaWrapper{NCols: d.I32v(), Version: d.I32v()}
	// A wrapper is nCols schemas, each of which needs at least a type byte and a name, so a count the
	// payload cannot hold is corruption rather than an empty schema.
	if w.NCols < 0 || int(w.NCols) > d.Remaining()/schemaMinLen {
		return nil, fmt.Errorf("%w: %d columns in %d bytes", ErrBadTMQRsp, w.NCols, d.Remaining())
	}
	if w.NCols > 0 {
		w.Cols = make([]Schema, 0, w.NCols)
	}
	for i := int32(0); i < w.NCols; i++ {
		s, err := decodeSchema(d)
		if err != nil {
			return nil, fmt.Errorf("proto: column %d: %w", i, err)
		}
		w.Cols = append(w.Cols, s)
	}
	return w, nil
}

// DataBlock is one entry of a data answer: the block, and whichever of its two companions the consumer
// asked for.
//
// Data is the serialized SSDataBlock exactly as a query result carries one, which is what lets the same
// parser read both paths. It is not copied: it borrows the frame it arrived in.
type DataBlock struct {
	Data   []byte
	Schema *SchemaWrapper
	// TableName is set only when the poll asked for names; an answer without them has an empty string here,
	// not a missing entry, because the count of blocks is what the wire promises.
	TableName string
}

// DataRsp is SMqDataRsp read by whichever of tDecodeMqDataRsp, tDecodeSTaosxRsp or tDecodeMqRawDataRsp the
// header's message type called for. The fields a given reader does not reach keep their zero value, so the
// type that decoded the message is part of what a caller has to know -- it comes from MqRspHead.Type.
type DataRsp struct {
	// ReqOffset echoes where the consumer asked to read from, so an answer can be checked against the
	// request that is still in flight.
	ReqOffset OffsetVal
	// RspOffset is where the next poll should start. It is the offset a commit stores, and it is what
	// advanced even on an answer with no blocks -- which is how a consumer skips a WAL range it was told to
	// leave behind.
	RspOffset OffsetVal
	// BlockNum is the count the answer carried, kept separate from len(Blocks) because the raw reader reads
	// the count and stops: for that shape, Blocks stays empty by design.
	BlockNum int32
	// WithTbName and WithSchema say what the blocks were followed by. They exist only when BlockNum is
	// non-zero (tmsg.c:23732), so an empty answer has both false whatever the consumer asked for.
	WithTbName bool
	WithSchema bool
	Blocks     []DataBlock

	// SleepTime is the vnode's advice about how long to wait before polling again. Only the plain data
	// reader reads it, and only when the answer is long enough to carry it.
	SleepTime int64
	// Timeout says the vnode gave up waiting for minPollRows and is answering early. Absent on 3.3.6.0 and
	// on an answer that stops after the blocks, which is why HasTimeout is separate from the flag.
	Timeout    bool
	HasTimeout bool

	// CreateTables are the auto-created table requests, present only in a MqPollDataMeta answer. Each one is
	// an SVCreateTbReq the consumer is expected to apply to its own view of the schema.
	CreateTables [][]byte

	// RawBody is the answer's whole scope for a MqPollRawData reply, header excluded -- the offset pair, the
	// block count and then the stored blocks. That is the byte range tmq_get_raw hands a caller, which is why
	// it is kept whole rather than cut at the count (clientTmq.c:1744-1745). It borrows the frame.
	RawBody []byte

	// rest is what the scope left over, which the plain and taosx readers read their tails from.
	rest []byte
}

// DecodeDataRsp reads a data answer's scope, the field list of tDecodeMqDataRsp (tmsg.c:23763-23845).
func DecodeDataRsp(body []byte) (*DataRsp, error) {
	rsp, err := decodeDataRspCommon(body, MqPollData)
	if err != nil {
		return nil, err
	}
	d := wire.NewDecoder(rsp.rest)
	if d.Err() == nil && !d.IsEnd() {
		rsp.SleepTime = d.I64()
	}
	if d.Err() == nil && !d.IsEnd() {
		rsp.Timeout = d.I8() != 0
		rsp.HasTimeout = true
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq data response: %w", err)
	}
	return rsp, nil
}

// DecodeTaosxRsp reads a data-plus-metadata answer (tDecodeSTaosxRsp, tmsg.c:23898-23930): the blocks, the
// auto-create requests built for the tables that appear in them, and the timeout flag.
//
// The timeout sits outside the create-table list in the encoder and inside the reader's optional tail, so
// an answer that stops after the last request decodes with HasTimeout false rather than as an error.
func DecodeTaosxRsp(body []byte) (*DataRsp, error) {
	rsp, err := decodeDataRspCommon(body, MqPollDataMeta)
	if err != nil {
		return nil, err
	}
	d := wire.NewDecoder(rsp.rest)
	n := int(d.I32())
	if n < 0 || n > d.Remaining()/4 {
		return nil, fmt.Errorf("%w: %d create-table requests in %d bytes", ErrBadTMQRsp, n, d.Remaining())
	}
	if n > 0 {
		rsp.CreateTables = make([][]byte, 0, n)
	}
	for i := 0; i < n; i++ {
		rsp.CreateTables = append(rsp.CreateTables, d.Binary())
	}
	if d.Err() == nil && !d.IsEnd() {
		rsp.Timeout = d.I8() != 0
		rsp.HasTimeout = true
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq data-meta response: %w", err)
	}
	return rsp, nil
}

// DecodeRawDataRsp reads the header of a raw answer (tDecodeMqRawDataRsp, tmsg.c:23847-23856). The C reads
// three fields and then treats everything behind them as opaque; RawBody keeps the whole scope so a caller
// can walk the stored blocks the way the C's tmq_get_raw contract expects.
func DecodeRawDataRsp(body []byte) (*DataRsp, error) {
	rsp, err := decodeDataRspCommon(body, MqPollRawData)
	if err != nil {
		return nil, err
	}
	rsp.RawBody = body
	return rsp, nil
}

// decodeDataRspCommon is tDecodeMqDataRspCommon (tmsg.c:23763). The body is what sits behind the SMqRspHead,
// and it is not a scope: tqDoSendDataRsp (tqUtil.c:88-106) reserves exactly tEncodeSize() bytes after the
// head, so the fields run to the end of the RPC content and the only way to find an optional tail is to run
// out of bytes -- which is what tDecodeIsEnd tests, and what DataRsp.rest records here.
func decodeDataRspCommon(body []byte, kind MqMsgType) (*DataRsp, error) {
	d := wire.NewDecoder(body)
	rsp := &DataRsp{}
	rsp.ReqOffset = decodeOffsetVal(d)
	rsp.RspOffset = decodeOffsetVal(d)
	if !rsp.ReqOffset.Type.Valid() || !rsp.RspOffset.Type.Valid() {
		return nil, ErrBadTMQRsp
	}
	rsp.BlockNum = d.I32()
	if rsp.BlockNum != 0 && kind != MqPollRawData {
		// The two flags sit behind a non-zero count only, so an empty answer has no place for them -- the C
		// leaves them at the value the struct was initialized to, which is false.
		rsp.WithTbName = d.I8() != 0
		rsp.WithSchema = d.I8() != 0
		n := int(rsp.BlockNum)
		if n < 0 || n > d.Remaining()/dataBlockMinLen {
			return nil, fmt.Errorf("%w: %d blocks in %d bytes", ErrBadTMQRsp, n, d.Remaining())
		}
		rsp.Blocks = make([]DataBlock, 0, n)
		for i := 0; i < n; i++ {
			var b DataBlock
			b.Data = d.Binary()
			if rsp.WithSchema {
				sw, err := decodeSchemaWrapper(d)
				if err != nil {
					return nil, fmt.Errorf("proto: tmq %s block %d: %w", kind, i, err)
				}
				b.Schema = sw
			}
			if rsp.WithTbName {
				b.TableName = d.CStr()
			}
			rsp.Blocks = append(rsp.Blocks, b)
		}
	}
	// rest is what the scope did not use: the per-reader tail, which the C reads with the same SDecoder it
	// used for the common fields and which is empty on an answer that stops after the last block.
	rsp.rest = body[len(body)-d.Remaining():]
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq %s: %w", kind, err)
	}
	return rsp, nil
}

// dataBlockMinLen is the smallest block this decoder accepts: a length prefix and one byte of block, since
// an SSDataBlock is never empty on the wire.
const dataBlockMinLen = 1 + 1

// Encode writes the body of a data answer, the mirror of tEncodeMqDataRsp (tmsg.c:23755): the common fields,
// then the sleep time, then -- on 3.4 only -- the timeout flag. The head is not included, because the shape of
// the tail is what distinguishes a data answer from a data-meta one, and the caller knows which it is building.
//
// The timeout is written only when the value has one, which is what lets the fake server reproduce a 3.3.6.0
// answer as well as a 3.4 one. A reply with no sleep time at all is not producible here: every generation
// writes that field, and the decoder tolerates its absence for the sake of a peer that does not.
func (r *DataRsp) Encode() ([]byte, error) {
	e := wire.NewEncoder()
	if err := r.encodeCommon(e); err != nil {
		return nil, err
	}
	e.I64(r.SleepTime)
	if r.HasTimeout {
		e.I8(boolByte(r.Timeout))
	}
	return e.Bytes(), nil
}

// EncodeTaosx writes the body of a data-plus-metadata answer (tEncodeSTaosxRsp, tmsg.c:23878), where the
// auto-create requests sit in the sleep time's place and the timeout flag is written unconditionally rather
// than forming an optional tail.
func (r *DataRsp) EncodeTaosx() ([]byte, error) {
	e := wire.NewEncoder()
	if err := r.encodeCommon(e); err != nil {
		return nil, err
	}
	e.I32(int32(len(r.CreateTables)))
	for _, c := range r.CreateTables {
		e.Binary(c)
	}
	e.I8(boolByte(r.Timeout))
	return e.Bytes(), nil
}

// encodeCommon writes tEncodeMqDataRspCommon (tmsg.c:23725). The two flags go inside the non-zero block count,
// exactly as the C puts them, so an empty answer is three fields long whatever the consumer asked for.
func (r *DataRsp) encodeCommon(e *wire.Encoder) error {
	if len(r.Blocks) != int(r.BlockNum) {
		return fmt.Errorf("%w: %d blocks declared, %d held", ErrBadTMQReq, r.BlockNum, len(r.Blocks))
	}
	r.ReqOffset.encode(e)
	r.RspOffset.encode(e)
	e.I32(r.BlockNum)
	if r.BlockNum == 0 {
		return nil
	}
	e.I8(boolByte(r.WithTbName))
	e.I8(boolByte(r.WithSchema))
	for i := range r.Blocks {
		b := &r.Blocks[i]
		e.Binary(b.Data)
		if r.WithSchema {
			if b.Schema == nil {
				return fmt.Errorf("%w: block %d has no schema", ErrBadTMQReq, i)
			}
			if err := b.Schema.encode(e); err != nil {
				return fmt.Errorf("proto: tmq data block %d: %w", i, err)
			}
		}
		if r.WithTbName {
			e.CStr(b.TableName)
		}
	}
	return nil
}
