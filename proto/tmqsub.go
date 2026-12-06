// TMQ part 2: the conversation with the mnode -- declaring a subscription, and asking which vgroups the
// consumer owns.
//
// Both requests are self-delimiting in different ways, which is the trap in this pair of messages. A
// subscribe is the legacy walker with no scope at all: the fields, back to back, and the RPC's own length
// is the message's length (tmsg.h:6274 with clientTmq.c:1119-1124, which passes the buffer straight to
// asyncSendMsgToServer). An ask-ep is a tencode scope (tmsg.c:17202). The answers reverse that: an endpoint
// list is the 33-byte SMqRspHead followed by the legacy walker (clientTmq.c:581-586), and the subscribe
// answer is empty -- the C callback discards the payload entirely and reads only the RPC code
// (clientTmq.c:743-760). A driver cannot infer either format from the message type it is sending, so both
// are written out below.
//
// The endpoint answer carries the trailing int32 code only on 3.4+. 3.3.6.0's encoder stops after the last
// vgroup (ver-3.3.6.0's tmsg.h:4550-4560), and this tree's reader requires the field (tmsg.c:24770), so the
// decoder is told which generation it is reading. Sending an ask-ep to the wrong generation of reader is not
// a risk: the request is identical either way, only the reply differs.

package proto

import (
	"fmt"

	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wire"
)

// The char arrays the server copies these names into (tdef.h:274-341). Each one bounds what the wire may
// carry: a subscribe whose group id is too long is not truncated by the mnode, which reads it into
// TSDB_CGROUP_LEN bytes and rejects the message when it does not fit.
const (
	tmqGroupLen  = 193 // TSDB_CGROUP_LEN (tdef.h:305)
	tmqClientLen = 256 // TSDB_CLIENT_ID_LEN (tdef.h:306)
	tmqUserLen   = 24  // TSDB_USER_LEN (tdef.h:278)
	tmqFqdnLen   = 128 // TSDB_FQDN_LEN (osDef.h:280)
	tmqTopicLen  = 205 // TSDB_TOPIC_FNAME_LEN = acct(11) + name(193) + dot(1) (tdef.h:339)
	tmqDBNameLen = 77  // TSDB_DB_FNAME_LEN = acct(11) + name(65) + dot(1) (tdef.h:316)
	tmqSubKeyLen = 400 // TSDB_SUBSCRIBE_KEY_LEN (tdef.h:341)
	tmqTableName = 272 // TSDB_TABLE_FNAME_LEN = dbFName(77) + name(193) + dot(1) (tdef.h:338)
)

// SubscribeReq is SCMSubscribeReq (tmsg.h:6255-6272): what a consumer declares about itself, which is the
// only message that creates the consumer object on the mnode.
//
// OwnerID from the C struct never reaches the wire (tmsg.h:6274-6298 does not write it), so it is not
// ported. The mnode takes the identity from the authenticated session instead, which is why a consumer
// cannot subscribe as another user.
type SubscribeReq struct {
	// ConsumerID is the client's own: the mnode allocates its object id and returns nothing, so a driver
	// picks this value and must keep it stable for the life of the consumer, because every later message --
	// the ask-ep, the heartbeat, a poll -- names it.
	ConsumerID int64
	GroupID    string
	ClientID   string
	// Topics are fully qualified names, "acctId.topicName". The C builds them with tNameExtractFullName
	// (clientTmq.c:1103) and a bare name will not match anything on the server.
	Topics []string
	// WithTbName asks for the table name to travel with each data block, which is what msg.with.table.name
	// does; the answer's blocks then carry one string per block (see DataBlock.TableName).
	WithTbName bool
	// AutoCommit and AutoCommitInterval are the consumer's commit policy, reported so the mnode can log it
	// and so the consumer itself knows when to commit. td-go commits; the interval is not a timer the server
	// runs for it.
	AutoCommit         bool
	AutoCommitInterval int32
	// ResetOffset is auto.offset.reset for a group with no committed position: ResetEarliest, ResetLatest or
	// ResetNone, the last meaning "fail instead of guessing" (tmsg.h:7283-7285).
	ResetOffset OffsetType
	// EnableReplay asks a vnode to deliver records it has already delivered to this group, which is how the
	// "replay" mode of the C consumer works. A new consumer leaves it false.
	EnableReplay bool
	// EnableBatchMeta asks for metadata messages to arrive batched (MqPollBatchMeta) rather than one per
	// poll, which is what msg.enable.batchmeta=1 turns on.
	EnableBatchMeta   bool
	SessionTimeoutMs  int32
	MaxPollIntervalMs int32
	// User and FQDN identify the caller for the mnode's logs and privilege check. OwnerID is absent precisely
	// because the mnode resolves the user from the session and passes what it finds into this struct
	// (clientTmq.c:1063 area), so a driver sends the same identity it authenticated with.
	User string
	FQDN string
}

// Encode writes the legacy-walker form: no scope, no NUL terminators, zigzag fixed-width integers.
func (r *SubscribeReq) Encode() ([]byte, error) {
	if !r.ResetOffset.Valid() || r.ResetOffset.Snapshot() {
		return nil, fmt.Errorf("%w: auto.offset.reset cannot be %s", ErrBadTMQReq, r.ResetOffset)
	}
	for _, t := range r.Topics {
		if len(t) > tmqTopicLen-1 {
			return nil, fmt.Errorf("%w: topic %q is %d characters", ErrBadTMQReq, t, len(t))
		}
	}
	e := wire.NewEncoder()
	e.LegacyI64(r.ConsumerID)
	e.LegacyStr(clamp(r.GroupID, tmqGroupLen))
	e.LegacyStr(clamp(r.ClientID, tmqClientLen))
	e.LegacyI32(int32(len(r.Topics)))
	for _, t := range r.Topics {
		e.LegacyStr(t)
	}
	e.I8(boolByte(r.WithTbName))
	e.I8(boolByte(r.AutoCommit))
	e.LegacyI32(r.AutoCommitInterval)
	e.I8(int8(r.ResetOffset))
	e.I8(boolByte(r.EnableReplay))
	e.I8(boolByte(r.EnableBatchMeta))
	e.LegacyI32(r.SessionTimeoutMs)
	e.LegacyI32(r.MaxPollIntervalMs)
	e.LegacyStr(clamp(r.User, tmqUserLen))
	e.LegacyStr(clamp(r.FQDN, tmqFqdnLen))
	return e.Bytes(), nil
}

// DecodeSubscribeReq reads what Encode writes, the field list of tDeserializeSCMSubscribeReq, for the fake
// mnode and for turning a captured frame back into a request.
//
// The C checks the topic count against the destination array's capacity; here a count the remaining bytes
// cannot hold is refused instead, since a subscribe is small and a bogus count would otherwise become an
// allocation.
func DecodeSubscribeReq(b []byte) (*SubscribeReq, error) {
	d := wire.NewDecoder(b)
	req := &SubscribeReq{ConsumerID: d.LegacyI64()}
	req.GroupID = d.LegacyStrInto(tmqGroupLen)
	req.ClientID = d.LegacyStrInto(tmqClientLen)
	n := int(d.LegacyI32())
	if n < 0 || n > d.Remaining()/2 {
		return nil, fmt.Errorf("%w: %d topics in %d bytes", ErrBadTMQReq, n, d.Remaining())
	}
	if n > 0 {
		req.Topics = make([]string, 0, n)
	}
	for i := 0; i < n; i++ {
		req.Topics = append(req.Topics, d.LegacyStrInto(tmqTopicLen))
	}
	req.WithTbName = d.I8() != 0
	req.AutoCommit = d.I8() != 0
	req.AutoCommitInterval = d.LegacyI32()
	req.ResetOffset = OffsetType(d.I8())
	req.EnableReplay = d.I8() != 0
	req.EnableBatchMeta = d.I8() != 0
	req.SessionTimeoutMs = d.LegacyI32()
	req.MaxPollIntervalMs = d.LegacyI32()
	req.User = d.LegacyStrInto(tmqUserLen)
	req.FQDN = d.LegacyStrInto(tmqFqdnLen)
	// The C's reader stops at the same place: the fields behind it are not on the wire, so trailing bytes
	// mean the message was built wrong rather than by an older client.
	if !d.IsEnd() {
		return nil, fmt.Errorf("%w: %d bytes left over", ErrBadTMQReq, d.Remaining())
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq subscribe: %w", err)
	}
	if !req.ResetOffset.Valid() {
		return nil, fmt.Errorf("%w: offset type %d", ErrBadTMQReq, req.ResetOffset)
	}
	return req, nil
}

// AskEpReq is SMqAskEpReq (tmsg.c:17202-17213): "which vgroups are mine now?". Unlike the subscribe it is a
// tencode message, and unlike every vnode message it carries no inner SMsgHead -- it goes to the mnode.
type AskEpReq struct {
	ConsumerID int64
	// Epoch is the consumer's current rebalance generation, which the mnode compares with its own to decide
	// whether this member still exists. An epoch the mnode does not know is how a kicked consumer learns it
	// was kicked.
	Epoch int32
	// GroupID is cgroup in the C struct, the group whose membership the answer describes.
	GroupID string
}

// Encode returns the message body.
func (r *AskEpReq) Encode() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I64(r.ConsumerID)
	e.I32(r.Epoch)
	e.CStr(clamp(r.GroupID, tmqGroupLen))
	e.End()
	return e.Bytes()
}

// DecodeAskEpReq reads what AskEpReq.Encode writes.
func DecodeAskEpReq(b []byte) (*AskEpReq, error) {
	d := wire.NewDecoder(b)
	d.Start()
	req := &AskEpReq{ConsumerID: d.I64(), Epoch: d.I32()}
	req.GroupID = d.CStr()
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq ask-ep request: %w", err)
	}
	return req, nil
}

// SubVgEp is SMqSubVgEp (tmsg.h:7777-7781): one vgroup of a subscribed topic, where to reach it, and the
// position the group has committed there.
type SubVgEp struct {
	VgID   int32
	Offset int64
	// EpSet holds the vnode's replicas. It is in the legacy layout -- a length-prefixed host rather than a
	// fixed 128-byte array -- which is what distinguishes this answer from, say, a routing answer.
	EpSet transport.EpSet
}

// SubTopicEp is SMqSubTopicEp (tmsg.h:7796-7800): the vgroups of one topic.
type SubTopicEp struct {
	// Topic and DB are fully qualified ("acctId.name"), matching what SubscribeReq sent up.
	Topic string
	DB    string
	Vgs   []SubVgEp
}

// AskEpRsp is SMqAskEpRsp (tmsg.h:7875-7893) with the header the mnode puts in front of it.
//
// The field order is the encoder's, not the struct's: the C declares code first and writes it last
// (tmsg.h:7880-7893), so a decoder that follows the struct reads the topic count as the code.
type AskEpRsp struct {
	Head   MqRspHead
	Topics []SubTopicEp
	// Code is the mnode's verdict on the ask. Absent on a 3.3.6.0 reply, where HasCode is false and Code is
	// zero -- which is the value the C initializes it to before reading.
	Code    int32
	HasCode bool
}

// DecodeAskEpRsp reads a complete endpoint answer: the 33-byte header, then the legacy body. tail says
// whether the trailing int32 code is expected, which is the one place in the TMQ path where a response
// decoder has to be told the generation. See the note at the top of this file.
func DecodeAskEpRsp(body []byte, tail bool) (*AskEpRsp, error) {
	head, err := DecodeMqRspHead(body)
	if err != nil {
		return nil, err
	}
	rsp := &AskEpRsp{Head: head}
	d := wire.NewDecoder(body[MqRspHeadLen:])
	n := int(d.LegacyI32())
	// Every topic costs at least two strings and a count, so a number the payload cannot hold is refused
	// before it becomes an allocation -- the check tDecodeSMqAskEpRsp added for the same reason (tmsg.c:24748).
	if n < 0 || n > d.Remaining()/askEpTopicMinLen {
		return nil, fmt.Errorf("%w: %d topics in %d bytes", ErrBadTMQRsp, n, d.Remaining())
	}
	if n > 0 {
		rsp.Topics = make([]SubTopicEp, 0, n)
	}
	for i := 0; i < n; i++ {
		t, err := decodeSubTopicEp(d)
		if err == nil && !tail {
			ncols := d.I32v()
			_ = d.I32v()
			if ncols < 0 || int(ncols) > d.Remaining()/9 {
				return nil, ErrBadTMQRsp
			}
			for j := int32(0); j < ncols; j++ {
				d.I8()
				d.I8()
				d.LegacyI32()
				d.U16()
				d.LegacyStr()
			}
		}
		if err != nil {
			return nil, fmt.Errorf("proto: tmq ask-ep topic %d: %w", i, err)
		}
		rsp.Topics = append(rsp.Topics, t)
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq ask-ep: %w", err)
	}
	// The code is a whole legacy int32 or nothing: Remaining is used rather than IsEnd because IsEnd also
	// reports a decode error, which the line above has already turned into its own message. A 3.4 answer that
	// stops short is truncated, not a 3.3 answer -- and 3.3.6.0 has no slot for the field at all.
	switch {
	case d.Remaining() >= 4:
		rsp.Code = d.LegacyI32()
		rsp.HasCode = true
	case tail:
		return nil, fmt.Errorf("%w: a 3.4 answer ends with a code", ErrBadTMQRsp)
	}
	return rsp, nil
}

// askEpTopicMinLen is a topic entry at its emptiest: two NUL-free strings at zero length (one varint byte
// each) plus the vgroup count. Shortening it would let a corrupt count through, lengthening it would refuse
// a topic with no vgroups.
const askEpTopicMinLen = 1 + 1 + 4

// vgrMinLen is a vgroup entry: its id, the committed offset, the two epset counts and one endpoint slot.
// All TSDB_MAX_REPLICA slots travel whether filled or not, so the floor is one slot plus the counts.
const vgrMinLen = 4 + 8 + 2 + 2

func decodeSubTopicEp(d *wire.Decoder) (SubTopicEp, error) {
	t := SubTopicEp{Topic: d.LegacyStrInto(tmqTopicLen), DB: d.LegacyStrInto(tmqDBNameLen)}
	n := int(d.LegacyI32())
	if n < 0 || n > d.Remaining()/vgrMinLen {
		return t, fmt.Errorf("%w: %d vgroups in %d bytes", ErrBadTMQRsp, n, d.Remaining())
	}
	if n > 0 {
		t.Vgs = make([]SubVgEp, 0, n)
	}
	for i := 0; i < n; i++ {
		vg := SubVgEp{VgID: d.LegacyI32(), Offset: d.LegacyI64()}
		es, err := decodeAskEpSEpSet(d)
		if err != nil {
			return t, fmt.Errorf("%w: vgroup %d: %w", ErrBadTMQRsp, i, err)
		}
		vg.EpSet = es
		t.Vgs = append(t.Vgs, vg)
	}
	return t, d.Err()
}

// decodeAskEpSEpSet reads a legacy endpoint set and applies the checks tDecodeSMqSubVgEp puts around it
// (tmsg.c:24664-24691), including the one that is not a check: an inUse the answer cannot mean is reset to
// the first endpoint rather than refused, because a mnode that has just moved a vgroup may name a replica it
// is about to drop.
func decodeAskEpSEpSet(d *wire.Decoder) (transport.EpSet, error) {
	es, err := transport.DecodeLegacySEpSet(d)
	if err != nil {
		return es, err
	}
	num := int8(len(es.Eps))
	if es.InUse < 0 || (num > 0 && es.InUse > num) {
		return es, fmt.Errorf("%w: inUse=%d numOfEps=%d", transport.ErrBadEpSet, es.InUse, num)
	}
	if es.InUse != 0 && (num == 0 || es.InUse == num) {
		es.InUse = 0
	}
	if num == 0 {
		es.Eps = nil
	}
	return es, nil
}

// EncodeAskEpRsp writes a complete endpoint answer, the counterpart of DecodeAskEpRsp, so a fake mnode can
// hand one to a real driver. tail says whether to append the int32 code a 3.4 reader requires.
func EncodeAskEpRsp(rsp *AskEpRsp, tail bool) ([]byte, error) {
	e := wire.NewEncoder()
	e.LegacyI32(int32(len(rsp.Topics)))
	for i := range rsp.Topics {
		t := &rsp.Topics[i]
		if err := encodeSubTopicEp(e, t); err != nil {
			return nil, fmt.Errorf("proto: tmq ask-ep topic %d: %w", i, err)
		}
		if !tail {
			e.I32v(0)
			e.I32v(0)
		}
	}
	if tail {
		e.LegacyI32(rsp.Code)
	}
	head := rsp.Head.Encode()
	return append(head, e.Bytes()...), nil
}

func encodeSubTopicEp(e *wire.Encoder, t *SubTopicEp) error {
	if len(t.Topic) > tmqTopicLen-1 {
		return fmt.Errorf("%w: topic %q is too long", ErrBadTMQReq, t.Topic)
	}
	if len(t.DB) > tmqDBNameLen-1 {
		return fmt.Errorf("%w: database %q is too long", ErrBadTMQReq, t.DB)
	}
	e.LegacyStr(t.Topic)
	e.LegacyStr(t.DB)
	e.LegacyI32(int32(len(t.Vgs)))
	for i := range t.Vgs {
		vg := &t.Vgs[i]
		if len(vg.EpSet.Eps) > transport.MaxReplicas {
			return fmt.Errorf("%w: vgroup %d has %d endpoints", ErrBadTMQReq, i, len(vg.EpSet.Eps))
		}
		e.LegacyI32(vg.VgID)
		e.LegacyI64(vg.Offset)
		transport.EncodeLegacySEpSet(e, vg.EpSet)
	}
	return nil
}
