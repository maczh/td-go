// TMQ part 4: the two messages a consumer sends that carry no records -- the position it reached in one
// vgroup, and the heartbeat that keeps the assignment.
//
// Neither one is a scope in the place a reader expects one, and the two differ from each other. A commit is
// an inner SMsgHead followed by three bare fields: doSendCommitMsg (clientTmqCommit.c:94-118) sizes the
// message with tEncodeSize(tEncodeMqVgOffset, ...), allocates sizeof(SMsgHead) plus that many bytes, and
// encodes into the tail without tStartEncode, and the vnode decodes from the same offset
// (tqProcessOffsetCommitReq, tqInterface.c:51-63). A heartbeat, which goes to the mnode rather than a vnode,
// is an ordinary tencode scope with no inner head (tSerializeSMqHbReq, tmsg.c:17316).
//
// Both codecs are byte-identical in 3.3.6.0 and 3.4.4.2 -- the only pair in the TMQ flow that needs no
// generation flag. The readers still treat their last fields as optional tails (pollFlag at tmsg.c:17394,
// debugFlag at tmsg.c:17300), so a frame that stops early decodes rather than failing.
//
// What a heartbeat is for decides what a driver must put in it. The mnode resets the consumer's poll clock
// only when pollFlag is set (mndProcessMqHbReq, mndConsumer.c:346-353): the flag means "the application
// called poll since the last heartbeat", and a client that sends 1 unconditionally keeps a consumer that is
// not reading alive past max.poll.interval.ms, which is the failure the setting exists to catch. The reported
// positions are stored on the subscribe object (storeOffsetRows, mndConsumer.c:around the hb handler) and are
// what the server-side views of a consumer group show, so they are worth sending even though a commit is what
// makes a position durable.

package proto

import (
	"encoding/binary"
	"fmt"

	"github.com/maczh/td-go/v2/wire"
)

// CommitOffsetReq is SMqVgOffset (tmsg.h:7352-7355) framed the way a vnode message is: the inner SMsgHead
// carries the vgroup id, and the fields behind it are tEncodeMqVgOffset (tmsg.c:23553) -- the offset, its
// subKey, the consumer -- with no scope around them.
//
// The C struct's markWal exists in the source and is not written (tmsg.c:23557 is commented out), so this
// type has no field for it.
type CommitOffsetReq struct {
	// VgID goes in the inner SMsgHead, exactly as a poll does. An offset is per vgroup: committing "the
	// consumer's position" means one message per partition the consumer holds.
	VgID int32
	// SubKey is groupID + ":" + topicFQN, the stream the vnode keys its saved position by. The C builds it
	// with snprintf into TSDB_SUBSCRIBE_KEY_LEN bytes (clientTmqCommit.c:95-96).
	SubKey     string
	ConsumerID int64
	// Offset is the position to store, which is the rspOffset of the answer the application finished reading
	// rather than the reqOffset of the poll that fetched it.
	Offset OffsetVal
}

// Encode writes the message. A reset directive is refused here because the vnode refuses it:
// tqProcessOffsetCommitReq takes only TMQ_OFFSET__LOG and the two snapshot types and answers anything else
// with TSDB_CODE_INVALID_MSG (tqInterface.c:69-84). A consumer that has not read yet has no position to
// commit, which is a caller error rather than a wire one.
func (r CommitOffsetReq) Encode() ([]byte, error) {
	if err := r.Offset.check(); err != nil {
		return nil, err
	}
	if !r.Offset.Type.Committable() {
		return nil, fmt.Errorf("%w: cannot commit a %s position", ErrBadTMQReq, r.Offset.Type)
	}
	if len(r.SubKey) > tmqSubKeyLen-1 {
		return nil, fmt.Errorf("%w: subKey %q is %d characters", ErrBadTMQReq, r.SubKey, len(r.SubKey))
	}
	e := wire.NewEncoder()
	r.Offset.encode(e)
	e.CStr(clamp(r.SubKey, tmqSubKeyLen))
	e.I64(r.ConsumerID)
	return msgHeadFrame(e.Bytes(), r.VgID), nil
}

// DecodeCommitOffsetReq reads what Encode writes, the field list of tDecodeMqVgOffset (tmsg.c:23560). The
// fake vnode needs the whole message: it answers a commit whose offset type is a reset with the same
// TSDB_CODE_INVALID_MSG the real one returns, and that decision belongs to whoever reads the frame.
func DecodeCommitOffsetReq(body []byte) (*CommitOffsetReq, error) {
	if len(body) < msgHeadLen {
		return nil, fmt.Errorf("%w: %d bytes, the head alone is %d", ErrBadTMQRsp, len(body), msgHeadLen)
	}
	r := &CommitOffsetReq{VgID: int32(binary.BigEndian.Uint32(body[4:]))}
	d := wire.NewDecoder(body[msgHeadLen:])
	r.Offset = decodeOffsetVal(d)
	r.SubKey = d.CStr()
	r.ConsumerID = d.I64()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq commit: %w", err)
	}
	if !r.Offset.Type.Valid() {
		return nil, fmt.Errorf("%w: offset type %d", ErrBadTMQRsp, r.Offset.Type)
	}
	if len(r.SubKey) > tmqSubKeyLen-1 {
		return nil, fmt.Errorf("%w: subKey of %d characters", ErrBadTMQRsp, len(r.SubKey))
	}
	if !r.Offset.Type.Committable() {
		return nil, fmt.Errorf("%w: cannot commit a %s position", ErrBadTMQRsp, r.Offset.Type)
	}
	return r, nil
}

// HbOffsetRow is OffsetRows (tmsg.h:7904-7909): what one vgroup of one topic reported.
//
// The encoder's order is not the struct's declaration order: tSerializeSMqHbReq writes the vg id, the row
// count, the offset, then the WAL end version (tmsg.c:17334-17337), and the reader follows the encoder.
type HbOffsetRow struct {
	VgID int32
	// Rows is the number of records delivered from this vgroup since the consumer took it over
	// (SMqClientVg's numOfRows), which is what makes the server-side view of a group readable.
	Rows int64
	// Offset is the position the consumer would poll from next, the answer's rspOffset.
	Offset OffsetVal
	// Ever is the WAL end version of the last answer, or 0 when the consumer has never seen one -- the C
	// turns an unset walVerEnd of -1 into 0 before encoding (buildVgHeartbeatData).
	Ever int64
}

// HbTopic is TopicOffsetRows (tmsg.h:7912-7915): one topic's rows, under its fully qualified name.
type HbTopic struct {
	Topic string
	Rows  []HbOffsetRow
}

// MqHbReq is SMqHbReq (tmsg.h:7917-7922). No SMsgHead: this goes to the mnode, which reads the RPC content as
// the scope directly.
type MqHbReq struct {
	ConsumerID int64
	// Epoch is the rebalance generation the report was built under. The mnode does not compare it, but a
	// consumer that reports a stale generation is describing partitions it no longer holds, so td-go only
	// ever sends the current one.
	Epoch int32
	// Topics is empty before the first ask-ep, which is a valid report: the heartbeat's job at that point is
	// only to keep the session alive.
	Topics   []HbTopic
	PollFlag bool
}

// Encode writes the scope. The row counts come from the slices, so a caller cannot declare a topic with a
// count that contradicts it.
func (r *MqHbReq) Encode() ([]byte, error) {
	for _, t := range r.Topics {
		if len(t.Topic) > tmqTopicLen-1 {
			return nil, fmt.Errorf("%w: topic %q is %d characters", ErrBadTMQReq, t.Topic, len(t.Topic))
		}
		for i := range t.Rows {
			if err := t.Rows[i].Offset.check(); err != nil {
				return nil, fmt.Errorf("proto: topic %q row %d: %w", t.Topic, i, err)
			}
		}
	}
	e := wire.NewEncoder()
	e.Start()
	e.I64(r.ConsumerID)
	e.I32(r.Epoch)
	e.I32(int32(len(r.Topics)))
	for _, t := range r.Topics {
		e.CStr(t.Topic)
		e.I32(int32(len(t.Rows)))
		for _, row := range t.Rows {
			e.I32(row.VgID)
			e.I64(row.Rows)
			row.Offset.encode(e)
			e.I64(row.Ever)
		}
	}
	e.I8(boolByte(r.PollFlag))
	e.End()
	return e.Bytes(), nil
}

// hbRowMinLen is the shortest row this reader accepts: an id, a count, an offset of one byte (a reset, which
// the C encodes and a client would never report) and a WAL end version.
const hbRowMinLen = 4 + 8 + 1 + 8

// DecodeMqHbReq reads the request, the field list of tDeserializeSMqHbReq (tmsg.c:17356). The fake mnode and
// the tests use it; a real consumer never reads its own request.
func DecodeMqHbReq(body []byte) (*MqHbReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	req := &MqHbReq{ConsumerID: d.I64(), Epoch: d.I32()}
	n := int(d.I32())
	if n < 0 || n > d.Remaining()/6 {
		return nil, fmt.Errorf("%w: %d topics in %d bytes", ErrBadTMQRsp, n, d.Remaining())
	}
	if n > 0 {
		req.Topics = make([]HbTopic, 0, n)
	}
	for i := 0; i < n; i++ {
		var t HbTopic
		t.Topic = d.CStr()
		m := int(d.I32())
		if m < 0 || m > d.Remaining()/hbRowMinLen {
			return nil, fmt.Errorf("%w: %d rows in %d bytes", ErrBadTMQRsp, m, d.Remaining())
		}
		if m > 0 {
			t.Rows = make([]HbOffsetRow, 0, m)
		}
		for j := 0; j < m; j++ {
			var row HbOffsetRow
			row.VgID = d.I32()
			row.Rows = d.I64()
			row.Offset = decodeOffsetVal(d)
			row.Ever = d.I64()
			if !row.Offset.Type.Valid() {
				return nil, fmt.Errorf("%w: offset type %d", ErrBadTMQRsp, row.Offset.Type)
			}
			t.Rows = append(t.Rows, row)
		}
		req.Topics = append(req.Topics, t)
	}
	// pollFlag is the optional tail the C tests for (tmsg.c:17394). Absent means the consumer never polled,
	// which is the same answer false gives.
	if !d.IsEnd() {
		req.PollFlag = d.I8() != 0
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq heartbeat: %w", err)
	}
	return req, nil
}

// TopicPrivilege is STopicPrivilege (tmsg.h:7924-7927): whether the user behind the consumer may still read
// one topic. The mnode answers with one entry per topic the consumer holds (checkPrivilege, mndConsumer.c).
type TopicPrivilege struct {
	Topic       string
	NoPrivilege bool
}

// MqHbRsp is SMqHbRsp (tmsg.h:7929-7933). DebugFlag is the server's own tqClientDebugFlag echoed so an
// operator can turn on client logging without a restart; td-go records it and does not act on it.
type MqHbRsp struct {
	Privileges []TopicPrivilege
	DebugFlag  int32
	// HasDebugFlag says whether the answer carried the field. Both generations write it, so false means a
	// truncated or foreign frame rather than an old server.
	HasDebugFlag bool
}

// Encode writes the answer for the fake mnode.
func (r *MqHbRsp) Encode() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I32(int32(len(r.Privileges)))
	for _, p := range r.Privileges {
		e.CStr(p.Topic)
		e.I8(boolByte(p.NoPrivilege))
	}
	if r.HasDebugFlag {
		e.I32(r.DebugFlag)
	}
	e.End()
	return e.Bytes()
}

// privMinLen is the shortest privilege entry: an empty topic name costs a length byte and a terminator, and
// the flag is one more.
const privMinLen = 1 + 1 + 1

// DecodeMqHbRsp reads the answer, the field list of tDeserializeSMqHbRsp (tmsg.c:17276).
//
// A revoked topic is reported rather than silently dropped: continuing to poll a topic the user lost the
// right to read produces an error on every poll, and the consumer's own error is the one the application
// should see.
func DecodeMqHbRsp(body []byte) (*MqHbRsp, error) {
	d := wire.NewDecoder(body)
	d.Start()
	rsp := &MqHbRsp{}
	n := int(d.I32())
	if n < 0 || n > d.Remaining()/privMinLen {
		return nil, fmt.Errorf("%w: %d privileges in %d bytes", ErrBadTMQRsp, n, d.Remaining())
	}
	if n > 0 {
		rsp.Privileges = make([]TopicPrivilege, 0, n)
	}
	for i := 0; i < n; i++ {
		p := TopicPrivilege{Topic: d.CStr(), NoPrivilege: d.I8() != 0}
		if len(p.Topic) > tmqTopicLen-1 {
			return nil, fmt.Errorf("%w: topic of %d characters", ErrBadTMQRsp, len(p.Topic))
		}
		rsp.Privileges = append(rsp.Privileges, p)
	}
	if !d.IsEnd() {
		rsp.DebugFlag = d.I32()
		rsp.HasDebugFlag = true
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: tmq heartbeat response: %w", err)
	}
	return rsp, nil
}

// Revoked collects the topics the answer says the consumer may no longer read, in the order the mnode sent
// them. A nil return means every topic is still readable, which is the common case.
func (r *MqHbRsp) Revoked() []string {
	var out []string
	for _, p := range r.Privileges {
		if p.NoPrivilege {
			out = append(out, p.Topic)
		}
	}
	return out
}
