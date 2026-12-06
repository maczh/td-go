// TMQ over the native protocol: the parts every consumer message shares.
//
// A consumer is not one connection. It introduces itself to the mnode (TDMT_MND_TMQ_SUBSCRIBE), asks the
// mnode which vgroups it now owns (TDMT_MND_TMQ_ASK_EP), and then talks to each of those vnodes directly
// (TDMT_VND_TMQ_CONSUME), reporting position to the mnode in a consumer heartbeat (TDMT_MND_TMQ_HB) and to
// each vnode when it wants an offset stored (TDMT_VND_TMQ_COMMIT_OFFSET). The messages differ from every
// other native message in one structural way: after the transport header they carry a second, fixed header,
// SMqRspHead, that the vnode fills in and that says what kind of answer follows. A poll can come back as
// data, as metadata, as both, as a batch of metadata, or as raw blocks, and the reply's message type is
// VND_TMQ_CONSUME in every case -- the discriminator lives in that header, not in the frame.
//
// The wire format is split the same way the message flow is. The mnode's two answers, the subscribe and the
// endpoint list, are still written with the legacy walker (see wire.LegacyStr), while everything the vnode
// sends is a tencode scope. Mixing them up is silent: the first field of one format decodes as a plausible
// value in the other.
//
// Version gate. td-go targets 3.3.6.0 and later, and the TMQ wire barely moved between that release and
// 3.4: SMqPollReq grew a trailing startTs (tmsg.c:20101 with ver-3.3.6.0's tmsg.c:9699), SMqDataRsp grew a
// trailing timeout, and SMqAskEpRsp grew a trailing code. The request side needs to be told which
// generation it is writing -- the same AtLeast34 the submit and heartbeat paths consult. The response side
// does not: each of those three readers tests for the field instead of assuming it
// (tDecodeMqDataRsp:t23837-23842), so one decoder covers both generations. The exception is the endpoint
// answer, whose reader requires the trailing code (tmsg.c:24770) -- a 3.3.6.0 reply without it is refused,
// which is the asymmetry noted where that decoder lives.

package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// MqRspHeadLen is sizeof(SMqRspHead) under tmsg.h's pack(push, 1).
const MqRspHeadLen = 33

// MqMsgType is SMqRspHead.mqMsgType (tcommon.h:138-144), which says how to read the scope behind the
// header. The client rejects a value outside this range before it decodes anything (clientTmq.c:1293).
type MqMsgType int8

const (
	// MqPollData is TMQ_MSG_TYPE__POLL_DATA_RSP: rows, as SMqDataRsp.
	MqPollData MqMsgType = 0
	// MqPollMeta is TMQ_MSG_TYPE__POLL_META_RSP: one metadata message, as SMqMetaRsp.
	MqPollMeta MqMsgType = 1
	// MqEpRsp is TMQ_MSG_TYPE__EP_RSP, the answer to an endpoint ask. It carries this header even though
	// the mnode, not a vnode, writes it.
	MqEpRsp MqMsgType = 2
	// MqPollDataMeta is TMQ_MSG_TYPE__POLL_DATA_META_RSP: rows plus the auto-create table requests, as
	// SMqDataRsp read by tDecodeSTaosxRsp.
	MqPollDataMeta MqMsgType = 3
	// MqWalInfo is TMQ_MSG_TYPE__WALINFO_RSP, the answer to TDMT_VND_TMQ_VG_WALINFO.
	MqWalInfo MqMsgType = 4
	// MqPollBatchMeta is TMQ_MSG_TYPE__POLL_BATCH_META_RSP: several metadata messages in one frame.
	MqPollBatchMeta MqMsgType = 5
	// MqPollRawData is TMQ_MSG_TYPE__POLL_RAW_DATA_RSP: the blocks a consumer asked for unreparsed,
	// which is what msg.consume.rawdata=1 buys.
	MqPollRawData MqMsgType = 6
)

func (t MqMsgType) String() string {
	switch t {
	case MqPollData:
		return "data"
	case MqPollMeta:
		return "meta"
	case MqEpRsp:
		return "ask-ep"
	case MqPollDataMeta:
		return "data-meta"
	case MqWalInfo:
		return "walinfo"
	case MqPollBatchMeta:
		return "batch-meta"
	case MqPollRawData:
		return "raw-data"
	default:
		return "mq-msg-type(" + strconv.Itoa(int(t)) + ")"
	}
}

// Valid says whether a header names a message the client knows how to read.
func (t MqMsgType) Valid() bool { return t >= MqPollData && t <= MqPollRawData }

var (
	// ErrBadTMQReq reports a consumer message td-go will not send: an offset whose type has no encoding,
	// a count that contradicts the values beside it, or a length the wire cannot carry.
	ErrBadTMQReq = errors.New("proto: tmq request is not encodable")
	// ErrBadTMQRsp reports a consumer message td-go cannot make sense of. The counts a response carries
	// are promises about the bytes behind them, so an over-promising reply is refused rather than walked.
	ErrBadTMQRsp = errors.New("proto: tmq response is not decodable")
)

// MqRspHead is SMqRspHead: the second header a TMQ answer carries between the transport frame and its
// tencode scope.
//
// The two versions of SMqRspHead that exist in the tree disagree about nothing; what matters for a driver
// is that the header is *not* tencode. Its fields are host-order integers at fixed offsets, so a reader has
// to know the layout rather than walk it.
type MqRspHead struct {
	Type MqMsgType
	// Code is the vnode's own error for this answer. A poll that failed at the vnode arrives as a
	// successful RPC with a non-zero code here, because one frame carries the answer to a request the
	// consumer may have sent long ago.
	Code int32
	// Epoch is the consumer group's rebalance generation. An answer whose epoch is no longer the consumer's
	// own is stale -- the group moved while the request was in flight -- and must be dropped rather than
	// acted on, since its vgroup may now belong to another member.
	Epoch int32
	// ConsumerID names the member the answer is for. A consumer that was dropped and re-added has a new
	// one, so a late reply about the old identity is as stale as a wrong epoch.
	ConsumerID int64
	// WalStartVer and WalEndVer are the WAL range the answer covers, which is how a consumer can tell that
	// it skipped records the vnode had to skip: a gap between its own offset and WalStartVer means data
	// was retained no longer than the consumer's poll interval.
	WalStartVer int64
	WalEndVer   int64
}

// DecodeMqRspHead reads the 33-byte header from the front of a TMQ answer. It has no padding.
func DecodeMqRspHead(b []byte) (MqRspHead, error) {
	if len(b) < MqRspHeadLen {
		return MqRspHead{}, fmt.Errorf("%w: %d bytes, the header alone is %d", ErrBadTMQRsp, len(b), MqRspHeadLen)
	}
	return MqRspHead{
		Type:        MqMsgType(b[0]),
		Code:        int32(binary.LittleEndian.Uint32(b[1:])),
		Epoch:       int32(binary.LittleEndian.Uint32(b[5:])),
		ConsumerID:  int64(binary.LittleEndian.Uint64(b[9:])),
		WalStartVer: int64(binary.LittleEndian.Uint64(b[17:])),
		WalEndVer:   int64(binary.LittleEndian.Uint64(b[25:])),
	}, nil
}

// Encode writes the header in the same layout, without padding, for the fake server and for fixtures.
func (h MqRspHead) Encode() []byte {
	b := make([]byte, MqRspHeadLen)
	b[0] = byte(h.Type)
	binary.LittleEndian.PutUint32(b[1:], uint32(h.Code))
	binary.LittleEndian.PutUint32(b[5:], uint32(h.Epoch))
	binary.LittleEndian.PutUint64(b[9:], uint64(h.ConsumerID))
	binary.LittleEndian.PutUint64(b[17:], uint64(h.WalStartVer))
	binary.LittleEndian.PutUint64(b[25:], uint64(h.WalEndVer))
	return b
}

// OffsetType is the low nibble of the first byte of an encoded STqOffsetVal (tmsg.h:7283-7290), where a
// position a consumer is asked to start from and a position it has reached share one field.
type OffsetType int8

const (
	// ResetNone, ResetEarliest and ResetLatest are the auto.offset.reset settings, which travel as the
	// request offset of a poll when the server has no committed position for a vgroup.
	ResetNone     OffsetType = -3
	ResetEarliest OffsetType = -2
	ResetLatest   OffsetType = -1
	// LogOffset is a position in the write-ahead log: a version, nothing else. It is the only offset type
	// an answer to an ordinary poll carries.
	LogOffset OffsetType = 1
	// SnapshotData and SnapshotMeta are positions inside a topic's snapshot read, which only a consumer with
	// experimental.snapshot.enable=1 sees. Together they are how a snapshot survives a restart: the data
	// offset says where in the table's rows to resume, the meta offset where in the metadata stream.
	SnapshotData OffsetType = 2
	SnapshotMeta OffsetType = 3
)

func (t OffsetType) String() string {
	switch t {
	case ResetNone:
		return "none"
	case ResetEarliest:
		return "earliest"
	case ResetLatest:
		return "latest"
	case LogOffset:
		return "log"
	case SnapshotData:
		return "snapshot-data"
	case SnapshotMeta:
		return "snapshot-meta"
	default:
		return "offset-type(" + strconv.Itoa(int(t)) + ")"
	}
}

// Valid says whether an offset type has an encoding. Three reset values and three positions are defined;
// anything else would be written as a byte no reader maps back to a field list.
func (t OffsetType) Valid() bool {
	switch t {
	case ResetNone, ResetEarliest, ResetLatest, LogOffset, SnapshotData, SnapshotMeta:
		return true
	default:
		return false
	}
}

// SnapshotOffset says whether a position is inside a snapshot read, which is what decides whether the
// encoded value carries a table uid, a timestamp and a primary key instead of a WAL version.
func (t OffsetType) Snapshot() bool { return t == SnapshotData || t == SnapshotMeta }

// Committable says whether a position may be stored. The vnode takes only a WAL version or a snapshot
// position and answers a reset directive with TSDB_CODE_INVALID_MSG (tqProcessOffsetCommitReq,
// tqInterface.c:69-84): auto.offset.reset is a policy for a group with no position, not a position itself.
func (t OffsetType) Committable() bool { return t == LogOffset || t.Snapshot() }

// TQOffsetEncVer is TQ_OFFSET_VERSION (tmsg.h:7298), the version packed into the high nibble of an
// offset's type byte. Version 1 added the primary key to a snapshot offset (tmsg.c:23453).
const TQOffsetEncVer int8 = 1

// OffsetVal is STqOffsetVal (tmsg.h:7300-7314), a position in one vgroup's stream.
//
// The C overlays the fields in a union: a log position uses Version, a snapshot position uses UID, TS and
// the primary key, and a reset directive uses none of them. This struct keeps them side by side and lets
// Type say which group means anything, which is what tEncodeSTqOffsetVal does when it branches on Type
// (tmsg.c:23420-23434).
type OffsetVal struct {
	Type OffsetType
	// Ver is the encoding version that travelled in the high nibble: TQOffsetEncVer on a value td-go
	// writes, and whatever the peer wrote on a value it reads. A snapshot offset whose Ver is below
	// TQOffsetEncVer carries no primary key, and the fields below it are zero because the reader never
	// reached them (tmsg.c:23453-23466). Reset values, written raw, read back as 0.
	Ver int8
	// Version is a WAL version: the offset of the next record to read. Only LogOffset carries it.
	Version int64
	// UID is the table the snapshot is over, TS the row's timestamp. Only the snapshot types carry them.
	UID int64
	TS  int64
	// PKType is the primary key's column type. A variable-length key travels as PK, anything else as the
	// eight bytes of PKInt (tmsg.c:23424-23428).
	PKType types.Type
	PK     []byte
	PKInt  int64
}

// LogOffsetAt builds the position a consumer reports after reading a WAL record.
func LogOffsetAt(version int64) OffsetVal {
	return OffsetVal{Type: LogOffset, Ver: TQOffsetEncVer, Version: version}
}

// encode writes the value with the field order and packing of tEncodeSTqOffsetVal (tmsg.c:23415).
func (o OffsetVal) encode(e *wire.Encoder) {
	// A negative type cannot be packed: -1 as (ver<<4)|-1 would collide with a positive type, so the
	// client writes the reset directives raw and the reader tells them apart by sign (tmsg.c:23419).
	if o.Type < 0 {
		e.I8(int8(o.Type))
		return
	}
	e.I8((TQOffsetEncVer << 4) | int8(o.Type))
	switch o.Type {
	case SnapshotData, SnapshotMeta:
		e.I64(o.UID)
		e.I64(o.TS)
		e.I8(int8(o.PKType))
		if o.PKType.IsVarLen() {
			e.Binary(o.PK)
		} else {
			e.I64(o.PKInt)
		}
	case LogOffset:
		e.I64(o.Version)
	}
}

// decodeOffsetVal reads the value, the mirror of tDecodeSTqOffsetVal (tmsg.c:23439). It stops at the first
// malformed field and leaves the caller's decoder holding the error, as the rest of this package does.
func decodeOffsetVal(d *wire.Decoder) OffsetVal {
	raw := d.I8()
	o := OffsetVal{Type: OffsetType(raw)}
	if raw > 0 {
		o.Ver = raw >> 4
		o.Type = OffsetType(raw & 0x0f)
	}
	switch o.Type {
	case SnapshotData, SnapshotMeta:
		o.UID = d.I64()
		o.TS = d.I64()
		// The primary key arrived with version 1. An older snapshot offset stops after the timestamp, and
		// a reader that assumed the key was there would read the next field as a type byte.
		if o.Ver >= TQOffsetEncVer {
			o.PKType = types.Type(d.I8())
			if o.PKType.IsVarLen() {
				o.PK = d.Binary()
			} else {
				o.PKInt = d.I64()
			}
		}
	case LogOffset:
		o.Version = d.I64()
	}
	return o
}

// check rejects the offset types this codec has no bytes for, which is what a request encoder calls before
// it commits anything to the buffer.
func (o OffsetVal) check() error {
	if !o.Type.Valid() {
		return fmt.Errorf("%w: unknown offset type %d", ErrBadTMQReq, o.Type)
	}
	if o.Type.Snapshot() && len(o.PK) > maxInt32 {
		return fmt.Errorf("%w: primary key of %d bytes", ErrBadTMQReq, len(o.PK))
	}
	return nil
}

// subKeySeparator is TMQ_SEPARATOR (tdef.h), the character between a group id and a topic name in the key
// that identifies one consumer's subscription to one vgroup.
const subKeySeparator = ":"

// SubKey is SMqClientVg's key and the subKey field of a poll (clientTmq.c:1339-1358): the group id, the
// separator, the fully qualified topic name. It is the only thing a vnode keys a subscription stream by, so
// two consumers in different groups reading the same topic reach the same stream without colliding.
//
// A group id may not contain the separator -- tmq_conf_set rejects one that does (clientTmqConf.c:128-135),
// because a key is split at its first separator on the way back.
func SubKey(groupID, topicFQN string) string {
	return groupID + subKeySeparator + topicFQN
}

// SplitSubKey is the other half of SubKey, for reading a subKey the server echoed back.
func SplitSubKey(key string) (groupID, topicFQN string, ok bool) {
	for i := 0; i < len(key); i++ {
		if key[i] == ':' {
			return key[:i], key[i+1:], true
		}
	}
	return "", "", false
}
