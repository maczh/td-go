package proto

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/wire"
)

const subQueryHeadLen = 8 // SMsgHead: network-order contLen and vgId.

var ErrBadSubQuery = errors.New("proto: invalid subquery request")

// SubQueryReq is the scheduler-to-qnode request carrying one already planned physical subquery.
// It translates tSerializeSSubQueryMsg's common non-correlated path; downstream endpoints and the
// optional correlation/follower-read tails are intentionally explicit fields so future plan nodes
// can add them without changing the legacy prefix.
type SubQueryReq struct {
	VGroupID       int32
	SID            uint64
	QueryID        uint64
	TaskID         uint64
	RefID          int64
	ExecID         int32
	MsgMask        int32
	SubQType       int32
	TaskType       int8
	Explain        bool
	NeedFetch      bool
	Compress       bool
	SQL            string
	Plan           []byte
	ClientID       uint64
	FirstDayOfWeek int8
	TxnID          int64
	Legacy         bool // TDengine 3.3.6.0 ends after clientId; 3.4 adds subQType and the endpoint tail.
}

// Encode writes SSubQueryMsg including its network-order SMsgHead and tencode frame.
// The SQL field in the server message is diagnostic metadata; Plan must be a serialized physical
// subplan produced by the client planner, never the SQL string itself.
func (r SubQueryReq) Encode() ([]byte, error) {
	if r.VGroupID < 0 || len(r.SQL) > 1<<20 || len(r.Plan) == 0 || uint64(len(r.Plan)) > uint64(^uint32(0)) {
		return nil, fmt.Errorf("%w: vgroup, SQL, or plan length", ErrBadSubQuery)
	}
	e := wire.NewEncoder()
	e.Start()
	e.U64(r.SID)
	e.U64(r.QueryID)
	e.U64(r.TaskID)
	e.I64(r.RefID)
	e.I32(r.ExecID)
	e.I32(r.MsgMask)
	if !r.Legacy {
		e.I32(r.SubQType)
	}
	e.I8(r.TaskType)
	e.Bool(r.Explain)
	e.Bool(r.NeedFetch)
	e.Bool(r.Compress)
	e.U32(uint32(len(r.SQL)))
	if r.SQL != "" {
		e.Binary(append([]byte(r.SQL), 0))
	}
	e.U32(uint32(len(r.Plan)))
	e.Binary(r.Plan)
	e.U64(r.ClientID)
	if !r.Legacy {
		e.I32(0) // subEndPoints; leaf scans have no downstream query nodes.
		e.I8(r.FirstDayOfWeek)
		e.I64(r.TxnID)
	}
	e.End()
	frame := e.Bytes()
	body := make([]byte, subQueryHeadLen, subQueryHeadLen+len(frame))
	binary.BigEndian.PutUint32(body[0:4], uint32(len(body)+len(frame)))
	binary.BigEndian.PutUint32(body[4:8], uint32(r.VGroupID))
	body = append(body, frame...)
	return body, nil
}
