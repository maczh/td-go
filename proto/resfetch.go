package proto

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/wire"
)

var ErrBadResFetch = errors.New("proto: invalid result fetch request")

// ResFetchReq is the non-streaming SResFetchReq used by the scheduler to pull the
// next result block from a query node. It intentionally exposes the scheduler
// identity tuple: a fetch cannot be reconstructed from a query ID alone.
type ResFetchReq struct {
	VGroupID            int32
	SID                 uint64
	QueryID             uint64
	TaskID              uint64
	SrcTaskID           uint64
	BlockIdx            uint64
	ExecID              int32
	ClientID            uint64
	Reset               bool
	DynTableName        bool
	ForceFetchCompleted bool
	Legacy              bool // 3.3.6.0 carries only the base request through clientId.
}

// TaskDropReq is the scheduler's cleanup request for a query task.
type TaskDropReq struct {
	VGroupID int32
	SID      uint64
	QueryID  uint64
	ClientID uint64
	TaskID   uint64
	RefID    int64
	ExecID   int32
}

// Encode writes STaskDropReq, used when Rows.Close abandons or finishes a task.
func (r TaskDropReq) Encode() ([]byte, error) {
	if r.VGroupID < 0 || r.SID == 0 || r.QueryID == 0 || r.TaskID == 0 {
		return nil, fmt.Errorf("%w: missing drop-task identity", ErrBadResFetch)
	}
	e := wire.NewEncoder()
	e.Start()
	e.U64(r.SID)
	e.U64(r.QueryID)
	e.U64(r.TaskID)
	e.I64(r.RefID)
	e.I32(r.ExecID)
	e.U64(r.ClientID)
	e.End()
	frame := e.Bytes()
	body := make([]byte, 8, 8+len(frame))
	binary.BigEndian.PutUint32(body[:4], uint32(8+len(frame)))
	binary.BigEndian.PutUint32(body[4:], uint32(r.VGroupID))
	return append(body, frame...), nil
}

// Encode writes the common SMsgHead and the base tEncodeSResFetchReq payload.
// Stream runtime state, operator parameters, and optional stream tail frames
// are unsupported here; normal SQL table scans do not need them.
func (r ResFetchReq) Encode() ([]byte, error) {
	if r.VGroupID < 0 || r.SID == 0 || r.QueryID == 0 || r.TaskID == 0 {
		return nil, fmt.Errorf("%w: missing vgroup or query identity", ErrBadResFetch)
	}
	e := wire.NewEncoder()
	e.Start()
	e.U64(r.SID)
	e.U64(r.QueryID)
	e.U64(r.TaskID)
	if !r.Legacy {
		e.U64(r.SrcTaskID)
		e.U64(r.BlockIdx)
	}
	e.I32(r.ExecID)
	e.I32(0) // pOpParam absent
	e.U64(r.ClientID)
	if !r.Legacy {
		e.I32(0) // pStRtFuncInfo absent
		e.Bool(r.Reset)
		e.Bool(r.DynTableName)
		e.Bool(r.ForceFetchCompleted)
	}
	e.End()

	frame := e.Bytes()
	body := make([]byte, 8, 8+len(frame))
	binary.BigEndian.PutUint32(body[:4], uint32(8+len(frame)))
	binary.BigEndian.PutUint32(body[4:], uint32(r.VGroupID))
	body = append(body, frame...)
	return body, nil
}
