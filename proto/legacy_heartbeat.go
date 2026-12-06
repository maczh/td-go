package proto

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
)

// LegacyHeartbeatMsg is the TDengine 2.x SHeartBeatMsg sent to the mnode as
// the client keep-alive. The C client (tscBuildHeartBeatMsg +
// tscBuildQueryStreamDesc) fills only pid and appName; the query/stream
// descriptor arrays stay empty for an idle connection, so the wire message is
// exactly the 53-byte pack(1) header (TSDB_APPNAME_LEN == TSDB_UNI_LEN == 24).
type LegacyHeartbeatMsg struct {
	ConnID  uint32
	PID     int32
	AppName string
}

const (
	legacyHeartbeatMsgLen  = 1 + 12 + 4 + 4 + 4 + 4 + legacyAppLen
	legacyHeartbeatRspLen  = 1 + 4 + 4 + 4 + 4 + 4 + 1 + legacyEpSetLen
	legacyEpSetMaxReplicas = legacyEpCount
	legacyEpFqdnLen        = legacyFqdnLen
)

// EncodeLegacyHeartbeatMsg serializes SHeartBeatMsg (network byte order).
func EncodeLegacyHeartbeatMsg(m LegacyHeartbeatMsg) []byte {
	b := make([]byte, legacyHeartbeatMsgLen)
	// b[0] extend and b[1:13] clientVer stay zero, as in the C client.
	binary.BigEndian.PutUint32(b[13:], m.ConnID)
	binary.BigEndian.PutUint32(b[17:], uint32(m.PID))
	// numOfQueries@21 and numOfStreams@25: zero (no live SSqlObj entries).
	copy(b[29:], m.AppName)
	return b
}

// Heartbeat sends CM_HEARTBEAT(103) on the connected mnode session, mirroring
// the C client's activity-timer keep-alive (tscBuildHeartBeatMsg). The 2.x
// server keys the session off the RPC handle, so the body carries only the
// zero-padded header plus pid/appName.
func (c *LegacyConn) Heartbeat(ctx context.Context) (LegacyHeartbeatRsp, error) {
	if !c.Connected() {
		return LegacyHeartbeatRsp{}, ErrLegacyNotConnected
	}
	_, body, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgHeartbeat, Body: EncodeLegacyHeartbeatMsg(LegacyHeartbeatMsg{PID: int32(os.Getpid()), AppName: "td-go"})})
	if err != nil {
		return LegacyHeartbeatRsp{}, err
	}
	return DecodeLegacyHeartbeatRsp(body)
}

// LegacyHeartbeatRsp is the decoded SHeartBeatRsp, including the mgmt epSet
// the client uses to follow mnode redirects.
type LegacyHeartbeatRsp struct {
	QueryID        uint32
	StreamID       uint32
	TotalDnodes    uint32
	OnlineDnodes   uint32
	ConnID         uint32
	KillConnection bool
	EpSetInUse     int8
	EpSet          []LegacyEp
}

// DecodeLegacyHeartbeatRsp parses the 674-byte SHeartBeatRsp body.
func DecodeLegacyHeartbeatRsp(b []byte) (LegacyHeartbeatRsp, error) {
	if len(b) < legacyHeartbeatRspLen {
		return LegacyHeartbeatRsp{}, fmt.Errorf("proto: legacy heartbeat response has %d bytes, want %d", len(b), legacyHeartbeatRspLen)
	}
	r := LegacyHeartbeatRsp{
		QueryID:        binary.BigEndian.Uint32(b[1:]),
		StreamID:       binary.BigEndian.Uint32(b[5:]),
		TotalDnodes:    binary.BigEndian.Uint32(b[9:]),
		OnlineDnodes:   binary.BigEndian.Uint32(b[13:]),
		ConnID:         binary.BigEndian.Uint32(b[17:]),
		KillConnection: b[21] != 0,
		EpSetInUse:     int8(b[22]),
	}
	n := int(b[23])
	if n < 0 || n > legacyEpSetMaxReplicas {
		return LegacyHeartbeatRsp{}, fmt.Errorf("proto: legacy heartbeat epSet has %d endpoints, want 0..%d", n, legacyEpSetMaxReplicas)
	}
	for i := 0; i < n; i++ {
		port := binary.BigEndian.Uint16(b[24+2*i:])
		fqdn := b[34+i*legacyEpFqdnLen : 34+(i+1)*legacyEpFqdnLen]
		end := 0
		for end < len(fqdn) && fqdn[end] != 0 {
			end++
		}
		r.EpSet = append(r.EpSet, LegacyEp{FQDN: string(fqdn[:end]), Port: port})
	}
	return r, nil
}
