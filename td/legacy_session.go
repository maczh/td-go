package td

import (
	"context"
	"fmt"

	"github.com/maczh/td-go/v2/proto"
)

// legacySession is the TDengine 2.x native route. It is deliberately separate
// from nativeSession because 2.x uses SRpcHead and variable query messages,
// while nativeSession speaks the 3.x transport and planner protocol.
type legacySession struct {
	conn *proto.LegacyConn
}

// connect performs the TDengine 2.x mnode CONNECT exchange.
func (s *legacySession) connect(ctx context.Context, req proto.LegacyConnectReq) (proto.LegacyConnectRsp, error) {
	if s == nil || s.conn == nil {
		return proto.LegacyConnectRsp{}, fmt.Errorf("td: TDengine 2.x native session is closed")
	}
	_, body, err := s.conn.Do(ctx, proto.LegacyRequest{MsgType: proto.LegacyMsgConnect, Body: proto.EncodeLegacyConnectReq(req)})
	if err != nil {
		return proto.LegacyConnectRsp{}, err
	}
	return proto.DecodeLegacyConnectRsp(body)
}

func openLegacySession(ctx context.Context, addr, user string) (*legacySession, error) {
	c, err := proto.DialLegacy(ctx, addr, user)
	if err != nil {
		return nil, fmt.Errorf("td: open TDengine 2.x native session: %w", err)
	}
	return &legacySession{conn: c}, nil
}

func (s *legacySession) close() error {
	if s == nil || s.conn == nil {
		return nil
	}
	return s.conn.Close()
}

func (s *legacySession) query(ctx context.Context, body []byte) (proto.LegacyQueryRsp, error) {
	if s == nil || s.conn == nil {
		return proto.LegacyQueryRsp{}, fmt.Errorf("td: TDengine 2.x native session is closed")
	}
	return s.conn.QueryLegacy(ctx, body)
}

func (s *legacySession) fetch(ctx context.Context, vgroup int32, handle uint64, free bool) (proto.LegacyRetrieveRsp, error) {
	if s == nil || s.conn == nil {
		return proto.LegacyRetrieveRsp{}, fmt.Errorf("td: TDengine 2.x native session is closed")
	}
	return s.conn.FetchLegacy(ctx, vgroup, handle, free)
}

// heartbeat issues the 2.x CM_HEARTBEAT keep-alive on the mnode session.
func (s *legacySession) heartbeat(ctx context.Context) (proto.LegacyHeartbeatRsp, error) {
	if s == nil || s.conn == nil {
		return proto.LegacyHeartbeatRsp{}, fmt.Errorf("td: TDengine 2.x native session is closed")
	}
	return s.conn.Heartbeat(ctx)
}
