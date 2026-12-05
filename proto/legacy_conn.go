package proto

import (
	"context"
	"crypto/md5"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"time"
)

// LegacyConn is a minimal TDengine 2.x RPC/TCP session. Requests are serialized
// because the old SRpcHead has only a 16-bit transaction ID and no 3.x sequence
// correlation contract.
type LegacyConn struct {
	c         net.Conn
	user      string
	password  string
	linkUID   uint32
	ownID     uint32
	peerID    uint32
	probed    bool
	connected bool
	tran      uint16
}

// LegacyRequest is one 2.x RPC message. MsgType is the TSDB message type.
type LegacyRequest struct {
	MsgType uint8
	Body    []byte
}

const (
	legacyProbeMsg    uint8 = 104
	legacyProbeRspMsg uint8 = 105
)

// ProbeLegacy establishes the server-side RPC connection state used by the 2.x
// C client before CONNECT. The probe body is the four-byte code field.
func (c *LegacyConn) ProbeLegacy(ctx context.Context) error {
	_, _, err := c.Do(ctx, LegacyRequest{MsgType: legacyProbeMsg, Body: make([]byte, 4)})
	if err == nil {
		c.probed = true
	}
	return err
}

// ConnectLegacy performs the TDengine 2.x client handshake in the same order as
// the C client: establish the RPC peer state, then authenticate CONNECT.
func (c *LegacyConn) ConnectLegacy(ctx context.Context, req LegacyConnectReq) (LegacyConnectRsp, error) {
	if !c.probed {
		if err := c.ProbeLegacy(ctx); err != nil {
			return LegacyConnectRsp{}, err
		}
	}
	_, body, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgConnect, Body: EncodeLegacyConnectReq(req)})
	if err != nil {
		return LegacyConnectRsp{}, err
	}
	rsp, err := DecodeLegacyConnectRsp(body)
	if err != nil {
		return LegacyConnectRsp{}, err
	}
	c.connected = true
	return rsp, nil
}

// DialLegacy opens a 2.x native TCP session.
func DialLegacy(ctx context.Context, addr, user string) (*LegacyConn, error) {
	return dialLegacy(ctx, addr, user, "")
}

// DialLegacyAuth opens a TDengine 2.x session and enables the legacy RPC MD5
// digest used by taosd when a password is configured.
func DialLegacyAuth(ctx context.Context, addr, user, password string) (*LegacyConn, error) {
	return dialLegacy(ctx, addr, user, password)
}

func dialLegacy(ctx context.Context, addr, user, password string) (*LegacyConn, error) {
	var d net.Dialer
	c, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("proto: dial legacy %s: %w", addr, err)
	}
	return &LegacyConn{c: c, user: user, password: password, linkUID: uint32(time.Now().UnixNano()), ownID: 1}, nil
}

// Close closes the underlying 2.x TCP connection.
func (c *LegacyConn) Close() error {
	if c == nil || c.c == nil {
		return nil
	}
	return c.c.Close()
}

// Do writes one legacy RPC request and reads its response.
func (c *LegacyConn) Do(ctx context.Context, req LegacyRequest) (LegacyRPCHeader, []byte, error) {
	if c == nil || c.c == nil {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy connection is closed")
	}
	if err := setLegacyDeadline(c.c, ctx); err != nil {
		return LegacyRPCHeader{}, nil, err
	}
	c.tran++
	h := LegacyRPCHeader{Version: 1, TranID: c.tran, MsgType: req.MsgType, MsgLen: int32(LegacyRPCHeaderLen + len(req.Body))}
	h.LinkUID = c.linkUID
	h.SourceID = c.ownID
	h.DestID = c.peerID
	// TDengine 2.x writes tsVersion>>8 into every RPC header. For 2.6.0.x the
	// packed version bytes are 02.06.00.xx, hence 0x00020600 on the wire.
	h.MsgVer = 0x00020600
	copy(h.User[:], c.user)
	header := EncodeLegacyRPCHeader(h)
	frame := append(header, req.Body...)
	if c.password != "" && req.MsgType != legacyProbeMsg {
		h.SPI = 1
		h.MsgLen += 20 // SRpcDigest: uint32 timestamp + 16-byte auth
		tmp := make([]byte, 4)
		binary.BigEndian.PutUint32(tmp, uint32(time.Now().Unix()))
		frame = append(EncodeLegacyRPCHeader(h), req.Body...)
		frame = append(frame, tmp...)
		key := md5.Sum([]byte(c.password))
		hash := md5.New()
		hash.Write(key[:])
		hash.Write(frame)
		hash.Write(key[:])
		frame = append(frame, hash.Sum(nil)...)
	}
	if _, err := c.c.Write(frame); err != nil {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy write: %w", err)
	}
	rh, err := readLegacyHeader(c.c)
	if err != nil {
		return LegacyRPCHeader{}, nil, err
	}
	if rh.MsgType != req.MsgType+1 {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy response type %d for request %d", rh.MsgType, req.MsgType)
	}
	// rpcProcessRspHead caches the peer ID for every subsequent request.
	if rh.SourceID != 0 {
		c.peerID = rh.SourceID
	}
	if rh.MsgLen < LegacyRPCHeaderLen || rh.MsgLen > 1<<29 {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: invalid legacy response length %d", rh.MsgLen)
	}
	body := make([]byte, int(rh.MsgLen)-LegacyRPCHeaderLen)
	if _, err := io.ReadFull(c.c, body); err != nil {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy response body: %w", err)
	}
	return rh, body, nil
}

// FetchLegacy requests the next result block for a 2.x query handle.
func (c *LegacyConn) FetchLegacy(ctx context.Context, qhandle uint64, free bool) (LegacyRetrieveRsp, error) {
	var flag uint16
	if free {
		flag = 1
	}
	_, body, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgFetch, Body: EncodeLegacyRetrieveReq(LegacyRetrieveReq{ContLen: LegacyRetrieveReqLen, QHandle: qhandle, Free: flag})})
	if err != nil {
		return LegacyRetrieveRsp{}, err
	}
	return DecodeLegacyRetrieveRsp(body)
}

// QueryLegacy sends a caller-encoded SQueryTableMsg and returns its query
// handle. The query planner/serializer is intentionally separate because the
// 2.x message contains variable table, column and filter arrays.
func (c *LegacyConn) QueryLegacy(ctx context.Context, body []byte) (LegacyQueryRsp, error) {
	if len(body) == 0 {
		return LegacyQueryRsp{}, fmt.Errorf("proto: legacy query body is empty")
	}
	if len(body) > 16<<20 {
		return LegacyQueryRsp{}, fmt.Errorf("proto: legacy query body is %d bytes, exceeds 16 MiB", len(body))
	}
	_, payload, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgQuery, Body: body})
	if err != nil {
		return LegacyQueryRsp{}, err
	}
	return DecodeLegacyQueryRsp(payload)
}

func readLegacyHeader(r io.Reader) (LegacyRPCHeader, error) {
	b := make([]byte, LegacyRPCHeaderLen)
	if _, err := io.ReadFull(r, b); err != nil {
		return LegacyRPCHeader{}, fmt.Errorf("proto: legacy response header: %w", err)
	}
	h, err := DecodeLegacyRPCHeader(b)
	if err != nil {
		return LegacyRPCHeader{}, err
	}
	return h, nil
}

func setLegacyDeadline(c net.Conn, ctx context.Context) error {
	if deadline, ok := ctx.Deadline(); ok {
		return c.SetDeadline(deadline)
	}
	// A legacy peer can close or stop responding before a malformed CONNECT is
	// rejected. Never let that strand the caller forever when no context deadline
	// was supplied.
	return c.SetDeadline(time.Now().Add(30 * time.Second))
}
