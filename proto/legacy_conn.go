package proto

import (
	"context"
	"crypto/md5"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/transport"
)

// LegacyConn is a minimal TDengine 2.x RPC/TCP session. Requests are serialized
// because the old SRpcHead has only a 16-bit transaction ID and no 3.x sequence
// correlation contract.
type LegacyConn struct {
	mu        sync.Mutex
	c         net.Conn
	user      string
	password  string
	linkUID   uint32
	ownID     uint32
	peerID    uint32
	probed    bool
	connected bool
	secured   bool
	tran      uint16
}

// LegacyRequest is one 2.x RPC message. MsgType is the TSDB message type.
type LegacyRequest struct {
	MsgType uint8
	Body    []byte
}

type LegacyRPCError struct {
	Code int32
}

var ErrLegacyNotConnected = fmt.Errorf("proto: legacy session is not connected")

func (e *LegacyRPCError) Error() string {
	return fmt.Sprintf("proto: legacy rpc error 0x%08x", uint32(e.Code))
}

// ProbeLegacy sends the 2.6.0.12 PROBE_CONN liveness message. The C client
// uses it while a query is in flight (rpcSendProbe), not before CONNECT: on a
// fresh connection the server-side conn has no chandle yet, so the probe
// response fails to send (observed live as "failed to send, msgLen:88
// written:-1") and the client just times out.
func (c *LegacyConn) ProbeLegacy(ctx context.Context) error {
	_, _, err := c.Do(ctx, LegacyRequest{MsgType: legacyProbeMsg, Body: make([]byte, 4)})
	if err == nil {
		c.mu.Lock()
		c.probed = c.c != nil
		c.mu.Unlock()
	}
	return err
}

// ConnectLegacy performs the TDengine 2.x client handshake: the authenticated
// CONNECT message, exactly as taosConnectImpl sends it on the fresh socket.
func (c *LegacyConn) ConnectLegacy(ctx context.Context, req LegacyConnectReq) (LegacyConnectRsp, error) {
	_, body, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgConnect, Body: EncodeLegacyConnectReq(req)})
	if err != nil {
		return LegacyConnectRsp{}, err
	}
	rsp, err := DecodeLegacyConnectRsp(body)
	if err != nil {
		return LegacyConnectRsp{}, err
	}
	c.mu.Lock()
	c.connected = c.c != nil
	c.mu.Unlock()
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
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closeLocked()
}

func (c *LegacyConn) closeLocked() error {
	if c.c == nil {
		return nil
	}
	err := c.c.Close()
	c.c = nil
	c.probed, c.connected, c.secured = false, false, false
	return err
}

// Connected reports whether the 2.x CONNECT exchange completed successfully.
func (c *LegacyConn) Connected() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// Probed reports whether the RPC peer probe completed successfully.
func (c *LegacyConn) Probed() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.probed
}

// Do writes one legacy RPC request and reads its response.
func (c *LegacyConn) Do(ctx context.Context, req LegacyRequest) (_ LegacyRPCHeader, _ []byte, retErr error) {
	if c == nil {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy connection is closed")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return LegacyRPCHeader{}, nil, err
	}
	if c.c == nil {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy connection is closed")
	}
	if err := setLegacyDeadline(c.c, ctx); err != nil {
		return LegacyRPCHeader{}, nil, errors.Join(fmt.Errorf("proto: set legacy deadline: %w", err), c.closeLocked())
	}
	c.tran++
	// rpcSendRequest runs rpcCompressRpcMsg before the header is built (rpcMain.c:415):
	// content over tsCompressMsgSize (512KiB default, tglobal.c:80) is replaced by an
	// SRpcComp envelope + LZ4 block whenever compression actually shrinks it.
	body := req.Body
	var compFlag uint8
	if len(body) > legacyCompressMsgSize {
		if packed, ok := transport.CompressContent(body); ok {
			body = packed
			compFlag = 1
		}
	}
	h := LegacyRPCHeader{Version: 1, Comp: compFlag, TranID: c.tran, MsgType: req.MsgType, MsgLen: int32(LegacyRPCHeaderLen + len(body))}
	h.LinkUID = c.linkUID
	h.SourceID = c.ownID
	h.DestID = c.peerID
	// TDengine 2.x writes tsVersion>>8 into every RPC header. For 2.6.0.x the
	// packed version bytes are 02.06.00.xx, hence 0x00020600 on the wire.
	h.MsgVer = 0x00020600
	copy(h.User[:], c.user)
	var frame []byte
	// rpcAddAuthPart: while the link is not yet secured, every request carries an
	// SRpcDigest (network-order timestamp + MD5(secret||head+cont+ts||secret)),
	// including the PROBE_CONN handshake: a probe sent without a digest is
	// dropped by 2.6.0.12 (observed as an immediate server-side close).
	if c.password != "" && !c.secured {
		h.SPI = 1
		h.MsgLen += legacyDigestLen
		head := EncodeLegacyRPCHeader(h)
		frame = append(head, body...)
		ts := make([]byte, 4)
		binary.BigEndian.PutUint32(ts, uint32(time.Now().Unix()))
		frame = append(frame, ts...)
		frame = append(frame, legacyDigest(frame, c.password)...)
	} else {
		frame = append(EncodeLegacyRPCHeader(h), body...)
	}
	if err := ctx.Err(); err != nil {
		return LegacyRPCHeader{}, nil, err
	}
	socket := c.c
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = socket.SetDeadline(time.Now())
		close(interrupted)
	})
	defer func() {
		if !stop() {
			<-interrupted
		}
		var rpcErr *LegacyRPCError
		if retErr != nil && !errors.As(retErr, &rpcErr) {
			// A partial exchange can leave an old reply on the TCP stream.
			_ = c.closeLocked()
			if err := ctx.Err(); err != nil {
				retErr = err
			}
		}
	}()
	if n, err := socket.Write(frame); err != nil {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy write: %w", err)
	} else if n != len(frame) {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy write: %w", io.ErrShortWrite)
	}
	raw, err := readLegacyHeaderBytes(c.c)
	if err != nil {
		return LegacyRPCHeader{}, nil, err
	}
	rh, err := DecodeLegacyRPCHeader(raw)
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
	// A signed response carries the digest inside MsgLen (rpcCheckAuthentication
	// subtracts it only after verifying the MAC).
	signed := rh.SPI != 0 && !legacyAuthBypassCode(rh.Code)
	contentLen := int(rh.MsgLen) - LegacyRPCHeaderLen
	if signed {
		contentLen -= legacyDigestLen
	}
	if contentLen < 0 || int(rh.MsgLen) > 1<<29 {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: invalid legacy response length %d", rh.MsgLen)
	}
	rest := make([]byte, contentLen)
	if _, err := io.ReadFull(c.c, rest); err != nil {
		return LegacyRPCHeader{}, nil, fmt.Errorf("proto: legacy response body: %w", err)
	}
	if signed {
		tail := make([]byte, legacyDigestLen)
		if _, err := io.ReadFull(c.c, tail); err != nil {
			return rh, rest, fmt.Errorf("proto: legacy response digest: %w", err)
		}
		covered := append(append([]byte(nil), raw...), rest...)
		covered = append(covered, tail[:4]...)
		if diff := int32(binary.BigEndian.Uint32(tail)) - int32(time.Now().Unix()); diff > 900 || diff < -900 {
			return rh, rest, fmt.Errorf("proto: legacy response timestamp skew %d s", diff)
		}
		want := legacyDigest(covered, c.password)
		if !hmacEqual(want, tail[4:]) {
			return rh, rest, fmt.Errorf("proto: legacy response authentication failed")
		}
		// rpcCheckAuthentication marks the link secured once any response MAC
		// verifies; later requests and responses then travel without digests.
		c.secured = true
	}
	// rpcDecompressRpcMsg (rpcMain.c:1704) runs inside rpcProcessIncomingMsg, i.e.
	// after authentication: the digest and the error-code path both see the
	// compressed envelope, decompression happens on the way out.
	if rh.Comp == 1 {
		rest, err = transport.DecompressContent(rest)
		if err != nil {
			return rh, nil, err
		}
	}
	if rh.Code != 0 {
		return rh, rest, &LegacyRPCError{Code: rh.Code}
	}
	return rh, rest, nil
}

// legacyCompressMsgSize is tsCompressMsgSize, the RPC content size above which
// the 2.x client compresses requests (tglobal.c:80, default 512KiB; -1 disables).
const legacyCompressMsgSize = 512 * 1024

// legacyDigestLen is sizeof(SRpcDigest): a 4-byte timestamp plus the 16-byte
// MD5 authentication value.
const legacyDigestLen = 20

func legacyDigest(covered []byte, password string) []byte {
	key := md5.Sum([]byte(password))
	hash := md5.New()
	hash.Write(key[:])
	hash.Write(covered)
	hash.Write(key[:])
	return hash.Sum(nil)
}

// legacyAuthBypassCode mirrors the response codes rpcCheckAuthentication
// accepts without a MAC check: the server sends them before or during
// negotiation, without a signed digest. TSDB codes are 0x80000000|(mod<<16)|code.
func legacyAuthBypassCode(code int32) bool {
	switch uint32(code) {
	case 0x80000002, // RPC_AUTH_REQUIRED
		0x80000003, // RPC_AUTH_FAILURE
		0x80000005, // RPC_NOT_READY
		0x80000013, // RPC_INVALID_TIME_STAMP
		0x80000016, // RPC_INVALID_VERSION
		0x80000351: // MND_INVALID_USER
		return true
	}
	return false
}

func hmacEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	var v byte
	for i := range a {
		v |= a[i] ^ b[i]
	}
	return v == 0
}

// FetchLegacy requests the next result block for a 2.x query handle. The
// tscBuildFetchMsg wire sets extend=1 and the free slot to the query type
// (0x48 for a projection query); the vnode only destroys the handle when free
// decodes to exactly 1 (TSDB_QUERY_TYPE_FREE_RESOURCE, vnodeRead.c).
func (c *LegacyConn) FetchLegacy(ctx context.Context, vgroup int32, qhandle uint64, free bool) (LegacyRetrieveRsp, error) {
	if !c.Connected() {
		return LegacyRetrieveRsp{}, ErrLegacyNotConnected
	}
	flag := uint16(legacyQueryTypeTablePrj)
	if free {
		flag = 1
	}
	_, body, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgFetch, Body: EncodeLegacyRetrieveReq(LegacyRetrieveReq{ContLen: LegacyRetrieveReqLen, VGroup: uint32(vgroup), Extend: 1, QHandle: qhandle, Free: flag})})
	if free {
		// vnodeRead.c acknowledges successful release with QUERY_CANCELLED.
		// An invalid handle is already gone, so there is nothing left to free.
		var rpcErr *LegacyRPCError
		if errors.As(err, &rpcErr) && (rpcErr.Code == int32(errs.TscQueryCancelled) || rpcErr.Code == int32(errs.QryInvalidQhandle)) {
			err = nil
		}
		return LegacyRetrieveRsp{}, err
	}
	if err != nil {
		return LegacyRetrieveRsp{}, err
	}
	return DecodeLegacyRetrieveRsp(body)
}

// retrieveLegacy fetches the next block of an mnode-side result (SHOW) via
// CM_RETRIEVE, mirroring tscBuildRetrieveFromMgmtMsg.
func (c *LegacyConn) retrieveLegacy(ctx context.Context, qhandle uint64, free bool) (LegacyRetrieveRsp, error) {
	var flag uint16
	if free {
		flag = 0x0100 // mnodeShow.c tests the flag in host order.
	}
	_, body, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgRetrieve, Body: EncodeLegacyRetrieveReq(LegacyRetrieveReq{ContLen: LegacyRetrieveReqLen, QHandle: qhandle, Free: flag})})
	if err != nil {
		return LegacyRetrieveRsp{}, err
	}
	return DecodeLegacyRetrieveRsp(body)
}

// CreateDB issues CM_CREATE_DB(61). Full names are "acctId.dbName"; zero
// option fields mean "server default".
func (c *LegacyConn) CreateDB(ctx context.Context, req LegacyCreateDBReq) error {
	if !c.Connected() {
		return ErrLegacyNotConnected
	}
	body, err := EncodeLegacyCreateDB(req)
	if err != nil {
		return err
	}
	_, _, err = c.Do(ctx, LegacyRequest{MsgType: LegacyMsgCreateDb, Body: body})
	return err
}

// DropDB issues CM_DROP_DB(65).
func (c *LegacyConn) DropDB(ctx context.Context, db string, ignoreNotExists bool) error {
	if !c.Connected() {
		return ErrLegacyNotConnected
	}
	body, err := EncodeLegacyDropDB(db, ignoreNotExists)
	if err != nil {
		return err
	}
	_, _, err = c.Do(ctx, LegacyRequest{MsgType: LegacyMsgDropDb, Body: body})
	return err
}

// UseDB issues CM_USE_DB(69). The 2.x server tracks the session default
// database, so later unqualified names resolve against it.
func (c *LegacyConn) UseDB(ctx context.Context, db string) error {
	if !c.Connected() {
		return ErrLegacyNotConnected
	}
	_, _, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgUseDb, Body: LegacyUseDB(db)})
	return err
}

// CreateTable issues CM_CREATE_TABLE(75) for a normal or super table. Tags are
// the trailing schema fields, as tscBuildCreateTableMsg serializes them.
func (c *LegacyConn) CreateTable(ctx context.Context, table string, cols, tags []LegacyField, ignoreExists bool, sql string) error {
	if !c.Connected() {
		return ErrLegacyNotConnected
	}
	body, err := EncodeLegacyCreateTable(table, cols, tags, ignoreExists, sql)
	if err != nil {
		return err
	}
	_, _, err = c.Do(ctx, LegacyRequest{MsgType: LegacyMsgCreateTb, Body: body})
	return err
}

// DropTable issues CM_DROP_TABLE(77).
func (c *LegacyConn) DropTable(ctx context.Context, table string, isSuper, ignoreNotExists bool) error {
	if !c.Connected() {
		return ErrLegacyNotConnected
	}
	body, err := EncodeLegacyDropTable(table, isSuper, ignoreNotExists)
	if err != nil {
		return err
	}
	_, _, err = c.Do(ctx, LegacyRequest{MsgType: LegacyMsgDropTb, Body: body})
	return err
}

// AlterTable issues CM_ALTER_TABLE(79).
func (c *LegacyConn) AlterTable(ctx context.Context, table, db string, op uint16, fields []LegacyField, tagVals []byte) error {
	if !c.Connected() {
		return ErrLegacyNotConnected
	}
	body, err := EncodeLegacyAlterTable(table, db, op, fields, tagVals)
	if err != nil {
		return err
	}
	_, _, err = c.Do(ctx, LegacyRequest{MsgType: LegacyMsgAlterTb, Body: body})
	return err
}

// Show issues CM_SHOW(91) and returns the result schema and handle; rows are
// drained with ShowRows.
func (c *LegacyConn) Show(ctx context.Context, showType uint8, db, pattern string) (LegacyShowRsp, error) {
	if !c.Connected() {
		return LegacyShowRsp{}, ErrLegacyNotConnected
	}
	body, err := EncodeLegacyShow(showType, db, pattern)
	if err != nil {
		return LegacyShowRsp{}, err
	}
	_, rsp, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgShow, Body: body})
	if err != nil {
		return LegacyShowRsp{}, err
	}
	return DecodeLegacyShowRsp(rsp)
}

// ShowRows drains one CM_RETRIEVE(93) batch for a Show handle.
func (c *LegacyConn) ShowRows(ctx context.Context, qhandle uint64) (LegacyRetrieveRsp, error) {
	if !c.Connected() {
		return LegacyRetrieveRsp{}, ErrLegacyNotConnected
	}
	return c.retrieveLegacy(ctx, qhandle, false)
}

// FreeShow releases an mnode SHOW handle before its last result block.
func (c *LegacyConn) FreeShow(ctx context.Context, qhandle uint64) error {
	if qhandle == 0 {
		return nil
	}
	if !c.Connected() {
		return ErrLegacyNotConnected
	}
	_, err := c.retrieveLegacy(ctx, qhandle, true)
	var rpcErr *LegacyRPCError
	if errors.As(err, &rpcErr) && rpcErr.Code == int32(errs.MndInvalidShowobj) {
		return nil
	}
	return err
}

// LegacyQueryBodyLimit is the client's limit for an uncompressed 2.x query body.
const LegacyQueryBodyLimit = 16 << 20

// QueryLegacy sends a caller-encoded SQueryTableMsg and returns its query
// handle. The query planner/serializer is intentionally separate because the
// 2.x message contains variable table, column and filter arrays.
func (c *LegacyConn) QueryLegacy(ctx context.Context, body []byte) (LegacyQueryRsp, error) {
	if !c.Connected() {
		return LegacyQueryRsp{}, ErrLegacyNotConnected
	}
	if len(body) == 0 {
		return LegacyQueryRsp{}, fmt.Errorf("proto: legacy query body is empty")
	}
	if len(body) > LegacyQueryBodyLimit {
		return LegacyQueryRsp{}, fmt.Errorf("proto: legacy query body is %d bytes, exceeds 16 MiB", len(body))
	}
	_, payload, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgQuery, Body: body})
	if err != nil {
		return LegacyQueryRsp{}, err
	}
	return DecodeLegacyQueryRsp(payload)
}

// TableMeta issues CM_TABLE_META(81) for the full table name
// "acctId.dbName.tblName". With autoCreate the caller supplies the serialized
// parent tag data (EncodeLegacyTagData) so the mnode creates the child table.
func (c *LegacyConn) TableMeta(ctx context.Context, table string, autoCreate bool, tagData []byte) (LegacyTableMeta, error) {
	if !c.Connected() {
		return LegacyTableMeta{}, ErrLegacyNotConnected
	}
	body, err := EncodeLegacyTableMetaReq(table, autoCreate, tagData)
	if err != nil {
		return LegacyTableMeta{}, err
	}
	_, rsp, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgTableMeta, Body: body})
	if err != nil {
		return LegacyTableMeta{}, err
	}
	return DecodeLegacyTableMetaRsp(rsp)
}

// TablesMeta issues CM_TABLES_META(87) for the given full table names. For a
// super table the response also carries the vnode-group list the fan-out query
// must address, which CM_TABLE_META alone does not provide.
func (c *LegacyConn) TablesMeta(ctx context.Context, tables []string) ([]LegacyTableMeta, []LegacyStableVgroups, error) {
	if !c.Connected() {
		return nil, nil, ErrLegacyNotConnected
	}
	body, err := EncodeLegacyMultiTableMetaReq(tables, true)
	if err != nil {
		return nil, nil, err
	}
	_, rsp, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgTablesMeta, Body: body})
	if err != nil {
		return nil, nil, err
	}
	return DecodeLegacyMultiTableMetaRsp(rsp)
}

// Submit sends one CM_SUBMIT(1) batch for a vgroup. The body carries its own
// SMsgHead (vgId) after SMsgDesc, and the same TCP session is reused for the
// vnode dnode (single-node deployments always hit the same rpc server; multi-
// endpoint selection lives above this layer).
func (c *LegacyConn) Submit(ctx context.Context, vgID int32, blocks [][]byte) (LegacySubmitRsp, error) {
	if !c.Connected() {
		return LegacySubmitRsp{}, ErrLegacyNotConnected
	}
	_, rsp, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgSubmit, Body: EncodeLegacySubmit(vgID, blocks)})
	if err != nil {
		return LegacySubmitRsp{}, err
	}
	return DecodeLegacySubmitRsp(rsp)
}

func readLegacyHeaderBytes(r io.Reader) ([]byte, error) {
	b := make([]byte, LegacyRPCHeaderLen)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, fmt.Errorf("proto: legacy response header: %w", err)
	}
	return b, nil
}

func readLegacyHeader(r io.Reader) (LegacyRPCHeader, error) {
	b, err := readLegacyHeaderBytes(r)
	if err != nil {
		return LegacyRPCHeader{}, err
	}
	return DecodeLegacyRPCHeader(b)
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
