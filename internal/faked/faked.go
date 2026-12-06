// Package faked is an in-process stand-in for a TDengine mnode. It speaks the real
// native framing, answers CONNECT the way mndProcessConnectReq does, and lets a test
// install a handler for any other message type.
//
// Everything above proto/ — the client API, writes, TMQ, the pool — can only be
// exercised against something that answers, and a live taosd cannot be made to reply
// with a chosen error code, a redirect, or a corrupted frame. That is what this is for.
//
// Scope, stated plainly:
//
//   - framing, seals, seqNum correlation, user fields, epset prefixes and transport
//     compression follow the C server (source/libs/transport/src/transSvr.c);
//   - authentication follows mndProcessConnectReq's order (deserialize, version gate,
//     signature, user, password) with the SASL rounds and the grant checks left out;
//   - every other message is whatever the installed handler returns, so a handler that
//     replies with a body no taosd would send is the test's problem, not this
//     package's.
package faked

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/transport"
)

// The defaults mirror the tdengine/tdengine and tdengine/tsdb images that the live
// tests run, so a test that only needs "a server" answers before it is configured.
const (
	DefaultVersion  = "3.4.4.2.community"
	DefaultUser     = "root"
	DefaultPassword = "taosdata" //nolint:gosec // the factory default of every TDengine image
)

// Config describes the fake server. Version is the only field that changes the
// protocol: an empty Config is a 3.4 mnode that accepts root/taosdata.
type Config struct {
	// Version is the fake's td_version. It decides the framing generation, the
	// compatibilityVer header field, and how a CONNECT claiming anything else is
	// refused (protocol gate 3).
	Version string
	// SignatureSalt is td_edition_signature_salt. Community builds ship it empty,
	// which is why the client signs with ""; setting it here makes the fake refuse a
	// CONNECT that was not signed with the same value.
	SignatureSalt string
	// NoCRC keeps 3.4 framing but writes magicNum = 0, i.e. rpcCrcEnable=off.
	NoCRC bool

	User     string
	Password string
	// Token, when set, is the identifier a token connection has to present. Unset
	// means the fake rejects every connection that arrives with isToken set.
	Token string

	ClusterID int64
	DnodeNum  int32
	// AcctID is the account the user belongs to; TDengine's default account is 1.
	AcctID int32
	// Restrict makes the fake's user an ordinary one, so SuperUser and SysInfo come
	// back false and a test can exercise the privilege paths.
	Restrict bool
	// Databases are the names a CONNECT with db set is allowed to select.
	// information_schema and performance_schema are always available, as in the C.
	Databases []string
	// Eps are advertised as the mnode endpoint set in the CONNECT reply. Unset
	// advertises the listener's own address, which keeps redirect logic idle.
	Eps []transport.Ep
	// PassVer and AuthVer are echoed back so a test can drive the pool's
	// re-authentication path by changing them between connections.
	PassVer int32
	AuthVer int32

	// Handlers answer message types other than CONNECT. A type with no handler and no
	// DefaultHandler gets APP_ERROR, which is what the server's default branch reports.
	Handlers map[msgtype.Type]Handler
	// DefaultHandler covers unregistered types when non-nil; it is how a test asserts
	// on traffic the fake was not written for.
	DefaultHandler Handler
	// RequireConnect rejects a message other than CONNECT that arrives before a
	// successful handshake, standing in for a server that does not know the session.
	RequireConnect bool

	// CompressOver replies with the transport LZ4 envelope whenever a response body is
	// longer than this many bytes, which is what a server with a non-negative
	// compressSize does to a remote peer. Zero leaves replies uncompressed.
	CompressOver int
	// Tamper mutates a frame after it has been sealed, for tests of the client's
	// checksum and decode failures.
	Tamper func(frame []byte)

	Logf func(format string, args ...any)
}

func (c Config) withDefaults() Config {
	if c.Version == "" {
		c.Version = DefaultVersion
	}
	if c.User == "" {
		c.User = DefaultUser
	}
	if c.Password == "" {
		c.Password = DefaultPassword
	}
	if c.DnodeNum == 0 {
		c.DnodeNum = 1
	}
	if c.ClusterID == 0 {
		c.ClusterID = 1
	}
	if c.AcctID == 0 {
		c.AcctID = 1
	}
	if c.Handlers == nil {
		c.Handlers = map[msgtype.Type]Handler{}
	}
	return c
}

// Request is one message with the transport envelope taken apart.
type Request struct {
	Type uint32
	Seq  int64
	QID  int64
	// User is the connection's user field: the one this frame carried if it carried
	// one, otherwise the one an earlier frame taught the connection.
	User string
	// IsToken says that field held a token identifier rather than a user name.
	IsToken bool
	Body    []byte
	EpSet   *transport.EpSet
	Header  transport.Header
	TraceID transport.TraceID
}

// Response is what a handler wants said back.
type Response struct {
	// Code is a TDengine error code in wire form; zero means success. Use Fail rather
	// than converting by hand.
	Code uint32
	// Body is the message payload, without a user field or an epset prefix. A nil Body
	// sends a zero-length message, which is a legal reply for the types that carry
	// nothing.
	Body []byte
	// Type overrides the response message type. Zero uses the protocol's req+1 rule,
	// which is what transSvr does when the app leaves pMsg.msgType unset.
	Type uint32
	// EpSet is prefixed to the body and flagged in the header, the shape a vgroup
	// redirect arrives in.
	EpSet *transport.EpSet
	// QID overrides head.qid; the request's value is echoed when zero.
	QID int64
	// NoReply hangs up after the frame is written, standing in for a server that
	// closes a redirected or idle connection.
	NoReply bool
}

// OK is a successful reply carrying body.
func OK(body []byte) Response { return Response{Body: body} }

// Fail is a reply whose only content is an error code, which is how TDengine reports
// almost every refusal: the code is in the header and the body is empty.
func Fail(code errs.Code) Response { return Response{Code: uint32(code)} }

// Handler answers one request. It runs on the connection's goroutine, so it may block
// to hold a reply back, but it must not touch the connection itself.
type Handler func(req *Request) Response

// Server is a fake taosd listening on a loopback port.
type Server struct {
	cfg      Config
	ver      proto.Version
	seal     transport.Seal
	frameVer uint8

	ln   net.Listener
	addr string

	cat *catalog

	mu       sync.Mutex
	hb       HbPolicy
	requests []Request
	conns    map[net.Conn]struct{}
	nextSID  uint32
	closed   bool

	wg sync.WaitGroup
}

// New starts a server on a free loopback port.
func New(cfg Config) (*Server, error) {
	return Listen("127.0.0.1:0", cfg)
}

// Listen starts a server on addr, which a test may pin so the address it advertises in
// the CONNECT reply is one it chose.
func Listen(addr string, cfg Config) (*Server, error) {
	cfg = cfg.withDefaults()
	ver, err := proto.ParseVersion(cfg.Version)
	if err != nil {
		return nil, fmt.Errorf("faked: bad version: %w", err)
	}
	seal := ver.Seal()
	if cfg.NoCRC {
		seal = transport.SealNoCRC
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("faked: listen: %w", err)
	}
	s := &Server{
		cfg:      cfg,
		ver:      ver,
		cat:      newCatalog(),
		seal:     seal,
		frameVer: seal.Version(),
		ln:       ln,
		addr:     ln.Addr().String(),
		conns:    map[net.Conn]struct{}{},
		nextSID:  1,
	}
	s.wg.Add(1)
	go s.accept()
	s.installHeartbeatHandler()
	return s, nil
}

// Addr is where a client should connect.
func (s *Server) Addr() string { return s.addr }

// Version is the parsed Config.Version the fake reports as its own.
func (s *Server) Version() proto.Version { return s.ver }

// Seal is the framing the fake's frames carry.
func (s *Server) Seal() transport.Seal { return s.seal }

// Close stops accepting, drops every connection, and waits for the readers to leave.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	err := s.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return err
}

// Requests returns every request the fake has decoded, in arrival order. The Body
// aliases the frame buffer, so a caller must not modify it.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Request(nil), s.requests...)
}

// RequestsOfType returns the requests of one message type, which is how a test waits
// for a message the driver sends on its own, such as a heartbeat.
func (s *Server) RequestsOfType(t msgtype.Type) []Request {
	want := uint32(t)
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Request
	for _, r := range s.requests {
		if r.Type == want {
			out = append(out, r)
		}
	}
	return out
}

// RequestCount is how many messages the fake has decoded, across all connections.
func (s *Server) RequestCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

// Reset forgets the recorded requests, leaving handlers and connections alone.
func (s *Server) Reset() {
	s.mu.Lock()
	s.requests = nil
	s.mu.Unlock()
}

// SetHandler installs a handler for one message type, for a test that decides what a
// reply looks like after the server is running. Registering TDMT_MND_CONNECT replaces
// the built-in handshake answer.
func (s *Server) SetHandler(t msgtype.Type, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg.Handlers[t] = h
}

func (s *Server) handler(t uint32) (Handler, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if h, ok := s.cfg.Handlers[msgtype.Type(t)]; ok {
		return h, true
	}
	return s.cfg.DefaultHandler, s.cfg.DefaultHandler != nil
}

func (s *Server) logf(format string, args ...any) {
	if s.cfg.Logf != nil {
		s.cfg.Logf(format, args...)
	}
}

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = c.Close()
			return
		}
		s.conns[c] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serve(c)
		}()
	}
}

func (s *Server) untrack(c net.Conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
}

// connState is the fake's SSvrConn: the identity the frames of one connection carry,
// and whether a session exists yet.
type connState struct {
	user      string
	isToken   bool
	learned   bool
	connected bool
	connID    uint32
}

// serve reads frames until the peer goes away or a frame cannot be trusted, which is
// also the C server's rule: transReadComplete does not answer a bad frame, it closes
// the connection.
func (s *Server) serve(c net.Conn) {
	defer s.untrack(c)
	// The peer owns the socket lifetime; teardown cannot affect an already delivered response.
	defer func() { _ = c.Close() }()

	st := &connState{}
	for {
		h, content, err := readFrame(c, s.frameVer, s.seal)
		if err != nil {
			s.logf("%s: %v", c.RemoteAddr(), err)
			return
		}
		req, err := s.decode(st, h, content)
		if err != nil {
			s.logf("%s: dropped: %v", c.RemoteAddr(), err)
			return
		}

		rsp := s.dispatch(st, req)
		if h.NoResp {
			continue
		}
		if err := s.write(c, st, req, rsp); err != nil {
			s.logf("%s: write: %v", c.RemoteAddr(), err)
			return
		}
		if rsp.NoReply {
			return
		}
	}
}

// readFrame reads one frame and applies the two checks transReadComplete applies
// before a message reaches the application: the peer must be on the server's framing
// generation, and the seal must verify.
func readFrame(r io.Reader, wantVersion uint8, seal transport.Seal) (transport.Header, []byte, error) {
	head := make([]byte, transport.HeaderLen)
	if _, err := io.ReadFull(r, head); err != nil {
		return transport.Header{}, nil, err
	}
	h, err := transport.DecodeHeader(head)
	if err != nil {
		return h, nil, err
	}
	if h.Version != wantVersion {
		// Drain the frame first. transReadComplete refuses a message once the bytes have
		// arrived, and closing with the body still in the socket gives the peer a reset
		// instead of the clean hang-up the real server produces.
		if _, err := io.CopyN(io.Discard, r, int64(h.MsgLen)-transport.HeaderLen); err != nil {
			return h, nil, err
		}
		return h, nil, fmt.Errorf("%w: peer sends %d, server is %d",
			transport.ErrBadVersion, h.Version, wantVersion)
	}
	frame := make([]byte, h.MsgLen)
	copy(frame, head)
	if _, err := io.ReadFull(r, frame[transport.HeaderLen:]); err != nil {
		return h, nil, err
	}
	if err := seal.Verify(frame); err != nil {
		return h, nil, err
	}
	return h, frame[transport.HeaderLen:], nil
}

// decode peels the user field, the epset prefix and the compression envelope off a
// frame, in the order transSvr.c does, and records the request.
func (s *Server) decode(st *connState, h transport.Header, content []byte) (*Request, error) {
	if h.WithUserInfo {
		n := transport.UserLen
		if h.IsToken {
			n = transport.IdentifierLen
		}
		if len(content) < n {
			return nil, fmt.Errorf("%w: user field needs %d bytes, content has %d",
				transport.ErrBadMsgLen, n, len(content))
		}
		st.user = nulTerm(content[:n])
		st.isToken = h.IsToken
		st.learned = true
		content = content[n:]
	}

	req := &Request{
		Type:    h.MsgType,
		Seq:     h.Seq,
		QID:     h.QID,
		User:    st.user,
		IsToken: st.isToken,
		Header:  h,
		TraceID: h.TraceID,
	}
	if h.HasEpSet {
		es, n, err := transport.DecodeEpSet(content)
		if err != nil {
			return nil, fmt.Errorf("request epset: %w", err)
		}
		req.EpSet = &es
		content = content[n:]
	}
	if h.Compressed {
		plain, err := transport.DecompressContent(content)
		if err != nil {
			return nil, err
		}
		content = plain
	}
	req.Body = content

	s.mu.Lock()
	s.requests = append(s.requests, *req)
	s.mu.Unlock()
	return req, nil
}

// nulTerm is how the C reads a fixed char array back out: the bytes up to the NUL.
func nulTerm(b []byte) string {
	for i, c := range b {
		if c == 0 {
			return string(b[:i])
		}
	}
	return string(b)
}

// dispatch picks the answer to one request: the CONNECT handler unless the test
// replaced it, the registered handler for any other type, and APP_ERROR for a type
// nothing claimed.
func (s *Server) dispatch(st *connState, req *Request) Response {
	if req.Type == uint32(msgtype.MndConnect) {
		if h, ok := s.handler(req.Type); ok {
			return h(req)
		}
		return s.answerConnect(st, req)
	}
	// A message on a connection with no session is what a server sees when a client
	// skips the handshake; opt in, because most fixtures do not care.
	if s.cfg.RequireConnect && !st.connected {
		return Fail(errs.MndAuthFailure)
	}
	if h, ok := s.handler(req.Type); ok {
		return h(req)
	}
	return Fail(errs.AppError)
}

// write frames a reply the way uvPrepareSendData fills the header: the server's own
// version and compatibilityVer, the request's seqNum, traceId and qid echoed back,
// msgType defaulting to req+1, and the user field still attached as long as the
// connection has not been given one.
func (s *Server) write(c net.Conn, st *connState, req *Request, rsp Response) error {
	typ := rsp.Type
	if typ == 0 {
		typ = req.Type + 1
	}
	qid := rsp.QID
	if qid == 0 {
		qid = req.QID
	}
	h := transport.Header{
		// transSvr.c:1487: a connection whose user the server has not learned yet
		// repeats the field on the way back. Our client always sends it first, so a
		// real reply never carries it, and transport.Conn refuses one that does.
		WithUserInfo: !st.learned,
		IsToken:      st.isToken && !st.learned,
		Timestamp:    time.Now().UnixMilli(),
		CompatVer:    s.ver.CompatVer(),
		TraceID:      req.TraceID,
		QID:          qid,
		Code:         rsp.Code,
		MsgType:      typ,
		Seq:          req.Seq,
		HasEpSet:     rsp.EpSet != nil,
	}

	var parts [][]byte
	if !st.learned {
		parts = append(parts, padded(st.user, h.IsToken))
	}
	if rsp.EpSet != nil {
		parts = append(parts, transport.EncodeEpSet(*rsp.EpSet))
	}
	body := rsp.Body
	if body == nil {
		body = []byte{}
	}
	if s.cfg.CompressOver > 0 && len(body) > s.cfg.CompressOver {
		if packed, ok := transport.CompressContent(body); ok {
			body = packed
			h.Compressed = true
		}
	}
	parts = append(parts, body)

	frame := transport.Frame(nil, s.seal, h, parts...)
	if s.cfg.Tamper != nil {
		s.cfg.Tamper(frame)
	}
	_, err := c.Write(frame)
	return err
}

// padded is the fixed user or identifier field, NUL padded the way the C fills
// SRpcConnInfo.user.
func padded(s string, token bool) []byte {
	n := transport.UserLen
	if token {
		n = transport.IdentifierLen
	}
	b := make([]byte, n)
	copy(b, s)
	return b
}

// codeOf pulls the TDengine error out of an error chain so the fake can answer with
// the same code proto reports.
func codeOf(err error) errs.Code {
	var code errs.Code
	if errors.As(err, &code) {
		return code
	}
	return errs.InvalidMsg
}
