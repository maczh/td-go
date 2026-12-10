package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// UserLen is TSDB_UNI_LEN, the user field inserted into a connection's
	// first request.
	UserLen = 24
	// IdentifierLen is the size of SRpcConnInfo.identifier, sent in place of
	// the user field when the connection authenticates with a token.
	IdentifierLen = 128

	defaultDialTimeout  = 5 * time.Second
	defaultWriteTimeout = 30 * time.Second
	// defaultReadTimeout is an idle guard: a socket that delivers nothing for
	// this long while requests are pending is treated as dead.
	defaultReadTimeout = 90 * time.Second
)

// Config is everything the framing layer needs that is not per-message.
type Config struct {
	// User is written into the first frame of every connection, NUL padded to
	// UserLen bytes. The server rejects a first frame without it.
	User string
	// Identifier replaces User when UseToken is set, padded to IdentifierLen.
	Identifier string
	UseToken   bool

	// Seal selects the framing generation; see protocol gate 1.
	Seal Seal
	// CompatVer is head.compatibilityVer, i.e. taosVersionStrToInt of the
	// version string carried in the CONNECT request.
	CompatVer int32

	DialTimeout  time.Duration
	WriteTimeout time.Duration
	// ReadTimeout is the idle deadline for one inbound frame; 0 disables it.
	ReadTimeout time.Duration
	// MaxFrameLen caps an inbound frame; 0 uses MsgLimit.
	MaxFrameLen int32
	// CompressThreshold enables outbound LZ4 for payloads at least this size; zero disables it.
	CompressThreshold int
}

func (c Config) withDefaults() Config {
	if c.DialTimeout == 0 {
		c.DialTimeout = defaultDialTimeout
	}
	if c.WriteTimeout == 0 {
		c.WriteTimeout = defaultWriteTimeout
	}
	if c.ReadTimeout == 0 {
		c.ReadTimeout = defaultReadTimeout
	}
	if c.MaxFrameLen == 0 {
		c.MaxFrameLen = MsgLimit
	}
	return c
}

// userInfoLen is the size of the field the server expects between the header
// and the payload of the first request.
func (c Config) userInfoLen() int {
	if c.UseToken {
		return IdentifierLen
	}
	return UserLen
}

// userInfo is the user or token identifier padded to its fixed field, which is
// what strcpy into char[24] / char[128] leaves on the wire.
func (c Config) userInfo() []byte {
	src := c.User
	if c.UseToken {
		src = c.Identifier
	}
	b := make([]byte, c.userInfoLen())
	copy(b, src)
	return b
}

// Request is one message. Body is a fully encoded payload: for most message
// types that means the tencode scope written by tSerialize*, length prefix
// included.
type Request struct {
	Type    uint32
	Body    []byte
	TraceID TraceID
	QID     int64
	// NoResp sends the frame without expecting an answer, which is what the
	// wire protocol's noResp bit is for.
	NoResp bool
}

// Response is one inbound message with the envelope already taken apart:
// decompressed if comp was set, and with EpSet split off the front of Body if
// the frame carried one.
type Response struct {
	Type    uint32
	Code    uint32
	Seq     int64
	TraceID TraceID
	EpSet   *EpSet
	Body    []byte

	// Version is head.version as it arrived, which is how a caller detects a
	// peer on the other framing generation.
	Version uint8
}

// result carries a response, or the reason it will never arrive.
type result struct {
	resp *Response
	err  error
}

// call is one in-flight request.
type call struct {
	reqType uint32
	ch      chan result
}

// Conn is one TDengine native connection. Requests are pipelined: the read loop
// hands each response to whoever waits on its seqNum, so any number of Do calls
// may be in flight, and a response is matched by seqNum plus the reqType+1 rule
// the C client uses.
//
// A Conn is safe for concurrent use. It is not reusable across sessions: the
// user field is bound to the connection by its first frame.
type Conn struct {
	addr string
	cfg  Config
	tc   net.Conn

	// writer covers frame assembly and the socket write together so the decision
	// that "this connection's first frame carries the user field" cannot race
	// with another sender's frame ordering.
	writer chan struct{}
	wbuf   []byte
	user   bool

	mu      sync.Mutex
	seq     int64
	pending map[int64]*call
	err     error

	sendCount atomic.Uint64

	closeOnce sync.Once
	done      chan struct{}
}

// Dial opens a connection. No handshake happens here: the server identifies the
// connection from the first frame's user field, so CONNECT is an ordinary
// message on top of this.
func Dial(ctx context.Context, addr string, cfg Config) (*Conn, error) {
	cfg = cfg.withDefaults()

	var d net.Dialer
	d.Timeout = cfg.DialTimeout
	tc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("transport: dial %s: %w", addr, err)
	}
	if tcp, ok := tc.(*net.TCPConn); ok {
		if err := tcp.SetKeepAlive(true); err == nil {
			_ = tcp.SetKeepAlivePeriod(30 * time.Second)
		}
	}
	return newConn(addr, cfg, tc), nil
}

// newConn adopts an already-connected socket, which is how a test drives a Conn
// without a listener.
func newConn(addr string, cfg Config, tc net.Conn) *Conn {
	c := &Conn{
		addr:    addr,
		cfg:     cfg.withDefaults(),
		tc:      tc,
		pending: make(map[int64]*call),
		done:    make(chan struct{}),
		writer:  make(chan struct{}, 1),
	}
	go c.readLoop()
	return c
}

// Addr is the peer address the connection was opened to.
func (c *Conn) Addr() string { return c.addr }

// LocalAddr is the socket's local address.
func (c *Conn) LocalAddr() net.Addr { return c.tc.LocalAddr() }

// SendCount is the number of frames written.
func (c *Conn) SendCount() uint64 { return c.sendCount.Load() }

// Err is the failure that ended the connection, nil while it is usable.
func (c *Conn) Err() error {
	c.mu.Lock()
	err := c.err
	c.mu.Unlock()
	if err != nil {
		return err
	}
	select {
	case <-c.done:
		return ErrClosed
	default:
		return nil
	}
}

// IsClosed reports whether the connection can no longer carry a request.
func (c *Conn) IsClosed() bool { return c.Err() != nil }

// Close shuts the socket down and fails everything in flight with ErrClosed.
func (c *Conn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		// Record the reason before touching the socket: the read loop wakes up
		// with "use of closed network connection" and must not overwrite the
		// reason waiters are given.
		c.mu.Lock()
		if c.err == nil {
			c.err = ErrClosed
		}
		c.mu.Unlock()

		err = c.tc.Close()
		c.fail(ErrClosed)
	})
	return err
}

// fail marks the connection dead once, keeping the first reason, and wakes every
// waiter with it.
func (c *Conn) fail(err error) {
	c.mu.Lock()
	if c.err == nil {
		c.err = err
	}
	reason := c.err
	waiters := make([]*call, 0, len(c.pending))
	for _, cl := range c.pending {
		waiters = append(waiters, cl)
	}
	c.pending = make(map[int64]*call)
	c.mu.Unlock()

	for _, cl := range waiters {
		cl.ch <- result{err: reason}
	}
	_ = c.tc.Close()
}

// nextSeq hands out per-connection sequence numbers, starting at 1 so an unset
// field can never look like a valid seqNum.
func (c *Conn) nextSeq() int64 {
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.mu.Unlock()
	return seq
}

func (c *Conn) register(seq int64, reqType uint32) *call {
	cl := &call{reqType: reqType, ch: make(chan result, 1)}
	c.mu.Lock()
	if c.err == nil {
		c.pending[seq] = cl
	}
	c.mu.Unlock()
	return cl
}

func (c *Conn) unregister(seq int64) {
	c.mu.Lock()
	delete(c.pending, seq)
	c.mu.Unlock()
}

// Do sends req and waits for its response, the connection's failure, or ctx.
//
// Canceling ctx drops only that call and leaves the connection usable: a late
// response is still framed and discarded, since seqNum pairs them. Any other
// failure kills the connection, because a frame that cannot be parsed leaves no
// way to find the next message boundary.
func (c *Conn) Do(ctx context.Context, req *Request) (*Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.Err(); err != nil {
		return nil, err
	}
	seq := c.nextSeq()

	var cl *call
	if !req.NoResp {
		cl = c.register(seq, req.Type)
	}
	if err := c.send(ctx, seq, req); err != nil {
		c.unregister(seq)
		return nil, err
	}
	if req.NoResp {
		return nil, nil
	}

	select {
	case r := <-cl.ch:
		return r.resp, r.err
	case <-ctx.Done():
		// Dispatch may have queued a result before we gave up; take it rather
		// than losing a response that was already paid for.
		select {
		case r := <-cl.ch:
			return r.resp, r.err
		default:
		}
		c.unregister(seq)
		return nil, ctx.Err()
	case <-c.done:
		return nil, c.Err()
	}
}

// send assembles and writes one frame under the writer gate, inserting the user field into
// the first frame of the connection as cliConnMayAddUserInfo does.
func (c *Conn) send(ctx context.Context, seq int64, req *Request) error {
	select {
	case c.writer <- struct{}{}:
		defer func() { <-c.writer }()
	case <-c.done:
		return c.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := c.Err(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var user []byte
	if !c.user {
		user = c.cfg.userInfo()
	}

	c.wbuf = c.wbuf[:0]
	if cap(c.wbuf) < HeaderLen+len(user)+len(req.Body) {
		c.wbuf = make([]byte, 0, HeaderLen+len(user)+len(req.Body))
	}
	h := Header{
		NoResp:       req.NoResp,
		WithUserInfo: len(user) > 0,
		IsToken:      c.cfg.UseToken && len(user) > 0,
		Timestamp:    time.Now().UnixMilli(),
		CompatVer:    c.cfg.CompatVer,
		TraceID:      req.TraceID,
		QID:          req.QID,
		MsgType:      req.Type,
		Seq:          seq,
	}
	body := req.Body
	if c.cfg.CompressThreshold > 0 && len(body) >= c.cfg.CompressThreshold {
		if compressed, ok := CompressContent(body); ok {
			body = compressed
			h.Compressed = true
		}
	}
	c.wbuf = Frame(c.wbuf, c.cfg.Seal, h, user, body)

	if err := ctx.Err(); err != nil {
		return err
	}
	var deadline time.Time
	if c.cfg.WriteTimeout > 0 {
		deadline = time.Now().Add(c.cfg.WriteTimeout)
	}
	if limit, ok := ctx.Deadline(); ok && (deadline.IsZero() || limit.Before(deadline)) {
		deadline = limit
	}
	_ = c.tc.SetWriteDeadline(deadline)
	if ctx.Done() != nil {
		interrupted := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			_ = c.tc.SetWriteDeadline(time.Now())
			close(interrupted)
		})
		defer func() {
			if !stop() {
				<-interrupted
			}
		}()
	}
	n, err := c.tc.Write(c.wbuf)
	if err != nil {
		werr := fmt.Errorf("transport: write %s: %w", c.addr, err)
		c.fail(werr)
		if err := ctx.Err(); err != nil {
			return err
		}
		return werr
	}
	if n != len(c.wbuf) {
		werr := fmt.Errorf("transport: short write to %s: %d of %d bytes", c.addr, n, len(c.wbuf))
		c.fail(werr)
		return werr
	}
	if len(user) > 0 {
		c.user = true
	}
	c.sendCount.Add(1)
	return nil
}

// readLoop owns inbound framing for the life of the connection.
func (c *Conn) readLoop() {
	defer func() {
		if r := recover(); r != nil {
			c.fail(fmt.Errorf("transport: read loop panic: %v", r))
		}
		close(c.done)
	}()

	head := make([]byte, HeaderLen)
	for {
		if c.cfg.ReadTimeout > 0 {
			_ = c.tc.SetReadDeadline(time.Now().Add(c.cfg.ReadTimeout))
		}
		h, content, err := readOne(c.tc, c.cfg.Seal, c.cfg.MaxFrameLen, head)
		if err != nil {
			c.fail(readError(err))
			return
		}
		c.deliver(h, content)
	}
}

// readError labels a socket failure while keeping the reason a caller may act
// on: a timeout stays a net.Error, an EOF stays io.EOF, a protocol rejection
// keeps its sentinel.
func readError(err error) error {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("transport: read timed out: %w", err)
	}
	return fmt.Errorf("transport: read: %w", err)
}

// deliver unwraps one frame and hands it to whoever is waiting on its seqNum.
func (c *Conn) deliver(h Header, content []byte) {
	if h.WithUserInfo {
		// transCli.c:1911 attaches the user field to a connection's first request, and
		// transSvr.c:1487 only repeats it on a reply while the server has not learned a
		// user. Both ends of a working connection therefore never see it inbound, and a
		// frame that does would have its body misread by 24 bytes.
		c.fail(fmt.Errorf("%w: seq %d", ErrBadUserInfo, h.Seq))
		return
	}
	if h.Compressed {
		plain, err := DecompressContent(content)
		if err != nil {
			c.fail(err)
			return
		}
		content = plain
	}

	var eps *EpSet
	if h.HasEpSet {
		es, n, err := DecodeEpSet(content)
		if err != nil {
			c.fail(err)
			return
		}
		eps = &es
		content = content[n:]
	}

	resp := &Response{
		Type:    h.MsgType,
		Code:    h.Code,
		Seq:     h.Seq,
		TraceID: h.TraceID,
		EpSet:   eps,
		Body:    content,
		Version: h.Version,
	}

	c.mu.Lock()
	cl := c.pending[h.Seq]
	if cl != nil {
		delete(c.pending, h.Seq)
	}
	c.mu.Unlock()
	if cl == nil {
		return // the caller gave up; the frame is still consumed cleanly
	}

	if h.MsgType != cl.reqType+1 {
		cl.ch <- result{err: fmt.Errorf("%w: seq %d got %#04x, want %#04x",
			ErrWrongType, h.Seq, h.MsgType, cl.reqType+1)}
		return
	}
	cl.ch <- result{resp: resp}
}
