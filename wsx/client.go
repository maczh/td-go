// Package wsx speaks taosadapter's WebSocket protocol, the transport td-go falls
// back to when a native TCP connection to taosd is not available: through a
// Kubernetes Service of type LoadBalancer, across a firewall that only carries
// 6041, or in a deployment where only the adapter is reachable.
//
// It is a different protocol rather than a different encoding of the same one.
// Requests are JSON envelopes named by an "action" field, plus binary message types
// that carry query results as the same columnar blocks the native protocol sends.
// Responses are matched to requests by a client-chosen req_id, which is what makes
// one connection safe for concurrent calls and what makes a canceled call harmless.
// The offsets in binary.go show how the two halves are framed.
//
// This package is a transport: it turns actions and binary frames into Go values
// and knows nothing about result sets as a user sees them. td builds on it.
//
// Scope, stated plainly:
//
//   - the handshake, binary_query, fetch_raw_block and free_result actions, which
//     is everything a read path needs;
//   - not stmt2, TMQ, schemaless or the REST endpoint, which the milestones that
//     need them add;
//   - the password crosses this wire as cleartext JSON, because the adapter hashes
//     it rather than the client. TLS is what makes that private.
package wsx

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// Defaults. ReadTimeout is an idle guard rather than a per-call budget: the read
// pump refreshes the deadline on every frame, so a call is bounded by its context
// while a socket that has delivered nothing for this long is treated as dead.
const (
	defaultDialTimeout  = 10 * time.Second
	defaultWriteTimeout = 30 * time.Second
	defaultReadTimeout  = 90 * time.Second
	// DefaultMaxFrameBytes caps one inbound message. gorilla's own default is 32 MiB,
	// which a wide fetch_raw_block reply can exceed; a generous limit still bounds a
	// confused peer.
	DefaultMaxFrameBytes = 128 << 20
)

var (
	// ErrClosed reports a client that can no longer carry a request.
	ErrClosed = errors.New("wsx: client closed")
	// ErrBadResponse reports a reply whose body is not the JSON its action returns.
	ErrBadResponse = errors.New("wsx: malformed response")
	// ErrUnexpectedReply reports the wrong half of the protocol answering: a text
	// frame where a binary one was asked for, or the reverse.
	ErrUnexpectedReply = errors.New("wsx: reply has the wrong form")
	// ErrShortBinaryFrame reports a binary frame too small to hold its header.
	ErrShortBinaryFrame = errors.New("wsx: binary frame truncated")
	// ErrNoBinaryMarker reports a binary frame in the layout without the extended
	// header, whose tail offsets td-go has not observed and therefore does not guess.
	ErrNoBinaryMarker = errors.New("wsx: binary frame has no extended header")
	// ErrBadBinaryVersion reports a binary frame whose protocol field is not the one
	// this package writes.
	ErrBadBinaryVersion = errors.New("wsx: unsupported binary protocol version")
	// ErrBadBinaryFrame reports lengths the frame cannot hold.
	ErrBadBinaryFrame = errors.New("wsx: binary frame lengths out of range")
	// ErrWrongMessageType reports a binary answer of a type nobody asked for.
	ErrWrongMessageType = errors.New("wsx: binary message type does not match request")
)

// Config is what the transport needs that is not per-request.
type Config struct {
	// Addr is taosadapter's "host:port", e.g. "127.0.0.1:6041".
	Addr string
	// Path selects the WebSocket endpoint. It defaults to /ws; TDengine 2.6
	// taosadapter serves the same protocol at /rest/ws.
	Path string
	// TLS makes the URL wss:// and TLSConfig supplies the certificates. A remote
	// adapter should be reached that way: the handshake sends the password as text.
	TLS       bool
	TLSConfig *tls.Config

	User     string
	Password string
	// DB is selected by the handshake, so a query needs no qualification.
	DB string
	// Timezone is the adapter's "tz" field, an IANA name or an offset like "+08:00".
	// Empty leaves the session on the adapter's own timezone.
	Timezone string

	// App and Connector identify the client, which is how the row a query leaves in
	// SHOW CONNECTIONS and in the adapter's logs is traceable to this program.
	App       string
	Connector string

	// Token is a cloud deployment's access token, sent as the token query parameter on the
	// WebSocket URL rather than in the handshake body, which is where taosadapter reads it.
	// Empty means the adapter authenticates from user and password alone.
	Token string
	// TOTPCode and BearerToken are the two-factor and enterprise-auth fields of the
	// handshake. A community adapter ignores them.
	TOTPCode    string
	BearerToken string
	// ListInstances asks the adapter to name its peers in the conn answer, which is what
	// lets a client in front of one load-balanced address fail over to the instances
	// behind it. See Client.Instances.
	ListInstances bool

	DialTimeout  time.Duration
	WriteTimeout time.Duration
	// ReadTimeout is the idle deadline for one inbound frame; 0 disables it.
	ReadTimeout time.Duration
	// MaxFrameBytes caps an inbound message; 0 uses DefaultMaxFrameBytes.
	MaxFrameBytes int64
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
	if c.MaxFrameBytes == 0 {
		c.MaxFrameBytes = DefaultMaxFrameBytes
	}
	if c.App == "" {
		c.App = filepath.Base(os.Args[0])
	}
	if c.Connector == "" {
		c.Connector = "td-go"
	}
	if c.User == "" {
		c.User = "root"
	}
	return c
}

// reply is one inbound message, in the form it arrived.
type reply struct {
	binary bool
	body   []byte
}

// Client is one adapter connection, authenticated and multiplexed.
//
// A Client is safe for concurrent use: every frame names the req_id it answers, so
// calls interleave freely and a canceled call costs only its own response. The
// connection is per-session rather than per-statement -- the adapter keeps result
// handles on it -- so a Result must be fetched and freed on the Client that made it.
type Client struct {
	cfg Config
	ws  *websocket.Conn

	wmu sync.Mutex
	seq atomic.Uint64

	mu      sync.Mutex
	pending map[uint64]chan reply
	err     error

	dropped atomic.Uint64

	closeOnce sync.Once
	done      chan struct{}

	// serverVersion is what the adapter reported at handshake time. It is empty when
	// the deployment would not say, which is different from not having asked.
	serverVersion string
	// instances is the peer list from the same answer, empty unless the handshake asked.
	instances []string
}

// Dial opens a connection and completes the handshake, so the returned client is
// ready to query. On failure nothing is left running.
func Dial(ctx context.Context, cfg Config) (*Client, error) {
	cfg = cfg.withDefaults()

	// Built with net/url rather than concatenated: the token is caller-supplied text and a
	// '&' or '=' in it must not become a second query parameter.
	path := cfg.Path
	if path == "" {
		path = "/ws"
	}
	u := url.URL{Scheme: "ws", Host: cfg.Addr, Path: path}
	if cfg.TLS {
		u.Scheme = "wss"
	}
	if cfg.Token != "" {
		q := u.Query()
		q.Set("token", cfg.Token)
		u.RawQuery = q.Encode()
	}
	dialer := websocket.Dialer{HandshakeTimeout: cfg.DialTimeout, TLSClientConfig: cfg.TLSConfig}

	dialCtx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	ws, resp, err := dialer.DialContext(dialCtx, u.String(), nil)
	if err != nil {
		// The HTTP status is the useful part of a failed upgrade: a 404 means the
		// port is not an adapter, a 401 means the deployment wants a token.
		if resp != nil {
			return nil, fmt.Errorf("wsx: upgrade %s: %w (http %s)", cfg.Addr, err, resp.Status)
		}
		return nil, fmt.Errorf("wsx: dial %s: %w", cfg.Addr, err)
	}

	c := &Client{
		cfg:     cfg,
		ws:      ws,
		pending: make(map[uint64]chan reply),
		done:    make(chan struct{}),
	}
	ws.SetReadLimit(cfg.MaxFrameBytes)
	go c.readLoop()

	if err := c.handshake(ctx); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	return c, nil
}

// handshake authenticates and learns the server version.
//
// A 3.4 adapter puts the version in the conn answer and a 3.3 one does not, which
// was measured rather than assumed, so the older generation pays for the version
// action instead of td-go guessing from the response shape. A server that answers
// conn but not version is still usable, so its failure leaves the version empty
// rather than failing a connection that works.
//
// One conn per socket: a second one is refused as "duplicate connections" (65535) on both
// generations, so re-authenticating -- or pointing the session at another database -- means a
// new dial, not a repeated handshake.
func (c *Client) handshake(ctx context.Context) error {
	id := c.nextReqID()
	f, err := frame(actionConnect, connectArgs{
		ReqID:         id,
		User:          c.cfg.User,
		Password:      c.cfg.Password,
		DB:            c.cfg.DB,
		TZ:            c.cfg.Timezone,
		App:           c.cfg.App,
		Connector:     c.cfg.Connector,
		TOTPCode:      c.cfg.TOTPCode,
		BearerToken:   c.cfg.BearerToken,
		ListInstances: c.cfg.ListInstances,
	}, false)
	if err != nil {
		return err
	}
	r, err := c.roundTrip(ctx, id, websocket.TextMessage, f)
	if err != nil {
		return fmt.Errorf("wsx: connect: %w", err)
	}
	if r.binary {
		return fmt.Errorf("%w: conn answered with a binary frame", ErrUnexpectedReply)
	}
	var cr connectResp
	if err := json.Unmarshal(r.body, &cr); err != nil {
		return fmt.Errorf("%w: %s", ErrBadResponse, firstPrintable(r.body))
	}
	if err := newError(actionConnect, cr.head); err != nil {
		return err
	}
	c.serverVersion = cr.Version
	c.instances = cr.Instances
	if c.serverVersion != "" {
		return nil
	}
	// TDengine 2.6's /rest/ws endpoint accepts CONNECT but does not implement
	// the later version action. Keep the session usable and let callers use the
	// server's query response instead of waiting for the idle read timeout.
	if c.cfg.Path == "/rest/ws" {
		return nil
	}
	if ver, err := c.Version(ctx); err == nil {
		c.serverVersion = ver
	}
	return nil
}

// Version asks the adapter what server it fronts, e.g. "3.4.4.2.community". The
// answer from the handshake is cached, so a normal client does not pay a round trip.
func (c *Client) Version(ctx context.Context) (string, error) {
	if c.serverVersion != "" {
		return c.serverVersion, nil
	}
	id := c.nextReqID()
	f, err := frame(actionVersion, map[string]any{"req_id": id}, true)
	if err != nil {
		return "", err
	}
	r, err := c.roundTrip(ctx, id, websocket.TextMessage, f)
	if err != nil {
		return "", fmt.Errorf("wsx: version: %w", err)
	}
	if r.binary {
		return "", fmt.Errorf("%w: version answered with a binary frame", ErrUnexpectedReply)
	}
	var v versionResp
	if err := json.Unmarshal(r.body, &v); err != nil {
		return "", fmt.Errorf("%w: %s", ErrBadResponse, firstPrintable(r.body))
	}
	if err := newError(actionVersion, v.head); err != nil {
		return "", err
	}
	return v.Version, nil
}

// ServerVersion is the version learned at handshake time, without a round trip.
func (c *Client) ServerVersion() string { return c.serverVersion }

// BinaryQueryAvailable reports whether the configured endpoint is expected to
// implement the 3.x binary query protocol. TDengine 2.6 /rest/ws accepts the
// WebSocket handshake but exposes SQL through REST instead.
func (c *Client) BinaryQueryAvailable() bool {
	return c != nil && c.cfg.Path != "/rest/ws"
}

// Instances is the peer list the adapter returned for a handshake that asked for one, which is
// how a client configured against a single load-balanced address learns the adapters behind it
// and can fail over to them directly. It is empty when Config.ListInstances was false, and an
// adapter that does not implement the field answers with none.
//
// The strings are whatever the deployment configured its peers as, so they are not necessarily
// "host:port" -- driver-go's unified client passes them on as endpoint URLs. A caller that
// dials them through this package wants the host and port out of each one.
func (c *Client) Instances() []string { return c.instances }

// Addr is the adapter address the client connected to.
func (c *Client) Addr() string { return c.cfg.Addr }

// Dropped counts inbound frames nobody was waiting for: a response that arrived
// after its caller gave up, and anything unroutable. It exists because a client
// that silently discards a bad frame is otherwise indistinguishable from one that
// is working.
func (c *Client) Dropped() uint64 { return c.dropped.Load() }

// nextReqID hands out request ids, starting at 1 so an unset field can never look
// like a valid one. The adapter only echoes the number, so any unique value works.
func (c *Client) nextReqID() uint64 { return c.seq.Add(1) }

// Err is the failure that ended the connection, nil while it is usable.
func (c *Client) Err() error {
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

// IsClosed reports whether the client can no longer carry a request.
func (c *Client) IsClosed() bool { return c.Err() != nil }

// Close shuts the socket down; waiters wake with ErrClosed.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.mu.Lock()
		if c.err == nil {
			c.err = ErrClosed
		}
		c.mu.Unlock()
		close(c.done)
		// A Close frame lets the adapter free the session's result handles rather
		// than waiting for the socket to time out. Best effort: the peer may be gone.
		_ = c.ws.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			time.Now().Add(time.Second))
		err = c.ws.Close()
	})
	return err
}

// fail marks the client dead once, keeping the first reason. Waiters select on
// done, so there is nothing else to wake.
func (c *Client) fail(err error) {
	c.mu.Lock()
	if c.err == nil {
		c.err = err
	}
	c.mu.Unlock()
	c.closeOnce.Do(func() {
		close(c.done)
		_ = c.ws.Close()
	})
}

// register starts waiting for one req_id, or returns the connection's failure if it
// is already dead.
func (c *Client) register(id uint64) (chan reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	ch := make(chan reply, 1)
	c.pending[id] = ch
	return ch, nil
}

func (c *Client) unregister(id uint64) {
	c.mu.Lock()
	delete(c.pending, id)
	c.mu.Unlock()
}

// roundTrip writes one frame and waits for the message naming its req_id, its
// context, or the connection's failure.
//
// Canceling ctx drops only that call. The late response still arrives and is
// counted as dropped, because req_id pairs the two ends and a frame nobody wants
// cannot be mistaken for the next one.
func (c *Client) roundTrip(ctx context.Context, id uint64, typ int, payload []byte) (reply, error) {
	ch, err := c.register(id)
	if err != nil {
		return reply{}, err
	}
	if err := c.write(typ, payload); err != nil {
		c.unregister(id)
		return reply{}, err
	}

	select {
	case r := <-ch:
		return r, nil
	case <-ctx.Done():
		// The pump may have queued a result before we gave up; take it rather than
		// losing an answer that was already paid for.
		select {
		case r := <-ch:
			return r, nil
		default:
		}
		c.unregister(id)
		return reply{}, ctx.Err()
	case <-c.done:
		return reply{}, c.Err()
	}
}

// write sends one frame. gorilla allows a single concurrent writer, and the payload
// is built by the caller, so this covers the whole send.
func (c *Client) write(typ int, b []byte) error {
	if err := c.Err(); err != nil {
		return err
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.cfg.WriteTimeout > 0 {
		_ = c.ws.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout))
	}
	if err := c.ws.WriteMessage(typ, b); err != nil {
		werr := fmt.Errorf("wsx: write %s: %w", c.cfg.Addr, err)
		c.fail(werr)
		return werr
	}
	return nil
}

// readLoop owns inbound routing for the life of the connection.
func (c *Client) readLoop() {
	defer func() {
		if r := recover(); r != nil {
			c.fail(fmt.Errorf("wsx: read loop panic: %v", r))
		}
		c.fail(errDisconnected)
	}()

	for {
		if c.cfg.ReadTimeout > 0 {
			_ = c.ws.SetReadDeadline(time.Now().Add(c.cfg.ReadTimeout))
		}
		typ, body, err := c.ws.ReadMessage()
		if err != nil {
			c.fail(readError(err))
			return
		}
		c.dispatch(typ, body)
	}
}

// errDisconnected labels the ordinary end of the read loop, which fail only records
// if nothing worse has already been written.
var errDisconnected = errors.New("wsx: connection ended")

// readError labels a socket failure while keeping the reason a caller may act on: a
// timeout stays a net.Error, a close keeps its code.
func readError(err error) error {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("wsx: read timed out: %w", err)
	}
	var ce *websocket.CloseError
	if errors.As(err, &ce) {
		return fmt.Errorf("wsx: peer closed (%s): %w", ce.Text, err)
	}
	return fmt.Errorf("wsx: read: %w", err)
}

// dispatch routes one frame to whoever asked for its req_id.
//
// Nothing here can desynchronise the stream: WebSocket frames are message delimited
// and each one names the request it answers, so an unroutable frame is counted and
// dropped instead of poisoning the connection. That is the rule transport.Conn
// follows for a response nobody waits on too.
func (c *Client) dispatch(typ int, body []byte) {
	var id uint64
	switch typ {
	case websocket.BinaryMessage:
		var ok bool
		if id, ok = reqIDOfBinary(body); !ok {
			c.dropped.Add(1)
			return
		}
	default:
		// req_id 0 is not a number this client issues, so a frame without one is
		// something else talking and cannot be routed.
		var h head
		if err := json.Unmarshal(body, &h); err != nil || h.ReqID == 0 {
			c.dropped.Add(1)
			return
		}
		id = h.ReqID
	}

	c.mu.Lock()
	ch := c.pending[id]
	if ch != nil {
		delete(c.pending, id)
	}
	c.mu.Unlock()
	if ch == nil {
		c.dropped.Add(1)
		return
	}

	// The channel is buffered and deleted under the lock, so this send cannot
	// block; finding it full means a duplicate response for one request.
	select {
	case ch <- reply{binary: typ == websocket.BinaryMessage, body: body}:
	default:
		c.dropped.Add(1)
	}
}
