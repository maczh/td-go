// Package td is the client API: a connection, a query, and rows you read as Go values.
//
// It is the layer a program is written against. Below it sit transports that agree on very little --
// wsx speaks taosadapter's WebSocket protocol and is the only route that runs SQL or a schemaless write,
// while the native protocol to taosd itself carries the columnar blocks WriteRows submits, and the ones a
// prepared insert (PrepareInsert, the stmt2 equivalent) binds into the same frames. TMQ and structured DDL
// are still to come on that route. Above it sits driver, which adapts all of this to
// database/sql.
//
// A result set arrives as columnar blocks, and that shape shows through here on purpose: Rows
// reads down one column at a time without materialising a row struct, and no part of this
// package parses a value out of text. The getters therefore say what a block can actually
// hold -- a DECIMAL comes back as the text the server meant, a GEOMETRY as its WKB bytes, a
// NULL as ErrNull rather than as a zero value.
//
// The SQL route needs taosadapter and the write route needs Config.Native; see the README for what works
// against a bare taosd and a bare adapter.
package td

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/wsx"
)

// DefaultPort is where taosadapter listens, and what a Config with an Addr that names no port
// is taken to mean.
const DefaultPort = 6041

// Config describes one session, or the set of sessions a Pool produces.
//
// The zero value is not useful: Endpoints is required. User defaults to root, and the
// timeouts to the transport's own.
type Config struct {
	// Endpoints are taosadapter addresses, as "host:port". TDengine's own client library calls these
	// the endpoints and uses port 6041; the native port 6030 belongs to taosd, is a different server,
	// and is configured separately as Native.
	//
	// More than one means failover: a session dials them in order, starting with the one that
	// last worked, so a dead adapter costs one connection attempt rather than every one. Pool
	// is what remembers which that was.
	Endpoints []string
	// TLS makes the URL wss://, TLSConfig the certificates. Use them for a remote adapter:
	// the handshake carries the password as text.
	TLS       bool
	TLSConfig *tls.Config

	User     string
	Password string
	// DB selects the database the session opens with, so statements need no qualification.
	DB string
	// Timezone is an IANA name or an offset such as "+08:00", and it decides how the server
	// renders a timestamp it was given without one. Empty leaves the session on the
	// adapter's zone, which is usually not the client's.
	Timezone string

	// App names this program in SHOW CONNECTIONS and in the adapter's logs.
	App string

	// Token is a cloud deployment's access token, sent as the WebSocket URL's token query
	// parameter. TOTPCode and BearerToken are the two-factor and enterprise-auth handshake
	// fields; a community server ignores both. Empty means password authentication alone,
	// which is what every on-premise deployment speaks.
	Token       string
	TOTPCode    string
	BearerToken string
	// AdapterHA asks each adapter, once per Pool, to name the peer instances behind it and
	// adds the answer to the endpoint list. A deployment with one adapter reports nothing, so
	// this is a no-op there; a load-balanced one is where the direct addresses come from.
	AdapterHA bool

	// Dial is the retry policy across Endpoints. Its zero value is the reference driver's:
	// sweep the list three times, two seconds apart.
	Dial transport.DialPolicy

	DialTimeout  time.Duration
	WriteTimeout time.Duration
	ReadTimeout  time.Duration
	// MaxFrameBytes is 0 until Pool or Open fills in rawblock's own bound.
	MaxFrameBytes int64

	// Native are taosd addresses, "host:6030", for the protocol that speaks to the server itself
	// rather than to taosadapter. This is what WriteRows needs: a submit goes to the vnode that owns
	// the table, and only taosd has those.
	//
	// Leaving it empty leaves a Client with the adapter routes -- SQL through Query and Exec, line
	// protocols through WriteSchemaless -- and nothing else. Setting it does not open a socket: the
	// session is created on Open and dialled on the first write, so a pool of idle sessions costs no
	// taosd connections.
	Native []string
	// NativeVersion is the server version the native handshake claims, e.g. "3.4.4.2.community". The
	// mnode refuses a CONNECT whose version is not its own, so this cannot be guessed. Empty takes
	// what the adapter reported when the session was opened, which is the right answer whenever both
	// routes reach one cluster and the version task has not yet learned to probe taosd directly.
	NativeVersion string
	// NativeSCRAM requires SASL/SCRAM-SHA-256 support from the server.
	NativeSCRAM bool
	// NativeCompressThreshold enables outbound native LZ4 at this payload size.
	NativeCompressThreshold int
	// NativeHeartbeat makes each native session report itself to the mnode on a timer, which is what the
	// C client does every 1500ms and what lets an admin's KILL CONNECTION, a password change, or a moved
	// mnode reach a client that is otherwise doing nothing. Zero -- the default -- sends no heartbeats: the
	// session then still works, and what is lost is the server's view of it (SHOW CONNECTIONS goes stale,
	// KILL CONNECTION only lands on the client's next request) plus the endpoint refresh.
	//
	// Set it on a long-lived pool, where a stale connection matters, and leave it off on a short one,
	// where a tick would outlive the work. DefaultNativeHeartbeat is the interval this package recommends
	// when you want it; a value below one second is honoured but is the C's rate times the number of
	// sessions, which a pool of any size will feel.
	NativeHeartbeat time.Duration
}

// wsx maps the route-independent part of the config onto the transport that carries SQL.
// addr is the endpoint this session is being dialled at, which is why it is a parameter rather
// than a field: one Config produces many sessions, each on its own socket.
func (c Config) wsx(addr string) wsx.Config {
	return wsx.Config{
		Addr:          addr,
		TLS:           c.TLS,
		TLSConfig:     c.TLSConfig,
		User:          c.User,
		Password:      c.Password,
		DB:            c.DB,
		Timezone:      c.Timezone,
		App:           c.App,
		Token:         c.Token,
		TOTPCode:      c.TOTPCode,
		BearerToken:   c.BearerToken,
		ListInstances: c.AdapterHA,
		DialTimeout:   c.DialTimeout,
		WriteTimeout:  c.WriteTimeout,
		ReadTimeout:   c.ReadTimeout,
		MaxFrameBytes: c.MaxFrameBytes,
	}
}

var (
	// ErrNull reports a NULL where a value was asked for. It is an error rather than a zero
	// value because the two must not be confusable: a driver that reads a NULL counter as 0
	// reports a number the database never held. IsNull answers without the question.
	ErrNull = errors.New("td: value is NULL")
	// ErrType reports a getter that the column's type cannot answer -- an INT asked of a
	// GEOMETRY, a Time asked of a BIGINT. It is a programming mistake, not a data fault, so
	// it is never worth retrying.
	ErrType = errors.New("td: column type does not answer that getter")
	// ErrRange reports a value that exists but does not fit the Go type asked for, such as
	// a BIGINT UNSIGNED above MaxInt64 read into an int64.
	ErrRange = errors.New("td: value out of range for the requested type")
	// ErrClosed reports use of a client or result set that has been closed.
	ErrClosed = errors.New("td: closed")
	// ErrColumn reports an index outside the result set or a name no column has.
	ErrColumn = errors.New("td: no such column")
	// ErrRowLength reports a Row whose value count does not match the columns the write names, which
	// is a mistake in the caller's data rather than anything the server can be asked about.
	ErrRowLength = errors.New("td: row has a different number of values than the write has columns")
	// ErrValue reports a Go value the destination column cannot hold at all -- a string written to
	// a TIMESTAMP, a []byte to a NCHAR, a value in a BLOB column this route cannot address. Like
	// ErrType it is a programming mistake rather than a data fault.
	ErrValue = errors.New("td: value does not fit that column type")
	// ErrTooLong reports a string, byte slice or NCHAR value whose stored bytes exceed the column's
	// declared width. It is checked here rather than left to the server because the server's code --
	// PAR_VALUE_TOO_LONG -- is one a driver must treat as a stale schema cache, which would turn a
	// bad value into a metadata refresh, a re-encode and the same refusal.
	ErrTooLong = errors.New("td: value is longer than the column holds")
	// ErrNoNative reports that a session has no native endpoint to write rows to. Config.Native is
	// what gives a Client its taosd connection; without it the only writes available are the SQL and
	// schemaless ones that run on taosadapter.
	ErrNoNative = errors.New("td: no native endpoint configured")
	// ErrSQLRequiresAdapter reports SQL on a native-only session.
	ErrSQLRequiresAdapter = errors.New("td: SQL requires taosadapter; configure Config.Endpoints")
)

// Client is one session with the server.
//
// It holds a single connection and the state that belongs to it: the current database, and the
// result handles still open on it. A Client is safe for concurrent use -- the transport
// multiplexes requests by id -- but a result set is not: it belongs to the goroutine that is
// walking it.
//
// native is the optional second half of the session: a set of connections to taosd itself, for
// what taosadapter does not implement. It is nil unless Config.Native names endpoints.
type Client struct {
	ws     *wsx.Client
	db     string
	native *nativeSession
}

// Open connects and authenticates, then selects cfg.DB when one is given.
//
// The returned Client is usable as soon as it returns: the handshake, the version exchange and
// the USE have all completed. A failure here leaves nothing to close.
//
// With more than one endpoint configured, Open fails over across them under cfg.Dial and keeps
// the order it learned only for this call. A program that opens sessions repeatedly wants Pool,
// which is the same thing with the learning kept between dials.
func Open(ctx context.Context, cfg Config) (*Client, error) {
	if len(cfg.Endpoints) == 0 && len(cfg.Native) > 0 {
		n := newNativeSession(cfg, append([]string(nil), cfg.Native...), cfg.NativeVersion)
		if err := n.ensure(ctx); err != nil {
			return nil, errors.Join(err, n.Close())
		}
		return &Client{native: n, db: cfg.DB}, nil
	}
	p, err := NewPool(cfg)
	if err != nil {
		return nil, err
	}
	return p.Dial(ctx)
}

// Close ends the session. Result sets opened from this client that are still open are freed by
// the server when the socket goes, but a caller that wants them gone now closes them first.
//
// The native half closes with it. A client that was only ever used to write rows has no adapter
// socket to shut, so the taosd connections are closed even when there is no WebSocket session.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	var err error
	if c.ws != nil {
		err = c.ws.Close()
	}
	if c.native != nil {
		if nerr := c.native.Close(); err == nil {
			err = nerr
		}
	}
	return err
}

// Err reports the fault that made this session unusable, or nil. A transport that died under a
// query reports it here rather than pretending the answer was empty.
func (c *Client) Err() error {
	if c == nil {
		return ErrClosed
	}
	if c.ws != nil {
		return c.ws.Err()
	}
	if c.native == nil {
		return ErrClosed
	}
	c.native.mu.Lock()
	defer c.native.mu.Unlock()
	if c.native.closed {
		return ErrClosed
	}
	return c.native.hbErr
}

// IsClosed reports whether the session can carry a request. A Client with no transport is
// closed: that is what a failed Open leaves behind, and every call on it has to say so rather
// than follow a nil connection.
func (c *Client) IsClosed() bool { return c.Err() != nil }

// Ping verifies that the session can reach its server without issuing SQL. This is
// important for native-only sessions, whose SQL parser intentionally supports only a
// subset and cannot answer adapter-specific probes such as SERVER_VERSION().
func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.IsClosed() {
		return ErrClosed
	}
	if c.native != nil && c.ws == nil {
		c.native.mu.Lock()
		defer c.native.mu.Unlock()
		return c.native.ensure(ctx)
	}
	_, err := c.ws.Query(ctx, "SELECT SERVER_VERSION()")
	return err
}

// ServerVersion is the version string the server reported at connect time, e.g.
// "3.4.4.2.community". It is empty until a session exists.
func (c *Client) ServerVersion() string {
	if c == nil {
		return ""
	}
	if c.ws == nil {
		if c.native != nil {
			return c.native.version.Text
		}
		return ""
	}
	return c.ws.ServerVersion()
}

// Addr is the endpoint this session is connected to.
func (c *Client) Addr() string {
	if c == nil || c.ws == nil {
		return ""
	}
	return c.ws.Addr()
}

// DB is the database the session uses, as set by Config or by Use.
func (c *Client) DB() string {
	if c == nil {
		return ""
	}
	return c.db
}

// Exec runs a statement and reports how many rows it affected.
//
// A statement that returns rows is refused rather than silently drained: a caller that wrote
// Exec for a SELECT wants an error, not a count of zero. Use Query for those.
func (c *Client) Exec(ctx context.Context, sql string) (int64, error) {
	if c == nil || c.IsClosed() {
		return 0, ErrClosed
	}
	if c.native != nil {
		// run is the native form of this statement, or nil when no parser claims it. Nil has to be its own
		// state rather than a nil error: a statement none of them recognises is ordinary SQL the adapter runs,
		// and reading "no native attempt" as "the native attempt succeeded" swallows it into a silent no-op.
		var run func(context.Context, string) (int64, error)
		switch {
		case par.IsDeleteStatement(sql):
			run = c.execNativeDelete
		case par.IsInsertStatement(sql):
			run = c.execNativeInsert
		case par.IsDatabaseStatement(sql):
			run = c.execNativeDatabaseDDL
		case par.IsCreateTableStatement(sql):
			run = c.execNativeCreateTable
		case par.IsDropTableStatement(sql):
			run = c.execNativeDropTables
		}
		if run != nil {
			n, err := run(ctx, sql)
			// A statement the native parser declines is still valid SQL: it uses an option this driver does not
			// model. The parser reports that before touching the server, so replaying it through the adapter cannot
			// repeat work. Anything else -- and a session with no adapter to fall back to -- is the caller's error.
			if err == nil {
				return n, nil
			}
			if !errors.Is(err, par.ErrOutsideNativeSubset) || c.ws == nil {
				return n, err
			}
		}
	}
	if c.ws == nil {
		return 0, ErrSQLRequiresAdapter
	}
	n, err := c.ws.Exec(ctx, sql)
	if err != nil {
		return 0, fmt.Errorf("td: exec: %w", err)
	}
	return n, nil
}

// Query runs a statement and returns the rows.
//
// The Result holds a server-side handle, so a caller that does not read to the end must Close
// the Rows; the server keeps the set open until then. Close on the Client frees whatever is
// left, but only when the socket closes, which is not a thing to rely on.
func (c *Client) Query(ctx context.Context, sql string) (*Rows, error) {
	if c == nil || c.IsClosed() {
		return nil, ErrClosed
	}
	if c.ws == nil {
		if par.IsShowStatement(sql) {
			return c.queryNativeShow(ctx, sql)
		}
		return c.queryNative(ctx, sql)
	}
	res, err := c.ws.Query(ctx, sql)
	if err != nil {
		return nil, fmt.Errorf("td: query: %w", err)
	}
	fields := make([]Field, 0, len(res.Fields))
	for _, f := range res.Fields {
		fields = append(fields, Field{Name: f.Name, Type: f.Type, Bytes: f.Length,
			Precision: f.Precision, Scale: f.Scale})
	}
	return &Rows{
		src:       res,
		fields:    fields,
		precision: res.Precision,
		affected:  res.AffectedRows,
		isUpdate:  res.IsUpdate,
		row:       -1,
	}, nil
}

// Use switches the session's current database, so later statements need no qualification.
//
// The name is quoted, which is what lets an identifier with a dot or a keyword in it work, and
// is refused if it contains a backtick, since TDengine has no escape for one inside a quoted
// name. The server's own answer decides success: an unknown database is an error here rather
// than a session that quietly keeps writing to the old one.
func (c *Client) Use(ctx context.Context, db string) error {
	if c == nil || c.IsClosed() {
		return ErrClosed
	}
	if c.ws == nil {
		n := c.native
		n.mu.Lock()
		defer n.mu.Unlock()
		if _, err := n.layout(ctx, db); err != nil {
			return err
		}
		c.db = db
		return nil
	}
	q, err := quoteIdent(db)
	if err != nil {
		return err
	}
	// USE is answered like a statement with no result set, which Exec accepts; the rows
	// shape is not something to guess at, so Query is used and whatever came back is freed.
	res, err := c.ws.Query(ctx, "USE "+q)
	if err != nil {
		return fmt.Errorf("td: use %s: %w", db, err)
	}
	if err := res.Close(); err != nil {
		return err
	}
	c.db = db
	return nil
}

// quoteIdent wraps an identifier in backticks the way TDengine's own tools do.
func quoteIdent(s string) (string, error) {
	if s == "" {
		return "", errors.New("td: empty identifier")
	}
	// A backtick inside the name would end the quoting, and TDengine offers no escape
	// sequence inside a quoted identifier, so the name is simply not addressable.
	for _, r := range s {
		if r == '`' || r == '\x00' {
			return "", fmt.Errorf("td: identifier %q contains a character TDengine cannot quote", s)
		}
	}
	return "`" + s + "`", nil
}
