// Package td is the client API: a connection, a query, and rows you read as Go values.
//
// It is the layer a program is written against. Below it sit transports that agree on very
// little -- wsx speaks taosadapter's WebSocket protocol and is the only one that can run SQL or a
// schemaless write today, while the native protocol this module is building towards carries
// stmt2 and raw-block writes, TMQ and structured DDL. Above it sits driver, which adapts all of
// this to database/sql. td keeps to
// what every route can do: run a statement, walk a result set.
//
// A result set arrives as columnar blocks, and that shape shows through here on purpose: Rows
// reads down one column at a time without materialising a row struct, and no part of this
// package parses a value out of text. The getters therefore say what a block can actually
// hold -- a DECIMAL comes back as the text the server meant, a GEOMETRY as its WKB bytes, a
// NULL as ErrNull rather than as a zero value.
//
// The SQL route needs taosadapter; see the README for what works against a bare taosd.
package td

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/maczh/td-go/transport"
	"github.com/maczh/td-go/wsx"
)

// DefaultPort is where taosadapter listens, and what a Config with an Addr that names no port
// is taken to mean.
const DefaultPort = 6041

// Config describes one session, or the set of sessions a Pool produces.
//
// The zero value is not useful: Endpoints is required. User defaults to root, and the
// timeouts to the transport's own.
type Config struct {
	// Endpoints are taosadapter addresses, as "host:port". TDengine's own client library
	// calls these the endpoints and uses port 6041; the native port 6030 belongs to taosd and
	// is a different Config, arrived at through the native route this package gains later.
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
)

// Client is one session with the server.
//
// It holds a single connection and the state that belongs to it: the current database, and the
// result handles still open on it. A Client is safe for concurrent use -- the transport
// multiplexes requests by id -- but a result set is not: it belongs to the goroutine that is
// walking it.
type Client struct {
	ws *wsx.Client
	db string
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
	p, err := NewPool(cfg)
	if err != nil {
		return nil, err
	}
	return p.Dial(ctx)
}

// Close ends the session. Result sets opened from this client that are still open are freed by
// the server when the socket goes, but a caller that wants them gone now closes them first.
func (c *Client) Close() error {
	if c == nil || c.ws == nil {
		return nil
	}
	return c.ws.Close()
}

// Err reports the fault that made this session unusable, or nil. A transport that died under a
// query reports it here rather than pretending the answer was empty.
func (c *Client) Err() error {
	if c == nil || c.ws == nil {
		return ErrClosed
	}
	return c.ws.Err()
}

// IsClosed reports whether the session can carry a request. A Client with no transport is
// closed: that is what a failed Open leaves behind, and every call on it has to say so rather
// than follow a nil connection.
func (c *Client) IsClosed() bool { return c == nil || c.ws == nil || c.ws.IsClosed() }

// ServerVersion is the version string the server reported at connect time, e.g.
// "3.4.4.2.community". It is empty until a session exists.
func (c *Client) ServerVersion() string {
	if c == nil || c.ws == nil {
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
	if c == nil || c.ws == nil {
		return 0, ErrClosed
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
	if c == nil || c.ws == nil {
		return nil, ErrClosed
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
	if c == nil || c.ws == nil {
		return ErrClosed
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
	defer res.Close()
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
