// Package driver adapts td to database/sql, so a program can open TDengine with sql.Open
// and read it with the standard library's own semantics.
//
// The routing that matters is in td and below it: this package decides nothing about how a
// statement reaches the server, only what a caller may say through database/sql and how an
// answer looks once it arrives as driver.Value. Statements the native protocol cannot carry
// -- which today is every SQL string -- go to taosadapter, so a DSN names an adapter
// endpoint.
//
// Import it for its side effect and open by name:
//
//	import (
//		"database/sql"
//
//		_ "github.com/maczh/td-go/v2/driver"
//	)
//
//	db, err := sql.Open("tdengine", "root:taosdata@ws(127.0.0.1:6041)/weather")
//
// The DSN is `[user[:password]@][ws|wss(host:port[,host:port])]/database[?name=value]`, where
// several addresses are the failover list; see ParseDSN for the parameters, which are the ones
// the WebSocket route can honour today.
//
// Four behaviours differ from a relational database and are worth knowing before this
// driver is dropped into code written against one:
//
//   - There are no transactions. Begin and BeginTx refuse rather than hand back an object
//     whose Rollback could not undo anything, so a statement is committed as it runs.
//   - LastInsertId is always zero. TDengine tables have no auto-increment key; a timestamp
//     is the primary key, and the caller already has it.
//   - Arguments are interpolated into the statement client side, quoted the way SQL
//     requires. A uint64 argument never reaches this package, because database/sql refuses
//     it first: pass an int64, or a string for a BIGINT UNSIGNED column.
//   - One session is one WebSocket. An adapter refuses a second handshake on a socket it
//     has already authenticated, so a replacement after a fault is a new dial -- which
//     database/sql's pool does on its own once the dead one is reported as driver.ErrBadConn.
//     That redial goes through a td.Pool, so it sweeps the DSN's endpoint list again and
//     starts with whichever adapter last answered.
//
// A server refusal arrives as *wsx.Error and stays matchable with errors.As, so a
// "table does not exist" can be told from "the host is down".
package driver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/maczh/td-go/v2/td"

	sqlDriver "database/sql/driver"
)

// DriverName is what sql.Open takes:
//
//	db, err := sql.Open(driver.DriverName, "root:taosdata@ws(127.0.0.1:6041)/weather")
//
// One name for both routes on purpose. A DSN says which endpoint it points at, and once
// the native write paths exist the same string will still be correct. A program that
// wants a second name -- a pooled one beside a direct one -- can register this Driver
// again with sql.Register.
const DriverName = "tdengine"

func init() { sql.Register(DriverName, &Driver{}) }

// The interface assertions are the compile-time half of the contract: database/sql looks
// these up with a type assertion at runtime, so a method that loses a parameter or changes
// its receiver compiles here and fails in a caller's program.
var (
	_ sqlDriver.Driver        = Driver{}
	_ sqlDriver.DriverContext = Driver{}
	_ sqlDriver.Connector     = (*Connector)(nil)
)

// Driver opens sessions from a DSN. It holds nothing: every connection carries its own
// session with the server.
type Driver struct{}

// Open dials one session. database/sql prefers OpenConnector, so this is the path taken
// by a driver.Connector-free call.
func (Driver) Open(dsn string) (sqlDriver.Conn, error) {
	c, err := NewConnector(dsn)
	if err != nil {
		return nil, err
	}
	return c.Connect(context.Background())
}

// OpenConnector parses the DSN once, so a pool does not reparse it per connection.
func (Driver) OpenConnector(dsn string) (sqlDriver.Connector, error) {
	return NewConnector(dsn)
}

// Connector is a parsed DSN that produces sessions.
//
// database/sql pools the connections it makes from a Connector, so nothing here holds a
// connection: one Connect is one adapter session, and closing it ends that session. What the
// Connector does keep is the endpoint list, because the ordering of it is knowledge -- which
// adapter answered last -- and a replacement session has to be a new dial rather than a repeated
// handshake, since an adapter refuses a second conn action on a socket it already authenticated.
type Connector struct {
	dsn  string
	cfg  Config
	pool *td.Pool
}

// NewConnector parses a DSN into something sql.OpenDB accepts.
func NewConnector(dsn string) (*Connector, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	var pool *td.Pool
	if !cfg.Native {
		pool, err = td.NewPool(cfg.td())
		if err != nil {
			return nil, err
		}
	}
	return &Connector{dsn: dsn, cfg: cfg, pool: pool}, nil
}

// Connect opens a session against the adapter, failing over across the DSN's endpoints.
func (c *Connector) Connect(ctx context.Context) (sqlDriver.Conn, error) {
	if c.cfg.Native {
		cli, err := td.Open(ctx, c.cfg.td())
		if err != nil {
			return nil, err
		}
		return &conn{c: cli, interpolate: c.cfg.InterpolateParams}, nil
	}
	cli, err := c.pool.Dial(ctx)
	if err != nil {
		return nil, err
	}
	return &conn{c: cli, interpolate: c.cfg.InterpolateParams}, nil
}

// Driver returns the driver this connector was built from.
func (c *Connector) Driver() sqlDriver.Driver { return Driver{} }

// Endpoints is the failover list in the order the next Connect will try it, which is what a
// health check reports: the configured order says what was asked for, this says what is working.
func (c *Connector) Endpoints() []string {
	if c.pool == nil {
		return append([]string(nil), c.cfg.Endpoints...)
	}
	return c.pool.Endpoints()
}

// Stats reports what the endpoint list has done, for a metric or a log line.
func (c *Connector) Stats() td.PoolStats {
	if c.pool == nil {
		return td.PoolStats{Endpoints: c.Endpoints(), Current: c.cfg.Endpoints[0]}
	}
	return c.pool.Stats()
}

// String names the endpoints without the password, which is the only safe part of a DSN
// in a log.
func (c *Connector) String() string {
	return fmt.Sprintf("td-go(%s) %s@%s/%s", DriverName, c.cfg.User,
		strings.Join(c.cfg.Endpoints, ","), c.cfg.DB)
}
