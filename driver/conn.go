package driver

import (
	"context"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/td"

	sqlDriver "database/sql/driver"
)

var (
	_ sqlDriver.Conn               = (*conn)(nil)
	_ sqlDriver.ExecerContext      = (*conn)(nil)
	_ sqlDriver.QueryerContext     = (*conn)(nil)
	_ sqlDriver.ConnPrepareContext = (*conn)(nil)
	_ sqlDriver.ConnBeginTx        = (*conn)(nil)
	_ sqlDriver.Pinger             = (*conn)(nil)
	_ sqlDriver.SessionResetter    = (*conn)(nil)
	_ sqlDriver.Validator          = (*conn)(nil)
	_ sqlDriver.Stmt               = (*stmt)(nil)
	_ sqlDriver.StmtExecContext    = (*stmt)(nil)
	_ sqlDriver.StmtQueryContext   = (*stmt)(nil)
	_ sqlDriver.Result             = execResult{}
)

// conn is one adapter session.
//
// td.Client already multiplexes a WebSocket connection, but database/sql hands a
// connection to one caller at a time, so nothing here serialises: the safety that
// matters is the session's, and it comes from td.
type conn struct {
	c           *td.Client
	interpolate bool
}

// ExecContext runs a statement that returns no rows.
//
// An Exec of a read is refused, and the refusal comes from the answer rather than from a
// guess about the text: the result carries whether it was an update, and a SELECT reaching
// this path would otherwise report zero rows affected, which reads exactly like an INSERT
// that matched nothing. Classifying the statement here instead would be a client-side
// opinion about SQL the server has already answered.
func (cn *conn) ExecContext(ctx context.Context, query string, args []sqlDriver.NamedValue) (sqlDriver.Result, error) {
	sql, err := cn.statement(query, args)
	if err != nil {
		return nil, err
	}
	if !cn.valid() {
		return nil, sqlDriver.ErrBadConn
	}
	n, err := cn.c.Exec(ctx, sql)
	if err != nil {
		// A transport failure after dispatch can leave an applied write.
		// IsValid retires the connection without asking database/sql to replay.
		return nil, err
	}
	return execResult{rows: n}, nil
}

// QueryContext runs a statement and returns its rows.
func (cn *conn) QueryContext(ctx context.Context, query string, args []sqlDriver.NamedValue) (sqlDriver.Rows, error) {
	sql, err := cn.statement(query, args)
	if err != nil {
		return nil, err
	}
	r, err := cn.c.Query(ctx, sql)
	if err != nil {
		return nil, cn.wrap(err)
	}
	// The query's context is what a later Next fetches with: database/sql cancels it when
	// the Rows are closed, which is the only deadline a walk has.
	return &rows{ctx: ctx, r: r, fields: r.Fields()}, nil
}

// statement renders the arguments into the SQL text, or refuses to.
func (cn *conn) statement(query string, args []sqlDriver.NamedValue) (string, error) {
	if len(args) == 0 {
		return query, nil
	}
	if !cn.interpolate {
		return "", fmt.Errorf("%w (%s statement)", ErrBindNotSupported, Classify(query))
	}
	return interpolate(query, args)
}

// wrap keeps a dead session distinguishable from a statement the server refused. A
// transport fault has to reach database/sql as driver.ErrBadConn or the pool keeps handing
// out a socket that answers nothing; a server answer is returned as it is, so the code
// stays readable with errors.As.
func (cn *conn) wrap(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if cn.c.IsClosed() || errors.Is(err, td.ErrClosed) {
		return fmt.Errorf("%w: %v", sqlDriver.ErrBadConn, err)
	}
	return err
}

// Prepare returns a statement that re-sends the text on every execution.
//
// There is no server-side preparation behind it: binary_query carries a statement and no
// parameters, and td's prepared insert handle is not wired into database/sql yet. Executing it many times
// therefore costs one statement per call, which is what a caller of database/sql can
// measure, rather than the round-trip saving a prepared statement usually implies.
func (cn *conn) Prepare(query string) (sqlDriver.Stmt, error) {
	return &stmt{cn: cn, query: query}, nil
}

// PrepareContext prepares without honouring ctx, which is the honest answer: the statement
// is text and nothing about it is waiting for the server yet.
func (cn *conn) PrepareContext(ctx context.Context, query string) (sqlDriver.Stmt, error) {
	return cn.Prepare(query)
}

// Close ends the session. database/sql calls it when a connection leaves the pool.
func (cn *conn) Close() error { return cn.c.Close() }

// ResetSession is what the pool asks before reusing a session. A socket that died between
// uses would otherwise reach the next caller as a query failure, so it is reported here as
// a bad connection and the pool dials a new one.
func (cn *conn) ResetSession(ctx context.Context) error {
	if !cn.valid() {
		return sqlDriver.ErrBadConn
	}
	return nil
}

// IsValid lets the pool retire a dead session without a round trip.
func (cn *conn) IsValid() bool { return cn.valid() }

func (cn *conn) valid() bool { return cn.c != nil && !cn.c.IsClosed() }

// Begin refuses, because there is nothing to begin.
//
// TDengine commits each statement as it runs; a transaction object here would either
// pretend to roll work back or quietly make Commit a no-op, and a caller who believed the
// second would be writing with the assumption of the first.
func (cn *conn) Begin() (sqlDriver.Tx, error) {
	return nil, errNoTransactions
}

// BeginTx refuses for the same reason as Begin, whatever isolation or read-only option it
// is offered.
func (cn *conn) BeginTx(ctx context.Context, opts sqlDriver.TxOptions) (sqlDriver.Tx, error) {
	return nil, errNoTransactions
}

// errNoTransactions is what a transaction request costs. It is a plain error rather than
// sql.ErrTxDone or driver.ErrSkip because there is no other path: the statements already
// run have been committed, and no rollback exists to skip into.
var errNoTransactions = errors.New("driver: TDengine has no transactions; each statement commits as it runs")

// Ping asks the server something cheap that proves the session answers, which is what
// database/sql's liveness check needs.
//
// A dead socket is reported as driver.ErrBadConn so the pool retires the connection
// instead of failing the caller's query.
func (cn *conn) Ping(ctx context.Context) error {
	if cn.c.IsClosed() {
		return fmt.Errorf("%w: %v", sqlDriver.ErrBadConn, cn.c.Err())
	}
	return cn.wrap(cn.c.Ping(ctx))
}

// execResult is the affected-row count, with no last-insert id to report: TDengine tables
// have no auto-increment key, so any number here would be invented.
type execResult struct{ rows int64 }

func (e execResult) LastInsertId() (int64, error) { return 0, nil }
func (e execResult) RowsAffected() (int64, error) { return e.rows, nil }

// stmt is a prepared statement in name: it interpolates and sends on each call.
type stmt struct {
	cn    *conn
	query string
}

// NumInput is -1, i.e. the driver does not know how many placeholders the text has until
// it scans it, which is also what lets database/sql accept a statement with none.
func (s *stmt) NumInput() int { return -1 }

func (s *stmt) Close() error { return nil }

func (s *stmt) Exec(args []sqlDriver.Value) (sqlDriver.Result, error) {
	return s.cn.ExecContext(context.Background(), s.query, named(args))
}

func (s *stmt) Query(args []sqlDriver.Value) (sqlDriver.Rows, error) {
	return s.cn.QueryContext(context.Background(), s.query, named(args))
}

// ExecContext and QueryContext exist so a context a caller passed to a prepared statement
// is the context the statement runs with. Without them database/sql falls back to the
// methods above, and a cancel or deadline the caller set would be dropped on the floor.
func (s *stmt) ExecContext(ctx context.Context, args []sqlDriver.NamedValue) (sqlDriver.Result, error) {
	return s.cn.ExecContext(ctx, s.query, args)
}

func (s *stmt) QueryContext(ctx context.Context, args []sqlDriver.NamedValue) (sqlDriver.Rows, error) {
	return s.cn.QueryContext(ctx, s.query, args)
}

// named renumbers legacy positional arguments, which is the shape database/sql passes
// when a driver has no NamedValueChecker.
func named(args []sqlDriver.Value) []sqlDriver.NamedValue {
	out := make([]sqlDriver.NamedValue, len(args))
	for i, a := range args {
		out[i] = sqlDriver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return out
}
