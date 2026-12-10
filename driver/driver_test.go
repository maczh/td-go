package driver

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/td"

	sqlDriver "database/sql/driver"
)

func TestDriverIsRegisteredUnderOneName(t *testing.T) {
	var found bool
	for _, name := range sql.Drivers() {
		if name == DriverName {
			found = true
		}
	}
	if !found {
		t.Fatalf("%q is not in the registered drivers %v", DriverName, sql.Drivers())
	}
	// The name is the only thing a caller writes, so renaming it is a breaking change.
	if want := "tdengine"; DriverName != want {
		t.Errorf("DriverName = %q, want %q", DriverName, want)
	}
}

// sql.Open parses through OpenConnector, so a DSN this driver cannot honour fails at open
// time rather than at the first query -- which is where a typo in a config file belongs.
func TestOpenFailsOnADSNAgainstThisDriver(t *testing.T) {
	for _, tc := range []struct {
		dsn string
		err error
	}{
		{"weather", ErrInvalidDSN},
		{"root:taosdata@ws(127.0.0.1:abc)/x", ErrInvalidDSN},
		{"/x?serverVersion=3.3.6.0", ErrUnsupportedParam},
	} {
		db, err := sql.Open(DriverName, tc.dsn)
		if !errors.Is(err, tc.err) {
			t.Errorf("sql.Open(%q) err = %v, want %v", tc.dsn, err, tc.err)
			continue
		}
		if db != nil {
			t.Errorf("sql.Open(%q) returned a DB beside an error", tc.dsn)
			db.Close()
		}
	}
}

// Nothing is dialed by Open, so a valid DSN for a host that is not there must fail on the
// first use and not leave a half-built pool behind.
func TestOpenIsLazyAndUseDials(t *testing.T) {
	db, err := sql.Open(DriverName, "root:taosdata@ws(127.0.0.1:1)/x")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()
	if err := db.Ping(); err == nil {
		t.Fatal("pinging a closed port succeeded")
	}
	// database/sql retries a connection, so the second attempt has to fail the same way
	// rather than, say, reusing a socket the dial never got.
	if err := db.Ping(); err == nil {
		t.Error("the second ping succeeded")
	}
}

func TestNewConnectorKeepsTheDSNParsed(t *testing.T) {
	c, err := NewConnector("monitor:p@ss@wss(adapter:6041)/weather")
	if err != nil {
		t.Fatal(err)
	}
	if got := c.String(); strings.Contains(got, "p@ss") {
		t.Errorf("String() = %q, which leaks the credential into a log", got)
	}
	if got := c.String(); !strings.Contains(got, "adapter:6041") || !strings.Contains(got, "weather") {
		t.Errorf("String() = %q, want the endpoint and database in it", got)
	}
	if _, ok := c.Driver().(Driver); !ok {
		t.Errorf("Driver() = %T", c.Driver())
	}
	// A connector built from a refused DSN is a parse error, not a nil receiver later.
	if _, err := NewConnector("ws()x/db"); err == nil {
		t.Error("NewConnector accepted a broken address")
	}

	// The pool is built at construction and dials nothing: database/sql decides how many
	// sessions to keep, so a Connector that connected here would leak a socket per Open. The
	// whole endpoint list has to be visible before the first dial, since that list is the
	// failover a caller configured, and the endpoint named as current is simply the first one
	// written -- belief in an endpoint is something only a successful dial can earn.
	multi, err := NewConnector("ws(a:6041,b:6041)/db")
	if err != nil {
		t.Fatalf("a failover list is a valid DSN: %v", err)
	}
	if st := multi.Stats(); st.Dials != 0 || st.Failures != 0 ||
		strings.Join(st.Endpoints, ",") != "a:6041,b:6041" || st.Current != "a:6041" {
		t.Errorf("Stats() before any session = %+v", st)
	}
}

// TDengine commits each statement as it runs, so a transaction object would be a lie. Both
// entry points refuse, including the one that carries options a caller might believe.
func TestTransactionsAreRefused(t *testing.T) {
	cn := &conn{}
	if _, err := cn.Begin(); !errors.Is(err, errNoTransactions) {
		t.Errorf("Begin err = %v", err)
	}
	// Options change nothing: there is no isolation to set and no read-only mode to grant.
	if _, err := cn.BeginTx(context.Background(), sqlDriver.TxOptions{
		Isolation: sqlDriver.IsolationLevel(sql.LevelSerializable), ReadOnly: true}); !errors.Is(err, errNoTransactions) {
		t.Errorf("BeginTx err = %v", err)
	}
	if !strings.Contains(errNoTransactions.Error(), "no transactions") {
		t.Errorf("the refusal says %q", errNoTransactions)
	}
}

func TestStatementInterpolatesOnlyWhenToldTo(t *testing.T) {
	a := args("sh", 3)
	off := &conn{interpolate: false}
	_, err := off.statement("select * from t where city = ? and n = ?", a)
	if !errors.Is(err, ErrBindNotSupported) {
		t.Fatalf("err = %v, want ErrBindNotSupported", err)
	}
	// The message names the kind of statement, because the fix differs between a read and
	// a write: only the write paths become native.
	if !strings.Contains(err.Error(), "select") {
		t.Errorf("err = %v, want it to name the classification", err)
	}

	on := &conn{interpolate: true}
	got, err := on.statement("select * from t where city = ? and n = ?", a)
	if err != nil {
		t.Fatal(err)
	}
	if want := `select * from t where city = 'sh' and n = 3`; got != want {
		t.Errorf("got %q, want %q", got, want)
	}

	// A statement with no arguments is passed through untouched, quotes and all.
	const text = "select * from t where s = '?'"
	for _, cn := range []*conn{{interpolate: false}, {interpolate: true}} {
		got, err := cn.statement(text, nil)
		if err != nil || got != text {
			t.Errorf("no-arg statement = %q, %v", got, err)
		}
	}
}

// A dead session has to reach the pool as driver.ErrBadConn or a later caller is handed the
// same socket and the same failure. A server answer is the opposite case, and it is what
// live_test.go asserts against a real refusal.
func TestWrapTurnsADeadSessionIntoABadConn(t *testing.T) {
	cn := &conn{} // no client: the session is as dead as it can be
	err := cn.wrap(errors.New("websocket: close 1006"))
	if !errors.Is(err, sqlDriver.ErrBadConn) {
		t.Errorf("err = %v, want it to match driver.ErrBadConn", err)
	}
	if !strings.Contains(err.Error(), "close 1006") {
		t.Errorf("the reason was dropped: %v", err)
	}
	if cn.wrap(td.ErrClosed) == nil || !errors.Is(cn.wrap(td.ErrClosed), sqlDriver.ErrBadConn) {
		t.Error("td.ErrClosed did not become a bad connection")
	}
	if cn.wrap(nil) != nil {
		t.Error("wrap(nil) invented an error")
	}
}

func TestPoolHealthChecksSeeADeadSession(t *testing.T) {
	cn := &conn{}
	if cn.IsValid() {
		t.Error("a session with no client is valid")
	}
	if err := cn.ResetSession(context.Background()); !errors.Is(err, sqlDriver.ErrBadConn) {
		t.Errorf("ResetSession = %v, want driver.ErrBadConn so the pool redials", err)
	}
	if _, err := cn.ExecContext(context.Background(), "insert into t values (now, 1)", nil); !errors.Is(err, sqlDriver.ErrBadConn) {
		t.Errorf("ExecContext before dispatch = %v, want driver.ErrBadConn", err)
	}
	if err := cn.wrap(context.Canceled); !errors.Is(err, context.Canceled) || errors.Is(err, sqlDriver.ErrBadConn) {
		t.Errorf("wrap canceled context = %v, want context.Canceled", err)
	}
}

// A prepared statement is text with the name on it until the native stmt2 handle exists, so
// what is checkable offline is that it promises nothing it cannot keep.
func TestPreparedStatementsResendText(t *testing.T) {
	cn := &conn{interpolate: true}
	s, err := cn.Prepare("select ?")
	if err != nil {
		t.Fatal(err)
	}
	if got := s.NumInput(); got != -1 {
		t.Errorf("NumInput = %d, want -1: the placeholder count is a scan of the text, not a server answer", got)
	}
	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if _, err := cn.PrepareContext(context.Background(), "select 1"); err != nil {
		t.Errorf("PrepareContext: %v", err)
	}
	// The context-carrying half has to carry the same statement, or a caller of
	// QueryContext on a prepared statement would run different SQL than the one it prepared.
	ps, err := cn.PrepareContext(context.Background(), "insert into t values (?)")
	if err != nil {
		t.Fatal(err)
	}
	if got := ps.(*stmt).query; got != "insert into t values (?)" {
		t.Errorf("prepared query = %q", got)
	}
	if ps.(*stmt).cn != cn {
		t.Error("the statement forgot which session it belongs to")
	}
}

func TestExecResultCountsRowsAndInventsNoKey(t *testing.T) {
	r := execResult{rows: 7}
	if n, err := r.RowsAffected(); n != 7 || err != nil {
		t.Errorf("RowsAffected = %d, %v", n, err)
	}
	// TDengine has no auto-increment column, so a non-zero id here would be fabricated.
	if n, err := r.LastInsertId(); n != 0 || err != nil {
		t.Errorf("LastInsertId = %d, %v, want 0, nil", n, err)
	}
}

func TestNamedNumbersArgumentsFromOne(t *testing.T) {
	got := named([]sqlDriver.Value{"a", int64(2)})
	if len(got) != 2 {
		t.Fatalf("%d named values", len(got))
	}
	for i, nv := range got {
		if nv.Ordinal != i+1 {
			t.Errorf("argument %d has ordinal %d", i, nv.Ordinal)
		}
	}
	if len(named(nil)) != 0 {
		t.Error("named(nil) invented an argument")
	}
}
