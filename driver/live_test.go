package driver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/wsx"
)

// These tests put database/sql on top of the real read path: a DSN parsed, a session opened
// against taosadapter, blocks fetched and decoded, and the values handed to a Scan. Start the
// containers and run them with
//
//	make up && TD_LIVE=1 go test -run TestLive ./driver/
//
// The offline suites can prove the mapping is self-consistent; only these prove that what the
// adapter sends for a BIGINT UNSIGNED is what database/sql accepts in the slot, that a
// microsecond database reaches a time.Time as microseconds through this layer, that a server
// refusal still carries its code after two wrappers, and that the escaping in interpolate is
// something taosd's lexer actually accepts.

func liveOpen(t *testing.T, ep live.Endpoint, db string) *sql.DB {
	t.Helper()
	opened, err := sql.Open(DriverName, live.DSN(t, ep, db))
	if err != nil {
		t.Fatalf("open %s: %v", ep.Name, err)
	}
	t.Cleanup(func() { _ = opened.Close() })
	// One connection, because these tests care about a session: the database a USE leaves the
	// socket on, the fetched rows a walk holds open.
	opened.SetMaxOpenConns(1)
	if err := opened.Ping(); err != nil {
		t.Fatalf("ping %s: %v", ep.Name, err)
	}
	return opened
}

// liveDB creates a database of the suite's own and drops it afterwards, so a live run cannot
// disturb a server somebody is using by hand.
func liveDB(t *testing.T, ep live.Endpoint, opts string) *sql.DB {
	t.Helper()
	name := live.DBName("drv")
	return liveDBNamed(t, ep, name, opts)
}

func liveDBNamed(t *testing.T, ep live.Endpoint, name, opts string) *sql.DB {
	t.Helper()
	admin := liveOpen(t, ep, "")
	// admin.Close runs last of these cleanups, so the drop below still has its session.
	if _, err := admin.Exec(fmt.Sprintf("create database if not exists %s vgroups 1 %s", name, opts)); err != nil {
		t.Fatalf("create database %s: %v", name, err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("drop database if exists " + name); err != nil {
			t.Errorf("drop database %s: %v", name, err)
		}
	})
	return liveOpen(t, ep, name)
}

func TestLiveOpenReportsTheServerItReached(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			var ver string
			if err := db.QueryRow("select server_version()").Scan(&ver); err != nil {
				t.Fatalf("server_version: %v", err)
			}
			if !strings.HasPrefix(ver, ep.VerWant) {
				t.Errorf("server_version() = %q, want it to start with %s", ver, ep.VerWant)
			}
		})
	}
}

// TestLiveTypeMatrix is what the adapter sitting under database/sql is for: every type comes
// back in the Go type the driver promises, including the two a flattened driver gets wrong --
// an unsigned column wider than int64, and a timestamp whose unit is written down only in the
// result metadata.
func TestLiveTypeMatrix(t *testing.T) {
	live.SkipUnless(t)
	typesWant := []string{"TIMESTAMP", "BOOL", "TINYINT", "SMALLINT", "INT", "BIGINT",
		"TINYINT UNSIGNED", "SMALLINT UNSIGNED", "INT UNSIGNED", "BIGINT UNSIGNED",
		"FLOAT", "DOUBLE", "VARCHAR", "NCHAR", "VARBINARY"}
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			mustExec(t, db, `create table t (ts timestamp, b bool, t1 tinyint, t2 smallint,
				t3 int, t4 bigint, u1 tinyint unsigned, u2 smallint unsigned, u3 int unsigned,
				u4 bigint unsigned, f float, d double, s varchar(32), n1 nchar(16),
				vb varbinary(24))`)
			mustExec(t, db, `insert into t values (1700000000000, true, -8, -4000, -70000,
				-9000000000, 255, 65535, 4294967295, 18446744073709551615, 1.5, 2.5, 'sh', '上海',
				'abc')`)
			mustExec(t, db, "insert into t values (1700000000001, null, null, null, null, null, null,"+
				" null, null, null, null, null, null, null, null)")

			rows, err := db.Query("select ts, b, t1, t2, t3, t4, u1, u2, u3, u4, f, d, s, n1, vb " +
				"from t order by ts")
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer rows.Close()

			cts, err := rows.ColumnTypes()
			if err != nil {
				t.Fatalf("column types: %v", err)
			}
			if len(cts) != len(typesWant) {
				t.Fatalf("%d columns, want %d", len(cts), len(typesWant))
			}
			// The metadata is what a code generator reads, so it has to name what the server
			// declared rather than the Go type a value happens to land in.
			for i, want := range typesWant {
				if got := cts[i].DatabaseTypeName(); got != want {
					t.Errorf("column %d database type = %q, want %q", i, got, want)
				}
			}
			if _, ok := cts[13].Length(); !ok {
				t.Error("NCHAR reports no declared length, so nothing can size a buffer for it")
			}

			n := 0
			for rows.Next() {
				n++
				if n == 1 {
					scanFullRow(t, rows)
					continue
				}
				scanNullRow(t, rows)
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("walk: %v", err)
			}
			if want := 2; n != want {
				t.Errorf("%d rows walked, want %d", n, want)
			}

			// A NULL in a NOT-NULL-shaped target has to be an error rather than a zero, or a
			// missing reading is reported as a temperature of 0.
			var i64 int64
			if err := db.QueryRow("select t1 from t where ts = 1700000000001").Scan(&i64); err == nil {
				t.Error("a NULL tinyint scanned into an int64 without complaint")
			}
			var nb sql.NullInt64
			if err := db.QueryRow("select t1 from t where ts = 1700000000001").Scan(&nb); err != nil {
				t.Fatalf("scanning a NULL into sql.NullInt64: %v", err)
			}
			if nb.Valid {
				t.Error("the NULL tinyint came back valid")
			}
		})
	}
}

func scanFullRow(t *testing.T, rows *sql.Rows) {
	t.Helper()
	var (
		tm time.Time
		b  bool
		t1 int8
		t2 int16
		t3 int32
		t4 int64
		u1 uint8
		u2 uint16
		u3 uint32
		u4 uint64
		f  float32
		d  float64
		s  string
		n1 string
		vb []byte
	)
	if err := rows.Scan(&tm, &b, &t1, &t2, &t3, &t4, &u1, &u2, &u3, &u4, &f, &d, &s, &n1, &vb); err != nil {
		t.Fatalf("scan the full row: %v", err)
	}
	if got, want := tm.UnixMilli(), int64(1700000000000); got != want {
		t.Errorf("ts = %d ms, want %d", got, want)
	}
	for _, tc := range []struct {
		name      string
		got, want any
	}{
		{"b", b, true}, {"t1", t1, int8(-8)}, {"t2", t2, int16(-4000)}, {"t3", t3, int32(-70000)},
		{"t4", t4, int64(-9000000000)}, {"u1", u1, uint8(255)}, {"u2", u2, uint16(65535)},
		{"u3", u3, uint32(4294967295)}, {"u4", u4, ^uint64(0)}, {"f", f, float32(1.5)},
		{"d", d, 2.5}, {"s", s, "sh"}, {"n1", n1, "上海"}, {"vb", vb, []byte("abc")},
	} {
		if fmt.Sprint(tc.got) != fmt.Sprint(tc.want) {
			t.Errorf("%s = %#v, want %#v", tc.name, tc.got, tc.want)
		}
	}
	// A BIGINT UNSIGNED at MaxUint64 has to survive as unsigned. Through an int64 it is -1,
	// which is the kind of wrong that looks like plausible data.
	if u4 != ^uint64(0) {
		t.Errorf("u4 = %d, want 18446744073709551615", u4)
	}
}

func scanNullRow(t *testing.T, rows *sql.Rows) {
	t.Helper()
	var (
		tm  time.Time
		cts = make([]sql.NullString, 14)
	)
	dst := make([]any, 0, 16)
	dst = append(dst, &tm)
	for i := range cts {
		dst = append(dst, &cts[i])
	}
	if err := rows.Scan(dst...); err != nil {
		t.Fatalf("scan the all-NULL row: %v", err)
	}
	for i, c := range cts {
		if c.Valid {
			t.Errorf("column %d of the NULL row holds %q, want NULL", i+1, c.String)
		}
	}
}

// TestLiveJSONIsATagColumn covers the one type the ordinary table cannot hold: taosd
// refuses a JSON column with TSDB_CODE_PAR_INVALID_COL_JSON and allows it only as a tag, so
// the driver's JSON mapping -- text on the wire, []byte to a scanner -- is checked on a
// subtable.
func TestLiveJSONIsATagColumn(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			// Recorded rather than assumed, and the reason JSON is not in the matrix above.
			if _, err := db.Exec("create table bad (ts timestamp, js json)"); err == nil {
				t.Error("a normal JSON column was accepted, so the subtest below is redundant")
			} else {
				t.Logf("normal JSON column refused: %v", err)
			}
			mustExec(t, db, `create stable st (ts timestamp, i int) tags (js json)`)
			mustExec(t, db, `create table sub using st tags ('{"a":1}')`)
			mustExec(t, db, `insert into sub values (1700000000000, 1)`)

			rows, err := db.Query("select ts, js from sub")
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer rows.Close()
			cts, err := rows.ColumnTypes()
			if err != nil {
				t.Fatal(err)
			}
			if got := cts[1].DatabaseTypeName(); got != "JSON" {
				t.Errorf("tag column type = %q, want JSON", got)
			}
			if !rows.Next() {
				t.Fatalf("no row: %v", rows.Err())
			}
			var tm time.Time
			var js []byte
			if err := rows.Scan(&tm, &js); err != nil {
				t.Fatalf("scan JSON into []byte: %v", err)
			}
			if string(js) != `{"a":1}` {
				t.Errorf("js = %q, want %q", js, `{"a":1}`)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestLiveMicrosecondPrecision is the driver-level version of a check that cannot exist
// offline: database/sql hands out a time.Time, so a wrong unit is invisible until the instant
// is sixteen minutes off per day of data.
func TestLiveMicrosecondPrecision(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "precision 'us'")
			mustExec(t, db, "create table t (ts timestamp, i int)")
			mustExec(t, db, "insert into t values (1700000000123456, 1)")
			var tm time.Time
			if err := db.QueryRow("select ts from t").Scan(&tm); err != nil {
				t.Fatalf("scan: %v", err)
			}
			if got := tm.UnixMicro(); got != 1700000000123456 {
				t.Errorf("ts = %d us, want 1700000000123456 -- read as milliseconds it is %d",
					got, got/1000)
			}
		})
	}
}

func TestLiveExecReportsAffectedRows(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			mustExec(t, db, "create table t (ts timestamp, i int)")
			// Distinct epoch millis, not now(): the timestamp is the primary key, so rows
			// written in the same millisecond are one row and the count proves nothing.
			var b strings.Builder
			fmt.Fprint(&b, "insert into t values ")
			for i := 0; i < 5; i++ {
				fmt.Fprintf(&b, "(%d, %d)", 1700000000000+i, i)
			}
			res, err := db.Exec(b.String())
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n != 5 {
				t.Errorf("RowsAffected = %d, %v, want 5", n, err)
			}
			// TDengine has no auto-increment key, so a zero here is the honest answer.
			if n, err := res.LastInsertId(); n != 0 || err != nil {
				t.Errorf("LastInsertId = %d, %v, want 0, nil", n, err)
			}
			// The other half of the same claim in ExecContext's doc: a read through Exec is
			// refused, because a count of zero would be indistinguishable from a write that
			// touched nothing.
			if _, err := db.Exec("select i from t"); err == nil {
				t.Error("Exec of a SELECT was accepted, want a refusal")
			}
		})
	}
}

// TestLiveServerFaultKeepsItsCode: a refusal must stay readable as one after crossing two
// layers, or a caller cannot tell "no such table" from "no server".
func TestLiveServerFaultKeepsItsCode(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			_, err := db.Query("select * from no_such_table_here")
			if err == nil {
				t.Fatal("a missing table was queryable")
			}
			var we *wsx.Error
			if !errors.As(err, &we) {
				t.Fatalf("err = %T (%v), want a *wsx.Error a caller can read a code from", err, err)
			}
			t.Logf("refused with %s", we)
		})
	}
}

func TestLiveInterpolatedArguments(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			mustExec(t, db, "create table t (ts timestamp, city nchar(32), temp double)")
			mustExec(t, db, "insert into t values (1700000000000, 'shanghai', 21.5)")
			mustExec(t, db, "insert into t values (1700000000001, 'beijing', 3.25)")

			// A string argument has to reach the server as a literal. The official driver
			// writes it bare, which parses as a column reference, so this call is the
			// behaviour that made td-go quote.
			var city string
			var temp float64
			err := db.QueryRow("select city, temp from t where city = ? and temp > ?", "shanghai", 20.0).
				Scan(&city, &temp)
			if err != nil {
				t.Fatalf("query with args: %v", err)
			}
			if city != "shanghai" || temp != 21.5 {
				t.Errorf("got %q %v, want shanghai 21.5", city, temp)
			}

			// An argument containing an apostrophe must not close its own literal. Both the
			// insert and the read back are the measurement: the escape has to be something
			// taosd's lexer strips, and the bytes that survive have to be the ones sent.
			const quote = `it's`
			if _, err := db.Exec("insert into t values (?, ?, ?)", int64(1700000000002), quote, 1.0); err != nil {
				t.Fatalf("insert with an apostrophe: %v", err)
			}
			var back string
			if err := db.QueryRow("select city from t where ts = ?", int64(1700000000002)).Scan(&back); err != nil {
				t.Fatal(err)
			}
			if back != quote {
				t.Errorf("city = %q, want %q", back, quote)
			}

			// A placeholder count that disagrees is refused before anything is sent.
			if _, err := db.Query("select city from t where city = ? and temp = ?", "shanghai"); !errors.Is(err, ErrArgCount) {
				t.Errorf("err = %v, want ErrArgCount", err)
			}
		})
	}
}

func TestLivePreparedStatements(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			mustExec(t, db, "create table t (ts timestamp, city nchar(16))")
			st, err := db.Prepare("insert into t values (?, ?)")
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			for i := 0; i < 3; i++ {
				if _, err := st.Exec(int64(1700000000000+i), fmt.Sprintf("c%d", i)); err != nil {
					t.Fatalf("prepared exec %d: %v", i, err)
				}
			}
			var n int
			if err := db.QueryRow("select count(*) from t").Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 3 {
				t.Errorf("%d rows, want 3", n)
			}
			// A prepared query carries the same text on every call, which is what the absence
			// of a server-side handle means: no plan is reused, and a caller can measure that.
			qs, err := db.Prepare("select city from t where ts >= ? order by ts")
			if err != nil {
				t.Fatal(err)
			}
			defer qs.Close()
			rows, err := qs.Query(int64(1700000000001))
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			var got []string
			for rows.Next() {
				var c string
				if err := rows.Scan(&c); err != nil {
					t.Fatal(err)
				}
				got = append(got, c)
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if strings.Join(got, ",") != "c1,c2" {
				t.Errorf("prepared query returned %v, want c1,c2", got)
			}
		})
	}
}

// TestLiveUseSticksToTheConnection: one conn action per socket is all an adapter allows, so a
// switched session has to be the server's own doing. That makes USE the interesting case for a
// pooled driver -- the statement runs on one connection, and a caller expects the next one to
// remember it.
func TestLiveUseSticksToTheConnection(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			a, b := live.DBName("usva"), live.DBName("usvb")
			db := liveDBNamed(t, ep, a, "")
			mustExec(t, db, "create table only_a (ts timestamp, i int)")
			// The second database on the same borrowed session: creating it needs a name, and
			// dropping it happens when the subtest ends.
			if _, err := db.Exec("create database if not exists " + b + " vgroups 1"); err != nil {
				t.Fatalf("create %s: %v", b, err)
			}
			t.Cleanup(func() {
				if _, err := db.Exec("drop database if exists " + b); err != nil {
					t.Errorf("drop %s: %v", b, err)
				}
			})

			mustExec(t, db, "use "+b)
			mustExec(t, db, "create table only_b (ts timestamp, i int)")
			if err := selectable(db, "select * from only_b"); err != nil {
				t.Errorf("after use %s: %v", b, err)
			}
			if err := selectable(db, "select * from only_a"); err == nil {
				t.Error("the first database is still visible on the switched session")
			}
		})
	}
}

func TestLiveTransactionsAreRefusedThroughSQL(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			// What a caller sees is this error after database/sql, not the driver-level one,
			// so the wording has to survive the trip.
			if _, err := db.Begin(); err == nil || !strings.Contains(err.Error(), "no transactions") {
				t.Errorf("db.Begin err = %v, want the refusal to reach the caller", err)
			}
			if _, err := db.BeginTx(context.Background(), &sql.TxOptions{}); err == nil {
				t.Error("db.BeginTx succeeded")
			}
		})
	}
}

// TestLiveWalksTenThousandRows: a result wider than one block is where a driver that fetches
// once, or stops early, loses rows without saying so.
func TestLiveWalksTenThousandRows(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			mustExec(t, db, "create table t (ts timestamp, i int)")
			var b strings.Builder
			fmt.Fprint(&b, "insert into t values ")
			for i := 0; i < 10000; i++ {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "(%d, %d)", 1700000000000+i, i)
			}
			mustExec(t, db, b.String())

			rows, err := db.Query("select ts, i from t order by ts")
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			n, sum := 0, 0
			for rows.Next() {
				var tm time.Time
				var v int
				if err := rows.Scan(&tm, &v); err != nil {
					t.Fatalf("row %d: %v", n, err)
				}
				if tm.UnixMilli() != int64(1700000000000+v) {
					t.Fatalf("row %d: ts %d does not match i %d", n, tm.UnixMilli(), v)
				}
				sum += v
				n++
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("after %d rows: %v", n, err)
			}
			if n != 10000 || sum != 49995000 {
				t.Errorf("%d rows summing %d, want 10000 rows summing 49995000", n, sum)
			}
		})
	}
}

// TestLiveCancelStopsAFetch: the query's context is what a later fetch runs with, which is the
// only deadline a walk has. A cancelled read that ends cleanly is a truncated result set
// passing as a short one.
func TestLiveCancelStopsAFetch(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			db := liveDB(t, ep, "")
			mustExec(t, db, "create table t (ts timestamp, s varchar(64))")
			var b strings.Builder
			fmt.Fprint(&b, "insert into t values ")
			for i := 0; i < 5000; i++ {
				if i > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, "(%d, '%s')", 1700000000000+i, strings.Repeat("x", 60))
			}
			mustExec(t, db, b.String())

			ctx, cancel := context.WithCancel(context.Background())
			rows, err := db.QueryContext(ctx, "select ts, s from t")
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			defer rows.Close()
			if !rows.Next() {
				cancel()
				t.Fatalf("no first row: %v", rows.Err())
			}
			cancel()
			for rows.Next() {
			}
			if err := rows.Err(); err == nil {
				t.Error("a cancelled fetch ended the result as if it were complete")
			} else {
				t.Logf("cancel surfaced as %v", err)
			}
		})
	}
}

// selectable runs a query and gives the connection back, which matters with
// SetMaxOpenConns(1): an unclosed *sql.Rows would hold the only session, and the next
// statement in the same test would wait for it instead of failing on its own merits.
func selectable(db *sql.DB, statement string) error {
	rows, err := db.Query(statement)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	err = rows.Err()
	return errors.Join(err, rows.Close())
}

func mustExec(t *testing.T, db *sql.DB, statement string) {
	t.Helper()
	if _, err := db.Exec(statement); err != nil {
		t.Fatalf("exec %q: %v", live.FirstLine(statement), err)
	}
}

// TestLiveDSNFailsOverToTheNextEndpoint is the DSN-level version of the pool's claim: a
// connection string that names a dead adapter first must still produce a working *sql.DB, with
// no help from the caller. This is what a deployment looks like while an adapter is being
// replaced under a config nobody has edited, so the whole path -- parse, connector, pool, dial
// sweep, database/sql's reuse of the session -- has to hold.
func TestLiveDSNFailsOverToTheNextEndpoint(t *testing.T) {
	live.SkipUnless(t)
	before := live.Goroutines()
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			dsn := fmt.Sprintf("%s:%s@ws(%s,%s)/?reconnectIntervalMs=20&reconnectRetryCount=3",
				url.QueryEscape(live.User()), url.QueryEscape(live.Pass()),
				live.DeadAddr(), live.Addr(t, ep))
			c, err := NewConnector(dsn)
			if err != nil {
				t.Fatalf("parse a failover DSN: %v", err)
			}
			if got := strings.Join(c.Endpoints(), ","); got != live.DeadAddr()+","+live.Addr(t, ep) {
				t.Fatalf("Endpoints() = %q, want the list in the order written", got)
			}
			db := sql.OpenDB(c)
			defer db.Close()
			db.SetMaxOpenConns(2)

			// Ping is what a health check and database/sql's first use both run, so it is the
			// call that has to survive the dead entry.
			if err := db.PingContext(context.Background()); err != nil {
				t.Fatalf("ping through a dead first endpoint: %v", err)
			}
			var got int
			if err := db.QueryRow("select 40 + 2").Scan(&got); err != nil {
				t.Fatalf("query on the failed-over session: %v", err)
			}
			if got != 42 {
				t.Errorf("select 40+2 = %d", got)
			}
			st := c.Stats()
			if st.Dials == 0 || st.Failovers == 0 || st.Failures == 0 {
				t.Errorf("stats = %+v, want a dial that paid for a refusal and a move", st)
			}
			if st.Current != live.Addr(t, ep) {
				t.Errorf("Current = %q, want the endpoint that answered", st.Current)
			}
			// database/sql keeps the session, so a second use must not re-run the sweep. That
			// is the difference between one failed connect per deployment change and one per
			// query, which is what a caller would notice as latency.
			if err := db.Ping(); err != nil {
				t.Fatalf("second ping: %v", err)
			}
			if st2 := c.Stats(); st2.Failures != st.Failures || st2.Failovers != st.Failovers {
				t.Errorf("stats = %+v after reuse, want the refusal and the move counted once (%+v)", st2, st)
			}
		})
	}
	if got := live.Settle(t, before, 5*time.Second); got > before {
		t.Errorf("%d goroutines after closing the pool, %d before", got, before)
	}
}
