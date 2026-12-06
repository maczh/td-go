package td

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/internal/live"
	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wsx"
)

// These tests run the whole read path against real servers: Open, the SQL route through
// taosadapter, the columnar blocks a query produces, and the typed getters reading the values
// that came back. Start the containers and run them with
//
//	make up && TD_LIVE=1 go test -run TestLive ./td/
//
// The fakes in rows_test.go can claim anything; only these say that what the unit tests assert
// about a fifteen-column block is what a server actually sends in one, and that a microsecond
// database really arrives as microseconds.

func liveOpen(t *testing.T, ep live.Endpoint, db string) *Client {
	t.Helper()
	c, err := Open(context.Background(), Config{
		Endpoints: []string{live.Addr(t, ep)},
		User:      live.User(),
		Password:  live.Pass(),
		DB:        db,
		App:       live.App,
	})
	if err != nil {
		t.Fatalf("open %s: %v", ep.Name, err)
	}
	return c
}

// createDatabase makes the fresh database a case needs, waiting out the server's vnode budget.
//
// taosd caps the vnodes a dnode holds at supportVnodes -- a small multiple of the core count unless the
// config raises it -- and a dropped database's vnodes are only released when the mnode's own timer gets to
// them, so a run of cases that each need a database can be refused two tests in for a reason that has
// nothing to do with this driver. Retrying covers the reclaim lag; a run that still cannot get one is
// reported as a skip rather than as a failure, with what to do about it.
func createDatabase(t *testing.T, c *Client, db, opts string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, err := c.Exec(context.Background(),
			fmt.Sprintf("create database if not exists %s vgroups 1 %s", db, opts))
		if err == nil {
			return
		}
		var we *wsx.Error
		if !errors.As(err, &we) || we.TD != errs.MndNoEnoughVnodes {
			t.Fatalf("create database %s (%s): %v", db, opts, err)
		}
		if time.Now().After(deadline) {
			t.Skipf("the dnode is at supportVnodes, so a database cannot be made for %s: drop the scratch"+
				" databases or raise supportVnodes in the server's taos.cfg and restart it", db)
		}
		t.Logf("no free vnode for %s, waiting for the mnode to release one", db)
		time.Sleep(5 * time.Second)
	}
}

// liveSession is a database of its own, dropped afterwards, so a live run cannot disturb a
// server somebody is using by hand.
func liveSession(t *testing.T, ep live.Endpoint, opts string) (*Client, string) {
	t.Helper()
	db := live.DBName("td")
	admin := liveOpen(t, ep, "")
	createDatabase(t, admin, db, opts)
	admin.Close()

	c := liveOpen(t, ep, db)
	t.Cleanup(func() {
		c.Close()
		drop := liveOpen(t, ep, "")
		if _, err := drop.Exec(context.Background(), "drop database if exists "+db); err != nil {
			t.Errorf("drop database %s: %v", db, err)
		}
		drop.Close()
	})
	return c, db
}

// mustExec runs a statement that has to work, naming it in the failure.
func mustExec(t *testing.T, c *Client, sql string) {
	t.Helper()
	if _, err := c.Exec(context.Background(), sql); err != nil {
		t.Fatalf("exec %q: %v", live.FirstLine(sql), err)
	}
}

// serverCode is the TDengine code behind a refused statement. Both generations answer a missing
// table, but not necessarily with the same number, so these tests assert that a server fault
// arrived and is one this module's table names, and log the code rather than pinning it.
func serverCode(t *testing.T, err error) errs.Code {
	t.Helper()
	var we *wsx.Error
	if !errors.As(err, &we) {
		t.Fatalf("err = %v, want an adapter error carrying a code", err)
	}
	if !we.Known {
		t.Fatalf("code %#08x is not in errs' table: %s", we.Code, we.Msg)
	}
	return we.TD
}

func TestLiveOpenReportsTheServer(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep, "")
			if !strings.HasPrefix(c.ServerVersion(), ep.VerWant) {
				t.Errorf("ServerVersion = %q, want it to start with %s", c.ServerVersion(), ep.VerWant)
			}
			if c.IsClosed() || c.Err() != nil {
				t.Fatalf("a fresh session reports %v", c.Err())
			}
			if c.Addr() != live.Addr(t, ep) || c.DB() != db {
				t.Errorf("session is %q at %q, want %q at %s", c.DB(), c.Addr(), db, live.Addr(t, ep))
			}
			// Opening with no database is legal, and so is switching to one that does not
			// exist -- the refusal has to come back as the server's answer, not as silence.
			if err := c.Use(context.Background(), "no_such_database_here"); err == nil {
				t.Error("Use of a nonexistent database succeeded")
			} else {
				t.Logf("%s: use refused as %s", ep.Name, serverCode(t, err).Name())
			}
			t.Logf("%s: %s at %s", ep.Name, c.ServerVersion(), c.Addr())
		})
	}
}

// TestLiveTypeMatrix is the same dataset rawblock's fixtures were captured from, read back through
// the getters instead of the decoder, so every assertion in rows_test.go is also shown to be what
// a server produced. GEOMETRY, DECIMAL and BLOB are left out because those types have their own
// captures, where the values are known byte for byte, and getter tests that replay them.
func TestLiveTypeMatrix(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep, "")
			mustExec(t, c, fmt.Sprintf(`CREATE TABLE %s.t (
				ts TIMESTAMP, b BOOL,
				t1 TINYINT, t2 SMALLINT, t3 INT, t4 BIGINT,
				u1 TINYINT UNSIGNED, u2 SMALLINT UNSIGNED, u3 INT UNSIGNED, u4 BIGINT UNSIGNED,
				f FLOAT, d DOUBLE, s VARCHAR(24), n NCHAR(24), v VARBINARY(16))`, db))
			mustExec(t, c, fmt.Sprintf(`INSERT INTO %s.t VALUES
				('2023-11-15 04:18:39.488+08:00', true, 1, 2, 3, 4, 5, 6, 7, 8, 1.5, 2.5, 'abc', '中文x', '0102ff')
				('2023-11-15 04:18:39.489+08:00', null, null, null, null, null, null, null, null, null, null, null, null, null, null)
				('2023-11-15 04:18:39.490+08:00', false, -128, -32768, -2147483648, -9223372036854775808,
				 255, 65535, 4294967295, 18446744073709551615, -0.25, -1e300, '', '', '')`, db))

			r, err := c.Query(context.Background(), "SELECT * FROM "+db+".t")
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer r.Close()

			if len(r.Fields()) != 15 {
				t.Fatalf("%d fields, want 15: %+v", len(r.Fields()), r.Fields())
			}
			// The names come back lower-cased as declared, and the order is the table's, which
			// is what Index depends on for a SELECT *.
			if got := r.Index("n"); got != 13 {
				t.Errorf("Index(n) = %d, want 13", got)
			}
			// The adapter reports NCHAR in characters while the block counts four bytes for each
			// of them, so a caller sizing a buffer reads the metadata and not the block.
			if f := r.Fields()[13]; f.Type != types.NChar || f.Bytes != 24 {
				t.Errorf("n field = %+v, want NCHAR declaring 24 characters", f)
			}
			if r.Precision() != types.Milli {
				t.Errorf("Precision = %s, want ms for a default database", r.Precision())
			}

			ctx := context.Background()
			if !r.Next(ctx) {
				t.Fatalf("row 0: %v", r.Err())
			}
			tm, err := r.Time(0)
			if err != nil {
				t.Fatalf("Time(0): %v", err)
			}
			want := time.Date(2023, 11, 15, 4, 18, 39, 488e6, time.FixedZone("+08", 8*3600))
			if !tm.Equal(want) {
				t.Errorf("ts = %s, want %s", tm, want)
			}
			if got, err := r.Bool(1); err != nil || !got {
				t.Errorf("b = %v, %v; want true", got, err)
			}
			if got, err := r.Int(5); err != nil || got != 4 {
				t.Errorf("t4 = %d, %v; want 4", got, err)
			}
			if got, err := r.UInt(9); err != nil || got != 8 {
				t.Errorf("u4 = %d, %v; want 8", got, err)
			}
			if got, err := r.Str(13); err != nil || got != "中文x" {
				t.Errorf("n = %q, %v; want 中文x", got, err)
			}
			if got, err := r.Bytes(14); err != nil || string(got) != "0102ff" {
				t.Errorf("v = %q, %v; want the characters as stored", got, err)
			}

			if !r.Next(ctx) {
				t.Fatalf("row 1: %v", r.Err())
			}
			for i := 1; i < 15; i++ {
				if !r.IsNull(i) {
					t.Errorf("column %d of the NULL row read as present", i)
				}
			}
			// Value is the only honest answer for a missing cell, and it must be nil rather than
			// the zero of whatever Go type the getter picked.
			for i, v := range mustValues(t, r) {
				if i > 0 && v != nil {
					t.Errorf("NULL row column %d = %#v, want nil", i, v)
				}
			}

			if !r.Next(ctx) {
				t.Fatalf("row 2: %v", r.Err())
			}
			if got, err := r.Int(2); err != nil || got != math.MinInt8 {
				t.Errorf("t1 = %d, %v; want MinInt8", got, err)
			}
			if got, err := r.Int(4); err != nil || got != math.MinInt32 {
				t.Errorf("t3 = %d, %v; want MinInt32", got, err)
			}
			if got, err := r.Int(5); err != nil || got != math.MinInt64 {
				t.Errorf("t4 = %d, %v; want MinInt64", got, err)
			}
			if got, err := r.UInt(8); err != nil || got != math.MaxUint32 {
				t.Errorf("u3 = %d, %v; want MaxUint32", got, err)
			}
			if got, err := r.UInt(9); err != nil || got != math.MaxUint64 {
				t.Errorf("u4 = %d, %v; want MaxUint64", got, err)
			}
			if _, err := r.Int(9); !errors.Is(err, ErrRange) {
				t.Errorf("Int on BIGINT UNSIGNED MaxUint64 err = %v, want ErrRange", err)
			}
			if got, err := r.Str(3); err != nil || got != "-32768" {
				t.Errorf("t2 as text = %q, %v; want -32768", got, err)
			}
			if r.IsNull(12) || r.IsNull(14) {
				t.Errorf("an empty string or blob read as NULL")
			}
			if r.Next(ctx) {
				t.Errorf("a fourth row appeared; three were inserted")
			}
			if err := r.Err(); err != nil {
				t.Fatalf("Err after a clean walk: %v", err)
			}
		})
	}
}

func mustValues(t *testing.T, r *Rows) []any {
	t.Helper()
	v, err := r.Values()
	if err != nil {
		t.Fatalf("Values: %v", err)
	}
	return v
}

// TestLiveTimestampUnits covers the one thing a block cannot tell you: which unit its counts are
// in. Three databases, three precisions, and the instant each was given has to come back.
func TestLiveTimestampUnits(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			for _, tc := range []struct {
				opt string
				p   types.Precision
				lit string
				ns  int
			}{
				{"precision 'ms'", types.Milli, "2023-11-15 04:18:39.488+08:00", 488e6},
				{"precision 'us'", types.Micro, "2023-11-15 04:18:39.488789+08:00", 488789e3},
				{"precision 'ns'", types.Nano, "2023-11-15 04:18:39.488789123+08:00", 488789123},
			} {
				c, db := liveSession(t, ep, tc.opt)
				mustExec(t, c, "CREATE TABLE "+db+".u (ts TIMESTAMP, i INT)")
				mustExec(t, c, fmt.Sprintf("INSERT INTO %s.u VALUES ('%s', 1)", db, tc.lit))

				r, err := c.Query(context.Background(), "SELECT ts, i FROM "+db+".u")
				if err != nil {
					t.Fatalf("%s: query: %v", tc.p, err)
				}
				if !r.Next(context.Background()) {
					t.Fatalf("%s: no row: %v", tc.p, r.Err())
				}
				// The unit comes from the result metadata, and Time is the getter that cannot
				// work without it: the same digits at the wrong unit are centuries off.
				if r.Precision() != tc.p {
					t.Errorf("%s: Precision = %s, want %s", tc.lit, r.Precision(), tc.p)
				}
				tm, err := r.Time(0)
				if err != nil {
					t.Fatalf("%s: Time: %v", tc.p, err)
				}
				want := time.Date(2023, 11, 15, 4, 18, 39, tc.ns, time.FixedZone("+08", 8*3600))
				if !tm.Equal(want) {
					t.Errorf("%s: ts = %s, want %s", tc.p, tm.UTC().Format(time.RFC3339Nano),
						want.UTC().Format(time.RFC3339Nano))
				}
				// A count is also just an integer, which is what a caller writing its own
				// arithmetic needs, and it has to be in the unit the result says.
				n, err := r.Int(0)
				if err != nil {
					t.Fatalf("%s: Int(0): %v", tc.p, err)
				}
				if back := want.UnixNano() / int64(tc.p.Duration()); n != back {
					t.Errorf("%s: Int(0) = %d, want %d", tc.p, n, back)
				}
				r.Close()
			}
		})
	}
}

// TestLiveUseSwitchesDatabase holds on both generations, which was measured rather than assumed:
// a 3.3 adapter keeps the session database across requests exactly as a 3.4 one does, and it keeps
// it over repeated statements, not just the next one. That matters because the socket cannot
// simply re-authenticate onto another database -- a second conn action is refused as "duplicate
// connections" -- so a switched session has to be the server's own doing.
func TestLiveUseSwitchesDatabase(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			// Two databases, one table each, holding a different count. Unqualified names after
			// Use have to resolve against the new one, which is the only thing that makes the
			// session state worth tracking client-side.
			a, dbA := liveSession(t, ep, "")
			b, dbB := liveSession(t, ep, "")
			for _, tc := range []struct {
				c    *Client
				db   string
				rows int
			}{{a, dbA, 1}, {b, dbB, 2}} {
				mustExec(t, tc.c, "CREATE TABLE "+tc.db+".n (ts TIMESTAMP, i INT)")
				// Distinct epoch millis, not now(): the timestamp is the primary key, so two rows
				// written in the same millisecond are one row, and a dataset that collapsed would
				// make the count after Use prove nothing.
				const base = int64(1700000000000)
				var b strings.Builder
				fmt.Fprintf(&b, "INSERT INTO %s.n VALUES ", tc.db)
				for i := 0; i < tc.rows; i++ {
					fmt.Fprintf(&b, "(%d, %d)", base+int64(i), i)
				}
				mustExec(t, tc.c, b.String())
			}

			ctx := context.Background()
			count := func() int {
				r, err := a.Query(ctx, "SELECT i FROM n")
				if err != nil {
					t.Fatalf("query against the current database: %v", err)
				}
				defer r.Close()
				var seen int
				for r.Next(ctx) {
					seen++
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walk: %v", err)
				}
				return seen
			}
			if got := count(); got != 1 {
				t.Fatalf("before Use: %d rows, want 1 from %s", got, dbA)
			}
			if err := a.Use(ctx, dbB); err != nil {
				t.Fatalf("use %s: %v", dbB, err)
			}
			if a.DB() != dbB {
				t.Errorf("DB = %q, want %q", a.DB(), dbB)
			}
			if got := count(); got != 2 {
				t.Errorf("after Use: %d rows, want 2 from %s", got, dbB)
			}
			// A name that needs quoting must survive the trip, and one that cannot be quoted has
			// to be refused before it reaches the server.
			if err := a.Use(ctx, "a`b"); err == nil {
				t.Error("Use accepted an identifier TDengine cannot quote")
			}
		})
	}
}

func TestLiveExecAndQueryRefuseTheWrongShape(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep, "")
			ctx := context.Background()
			n, err := c.Exec(ctx, "CREATE TABLE "+db+".e (ts TIMESTAMP, i INT)")
			if err != nil {
				t.Fatalf("create: %v", err)
			}
			if n != 0 {
				t.Errorf("DDL affected %d rows, want 0", n)
			}
			if n, err := c.Exec(ctx, "INSERT INTO "+db+".e VALUES (now, 1)"); err != nil || n != 1 {
				t.Errorf("insert affected %d, %v; want 1", n, err)
			}
			// Exec on a SELECT is a caller mistake. Reporting zero affected rows would look like
			// an insert that matched nothing.
			if _, err := c.Exec(ctx, "SELECT i FROM "+db+".e"); err == nil {
				t.Error("Exec accepted a SELECT")
			} else if !strings.Contains(err.Error(), "Query") {
				t.Errorf("Exec err = %v, want it to name Query", err)
			}
			// A statement the server will not parse comes back as its code, not as an empty
			// result set.
			if _, err := c.Query(ctx, "SELECT * FROM "+db+".no_such_table"); err != nil {
				t.Logf("%s: missing table reported as %s", ep.Name, serverCode(t, err).Name())
			} else {
				t.Error("a query against a missing table succeeded")
			}
			if _, err := c.Query(ctx, "SELCT 1"); err != nil {
				t.Logf("%s: bad syntax reported as %s", ep.Name, serverCode(t, err).Name())
			} else {
				t.Error("a malformed statement was accepted")
			}
			// None of that killed the session.
			if _, err := c.Query(ctx, "SELECT i FROM "+db+".e"); err != nil {
				t.Errorf("the session is unusable after refusals: %v", err)
			}
			if c.IsClosed() {
				t.Errorf("IsClosed after refusals: %v", c.Err())
			}
		})
	}
}

// TestLiveManyRows walks a result larger than one block, which is the only way to see that the
// cursor crosses a fetch rather than stopping at the first block. TDengine's block holds a few
// thousand rows, so ten thousand is three fetches.
func TestLiveManyRows(t *testing.T) {
	live.SkipUnless(t)
	const rows = 10000
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep, "")
			mustExec(t, c, "CREATE TABLE "+db+".big (ts TIMESTAMP, i INT, s NCHAR(16))")
			ctx := context.Background()
			// Epoch millis as numbers, because the timestamp is the primary key: two rows with the
			// same one are one row, and a dataset that quietly collapsed would prove nothing.
			const base = int64(1700000000000)
			for batch := 0; batch < rows; batch += 200 {
				var b strings.Builder
				fmt.Fprintf(&b, "INSERT INTO %s.big VALUES ", db)
				for i := 0; i < 200; i++ {
					fmt.Fprintf(&b, "(%d, %d, 'row %d')", base+int64(batch+i), batch+i, batch+i)
				}
				mustExec(t, c, b.String())
			}

			r, err := c.Query(ctx, "SELECT ts, i, s FROM "+db+".big")
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer r.Close()
			var seen, sum int
			var first, last int64
			for r.Next(ctx) {
				n, err := r.Int(1)
				if err != nil {
					t.Fatalf("row %d: Int: %v", seen, err)
				}
				if _, err := r.Str(2); err != nil {
					t.Fatalf("row %d: Str: %v", seen, err)
				}
				tm, err := r.Time(0)
				if err != nil {
					t.Fatalf("row %d: Time: %v", seen, err)
				}
				sum += int(n)
				if seen == 0 {
					first = tm.UnixMilli()
				}
				last = tm.UnixMilli()
				seen++
			}
			if err := r.Err(); err != nil {
				t.Fatalf("walk: %v", err)
			}
			if seen != rows {
				t.Errorf("%d rows, want %d", seen, rows)
			}
			if want := (rows - 1) * rows / 2; sum != want {
				t.Errorf("sum of the index column = %d, want %d", sum, want)
			}
			// The order is the storage order, and a walk that skipped a block would show up as a
			// gap here rather than in the count.
			if first != base || last != base+rows-1 {
				t.Errorf("ts range %d..%d, want %d..%d", first, last, base, base+int64(rows)-1)
			}
			t.Logf("%s: walked %d rows across the block boundary", ep.Name, seen)
		})
	}
}

// TestLiveCanceledWalkLeavesTheSessionUsable is the multiplexing promise from the other side of
// the socket: giving up on a result costs that result, not the connection.
func TestLiveCanceledWalkLeavesTheSessionUsable(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep, "")
			mustExec(t, c, "CREATE TABLE "+db+".c (ts TIMESTAMP, i INT)")
			var b strings.Builder
			fmt.Fprintf(&b, "INSERT INTO %s.c VALUES ", db)
			for i := 0; i < 5000; i++ {
				fmt.Fprintf(&b, "(%d, %d)", 1700000000000+i, i)
			}
			mustExec(t, c, b.String())

			ctx, cancel := context.WithCancel(context.Background())
			r, err := c.Query(ctx, "SELECT ts, i FROM "+db+".c")
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			first := r.Next(ctx)
			second := r.Next(ctx)
			if !first || !second {
				t.Fatalf("first rows: %v", r.Err())
			}
			cancel()
			// Burn the deadline by walking until the canceled context is noticed.
			for r.Next(ctx) {
			}
			if err := r.Err(); !errors.Is(err, context.Canceled) {
				t.Errorf("Err = %v, want context.Canceled", err)
			}
			r.Close()

			// The same connection still answers, which is what makes a canceled call cheap.
			r2, err := c.Query(context.Background(), "SELECT count(*) FROM "+db+".c")
			if err != nil {
				t.Fatalf("query after a canceled walk: %v", err)
			}
			defer r2.Close()
			if !r2.Next(context.Background()) {
				t.Fatalf("no count row: %v", r2.Err())
			}
			if n, err := r2.Int(0); err != nil || n != 5000 {
				t.Errorf("count = %d, %v; want 5000", n, err)
			}
			if c.IsClosed() {
				t.Errorf("session died with the canceled walk: %v", c.Err())
			}
		})
	}
}

// TestLivePoolFailsOver is the end-to-end claim behind the endpoint list: a Pool configured with
// a dead address first still opens a session, remembers which one answered, and starts the next
// dial there instead of repeating the failure. This is the shape a deployment takes when an
// adapter is being replaced under a DSN nobody has edited yet, and the goroutine check at the end
// is the other half of it -- a sweep that abandoned a half-open socket would leak its read pump.
func TestLivePoolFailsOver(t *testing.T) {
	live.SkipUnless(t)
	before := live.Goroutines()
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			dead, liveAddr := live.DeadAddr(), live.Addr(t, ep)
			p, err := NewPool(Config{
				Endpoints: []string{dead, liveAddr},
				User:      live.User(),
				Password:  live.Pass(),
				App:       live.App,
				// Three passes, so a sweep costs one connect rather than the reference
				// driver's two second pause between them.
				Dial:        transport.DialPolicy{AutoReconnect: true, Retries: 3, Interval: 20 * time.Millisecond},
				DialTimeout: 3 * time.Second,
			})
			if err != nil {
				t.Fatalf("NewPool: %v", err)
			}
			ctx := context.Background()

			c, err := p.Dial(ctx)
			if err != nil {
				t.Fatalf("a dead first endpoint cost the session: %v", err)
			}
			if c.Addr() != liveAddr {
				t.Errorf("session is at %q, want the endpoint that answers, %q", c.Addr(), liveAddr)
			}
			if !strings.HasPrefix(c.ServerVersion(), ep.VerWant) {
				t.Errorf("ServerVersion = %q, want %s", c.ServerVersion(), ep.VerWant)
			}
			// The session has to actually work, not just exist: the sweep moved past the dead
			// entry, and the handshake that followed left a socket that runs a statement.
			r, err := c.Query(ctx, "SELECT 40 + 2 AS n")
			if err != nil {
				t.Errorf("the failed-over session cannot query: %v", err)
			} else {
				if !r.Next(ctx) {
					t.Errorf("the failed-over session read no row: %v", r.Err())
				} else if n, err := r.Int(0); err != nil || n != 42 {
					t.Errorf("the failed-over session read %d (%v), want 42", n, err)
				}
				r.Close()
			}
			st := p.Stats()
			if st.Dials != 1 || st.Failovers != 1 || st.Failures < 1 {
				t.Errorf("stats = %+v, want one session that moved off a refused endpoint", st)
			}
			if st.Current != liveAddr {
				t.Errorf("Current = %q, want the endpoint that answered", st.Current)
			}

			// The second dial is where the learning shows: same list, no new refusal.
			c2, err := p.Dial(ctx)
			if err != nil {
				t.Fatalf("second Dial: %v", err)
			}
			if c2.Addr() != liveAddr {
				t.Errorf("second session is at %q, want %q", c2.Addr(), liveAddr)
			}
			if st2 := p.Stats(); st2.Dials != 2 || st2.Failures != st.Failures ||
				st2.Failovers != st.Failovers {
				t.Errorf("stats = %+v, want the retry to have paid for itself", st2)
			}

			// A session that dies under the pool is the reason the ordering is kept: the
			// replacement must not start from the dead entry the caller configured.
			c.Close()
			c2.Close()
		})
	}
	if got := live.Settle(t, before, 5*time.Second); got > before {
		t.Errorf("%d goroutines after closing every session, %d before: a read pump outlived its socket",
			got, before)
	}
}
