package td

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/types"
)

// The native write path against real servers. native_test.go holds the wiring still against a fake that
// decodes the frame the driver produced; these tests ask the question a fake cannot answer -- whether the
// bytes mean what they were meant to mean. A submit can be accepted by a vnode that then stored the value in
// another column, at another unit, or in another table, and every frame-level assertion in that suite would
// still pass.
//
// So the check runs the other way round: write on port 6030, read back with SQL on the adapter's 6041, which
// is a second implementation of the decoder and of the storage engine's own tag parsing. The tags are worth
// that trouble in particular: internal/faked stores an STag blob without reading it back, while taosd
// binary-searches the offset table and runs tGetTagVal over the entries, so a tag that reads out as the value
// written is evidence the encoder matches the server's rather than that two Go packages agree.
//
// Both routes sit on one Client, and the native half claims the version the adapter reported -- the shape
// Config.Native documents. A cluster whose adapter fronts a differently versioned dnode needs
// Config.NativeVersion, and a live run is the only place that mistake is visible.
//
// Start the containers and run the suite inside them, not from the host:
//
//	make up && make live-native
//
// A host-side run of these tests fails at the write, not at the encoding. taosd answers CONNECT with the
// endpoint it registered itself under, which is 127.0.0.1:6030 in its own network namespace, so the vgroup
// address a submit reply names is not reachable through the compose port mappings. The read-back half --
// SQL over the adapter's 6041 -- does work from the host, which is what makes this trap worth naming.

// liveNative is a database of its own, a session with both routes into it, and the adapter-only session that
// runs the DDL the native route does not.
func liveNative(t *testing.T, ep live.Endpoint, opts string) (*Client, *Client, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	db := live.DBName("native")
	sql := liveOpen(t, ep, "")
	// Registered before the client's own cleanup, so it runs last: the server refuses to drop a database
	// a session is still holding, and a leaked database is worse than a noisy log.
	t.Cleanup(func() {
		if _, err := sql.Exec(context.Background(), "drop database if exists "+db); err != nil {
			t.Errorf("drop database %s: %v", db, err)
		}
		sql.Close()
	})
	createDatabase(t, sql, db, opts)

	c, err := Open(ctx, Config{
		Endpoints: []string{live.Addr(t, ep)},
		Native:    []string{live.NativeAddr(t, ep)},
		User:      live.User(),
		Password:  live.Pass(),
		DB:        db,
		App:       live.App,
	})
	if err != nil {
		t.Fatalf("open %s with a native route to %s: %v", ep.Name, live.NativeAddr(t, ep), err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
	// The version the native handshake claimed came from the adapter's own answer, so a session that
	// reached both is the evidence: taosd refuses a CONNECT that does not name itself.
	if v := c.ServerVersion(); v == "" {
		t.Fatal("the adapter reported no version, so the native handshake had nothing to claim")
	}
	return c, sql, db
}

// scan runs a query and hands the positioned result set to fn once per row, so a read-back names the row it
// disagreed about rather than only that some row did. The getters, not Values(), carry the assertions: they
// refuse a column they cannot answer, which is what makes a type mismatch in the fixture visible.
func scan(t *testing.T, c *Client, sql string, fn func(row int, r *Rows)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r, err := c.Query(ctx, sql)
	if err != nil {
		t.Fatalf("query %q: %v", live.FirstLine(sql), err)
	}
	defer r.Close()
	n := 0
	for r.Next(ctx) {
		fn(n, r)
		n++
	}
	if err := r.Err(); err != nil {
		t.Fatalf("walking %q: %v", live.FirstLine(sql), err)
	}
	if n == 0 {
		t.Fatalf("%q returned no rows", live.FirstLine(sql))
	}
}

// TestLiveNativeWriteRows writes a normal table and two children of a super table -- both created by the
// write itself -- and reads every value back through SQL.
func TestLiveNativeWriteRows(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "")
			mustExec(t, sql, fmt.Sprintf("create stable %s.meters (ts timestamp, current float, phase nchar(16))"+
				" tags (location nchar(32), group_id int)", db))
			mustExec(t, sql, fmt.Sprintf("create table %s.dev (ts timestamp, temp int, note nchar(32))", db))
			// Inside the retention window on any keep setting, which a fixed 2023 date is not once a
			// cluster has been running long enough to shorten its default.
			base := time.Now().Add(-time.Hour).Truncate(time.Second)

			if _, err := c.WriteRows(context.Background(), "", Batch{Table: "dev", Rows: []Row{
				{base, int32(21), "warm"},
				// None leaves the column out of the row. For a key the table has never held that is a NULL
				// rather than an earlier row's value: the merge only reaches rows sharing a timestamp.
				{base.Add(time.Second), int32(22), None},
			}}); err != nil {
				t.Fatalf("WriteRows(dev): %v", err)
			}

			scan(t, c, "select ts, temp, note from "+db+".dev order by ts", func(i int, r *Rows) {
				ts, err := r.Time(0)
				if err != nil {
					t.Fatalf("dev row %d: ts: %v", i, err)
				}
				if want := base.Add(time.Duration(i) * time.Second); !ts.Equal(want) {
					t.Errorf("dev row %d: ts = %s, want %s", i,
						ts.UTC().Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
				}
				if n, err := r.Int(1); err != nil || n != int64(21+i) {
					t.Errorf("dev row %d: temp = %d (%v), want %d", i, n, err, 21+i)
				}
				if i == 0 {
					s, err := r.Str(2)
					if err != nil || s != "warm" {
						t.Errorf("dev row 0: note = %q (%v), want \"warm\"", s, err)
					}
					return
				}
				// The omitted value has to read back as NULL, not as "warm" and not as the empty string.
				if !r.IsNull(2) {
					s, _ := r.Str(2)
					t.Errorf("dev row 1: note = %q, want NULL", s)
				}
			})

			// Three children in one call, all created by the write: every tag set, one tag NULL, and both
			// tags NULL. The last is the interesting blob -- with nothing in it, STag is header only --
			// because a NULL tag has no marker in the format and can only be expressed by absence.
			if _, err := c.WriteRows(context.Background(), "",
				Batch{Table: "d9", Stable: "meters", Tags: []any{"SF", int32(3)}, Rows: []Row{
					{base, 12.5, "L1"},
					{base.Add(time.Second), 13.25, "L2"},
				}},
				Batch{Table: "d10", Stable: "meters", Tags: []any{"Boston", nil}, Rows: []Row{
					{base, -1.5, None},
				}},
				Batch{Table: "d11", Stable: "meters", Tags: []any{nil, nil}, Rows: []Row{
					{base, 2.25, None},
				}},
			); err != nil {
				t.Fatalf("WriteRows(meters): %v", err)
			}

			// The rows of the children, seen through the super table. This is the routing check: a frame
			// aimed at the wrong vgroup lands in a table that cannot be found through the stable.
			var n, nulls int
			scan(t, c, "select ts, current, phase from "+db+".meters order by tbname, ts", func(_ int, r *Rows) {
				n++
				f, err := r.Double(1)
				if err != nil {
					t.Fatalf("meters: current: %v", err)
				}
				if f != 12.5 && f != 13.25 && f != -1.5 && f != 2.25 {
					t.Errorf("meters: current = %v, want one of the values written", f)
				}
				if r.IsNull(2) {
					nulls++
				}
			})
			if n != 4 {
				t.Errorf("the stable holds %d rows, want 4 (two for d9, one each for d10 and d11)", n)
			}
			if nulls != 2 {
				t.Errorf("%d rows with no phase, want 2 (d10's and d11's omitted values)", nulls)
			}

			// The tags, which are the STag blob read back by the server itself. The query is DISTINCT
			// because a tag scan walks rows rather than tables: without it these three children answer
			// four rows, one for each row written, with the tags repeated down the group.
			want := []struct {
				tb     string
				loc    string
				group  int64
				locNil bool
				grpNil bool
			}{
				{"d10", "Boston", 0, false, true},
				{"d11", "", 0, true, true},
				{"d9", "SF", 3, false, false},
			}
			scan(t, c, "select distinct tbname, location, group_id from "+db+".meters order by tbname",
				func(i int, r *Rows) {
					if i >= len(want) {
						t.Errorf("%d tables in the stable, want %d", i+1, len(want))
						return
					}
					w := want[i]
					tb, err := r.Str(0)
					if err != nil || tb != w.tb {
						t.Errorf("row %d: tbname = %q (%v), want %s", i, tb, err, w.tb)
					}
					if w.locNil {
						if !r.IsNull(1) {
							s, _ := r.Str(1)
							t.Errorf("%s: location = %q, want NULL", w.tb, s)
						}
					} else if s, err := r.Str(1); err != nil || s != w.loc {
						t.Errorf("%s: location = %q (%v), want %q", w.tb, s, err, w.loc)
					}
					if w.grpNil {
						if !r.IsNull(2) {
							g, _ := r.Int(2)
							t.Errorf("%s: group_id = %d, want NULL", w.tb, g)
						}
						return
					}
					if g, err := r.Int(2); err != nil || g != w.group {
						t.Errorf("%s: group_id = %d (%v), want %d", w.tb, g, err, w.group)
					}
				})
		})
	}
}

// TestLiveNativeWritesRepeatAnAutoCreatedChild covers the metadata a write leaves behind, which is the part
// of the route a single submit cannot show. The first batch to a child the server has never heard of carries a
// create request and no uid; what the answer teaches the session has to be used by the next batch to the same
// table, or every following write pays for a create it does not need -- and, worse, a frame built against the
// super table's version instead of the child's own is what a schema change would then be measured against.
//
// The third write is the mirror case: a child that already exists on the server, named anyway, so the create
// entry comes back TABLE_ALREADY_EXIST. That is an answer about a table the rows still belong to, not a
// failure, and only a live server gives it.
func TestLiveNativeWritesRepeatAnAutoCreatedChild(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "")
			mustExec(t, sql, fmt.Sprintf("create stable %s.meters (ts timestamp, current float, phase nchar(16))"+
				" tags (location nchar(32), group_id int)", db))
			base := time.Now().Add(-time.Hour).Truncate(time.Second)

			batch := func(rows ...Row) Batch {
				return Batch{Table: "d1", Stable: "meters", Tags: []any{"Delhi", int32(7)}, Rows: rows}
			}
			for i := 1; i <= 3; i++ {
				if _, err := c.WriteRows(context.Background(), "", batch(
					Row{base.Add(time.Duration(i) * time.Minute), float32(i), "first"},
					Row{base.Add(time.Duration(i)*time.Minute + time.Second), float32(10 + i), None},
				)); err != nil {
					t.Fatalf("WriteRows #%d: %v", i, err)
				}
			}

			// Six rows, and the tags from the batch that created the table rather than from whichever
			// repeat happened to carry them: a later create that the server ignored must not rewrite a tag.
			// Every second row omitted the phase, and on a table the session already has metadata for an
			// omitted column still means "say nothing", not "write what the last row put there".
			var n int
			scan(t, c, "select ts, current, phase, location, group_id from "+db+".d1 order by ts",
				func(i int, r *Rows) {
					n++
					if loc, err := r.Str(3); err != nil || loc != "Delhi" {
						t.Errorf("row %d: location = %q (%v), want Delhi", i, loc, err)
					}
					if g, err := r.Int(4); err != nil || g != 7 {
						t.Errorf("row %d: group_id = %d (%v), want 7", i, g, err)
					}
					if i%2 == 1 {
						if !r.IsNull(2) {
							ph, _ := r.Str(2)
							t.Errorf("row %d: phase = %q, want NULL", i, ph)
						}
						return
					}
					if ph, err := r.Str(2); err != nil || ph != "first" {
						t.Errorf("row %d: phase = %q (%v), want \"first\"", i, ph, err)
					}
				})
			if n != 6 {
				t.Errorf("d1 holds %d rows, want 6 (two per write)", n)
			}

			// A child created by SQL, written to by name with its super table still declared: the create
			// entry is refused, and the rows have to land regardless.
			mustExec(t, sql, fmt.Sprintf("create table %s.d2 using %s.meters tags ('Oslo', 9)", db, db))
			if _, err := c.WriteRows(context.Background(), "", Batch{
				Table: "d2", Stable: "meters", Tags: []any{"Oslo", int32(9)},
				Rows: []Row{{base, 4.5, "second"}},
			}); err != nil {
				t.Fatalf("WriteRows into an existing child: %v", err)
			}
			scan(t, c, "select current, location from "+db+".d2", func(_ int, r *Rows) {
				f, err := r.Double(0)
				if err != nil || f != 4.5 {
					t.Errorf("current = %v (%v), want 4.5", f, err)
				}
				if loc, err := r.Str(1); err != nil || loc != "Oslo" {
					t.Errorf("location = %q (%v), want Oslo", loc, err)
				}
			})

			// And the same through a prepared insert, which reaches the frame by the other door: the target
			// is resolved per bind, so the second Exec is the one that has to find the table it just made.
			st, err := c.PrepareInsert("insert into ? using meters tags (?, ?) (ts, current, phase)" +
				" values (?, ?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			defer st.Close()
			ctx := context.Background()
			for i := 1; i <= 2; i++ {
				if err := st.Bind(Binding{
					Table: "d3",
					Tags:  []any{"Quito", int32(5)},
					Rows: [][]any{
						{base.Add(time.Duration(i) * time.Hour), 20 + float64(i), "stmt"},
						{base.Add(time.Duration(i)*time.Hour + time.Second), 30 + float64(i), None},
					},
				}); err != nil {
					t.Fatalf("Stmt2 bind #%d: %v", i, err)
				}
				if n, err := st.Exec(ctx); err != nil || n != 2 {
					t.Fatalf("Stmt2 exec #%d = %d, %v", i, n, err)
				}
			}
			rows := 0
			scan(t, c, "select ts from "+db+".d3 order by ts", func(_ int, _ *Rows) { rows++ })
			if rows != 4 {
				t.Errorf("d3 holds %d rows, want 4 (two per exec)", rows)
			}
			scan(t, c, "select distinct location, group_id from "+db+".d3", func(_ int, r *Rows) {
				if loc, err := r.Str(0); err != nil || loc != "Quito" {
					t.Errorf("location = %q (%v), want Quito", loc, err)
				}
				if g, err := r.Int(1); err != nil || g != 5 {
					t.Errorf("group_id = %d (%v), want 5", g, err)
				}
			})
		})
	}
}

// TestLiveNativeWriteRowsUnits covers the timestamp unit, which is the failure a native write can make that
// looks like success: an instant written at the wrong scale is accepted, lands inside the retention window,
// and reads back centuries from where the caller put it.
func TestLiveNativeWriteRowsUnits(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			for _, tc := range []struct {
				opt string
				p   types.Precision
			}{
				{"precision 'ms'", types.Milli},
				{"precision 'us'", types.Micro},
				{"precision 'ns'", types.Nano},
			} {
				c, sql, db := liveNative(t, ep, tc.opt)
				mustExec(t, sql, "create table "+db+".u (ts timestamp, i int)")
				// Each case is given the resolution its own unit can hold, so a mismatch says the unit was
				// read wrong rather than that a scale was rounded.
				want := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
				switch tc.p {
				case types.Milli:
					want = want.Add(123 * time.Millisecond)
				case types.Micro:
					want = want.Add(123456 * time.Microsecond)
				case types.Nano:
					want = want.Add(123456789 * time.Nanosecond)
				}
				if _, err := c.WriteRows(context.Background(), "", Batch{Table: "u",
					Rows: []Row{{want, int32(1)}}}); err != nil {
					t.Fatalf("%s: WriteRows: %v", tc.p, err)
				}
				scan(t, c, "select ts, i from "+db+".u", func(_ int, r *Rows) {
					if got := r.Precision(); got != tc.p {
						t.Errorf("%s: the result says precision %s", tc.p, got)
					}
					ts, err := r.Time(0)
					if err != nil {
						t.Fatalf("%s: Time: %v", tc.p, err)
					}
					if !ts.Equal(want) {
						t.Errorf("%s: ts = %s, want %s", tc.p,
							ts.UTC().Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
					}
				})
			}
		})
	}
}

// TestLiveNativeWriteRowsManyRows writes more rows than one block holds, which is where an offset list or a
// null bitmap that is short by one shows up as a wrong value rather than as a refused frame.
func TestLiveNativeWriteRowsManyRows(t *testing.T) {
	live.SkipUnless(t)
	const n = 5000
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "")
			mustExec(t, sql, "create table "+db+".big (ts timestamp, d double, s varchar(16))")
			base := time.Now().Add(-time.Hour).Truncate(time.Second)
			rows := make([]Row, 0, n)
			for i := 0; i < n; i++ {
				r := Row{base.Add(time.Duration(i) * time.Second), float64(i) / 4, fmt.Sprintf("r%d", i)}
				if i%7 == 0 {
					r[2] = None
				}
				rows = append(rows, r)
			}
			got, err := c.WriteRows(context.Background(), "", Batch{Table: "big", Rows: rows})
			if err != nil {
				t.Fatalf("WriteRows: %v", err)
			}
			if got != n {
				t.Errorf("WriteRows = %d, want %d (the count is the server's answer)", got, n)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			// first/last rather than min/max: 3.3.6.0 refuses an aggregate over a timestamp column with
			// TSDB_CODE_FUNC_FUNTION_PARA_TYPE (0x80002802) -- measured against the live container, which
			// accepts min(d)/max(d) over the DOUBLE column in the same table -- while 3.4.4.2 allows
			// min(ts). The pair that works on both generations answers the same question here: did the
			// first and last row of the block land where they were written.
			r, err := c.Query(ctx,
				"select count(*), first(ts), last(ts), sum(d), count(s) from "+db+".big")
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer r.Close()
			if !r.Next(ctx) {
				t.Fatalf("no aggregate row: %v", r.Err())
			}
			if cnt, err := r.Int(0); err != nil || cnt != n {
				t.Errorf("count(*) = %d (%v), want %d", cnt, err, n)
			}
			lo, err := r.Time(1)
			if err != nil {
				t.Fatalf("min(ts): %v", err)
			}
			hi, err := r.Time(2)
			if err != nil {
				t.Fatalf("max(ts): %v", err)
			}
			last := base.Add(time.Duration(n-1) * time.Second)
			if !lo.Equal(base) || !hi.Equal(last) {
				t.Errorf("span = %s .. %s, want %s .. %s", lo.UTC().Format(time.RFC3339Nano),
					hi.UTC().Format(time.RFC3339Nano), base.Format(time.RFC3339Nano),
					last.Format(time.RFC3339Nano))
			}
			// Every DOUBLE was written, so the sum says no value was dropped or shifted by a row: the
			// exact total is a multiple of a quarter, which float64 holds without rounding.
			sum, err := r.Double(3)
			if err != nil {
				t.Fatalf("sum(d): %v", err)
			}
			if want := float64(n*(n-1)) / 8; math.Abs(sum-want) > 1e-6 {
				t.Errorf("sum(d) = %v, want %v", sum, want)
			}
			// count(s) counts non-NULL values, so it is the null bitmap read back. i%7==0 was skipped,
			// and i runs from 0, so 0 counts as one of the blanks: n/7 alone forgets it and is short by
			// a row.
			const blanks = (n-1)/7 + 1
			if cnt, err := r.Int(4); err != nil || cnt != n-blanks {
				t.Errorf("count(s) = %d (%v), want %d", cnt, err, n-blanks)
			}
		})
	}
}

// TestLiveNativeTimeSeries10K exercises a full native ingestion path on each supported server. Database
// creation uses SQL because the native API does not expose CREATE DATABASE; the supertable and all 10,000
// points go over the native protocol. SELECT uses the adapter because this driver has no native SQL planner.
func TestLiveNativeTimeSeries10K(t *testing.T) {
	live.SkipUnless(t)
	const n = 10_000
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, _, db := liveNative(t, ep, "")
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			stable := Stable{
				Name: "meters",
				Columns: []DDLField{
					{Name: "ts", Type: types.Timestamp, Bytes: 8},
					{Name: "sample", Type: types.Int, Bytes: 4},
					{Name: "reading", Type: types.Double, Bytes: 8},
				},
				Tags: []DDLField{{Name: "site", Type: types.Int, Bytes: 4}},
			}
			if err := c.CreateStable(ctx, db, stable); err != nil {
				t.Fatalf("native CreateStable: %v", err)
			}

			// Exact minute boundaries make the expected one-minute window sizes deterministic.
			base := time.Now().Add(-6 * time.Hour).Truncate(time.Minute)
			series := [2][]Row{}
			for i := 0; i < n; i++ {
				series[i%2] = append(series[i%2], Row{
					base.Add(time.Duration(i) * time.Second), int32(i), float64(i) / 4,
				})
			}
			written, err := c.WriteRows(ctx, db,
				Batch{Table: "meter_a", Stable: stable.Name, Tags: []any{int32(1)}, Rows: series[0]},
				Batch{Table: "meter_b", Stable: stable.Name, Tags: []any{int32(2)}, Rows: series[1]},
			)
			if err != nil {
				t.Fatalf("native WriteRows: %v", err)
			}
			if written != n {
				t.Fatalf("native WriteRows = %d, want %d", written, n)
			}

			// Range predicate, descending timestamp order, and LIMIT.
			start, end := base.Add(1234*time.Second), base.Add(1244*time.Second)
			scan(t, c, fmt.Sprintf("select ts, sample from %s.meters where ts >= '%s' and ts < '%s' order by ts desc limit 5",
				db, start.Format("2006-01-02 15:04:05.000"), end.Format("2006-01-02 15:04:05.000")),
				func(i int, r *Rows) {
					ts, err := r.Time(0)
					if err != nil {
						t.Fatalf("range row %d timestamp: %v", i, err)
					}
					wantIndex := 1243 - i
					if want := base.Add(time.Duration(wantIndex) * time.Second); !ts.Equal(want) {
						t.Errorf("range row %d timestamp = %s, want %s", i, ts, want)
					}
					if got, err := r.Int(1); err != nil || got != int64(wantIndex) {
						t.Errorf("range row %d value = %d (%v), want %d", i, got, err, wantIndex)
					}
				})

			// Aggregate functions across both child tables.
			scan(t, c, "select count(*), first(ts), last(ts), min(sample), max(sample), avg(reading) from "+db+".meters",
				func(_ int, r *Rows) {
					if got, err := r.Int(0); err != nil || got != n {
						t.Errorf("count(*) = %d (%v), want %d", got, err, n)
					}
					first, err := r.Time(1)
					if err != nil || !first.Equal(base) {
						t.Errorf("first(ts) = %s (%v), want %s", first, err, base)
					}
					last, err := r.Time(2)
					wantLast := base.Add((n - 1) * time.Second)
					if err != nil || !last.Equal(wantLast) {
						t.Errorf("last(ts) = %s (%v), want %s", last, err, wantLast)
					}
					if got, err := r.Int(3); err != nil || got != 0 {
						t.Errorf("min(sample) = %d (%v), want 0", got, err)
					}
					if got, err := r.Int(4); err != nil || got != n-1 {
						t.Errorf("max(sample) = %d (%v), want %d", got, err, n-1)
					}
					if got, err := r.Double(5); err != nil || math.Abs(got-float64(n-1)/8) > 1e-9 {
						t.Errorf("avg(reading) = %v (%v), want %v", got, err, float64(n-1)/8)
					}
				})

			// One aggregate row per child table.
			counts := map[string]int64{}
			scan(t, c, "select tbname, count(*) from "+db+".meters partition by tbname", func(_ int, r *Rows) {
				name, err := r.Str(0)
				if err != nil {
					t.Fatalf("partition tbname: %v", err)
				}
				count, err := r.Int(1)
				if err != nil {
					t.Fatalf("partition count: %v", err)
				}
				counts[name] = count
			})
			for name, want := range map[string]int64{"meter_a": n / 2, "meter_b": n / 2} {
				if counts[name] != want {
					t.Errorf("partition %s count = %d, want %d (all counts: %v)", name, counts[name], want, counts)
				}
			}

			// One-minute tumbling windows account for all points: 166 full windows and one 40-row window.
			windowRows, windowTotal := 0, int64(0)
			windowSQL := fmt.Sprintf("select _wstart, count(*) from %s.meters where ts >= '%s' and ts < '%s' interval(1m)",
				db, base.Format("2006-01-02 15:04:05.000"), base.Add(n*time.Second).Format("2006-01-02 15:04:05.000"))
			scan(t, c, windowSQL, func(i int, r *Rows) {
				windowStart, err := r.Time(0)
				if err != nil {
					t.Fatalf("window %d start: %v", i, err)
				}
				if want := base.Add(time.Duration(i) * time.Minute); !windowStart.Equal(want) {
					t.Errorf("window %d starts %s, want %s", i, windowStart, want)
				}
				count, err := r.Int(1)
				if err != nil {
					t.Fatalf("window %d count: %v", i, err)
				}
				wantCount := int64(60)
				if i == 166 {
					wantCount = 40
				}
				if count != wantCount {
					t.Errorf("window %d count = %d, want %d", i, count, wantCount)
				}
				windowRows++
				windowTotal += count
			})
			if windowRows != 167 || windowTotal != n {
				t.Errorf("window result has %d windows / %d rows, want 167 / %d", windowRows, windowTotal, n)
			}
		})
	}
}

// TestLiveNativeWriteRowsReportsAMissingTable checks that a mistake at the write boundary reaches the caller
// as the server's refusal rather than as a silent zero, against a real mnode with its own opinion about which
// tables exist.
func TestLiveNativeWriteRowsReportsAMissingTable(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, _, _ := liveNative(t, ep, "")
			_, err := c.WriteRows(context.Background(), "", Batch{Table: "no_such_table", Rows: []Row{
				{time.Now().Add(-time.Hour), int32(1)},
			}})
			if err == nil {
				t.Fatal("a write to a table that does not exist succeeded")
			}
			t.Logf("%s: refused as %v", ep.Name, err)
		})
	}
}

// TestLiveNativeExecReachesTheAdapterForNativeSilentSQL covers the two statements that leave the native branch of
// Exec without an answer of its own: one no parser recognises, and one a parser declines because it carries an
// option this driver has no field for. Both must reach taosadapter. The assertion is the read-back rather than the
// error because the failure this guards against reported success for a statement the server never saw, which every
// error-checking test in this suite would have missed -- including the ones that then wrote to the missing table,
// whose real complaint arrived later, as TABLE_NOT_EXIST from a vnode.
func TestLiveNativeExecReachesTheAdapterForNativeSilentSQL(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "")
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			// A statement outside the native parsers entirely.
			if _, err := c.Exec(ctx, "create stable "+db+".regress (ts timestamp, v int) tags (loc nchar(16))"); err != nil {
				t.Fatalf("create stable on a session with a native route: %v", err)
			}
			// A statement a parser declines before touching the server: valid SQL, unknown option.
			alt := live.DBName("declined")
			t.Cleanup(func() {
				if _, err := sql.Exec(context.Background(), "drop database if exists "+alt); err != nil {
					t.Errorf("drop %s: %v", alt, err)
				}
			})
			if _, err := c.Exec(ctx, "create database "+alt+" wal_retention_period 3600"); err != nil {
				t.Fatalf("create database with an option the native parser does not model: %v", err)
			}

			for _, q := range []struct{ sql, want string }{
				{sql: "select count(*) from information_schema.ins_stables where db_name = '" + db + "' and stable_name = 'regress'", want: "regress"},
				{sql: "select count(*) from information_schema.ins_databases where name = '" + alt + "'", want: alt},
			} {
				scan(t, c, q.sql, func(_ int, r *Rows) {
					n, err := r.Int(0)
					if err != nil {
						t.Fatalf("counting %s: %v", q.want, err)
					}
					if n != 1 {
						t.Errorf("%s was not created: %q answered %d", q.want, live.FirstLine(q.sql), n)
					}
				})
			}
		})
	}
}
