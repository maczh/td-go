package td

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/internal/live"
)

// TDengine's time-series query surface against real servers: the window clauses
// (INTERVAL with SLIDING and FILL, SESSION, STATE_WINDOW, EVENT_WINDOW,
// COUNT_WINDOW), the time-series functions (DIFF, DERIVATIVE, IRATE, TWA,
// ELAPSED, CSUM, MAVG, TOP/BOTTOM, LEAD/LAG, STATE_COUNT, ...), and the query
// grammar they ride on (PARTITION BY, tag and tbname filters, SLIMIT/SOFFSET).
//
// Rows are written over the native protocol; every query is read back through
// the adapter, on both 3.3.6.0 and 3.4.4.2. A second, native-only session
// pins the boundary the other way: the one SELECT shape the native route
// carries, and the refusal a time-series clause earns there.
//
// Like the native live suite, this has to run inside each server container:
//
//	CGO_ENABLED=0 go test -c -o /tmp/ts-live.test ./td/
//	docker cp /tmp/ts-live.test td-go-td336:/tmp/ts-live.test
//	docker cp /tmp/ts-live.test td-go-td344:/tmp/ts-live.test
//	docker exec -e TD_LIVE=1 -e TD336_WS_ADDR=127.0.0.1:6041 -e TD336_ADDR=127.0.0.1:6030 \
//		td-go-td336 /tmp/ts-live.test -test.run 'TestTSSeries/3\.3\.6\.0' -test.v
//	docker exec -e TD_LIVE=1 -e TD344_WS_ADDR=127.0.0.1:6041 -e TD344_ADDR=127.0.0.1:6030 \
//		td-go-td344 /tmp/ts-live.test -test.run 'TestTSSeries/3\.4\.4\.2' -test.v

// tsFixture builds the data every time-series case reads. All timestamps sit on
// whole seconds with base aligned to ten, so window starts are exact and every
// window count below is deterministic.
//
//	s1: 100 rows, one per second, val = i, state = i/10 (changes every 10 rows),
//	    mark = 1 on i%25==0 and 2 on i%25==20 -- four event windows of 21 rows.
//	s2: 100 rows 200s later, val = 200+i, so the super table spans 300s and
//	    PARTITION BY / tag filters have two partitions to split.
//	sgap: 60 rows with a 10s hole (seconds 30..39), for SESSION and FILL.
func tsFixture(t *testing.T, ep live.Endpoint) (*Client, string, time.Time) {
	t.Helper()
	c, sql, db := liveNative(t, ep, "")
	mustExec(t, sql, fmt.Sprintf("create stable %s.tsm (ts timestamp, val double, stt int, mk int)"+
		" tags (loc nchar(16), grp int)", db))
	mustExec(t, sql, fmt.Sprintf("create table %s.sgap (ts timestamp, val double)", db))

	base := time.Now().Add(-time.Hour).Truncate(10 * time.Second)
	s1 := make([]Row, 0, 100)
	s2 := make([]Row, 0, 100)
	gap := make([]Row, 0, 60)
	for i := 0; i < 100; i++ {
		mark := None
		switch i % 25 {
		case 0:
			mark = int32(1)
		case 20:
			mark = int32(2)
		}
		s1 = append(s1, Row{base.Add(time.Duration(i) * time.Second), float64(i), int32(i / 10), mark})
		s2 = append(s2, Row{base.Add(time.Duration(i+200) * time.Second), float64(200 + i), int32((200 + i) / 10), None})
	}
	for i := 0; i < 70; i++ {
		if i < 30 || i >= 40 {
			gap = append(gap, Row{base.Add(time.Duration(i) * time.Second), float64(i)})
		}
	}
	if _, err := c.WriteRows(context.Background(), db,
		Batch{Table: "s1", Stable: "tsm", Tags: []any{"sf", int32(1)}, Rows: s1},
		Batch{Table: "s2", Stable: "tsm", Tags: []any{"sh", int32(2)}, Rows: s2},
		Batch{Table: "sgap", Rows: gap},
	); err != nil {
		t.Fatalf("WriteRows fixture: %v", err)
	}
	return c, db, base
}

// tsWindow collects every row of an aggregate query, timestamped by column at
// (a _wstart), so a fill or window case can name one window and compare it.
type tsWindow struct {
	start  time.Time
	vals   []any
	nulls  []bool
	closed bool // a walk that ended early
}

func tsCollect(t *testing.T, c *Client, sql string, at int) map[int64]tsWindow {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r, err := c.Query(ctx, sql)
	if err != nil {
		t.Fatalf("query %q: %v", live.FirstLine(sql), err)
	}
	defer r.Close()
	out := map[int64]tsWindow{}
	for r.Next(ctx) {
		w := tsWindow{vals: make([]any, 0), nulls: make([]bool, 0)}
		for i := 0; i < len(r.Fields()); i++ {
			v, err := r.Value(i)
			if err != nil {
				t.Fatalf("%q row %d column %d: %v", live.FirstLine(sql), len(out), i, err)
			}
			w.vals = append(w.vals, v)
			w.nulls = append(w.nulls, r.IsNull(i))
		}
		tm, err := r.Time(at)
		if err != nil {
			t.Fatalf("%q row %d: _wstart: %v", live.FirstLine(sql), len(out), err)
		}
		w.start = tm
		out[tm.Unix()] = w
	}
	if err := r.Err(); err != nil {
		t.Fatalf("walking %q: %v", live.FirstLine(sql), err)
	}
	return out
}

// tsSingle reads the one row of an aggregate query into a []any.
func tsSingle(t *testing.T, c *Client, sql string) []any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r, err := c.Query(ctx, sql)
	if err != nil {
		t.Fatalf("query %q: %v", live.FirstLine(sql), err)
	}
	defer r.Close()
	if !r.Next(ctx) {
		t.Fatalf("%q returned no rows: %v", live.FirstLine(sql), r.Err())
	}
	vals, err := r.Values()
	if err != nil {
		t.Fatalf("%q row read: %v", live.FirstLine(sql), err)
	}
	if r.Next(ctx) {
		t.Fatalf("%q returned more than one row", live.FirstLine(sql))
	}
	if err := r.Err(); err != nil {
		t.Fatalf("walking %q: %v", live.FirstLine(sql), err)
	}
	return vals
}

// tsNear reports whether vals[i] is a number within tol of want. Statistics
// arrive as float64; a count over an integer column keeps its integer width.
func tsNear(vals []any, i int, want, tol float64) bool {
	switch x := vals[i].(type) {
	case float64:
		return math.Abs(x-want) <= tol
	case float32:
		return math.Abs(float64(x)-want) <= tol
	case int64, int32, int16, int8, uint64, uint32, uint16, uint8:
		n, err := anyInt(vals[i])
		return err == nil && math.Abs(float64(n)-want) <= tol
	default:
		return false
	}
}

// TestTSSeries is the time-series conformance suite: one fixture per server
// generation, a subtest per feature family.
func TestTSSeries(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db, base := tsFixture(t, ep)
			child := db + ".s1"

			t.Run("AggregateFunctions", func(t *testing.T) {
				vals := tsSingle(t, c, "select count(*), sum(val), min(val), max(val), avg(val),"+
					" first(val), last(val), last_row(val) from "+child)
				if n, err := anyInt(vals[0]); err != nil || n != 100 {
					t.Errorf("count(*) = %v (%v), want 100", vals[0], err)
				}
				if n, err := anyInt(vals[1]); err != nil || n != 4950 {
					t.Errorf("sum(val) = %v (%v), want 4950", vals[1], err)
				}
				if n, err := anyInt(vals[2]); err != nil || n != 0 {
					t.Errorf("min(val) = %v (%v), want 0", vals[2], err)
				}
				if n, err := anyInt(vals[3]); err != nil || n != 99 {
					t.Errorf("max(val) = %v (%v), want 99", vals[3], err)
				}
				if !tsNear(vals, 4, 49.5, 1e-9) {
					t.Errorf("avg(val) = %v, want 49.5", vals[4])
				}
				if !tsNear(vals, 5, 0, 1e-9) {
					t.Errorf("first(val) = %v, want 0", vals[5])
				}
				if !tsNear(vals, 6, 99, 1e-9) {
					t.Errorf("last(val) = %v, want 99", vals[6])
				}
				if !tsNear(vals, 7, 99, 1e-9) {
					t.Errorf("last_row(val) = %v, want 99", vals[7])
				}

				// The statistical functions a generation may not carry: each is
				// asserted where the server answers and recorded where it refuses.
				for _, tc := range []struct {
					fn   string
					sql  string
					want float64
					tol  float64
				}{
					{"stddev", "select stddev(val) from " + child, 28.9, 0.5},
					{"median", "select median(val) from " + child, 49.5, 0.01},
					{"percentile", "select percentile(val, 50) from " + child, 49.5, 0.01},
					{"hyperloglog", "select hyperloglog(val) from " + child, 100, 1e-9},
				} {
					vals, err := tsTry(t, c, tc.sql)
					if err != nil {
						t.Logf("PROBE %s => REFUSED: %v", tc.fn, err)
						continue
					}
					if !tsNear(vals, 0, tc.want, tc.tol) {
						t.Errorf("%s = %v, want %v (tol %v)", tc.fn, vals[0], tc.want, tc.tol)
					} else {
						t.Logf("PROBE %s => ok: %v", tc.fn, vals[0])
					}
				}
			})

			t.Run("TimeSeriesFunctions", func(t *testing.T) {
				// diff, derivative, csum, mavg, lead and lag are per-row aggregates:
				// wrapping one in another aggregate is refused as nesting, so each is
				// walked as its own column and the NULL head/tail is counted.
				colTry := func(sql string, i int) (vals []any, nulls []bool, err error) {
					ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
					defer cancel()
					r, err := c.Query(ctx, sql)
					if err != nil {
						return nil, nil, err
					}
					defer r.Close()
					for r.Next(ctx) {
						v, err := r.Value(i)
						if err != nil {
							return nil, nil, err
						}
						vals = append(vals, v)
						nulls = append(nulls, r.IsNull(i))
					}
					return vals, nulls, r.Err()
				}
				col := func(sql string, i int) ([]any, []bool) {
					vals, nulls, err := colTry(sql, i)
					if err != nil {
						t.Fatalf("query %q: %v", live.FirstLine(sql), err)
					}
					return vals, nulls
				}
				countNonNull := func(nulls []bool) int {
					n := 0
					for _, isNull := range nulls {
						if !isNull {
							n++
						}
					}
					return n
				}
				firstNonNull := func(vals []any, nulls []bool) any {
					for i, isNull := range nulls {
						if !isNull {
							return vals[i]
						}
					}
					return nil
				}
				eq := func(v any, want float64) bool {
					switch x := v.(type) {
					case float64:
						return math.Abs(x-want) <= 1e-9
					case int64:
						return float64(x) == want
					case int32:
						return float64(x) == want
					}
					return false
				}

				// diff: two generations spell the head differently -- 3.4 returns a
				// NULL first row, 3.3.6.0 drops it -- but both answer 99 values of 1.
				vals, nulls := col("select diff(val) from "+child, 0)
				if len(vals) > 100 || len(vals) < 99 || countNonNull(nulls) != 99 {
					t.Errorf("diff(val) = %d rows, %d non-NULL; want 99 non-NULL values"+
						" (head NULL on 3.4, dropped on 3.3.6.0)", len(vals), countNonNull(nulls))
				}
				for i, isNull := range nulls {
					if !isNull && !eq(vals[i], 1) {
						t.Errorf("diff(val) row %d = %v, want 1", i, vals[i])
						break
					}
				}

				// DERIVATIVE's arity differs by source line: DERIVATIVE(col, interval,
				// flag) with flag in {0,1} is the accepted spelling on both servers;
				// the two-argument doc form is refused with PARA_NUM.
				var dvals []any
				var dnulls []bool
				for _, dsql := range []string{
					"select derivative(val, 1s, 1) from " + child,
					"select derivative(val, 1s) from " + child,
					"select derivative(val) from " + child,
				} {
					v, n, err := colTry(dsql, 0)
					if err != nil {
						t.Logf("PROBE %s => REFUSED: %v", live.FirstLine(dsql), err)
						continue
					}
					dvals, dnulls = v, n
					t.Logf("PROBE %s => ok (%d rows)", live.FirstLine(dsql), len(v))
					break
				}
				if dvals != nil {
					if countNonNull(dnulls) != 99 || !eq(firstNonNull(dvals, dnulls), 1) {
						t.Errorf("derivative(val) = %d non-NULL, first %v; want 99 non-NULL, first 1",
							countNonNull(dnulls), firstNonNull(dvals, dnulls))
					}
				} else {
					t.Logf("PROBE derivative => absent on this generation (both spellings refused)")
				}

				vals, nulls = col("select csum(val) from "+child, 0)
				if len(vals) != 100 || countNonNull(nulls) != 100 || !eq(vals[99], 4950) {
					t.Errorf("csum(val) = %d rows, %d non-NULL, last %v; want 100 rows, all non-NULL, last 4950",
						len(vals), countNonNull(nulls), vals[99])
				}

				vals, nulls = col("select mavg(val, 5) from "+child, 0)
				// 3.4.4.2 pads the head with NULLs (100 rows), 3.3.6.0 drops it
				// (96 rows); both end at the moving average of the last five.
				if countNonNull(nulls) != 96 || !eq(vals[len(vals)-1], 97) {
					t.Errorf("mavg(val, 5) = %d rows, %d non-NULL, last %v; want 96 non-NULL, last 97",
						len(vals), countNonNull(nulls), vals[len(vals)-1])
				}

				// LEAD/LAG: a generation may not carry either, so each is recorded
				// rather than required.
				for _, tc := range []struct {
					fn    string
					sql   string
					first float64
				}{
					{"lag", "select lag(val) from " + child, 0},
					{"lead", "select lead(val) from " + child, 1},
				} {
					vals, nulls, err := colTry(tc.sql, 0)
					if err != nil {
						t.Logf("PROBE %s => REFUSED: %v", tc.fn, err)
						continue
					}
					if countNonNull(nulls) != 99 || !eq(firstNonNull(vals, nulls), tc.first) {
						t.Errorf("%s(val) = %d non-NULL, first %v; want 99 non-NULL, first %v",
							tc.fn, countNonNull(nulls), firstNonNull(vals, nulls), tc.first)
					} else {
						t.Logf("PROBE %s => ok (%d rows)", tc.fn, len(vals))
					}
				}

				vals = tsSingle(t, c, "select irate(val) from "+child)
				if !tsNear(vals, 0, 1, 1e-9) {
					t.Errorf("irate(val) = %v, want 1", vals[0])
				}

				vals = tsSingle(t, c, "select twa(val) from "+child)
				// A straight line time-weighted to its own mean, give or take the
				// window edges; the exact number is logged.
				if f, ok := vals[0].(float64); !ok || f < 48 || f > 51 {
					t.Errorf("twa(val) = %v, want within [48, 51]", vals[0])
				} else {
					t.Logf("twa(val) = %v", f)
				}

				// Ten states of ten rows each. STATE_COUNT is a 3.4 addition; a
				// generation without it is recorded, not failed.
				vals, err := tsTry(t, c, "select state_count(stt) from "+child)
				if err != nil {
					t.Logf("PROBE state_count => REFUSED: %v", err)
				} else if n, err := anyInt(vals[0]); err != nil || n != 10 {
					t.Errorf("state_count(stt) = %v (%v), want 10", vals[0], err)
				} else {
					t.Logf("PROBE state_count => ok: %v", vals[0])
				}
			})

			t.Run("TopBottom", func(t *testing.T) {
				// TOP and BOTTOM return one row per selected value, not an aggregate row.
				topOf := func(sql string, want map[float64]bool) {
					ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
					defer cancel()
					r, err := c.Query(ctx, sql)
					if err != nil {
						t.Fatalf("query %s: %v", sql, err)
					}
					defer r.Close()
					seen := map[float64]bool{}
					n := 0
					for r.Next(ctx) {
						v, err := r.Double(0)
						if err != nil {
							t.Fatalf("%s row %d: %v", sql, n, err)
						}
						seen[v] = true
						n++
					}
					if err := r.Err(); err != nil {
						t.Fatalf("walking %s: %v", sql, err)
					}
					if n != len(want) || !maps.Equal(seen, want) {
						t.Errorf("%s = %d rows %v, want %v", sql, n, seen, want)
					}
				}
				topOf("select top(val, 3) from "+child, map[float64]bool{99: true, 98: true, 97: true})
				topOf("select bottom(val, 3) from "+child, map[float64]bool{0: true, 1: true, 2: true})
			})

			t.Run("IntervalWindow", func(t *testing.T) {
				wins := tsCollect(t, c, "select _wstart, _wend, count(*), last(val) from "+child+
					" interval(10s)", 0)
				if len(wins) != 10 {
					t.Fatalf("interval(10s) produced %d windows, want 10", len(wins))
				}
				for k := 0; k < 10; k++ {
					wantStart := base.Add(time.Duration(k*10) * time.Second)
					w, ok := wins[wantStart.Unix()]
					if !ok {
						t.Errorf("window %d: no window starts at %s (have %d windows)", k, wantStart, len(wins))
						continue
					}
					if n, err := anyInt(w.vals[2]); err != nil || n != 10 {
						t.Errorf("window %d: count = %v (%v), want 10", k, w.vals[2], err)
					}
					if !tsNear(w.vals, 3, float64(k*10+9), 1e-9) {
						t.Errorf("window %d: last(val) = %v, want %d", k, w.vals[3], k*10+9)
					}
					if w.nulls[1] {
						t.Errorf("window %d: _wend is NULL", k)
						continue
					}
					if wend, ok := w.vals[1].(int64); !ok || wend != wantStart.Add(10*time.Second).UnixMilli() {
						t.Errorf("window %d: _wend = %v, want %s", k, w.vals[1],
							wantStart.Add(10*time.Second))
					}
				}
			})

			t.Run("IntervalSliding", func(t *testing.T) {
				wins := tsCollect(t, c, "select _wstart, count(*) from "+child+
					" interval(10s) sliding(5s)", 0)
				// Windows every 5s: one straddling window before base, one per 5s
				// through [90s, 100s), and one trailing at [95s, 105s) holding row 99.
				if len(wins) != 21 {
					t.Errorf("interval(10s) sliding(5s) produced %d windows, want 21", len(wins))
				}
				var total int64
				for _, w := range wins {
					n, err := anyInt(w.vals[1])
					if err != nil {
						t.Errorf("window %s: count = %v (%v)", w.start, w.vals[1], err)
						continue
					}
					total += n
				}
				// Each interior row is counted by two windows; the five rows before
				// the first 5s boundary and the five after the last are counted once.
				if total != 200 {
					t.Errorf("window row total = %d, want 200", total)
				}
			})

			t.Run("IntervalPartition", func(t *testing.T) {
				// The super table holds two children 200s apart; per-child windows
				// must keep ten windows of ten rows each, never mixing.
				type win struct {
					tb    string
					count int64
				}
				got := map[string][]win{}
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()
				r, err := c.Query(ctx, "select tbname, _wstart, count(*) from "+db+".tsm"+
					" partition by tbname interval(10s)")
				if err != nil {
					t.Fatalf("query: %v", err)
				}
				defer r.Close()
				for r.Next(ctx) {
					tb, err := r.Str(0)
					if err != nil {
						t.Fatalf("tbname: %v", err)
					}
					n, err := r.Int(2)
					if err != nil {
						t.Fatalf("count: %v", err)
					}
					got[tb] = append(got[tb], win{tb, n})
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walking: %v", err)
				}
				if len(got) != 2 {
					t.Errorf("partition by tbname produced %d partitions, want 2", len(got))
				}
				for tb, ws := range got {
					if len(ws) != 10 {
						t.Errorf("%s has %d windows, want 10", tb, len(ws))
					}
					for i, w := range ws {
						if w.count != 10 {
							t.Errorf("%s window %d: count = %d, want 10", tb, i, w.count)
						}
					}
				}
			})

			t.Run("SessionWindow", func(t *testing.T) {
				wins := tsCollect(t, c, "select _wstart, _wend, count(*) from "+db+".sgap"+
					" session(ts, 5s)", 0)
				if len(wins) != 2 {
					t.Fatalf("session(ts, 5s) produced %d windows, want 2 (the 10s gap splits)", len(wins))
				}
				w1, ok := wins[base.Unix()]
				if !ok {
					t.Errorf("no window starts at %s", base)
				} else if n, err := anyInt(w1.vals[2]); err != nil || n != 30 {
					t.Errorf("first session window count = %v (%v), want 30", w1.vals[2], err)
				}
				w2, ok := wins[base.Add(40*time.Second).Unix()]
				if !ok {
					t.Errorf("no window starts at %s", base.Add(40*time.Second))
				} else if n, err := anyInt(w2.vals[2]); err != nil || n != 30 {
					t.Errorf("second session window count = %v (%v), want 30", w2.vals[2], err)
				}
			})

			t.Run("StateWindow", func(t *testing.T) {
				wins := tsCollect(t, c, "select _wstart, count(*), last(stt) from "+child+
					" state_window(stt)", 0)
				if len(wins) != 10 {
					t.Fatalf("state_window(stt) produced %d windows, want 10", len(wins))
				}
				for k := 0; k < 10; k++ {
					w, ok := wins[base.Add(time.Duration(k*10)*time.Second).Unix()]
					if !ok {
						t.Errorf("no state window starts at +%ds", k*10)
						continue
					}
					if n, err := anyInt(w.vals[1]); err != nil || n != 10 {
						t.Errorf("state window %d: count = %v (%v), want 10", k, w.vals[1], err)
					}
					if n, err := anyInt(w.vals[2]); err != nil || n != int64(k) {
						t.Errorf("state window %d: last(stt) = %v (%v), want %d", k, w.vals[2], err, k)
					}
				}
			})

			t.Run("EventWindow", func(t *testing.T) {
				// EVENT_WINDOW is not carried by every generation: 3.3.6.0 refuses the
				// clause outright, which is recorded rather than failed. A server that
				// accepts the clause must produce the four deterministic windows.
				sql := "select _wstart, _wend, count(*) from " + child +
					" event_window(start with mk=1 end with mk=2)"
				wins, err := tsTryCollect(t, c, sql, 0)
				if err != nil {
					t.Logf("PROBE event_window => REFUSED: %v", err)
					t.Skipf("event_window refused on this generation: %v", err)
				}
				if len(wins) != 4 {
					t.Fatalf("event_window produced %d windows, want 4", len(wins))
				}
				for k := 0; k < 4; k++ {
					start := base.Add(time.Duration(k*25) * time.Second)
					w, ok := wins[start.Unix()]
					if !ok {
						t.Errorf("no event window starts at +%ds", k*25)
						continue
					}
					if n, err := anyInt(w.vals[2]); err != nil || n != 21 {
						t.Errorf("event window %d: count = %v (%v), want 21 (start row through end row)", k, w.vals[2], err)
					}
				}
			})

			t.Run("CountWindow", func(t *testing.T) {
				wins := tsCollect(t, c, "select _wstart, count(*) from "+child+" count_window(10)", 0)
				if len(wins) != 10 {
					t.Errorf("count_window(10) produced %d windows, want 10", len(wins))
				}
				for _, w := range wins {
					if n, err := anyInt(w.vals[1]); err != nil || n != 10 {
						t.Errorf("window at %s: count = %v (%v), want 10", w.start, w.vals[1], err)
					}
				}
				wins = tsCollect(t, c, "select _wstart, count(*) from "+child+" count_window(10, 5)", 0)
				// Windows slide five rows: starts at rows 0, 5, ..., 95 -- the last
				// one holds only the five rows it still fits.
				if len(wins) != 20 {
					t.Errorf("count_window(10, 5) produced %d windows, want 20", len(wins))
				}
			})

			t.Run("Fill", func(t *testing.T) {
				// sgap: rows on seconds 0..29 and 40..69. interval(1s) spans the full
				// 70s, so six windows exist only because fill invented them. The
				// explicit range is required on 3.3.6.0, which refuses an unbounded
				// fill with PAR_INVALID_FILL_TIME_RANGE.
				at := base.Add(30 * time.Second)
				lo := base.Format("2006-01-02 15:04:05")
				hi := base.Add(69 * time.Second).Format("2006-01-02 15:04:05")
				for _, tc := range []struct {
					name    string
					fill    string
					want    float64
					null    bool
					tol     float64
					windows int
					lookup  bool // fill(none) leaves the 30s window out entirely
				}{
					{"prev", "fill(prev)", 29, false, 1e-9, 70, true},
					{"next", "fill(next)", 40, false, 1e-9, 70, true},
					{"linear", "fill(linear)", 30, false, 0.2, 70, true},
					{"value", "fill(value, -1)", -1, false, 1e-9, 70, true},
					{"null", "fill(null)", 0, true, 1e-9, 70, true},
					{"none", "fill(none)", 0, false, 1e-9, 60, false},
				} {
					wins := tsCollect(t, c, "select _wstart, last(val) from "+db+".sgap"+
						" where ts >= '"+lo+"' and ts <= '"+hi+"' interval(1s) "+tc.fill, 0)
					if len(wins) != tc.windows {
						t.Errorf("%s produced %d windows, want %d", tc.fill, len(wins), tc.windows)
					}
					if !tc.lookup {
						continue
					}
					w, ok := wins[at.Unix()]
					if !ok {
						t.Errorf("%s: no window starts at %s", tc.fill, at)
						continue
					}
					if tc.null && !w.nulls[1] {
						t.Errorf("%s: last(val) at %s = %v, want NULL", tc.fill, at, w.vals[1])
						continue
					}
					if !tc.null && !tsNear(w.vals, 1, tc.want, tc.tol) {
						t.Errorf("%s: last(val) at %s = %v, want %v (tol %v)", tc.fill, at, w.vals[1], tc.want, tc.tol)
					}
				}
			})

			t.Run("QueryGrammar", func(t *testing.T) {
				vals := tsSingle(t, c, "select count(*) from "+db+".tsm where loc = 'sf'")
				if n, err := anyInt(vals[0]); err != nil || n != 100 {
					t.Errorf("tag filter: count = %v (%v), want 100", vals[0], err)
				}
				vals = tsSingle(t, c, "select count(*) from "+db+".tsm where tbname = 's2'")
				if n, err := anyInt(vals[0]); err != nil || n != 100 {
					t.Errorf("tbname filter: count = %v (%v), want 100", vals[0], err)
				}
				vals = tsSingle(t, c, "select count(*) from "+child+" where ts >= now - 2h")
				if n, err := anyInt(vals[0]); err != nil || n != 100 {
					t.Errorf("now arithmetic: count = %v (%v), want 100", vals[0], err)
				}
				// GROUP BY tag: one row per grp.
				byGrp := map[int64]int64{}
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()
				r, err := c.Query(ctx, "select grp, count(*) from "+db+".tsm group by grp")
				if err != nil {
					t.Fatalf("group by grp: %v", err)
				}
				defer r.Close()
				for r.Next(ctx) {
					g, err := r.Int(0)
					if err != nil {
						t.Fatalf("grp: %v", err)
					}
					n, err := r.Int(1)
					if err != nil {
						t.Fatalf("count: %v", err)
					}
					byGrp[g] = n
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walking group by: %v", err)
				}
				if len(byGrp) != 2 || byGrp[1] != 100 || byGrp[2] != 100 {
					t.Errorf("group by grp = %v, want {1:100 2:100}", byGrp)
				}

				// DISTINCT over a column that takes ten values.
				states := map[int64]bool{}
				r, err = c.Query(ctx, "select distinct stt from "+child)
				if err != nil {
					t.Fatalf("distinct: %v", err)
				}
				defer r.Close()
				for r.Next(ctx) {
					s, err := r.Int(0)
					if err != nil {
						t.Fatalf("state: %v", err)
					}
					states[s] = true
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walking distinct: %v", err)
				}
				if len(states) != 10 {
					t.Errorf("distinct state = %d values, want 10", len(states))
				}

				// SLIMIT/SOFFSET pick partitions of a super-table query.
				vals = tsSingle(t, c, "select count(*) from (select tbname, count(*) tbcount from "+
					db+".tsm partition by tbname slimit 1)")
				if n, err := anyInt(vals[0]); err != nil || n != 1 {
					t.Errorf("slimit 1 partition count = %v (%v), want 1", vals[0], err)
				}

				// ORDER BY ts DESC with LIMIT and OFFSET on a child table.
				var top []float64
				r, err = c.Query(ctx, "select val from "+child+" order by ts desc limit 5 offset 2")
				if err != nil {
					t.Fatalf("order by desc: %v", err)
				}
				defer r.Close()
				for r.Next(ctx) {
					v, err := r.Double(0)
					if err != nil {
						t.Fatalf("val: %v", err)
					}
					top = append(top, v)
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walking order by: %v", err)
				}
				if len(top) != 5 || top[0] != 97 || top[4] != 93 {
					t.Errorf("order by ts desc limit 5 offset 2 = %v, want [97 96 95 94 93]", top)
				}
			})

			t.Run("VersionSpecificProbes", func(t *testing.T) {
				// Features whose syntax or availability differs between generations:
				// each is recorded, not asserted, so the run documents what both
				// servers accept rather than guessing the common denominator.
				for _, p := range []string{
					"select mode(val) from " + child,
					"select apercentile(val, 50) from " + child,
					"select sample(val, 5) from " + child,
					// HISTOGRAM takes the bin description as a JSON string; the
					// braces-without-quotes and bare-number forms are both refused.
					"select histogram(val, 'user_input', '[0, 10, 50, 100]', 0) from " + child,
					"select histogram(val, 'linear_bin', '{\"start\":0, \"width\":10, \"count\":10, \"infinity\":true}', 0) from " + child,
					"select histogram(val, 0, 10, 10) from " + child,
					"select elapsed(ts) from " + child,
					"select twa(val, 1s) from " + child,
					"select state_duration(stt) from " + child,
					// FORECAST needs the taosanode analysis service, which neither
					// stock container runs: it answers Analysis algorithm not loaded.
					"select forecast(val, 5) from " + child,
					"select forecast(val, 'algo=arima') from " + child,
					"select jitter(val) from " + child,
					"select _wstart, _wduration, count(*) from " + child + " interval(10s)",
					"select _wstart, count(*) from " + child + " interval(10s) offset(3s)",
					"select _wstart, count(*) from " + child + " interval(10s, 3s)",
					"select _wstart, count(*) from " + child + " interval(1d, 5s)",
					"select unique(val) from " + child,
					"select avg(val) from " + child + " where val > 50 interval(10s) sliding(10s)",
				} {
					out := tsProbe(t, c, p)
					t.Logf("PROBE %s => %s", strings.TrimPrefix(p, "select "), out)
				}
			})

			t.Run("NativeOnly", func(t *testing.T) {
				// The native SELECT route in isolation: the session has no adapter,
				// so Query goes through the client-side planner. What the plan
				// carries today is a single-table projection, an integer ts range,
				// ORDER BY ts and LIMIT -- and nothing of the time-series surface.
				ver := c.ServerVersion()
				nc, err := Open(context.Background(), Config{
					Native:        []string{live.NativeAddr(t, ep)},
					NativeVersion: ver,
					User:          live.User(),
					Password:      live.Pass(),
					DB:            db,
					App:           live.App,
				})
				if err != nil {
					t.Fatalf("native-only open (version %s): %v", ver, err)
				}
				defer nc.Close()

				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()

				// Plain projection, all 100 rows, values read back from the blocks.
				r, err := nc.Query(ctx, "select ts, val, stt from "+child)
				if err != nil {
					t.Fatalf("native projection query: %v", err)
				}
				rows := 0
				for r.Next(ctx) {
					ts, err := r.Time(0)
					if err != nil {
						t.Fatalf("native row %d ts: %v", rows, err)
					}
					if want := base.Add(time.Duration(rows) * time.Second); !ts.Equal(want) {
						t.Errorf("native row %d ts = %s, want %s", rows, ts, want)
					}
					if v, err := r.Double(1); err != nil || v != float64(rows) {
						t.Errorf("native row %d val = %v (%v), want %d", rows, v, err, rows)
					}
					if s, err := r.Int(2); err != nil || s != int64(rows/10) {
						t.Errorf("native row %d state = %v (%v), want %d", rows, s, err, rows/10)
					}
					rows++
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walking native projection: %v", err)
				}
				if err := r.Close(); err != nil {
					t.Errorf("native projection close: %v", err)
				}
				if rows != 100 {
					t.Errorf("native projection read %d rows, want 100", rows)
				}

				// SELECT * keeps every column, including the NULL marks. A LIMIT-truncated
				// native Rows closes itself on the last row, so ErrClosed is the normal
				// end here, not a failure.
				r, err = nc.Query(ctx, "select * from "+child+" limit 3")
				if err != nil {
					t.Fatalf("native select *: %v", err)
				}
				n := 0
				for r.Next(ctx) {
					n++
				}
				if err := r.Err(); err != nil && !errors.Is(err, ErrClosed) {
					t.Fatalf("walking select *: %v", err)
				}
				if err := r.Close(); err != nil {
					t.Errorf("select * close: %v", err)
				}
				if n != 3 {
					t.Errorf("select * limit 3 read %d rows, want 3", n)
				}
				if len(r.Fields()) != 4 {
					t.Errorf("select * reported %d columns, want 4", len(r.Fields()))
				}

				// An integer ts range in the database's own ticks.
				lo := base.Add(10 * time.Second).UnixMilli()
				hi := base.Add(20 * time.Second).UnixMilli()
				r, err = nc.Query(ctx, fmt.Sprintf("select ts from %s where ts >= %d and ts < %d", child, lo, hi))
				if err != nil {
					t.Fatalf("native range query: %v", err)
				}
				n = 0
				for r.Next(ctx) {
					ts, err := r.Time(0)
					if err != nil {
						t.Fatalf("range row %d: %v", n, err)
					}
					if want := base.Add(time.Duration(10+n) * time.Second); !ts.Equal(want) {
						t.Errorf("range row %d ts = %s, want %s", n, ts, want)
					}
					n++
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walking range: %v", err)
				}
				if err := r.Close(); err != nil {
					t.Errorf("range close: %v", err)
				}
				if n != 10 {
					t.Errorf("range read %d rows, want 10", n)
				}

				// Descending order and LIMIT.
				r, err = nc.Query(ctx, "select ts from "+child+" order by ts desc limit 3")
				if err != nil {
					t.Fatalf("native order by desc: %v", err)
				}
				n = 0
				for r.Next(ctx) {
					ts, err := r.Time(0)
					if err != nil {
						t.Fatalf("desc row %d: %v", n, err)
					}
					if want := base.Add(time.Duration(99-n) * time.Second); !ts.Equal(want) {
						t.Errorf("desc row %d ts = %s, want %s", n, ts, want)
					}
					n++
				}
				if err := r.Err(); err != nil && !errors.Is(err, ErrClosed) {
					t.Fatalf("walking desc: %v", err)
				}
				if err := r.Close(); err != nil {
					t.Errorf("desc close: %v", err)
				}
				if n != 3 {
					t.Errorf("desc read %d rows, want 3", n)
				}

				// And the boundary: every time-series shape above must be refused
				// before anything reaches the wire, with an error that says so.
				for _, sql := range []string{
					"select count(*) from " + child,
					"select _wstart, count(*) from " + child + " interval(10s)",
					"select last(val) from " + child,
					"select * from " + child + " where val > 50",
					"select * from " + child + " partition by tbname",
				} {
					_, err := nc.Query(ctx, sql)
					if err == nil {
						t.Errorf("native-only query %q unexpectedly succeeded", live.FirstLine(sql))
						continue
					}
					t.Logf("PROBE native-only %s => refused: %v",
						strings.TrimPrefix(live.FirstLine(sql), "select "), err)
					if strings.Contains(err.Error(), ErrSQLRequiresAdapter.Error()) {
						t.Errorf("native-only %q reported the adapter error instead of a parse refusal", live.FirstLine(sql))
					}
				}
			})
		})
	}
}

// tsTry runs one aggregate query and returns its single row, or the error when
// the server refuses the statement -- for the functions a generation may not
// carry, where the refusal itself is the finding.
func tsTry(t *testing.T, c *Client, sql string) ([]any, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r, err := c.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	if !r.Next(ctx) {
		if err := r.Err(); err != nil {
			return nil, err
		}
		return nil, errors.New("no rows")
	}
	vals, err := r.Values()
	if err != nil {
		return nil, err
	}
	return vals, nil
}

// tsTryCollect is tsCollect with the query error returned instead of fatal, for
// the window clauses whose availability differs by generation.
func tsTryCollect(t *testing.T, c *Client, sql string, at int) (map[int64]tsWindow, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r, err := c.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	out := map[int64]tsWindow{}
	for r.Next(ctx) {
		w := tsWindow{vals: make([]any, 0), nulls: make([]bool, 0)}
		for i := 0; i < len(r.Fields()); i++ {
			v, err := r.Value(i)
			if err != nil {
				return nil, err
			}
			w.vals = append(w.vals, v)
			w.nulls = append(w.nulls, r.IsNull(i))
		}
		tm, err := r.Time(at)
		if err != nil {
			return nil, err
		}
		w.start = tm
		out[tm.Unix()] = w
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// tsProbe runs one query, walks up to five rows, and renders the outcome as a
// one-line summary for the run log.
func tsProbe(t *testing.T, c *Client, sql string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	r, err := c.Query(ctx, sql)
	if err != nil {
		return fmt.Sprintf("REFUSED: %v", err)
	}
	defer r.Close()
	n := 0
	var sample string
	for r.Next(ctx) && n < 5 {
		vals, err := r.Values()
		if err != nil {
			return fmt.Sprintf("READ ERROR: %v", err)
		}
		if n == 0 {
			sample = fmt.Sprint(vals...)
		}
		n++
	}
	if err := r.Err(); err != nil {
		return fmt.Sprintf("WALK ERROR: %v", err)
	}
	return fmt.Sprintf("ok, %d+ rows, first row: %s", n, sample)
}

// anyInt reads a count-like value out of a Values() row. Aggregates arrive as
// int64, but a plain INT column read through Values() keeps its own width.
func anyInt(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int8:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint64:
		return int64(x), nil
	case float64:
		return int64(x), nil
	default:
		return 0, fmt.Errorf("td: not an integer: %T", v)
	}
}
