package td

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/types"
)

// stmt2 against real servers. The fake in stmt2_test.go can say that a template produced a frame with a
// given cid, type and byte width; it cannot say that the vnode reads those bytes back as the value the
// statement spelled, which is the whole risk of a client-side parser -- a template that is wrong in the
// accepting direction reports nothing, it just writes the wrong thing.
//
// So every case here writes on the native port and reads back with SQL through the adapter, and the
// assertions are about the values: which column a literal landed in, whether a doubled quote survived as one
// character, whether a tag named in the wrong order arrived in the schema's order, and whether a child the
// insert created has NULL tags.
//
// Run it inside the server containers:
//
//	make up && make live-native
//
// The refusals are checked before the write as well, which is where a driver-side rule and a server-side one
// have to agree: a duration in an INT column and a calendar offset are refused by both, and the driver's
// answer costs no round trip.

func TestLiveNativeStmt2ReadsBackWhatTheTemplateWrites(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "")
			mustExec(t, sql, fmt.Sprintf("create table %s.dev (ts timestamp, temp int, note nchar(32))", db))
			base := time.Now().Add(-time.Hour).Truncate(time.Second)
			ctx := context.Background()

			bound, err := c.PrepareInsert("insert into dev (ts, temp, note) values (?, ?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := bound.Bind(Binding{Rows: [][]any{
				{base, int64(21), "warm"},
				// Two ways for a value to be absent, which a frame tells apart: None leaves the column out of
				// the update, nil writes a NULL into it. The third row is where the two diverge.
				{base.Add(time.Second), int64(22), "kept"},
				{base.Add(2 * time.Second), int64(23), None},
			}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if n, err := bound.Exec(ctx); err != nil || n != 3 {
				t.Fatalf("Exec = %d, %v", n, err)
			}
			// Rewriting the middle key with the note omitted, and the last one with an explicit NULL: the
			// first has to leave the stored note standing, the second has to clear it.
			if err := bound.Bind(Binding{Rows: [][]any{
				{base.Add(time.Second), int64(24), None},
				{base.Add(2 * time.Second), int64(25), nil},
			}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if n, err := bound.Exec(ctx); err != nil || n != 2 {
				t.Fatalf("Exec = %d, %v", n, err)
			}

			// A statement with no placeholders at all, which still has to be bound once: the empty row set
			// is what says to write the statement one time. Each case carries its own timestamp so the rows
			// do not merge into one key.
			lits := []struct {
				sql  string
				temp int64
				note string
				// off is how far the statement's own `now` sits from the instant it is written at.
				off time.Duration
			}{
				{"insert into dev (ts, temp, note) values (now+1s, 42, 'it''s')", 42, "it's", time.Second},
				// The two directions the servers allow: text in a number column converts, a number in a text
				// column keeps the letters it was written with.
				{"insert into dev (ts, temp, note) values (now+2s, '43', 7)", 43, "7", 2 * time.Second},
				// And the base prefix survives the scanner into the value, while the same literal in a text
				// column stays the text it was.
				{"insert into dev (ts, temp, note) values (now+3s, 0x10, 0b101)", 16, "0b101", 3 * time.Second},
				// An explicit NULL is stored, not skipped.
				{"insert into dev (ts, temp, note) values (now+4s, null, null)", 0, "", 4 * time.Second},
			}
			at := map[int64]time.Time{}
			for _, tc := range lits {
				st, err := c.PrepareInsert(tc.sql)
				if err != nil {
					t.Fatalf("PrepareInsert(%q): %v", tc.sql, err)
				}
				if err := st.Bind(Binding{Rows: [][]any{{}}}); err != nil {
					t.Fatalf("Bind(%q): %v", tc.sql, err)
				}
				at[tc.temp] = time.Now()
				if n, err := st.Exec(ctx); err != nil || n != 1 {
					t.Fatalf("Exec(%q) = %d, %v", tc.sql, n, err)
				}
			}

			// Read back in timestamp order, which is the order the statements above wrote in: the bound rows
			// sit an hour in the past, each literal case takes the next second after now.
			reads := []struct{ temp, note any }{
				{int64(21), "warm"},
				{int64(24), "kept"}, // None kept what the key held
				{int64(25), nil},    // nil replaced it with a NULL
				{int64(42), "it's"},
				{int64(43), "7"},
				{int64(16), "0b101"},
				{nil, nil}, // an explicit NULL literal, stored as absent rather than as the empty word
			}
			var seen [][2]any
			scan(t, c, "select ts, temp, note from "+db+".dev order by ts", func(_ int, r *Rows) {
				seen = append(seen, [2]any{numOf(r, 1), noteOf(r, 2)})
			})
			if len(seen) != len(reads) {
				t.Fatalf("the table holds %d rows, want %d: %v", len(seen), len(reads), seen)
			}
			for i, want := range reads {
				if got := seen[i]; got[0] != want.temp || got[1] != want.note {
					t.Errorf("row %d = (%#v, %#v), want (%#v, %#v)", i, got[0], got[1], want.temp, want.note)
				}
			}

			// now is the moment of the write rather than of the prepare, and the offset is added in the
			// database's own unit -- which for a millisecond table is the resolution the read can show.
			scan(t, c, "select ts from "+db+".dev where temp = 42", func(_ int, r *Rows) {
				ts, err := r.Time(0)
				if err != nil {
					t.Fatalf("ts: %v", err)
				}
				if d := ts.Sub(at[42].Add(time.Second)); d < -2*time.Second || d > 2*time.Second {
					t.Errorf("now+1s landed %v from the instant of the Exec, want a second", d)
				}
			})
			// The template is reusable: Exec drained the first set, and a second bind queues a new one.
			if err := bound.Bind(Binding{Rows: [][]any{{base.Add(10 * time.Second), int64(51), "again"}}}); err != nil {
				t.Fatalf("Bind after Exec: %v", err)
			}
			if n, err := bound.Exec(ctx); err != nil || n != 1 {
				t.Errorf("the second Exec = %d, %v, want one row", n, err)
			}
		})
	}
}

func TestLiveNativeStmt2CreatesChildrenAndPlacesTags(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "")
			mustExec(t, sql, fmt.Sprintf("create stable %s.meters (ts timestamp, current float, phase nchar(16))"+
				" tags (location nchar(32), group_id int)", db))
			ctx := context.Background()
			base := time.Now().Add(-time.Hour).Truncate(time.Second)

			// The bound-table form, with the tags named in the opposite order to the super table: the create
			// request has to carry them in the schema's order, which is what the read-back can prove.
			st, err := c.PrepareInsert("insert into ? using meters (group_id, location) tags (?, 'SF')" +
				" (ts, current) values (?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			for i, group := range []int64{7, 8} {
				if err := st.Bind(Binding{
					Table: fmt.Sprintf("d%d", i+1),
					Tags:  []any{group},
					Rows:  [][]any{{base, 1.5 + float64(i)}},
				}); err != nil {
					t.Fatalf("Bind: %v", err)
				}
			}
			if n, err := st.Exec(ctx); err != nil || n != 2 {
				t.Fatalf("Exec = %d, %v", n, err)
			}

			// A positional tag list, and a phase the statement omits, which leaves the column out of the
			// frame rather than writing an empty string.
			pos, err := c.PrepareInsert("insert into d3 using meters tags ('Boston', 3) (ts, current)" +
				" values (?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := pos.Bind(Binding{Rows: [][]any{{base.Add(time.Second), 3.5}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if n, err := pos.Exec(ctx); err != nil || n != 1 {
				t.Fatalf("Exec = %d, %v", n, err)
			}

			// The tbname form: the child comes from the data, and a statement with no TAGS clause creates it
			// with every tag absent.
			tb, err := c.PrepareInsert("insert into meters (phase, tbname, ts, current)" +
				" values ('x', 'd4', ?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := tb.Bind(Binding{Rows: [][]any{{base.Add(2 * time.Second), 4.5}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if n, err := tb.Exec(ctx); err != nil || n != 1 {
				t.Fatalf("Exec = %d, %v", n, err)
			}

			type tags struct {
				location any
				group    any
				phase    any
			}
			got := map[string]tags{}
			scan(t, c, "select tbname, location, group_id, phase from "+db+".meters order by tbname",
				func(_ int, r *Rows) {
					name, err := r.Str(0)
					if err != nil {
						t.Fatalf("tbname: %v", err)
					}
					row := tags{location: noteOf(r, 1), phase: noteOf(r, 3)}
					if !r.IsNull(2) {
						n, err := r.Int(2)
						if err != nil {
							t.Fatalf("group_id: %v", err)
						}
						row.group = n
					}
					got[name] = row
				})
			want := map[string]tags{
				"d1": {"SF", int64(7), nil},
				"d2": {"SF", int64(8), nil},
				"d3": {"Boston", int64(3), nil},
				"d4": {nil, nil, "x"},
			}
			for name, w := range want {
				g, ok := got[name]
				if !ok {
					t.Errorf("the insert did not create %q, the stable holds %v", name, got)
					continue
				}
				if g.location != w.location || g.group != w.group {
					t.Errorf("%s: tags = (%#v, %#v), want (%#v, %#v) -- a named tag list has to land in the"+
						" schema's order", name, g.location, g.group, w.location, w.group)
				}
				if g.phase != w.phase {
					t.Errorf("%s: phase = %#v, want %#v", name, g.phase, w.phase)
				}
			}
			if len(got) != len(want) {
				t.Errorf("the stable holds %d children, want %d: %v", len(got), len(want), got)
			}
		})
	}
}

func TestLiveNativeStmt2TimestampForms(t *testing.T) {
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
				mustExec(t, sql, "create table "+db+".t (ts timestamp, v int)")
				ctx := context.Background()

				// Each form the parser leaves as text or as ticks, in a database whose unit the driver has
				// to know before it can scale any of them. The sixth is the tick count of an instant an
				// hour ago, which is inside the retention window at every precision.
				recent := time.Now().Add(-time.Hour)
				steps := []string{
					"insert into t (ts, v) values (now, 1)",
					"insert into t (ts, v) values (now-1s, 2)",
					"insert into t (ts, v) values (today, 3)",
					"insert into t (ts, v) values ('2020-01-02 03:04:05.678+08:00', 4)",
					"insert into t (ts, v) values ('2020-01-02T03:04:05.678Z', 5)",
					fmt.Sprintf("insert into t (ts, v) values (%d, 6)", ticksOf(recent, tc.p)),
				}
				before := time.Now()
				for _, q := range steps {
					st, err := c.PrepareInsert(q)
					if err != nil {
						t.Fatalf("%s: PrepareInsert(%q): %v", tc.p, q, err)
					}
					if err := st.Bind(Binding{Rows: [][]any{{}}}); err != nil {
						t.Fatalf("%s: Bind(%q): %v", tc.p, q, err)
					}
					if n, err := st.Exec(ctx); err != nil || n != 1 {
						t.Fatalf("%s: Exec(%q) = %d, %v", tc.p, q, n, err)
					}
				}

				got := map[int64]time.Time{}
				scan(t, c, "select ts, v from "+db+".t", func(_ int, r *Rows) {
					if p := r.Precision(); p != tc.p {
						t.Errorf("%s: the result says precision %s", tc.p, p)
					}
					ts, err := r.Time(0)
					if err != nil {
						t.Fatalf("%s: ts: %v", tc.p, err)
					}
					v, err := r.Int(1)
					if err != nil {
						t.Fatalf("%s: v: %v", tc.p, err)
					}
					got[v] = ts
				})
				if len(got) != len(steps) {
					t.Errorf("%s: the table holds %d rows, want %d -- a timestamp the driver scaled wrong"+
						" collides with another key", tc.p, len(got), len(steps))
				}

				if tz := got[4]; !tz.Equal(time.Date(2020, 1, 2, 3, 4, 5, 678_000_000,
					time.FixedZone("", 8*3600))) {
					t.Errorf("%s: +08:00 landed as %s, want 03:04:05.678 east of Greenwich",
						tc.p, tz.UTC().Format(time.RFC3339Nano))
				}
				if z := got[5]; !z.Equal(time.Date(2020, 1, 2, 3, 4, 5, 678_000_000, time.UTC)) {
					t.Errorf("%s: Z landed as %s, want the UTC reading", tc.p, z.UTC().Format(time.RFC3339Nano))
				}
				if ticks := ticksOf(got[6], tc.p); ticks != ticksOf(recent, tc.p) {
					t.Errorf("%s: the ticks %d came back as %d (%s)", tc.p, ticksOf(recent, tc.p),
						ticks, got[6].UTC().Format(time.RFC3339Nano))
				}

				// A bare integer is read as ticks in the database's own unit, so the same digits name a
				// different instant per setting. At microseconds and nanoseconds those digits are 1970,
				// which the vnode refuses as outside the retention window -- and a refusal is the evidence
				// that the driver sent the number through rather than scaling it to milliseconds.
				digits := "insert into t (ts, v) values (1700000000000, 7)"
				st, err := c.PrepareInsert(digits)
				if err != nil {
					t.Fatalf("%s: PrepareInsert: %v", tc.p, err)
				}
				if err := st.Bind(Binding{Rows: [][]any{{}}}); err != nil {
					t.Fatalf("%s: Bind: %v", tc.p, err)
				}
				_, err = st.Exec(ctx)
				if tc.p == types.Milli {
					if err != nil {
						t.Fatalf("ms: the 2023 ticks were refused: %v", err)
					}
					var ticks int64
					scan(t, c, "select ts from "+db+".t where v = 7", func(_ int, r *Rows) {
						ts, err := r.Time(0)
						if err != nil {
							t.Fatalf("ts: %v", err)
						}
						ticks = ticksOf(ts, tc.p)
					})
					if ticks != 1700000000000 {
						t.Errorf("ms: 1700000000000 landed as %d ticks", ticks)
					}
				} else if err == nil {
					t.Errorf("%s: the digits landed, so the driver scaled them instead of passing them"+
						" through as ticks of the column's unit", tc.p)
				} else {
					t.Logf("%s: 1700000000000 refused as %q", tc.p, err)
				}
				if h, mi, se := got[3].Clock(); h != 0 || mi != 0 || se != 0 {
					t.Errorf("%s: today landed at %s, want local midnight", tc.p, got[3].Format(time.RFC3339Nano))
				}
				if !sameDay(got[3], before) {
					t.Errorf("%s: today landed on %s, which is not the day of the write at %s",
						tc.p, got[3].Format("2006-01-02"), before.Format("2006-01-02"))
				}
				if span := got[1].Sub(got[2]); span < 900*time.Millisecond || span > 1100*time.Millisecond {
					t.Errorf("%s: now is %v after now-1s, want a second", tc.p, span)
				}

				// The refusals, which the driver answers without a round trip and the server would too: a
				// calendar span is not a fixed number of ticks, and a day the calendar does not have is not
				// a date.
				for _, q := range []string{
					"insert into t (ts, v) values (now-1n, 7)",
					"insert into t (ts, v) values (now-1y, 7)",
					"insert into t (ts, v) values ('2021-02-30', 7)",
					"insert into t (ts, v) values ('Tuesday', 7)",
				} {
					st, err := c.PrepareInsert(q)
					if err != nil {
						t.Fatalf("%s: PrepareInsert(%q): %v", tc.p, q, err)
					}
					if err := st.Bind(Binding{Rows: [][]any{{}}}); err != nil {
						t.Fatalf("%s: Bind(%q): %v", tc.p, q, err)
					}
					if _, err := st.Exec(ctx); !errors.Is(err, ErrValue) {
						t.Errorf("%s: Exec(%q) = %v, want a value error", tc.p, q, err)
					}
				}
				// The count is also the proof that the four refusals below left nothing behind: only the
				// six forms, plus the 2023 ticks that milliseconds alone can hold, are in the table.
				want := int64(len(steps))
				if tc.p == types.Milli {
					want++
				}
				if n := countRows(t, c, db+".t"); n != want {
					t.Errorf("%s: the table holds %d rows, want %d", tc.p, n, want)
				}
			}
		})
	}
}

func TestLiveNativeStmt2ReportsTheServerAndTheSchema(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "")
			mustExec(t, sql, fmt.Sprintf("create table %s.small (ts timestamp, t tinyint unsigned, s varchar(4))", db))
			ctx := context.Background()

			// Values the column cannot hold are refused on the way to the frame, in the same words the
			// server would have used, and nothing is written.
			for _, tc := range []struct {
				sql  string
				vals []any
				want error
			}{
				{"insert into small (ts, t) values (?, ?)", []any{time.Now(), int64(300)}, ErrRange},
				{"insert into small (ts, t) values (?, ?)", []any{time.Now(), int64(-1)}, ErrRange},
				{"insert into small (ts, s) values (?, ?)", []any{time.Now(), "too long"}, ErrTooLong},
			} {
				st, err := c.PrepareInsert(tc.sql)
				if err != nil {
					t.Fatalf("PrepareInsert(%q): %v", tc.sql, err)
				}
				if err := st.Bind(Binding{Rows: [][]any{tc.vals}}); err != nil {
					t.Fatalf("Bind: %v", err)
				}
				if _, err := st.Exec(ctx); !errors.Is(err, tc.want) {
					t.Errorf("Exec(%q, %v) = %v, want %v", tc.sql, tc.vals[1], err, tc.want)
				} else {
					t.Logf("%s: the driver refused %v with %q", ep.Name, tc.vals[1], err)
				}
			}
			// The same statements bound with values the column holds land, which is the proof that a refusal
			// was about the value rather than about the route.
			ok, err := c.PrepareInsert("insert into small (ts, t, s) values (?, ?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := ok.Bind(Binding{Rows: [][]any{{time.Now().Add(-time.Hour), uint8(200), "ab"}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if n, err := ok.Exec(ctx); err != nil || n != 1 {
				t.Fatalf("Exec = %d, %v", n, err)
			}
			scan(t, c, "select t, s from "+db+".small", func(_ int, r *Rows) {
				n, err := r.Int(0)
				if err != nil || n != 200 {
					t.Errorf("tinyint unsigned = %d (%v), want 200", n, err)
				}
				if s, err := r.Str(1); err != nil || s != "ab" {
					t.Errorf("varchar(4) = %q (%v), want ab", s, err)
				}
			})

			if n := countRows(t, c, db+".small"); n != 1 {
				t.Errorf("the table holds %d rows, want only the accepted write", n)
			}

			// A column the table has not got is the driver's own refusal.
			st, err := c.PrepareInsert("insert into small (ts, nope) values (now, 1)")
			if err == nil {
				if err := st.Bind(Binding{Rows: [][]any{{}}}); err != nil {
					t.Fatalf("Bind: %v", err)
				}
				if _, err := st.Exec(ctx); !errors.Is(err, ErrColumn) {
					t.Errorf("Exec with an unknown column = %v, want ErrColumn", err)
				}
			}

			// A table that does not exist, with nothing to create it from, is the server's answer rather
			// than the driver's, and the code is one the table of codes names.
			missing, err := c.PrepareInsert("insert into no_such_table (ts) values (now)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := missing.Bind(Binding{Rows: [][]any{{}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if _, err := missing.Exec(ctx); err == nil {
				t.Error("a write to a table that does not exist succeeded")
			} else {
				t.Logf("%s: the server refused as %v", ep.Name, err)
			}

			// A close statement releases its bindings and refuses to be used again.
			if err := st.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
			if _, err := st.Exec(ctx); !errors.Is(err, ErrClosed) {
				t.Errorf("Exec after Close = %v, want ErrClosed", err)
			}
		})
	}
}

// ---- helpers ----

// numOf reads an integer column, giving nil for a NULL so a table of expectations can hold both.
func numOf(r *Rows, i int) any {
	if r.IsNull(i) {
		return nil
	}
	n, err := r.Int(i)
	if err != nil {
		return fmt.Sprintf("<error: %v>", err)
	}
	return n
}

// noteOf reads a text column, giving nil for a NULL so a table of expectations can hold both.
func noteOf(r *Rows, i int) any {
	if r.IsNull(i) {
		return nil
	}
	s, err := r.Str(i)
	if err != nil {
		return fmt.Sprintf("<error: %v>", err)
	}
	return s
}

func countRows(t *testing.T, c *Client, from string) int64 {
	t.Helper()
	var n int64
	scan(t, c, "select count(*) from "+from, func(_ int, r *Rows) {
		v, err := r.Int(0)
		if err != nil {
			t.Fatalf("count: %v", err)
		}
		n = v
	})
	return n
}

func sameDay(a, b time.Time) bool {
	ay, am, ad := a.In(time.Local).Date()
	by, bm, bd := b.In(time.Local).Date()
	return ay == by && am == bm && ad == bd
}

func TestLiveNativeStmt2RowFormats(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "vgroups 1")
			mustExec(t, sql, fmt.Sprintf("create stable %s.row_samples (ts timestamp, val int, note nchar(32), spare bigint) tags (site int)", db))
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			base := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
			for _, opts := range []Stmt2Options{{BindRowFormat: true}, {Interlace: true}} {
				stmt, err := c.PrepareInsertWithOptions("insert into ? using row_samples tags (?) (ts, val, note) values (?, ?, ?)", opts)
				if err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 4; i++ {
					err := stmt.Bind(Binding{
						Table: fmt.Sprintf("row_child_%t_%d", opts.Interlace, i),
						Tags:  []any{i},
						Rows: [][]any{
							{base.Add(time.Millisecond), int64(21), "你好"},
							{base, nil, ""},
							{base.Add(2 * time.Millisecond), None, nil},
						},
					})
					if err != nil {
						t.Fatal(err)
					}
				}
				if got, err := stmt.Exec(ctx); err != nil || got != 12 {
					t.Fatalf("mode %+v: affected %d, error %v", opts, got, err)
				}
				if err := stmt.Close(); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < 4; i++ {
					count := 0
					scan(t, c, fmt.Sprintf("select val, note, spare, site from %s.row_child_%t_%d order by ts", db, opts.Interlace, i), func(row int, r *Rows) {
						count++
						want := [][]any{{nil, "", nil, int32(i)}, {int32(21), "你好", nil, int32(i)}, {nil, nil, nil, int32(i)}}
						got, err := r.Values()
						if row >= len(want) || err != nil || !reflect.DeepEqual(got, want[row]) {
							t.Errorf("mode %+v child %d row %d: got %#v, error %v", opts, i, row, got, err)
						}
					})
					if count != 3 {
						t.Errorf("mode %+v child %d: read %d rows, want 3", opts, i, count)
					}
				}
			}
		})
	}
}

func TestLiveNativeStmt2InterlaceThroughput(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "vgroups 3")
			mustExec(t, sql, fmt.Sprintf("create stable %s.bulk_samples (ts timestamp, val int, note varchar(32)) tags (site int)", db))
			const tables, perTable = 20, 500
			base := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
			for _, interlace := range []bool{false, true} {
				stmt, err := c.PrepareInsertWithOptions("insert into ? using bulk_samples tags (?) values (?, ?, ?)", Stmt2Options{
					Interlace: interlace, BindRowFormat: true,
				})
				if err != nil {
					t.Fatal(err)
				}
				bindings := make([]Binding, tables)
				for i := range bindings {
					binding := Binding{Table: fmt.Sprintf("bulk_%t_%d", interlace, i), Tags: []any{i}, Rows: make([][]any, perTable)}
					for r := range binding.Rows {
						binding.Rows[r] = []any{base.Add(time.Duration(r) * time.Millisecond), r, "row"}
					}
					bindings[i] = binding
				}
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				start := time.Now()
				if err := stmt.BindBatch(bindings...); err != nil {
					cancel()
					t.Fatal(err)
				}
				count, err := stmt.Exec(ctx)
				cancel()
				if err != nil || count != tables*perTable {
					t.Fatalf("interlace=%t affected %d: %v", interlace, count, err)
				}
				t.Logf("interlace=%t %d rows in %s (%.0f rows/s)", interlace, count, time.Since(start), float64(count)/time.Since(start).Seconds())
				for _, binding := range bindings {
					scan(t, c, fmt.Sprintf("select count(*) from %s.%s", db, binding.Table), func(_ int, r *Rows) {
						if got, err := r.Int(0); err != nil || got != perTable {
							t.Errorf("%s: count = %d, %v", binding.Table, got, err)
						}
					})
				}
				if err := stmt.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
