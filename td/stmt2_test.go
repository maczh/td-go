package td

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// The prepared path against the same fake taosd as the write tests, reading back the submit bytes rather
// than only the accepted count. What a template is worth is that `values (now, '8')` and Row{ticks, 8}
// produce the *same* frame, and only the encoded columns can say so.
//
// Each literal rule pinned here was measured against a live server first; stmt2_live_test.go is where the
// real servers re-check the whole chain, including the parts the fake answers from a catalog rather than a
// vnode.

// submitTables decodes every table entry across every submit the fake received, in the order they arrived.
// The single-table helper cannot be used for a tbname statement, which writes several children at once.
func submitTables(t *testing.T, e *nativeEnv) []proto.TableData {
	t.Helper()
	reqs := e.s.RequestsOfType(msgtype.VndSubmit)
	if len(reqs) == 0 {
		t.Fatal("no submit reached the fake")
	}
	var out []proto.TableData
	for _, r := range reqs {
		frame, err := proto.DecodeSubmit(r.Body)
		if err != nil {
			t.Fatalf("decoding the submit the driver sent: %v", err)
		}
		out = append(out, frame.Tables...)
	}
	return out
}

func float64At(b []byte) float64 { return math.Float64frombits(binary.LittleEndian.Uint64(b)) }

func TestStmt2PrepareIsLocal(t *testing.T) {
	st, err := (&Client{}).PrepareInsert("insert into db1.t (ts, count, v) values (now, ?, ?)")
	if err != nil {
		t.Fatalf("PrepareInsert: %v", err)
	}
	if got := st.Columns(); len(got) != 3 || got[1] != "count" {
		t.Errorf("Columns = %v, want the list as written", got)
	}
	if st.Stable() != "" {
		t.Errorf("Stable = %q, want empty", st.Stable())
	}
	if st.NumParams() != 2 {
		t.Errorf("NumParams = %d, want 2", st.NumParams())
	}
	if err := st.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Errorf("a second Close = %v, want nil", err)
	}
	if _, err := st.Exec(nil); err != nil {
		// Exec reaches for the native route before it touches a connection, so a client without one says
		// so rather than panicking on the nil context.
		t.Logf("Exec on a client with no native route: %v", err)
	}
}

func TestStmt2PrepareRefusesWhatTheServerRefuses(t *testing.T) {
	// The codes are the parser's, and internal/par's own tests plus td/grammar_live_test.go hold them
	// against both generations. What this case adds is that PrepareInsert passes them through unwrapped,
	// so a caller sees the same errors as the C's taos_stmt2_prepare.
	for _, tc := range []struct {
		sql  string
		want error
	}{
		{"select * from t", errs.TscSqlSyntaxError},
		{"insert into t (ts, v) values (now, default)", errs.TscSqlSyntaxError},
		{"insert into t (ts, ts) values (now, now)", errs.ParDuplicatedColumn},
		{"insert into t (ts, v) values (now, 1) (now, 2, 3)", errs.ParInvalidColumnsNum},
		{"insert into 设备 (ts) values (now)", errs.TscSqlSyntaxError},
	} {
		if _, err := (&Client{}).PrepareInsert(tc.sql); !errors.Is(err, tc.want) {
			t.Errorf("PrepareInsert(%q) = %v, want %v", tc.sql, err, tc.want)
		}
	}
}

func TestStmt2BindChecksCounts(t *testing.T) {
	t.Run("table placeholder", func(t *testing.T) {
		st, err := (&Client{}).PrepareInsert("insert into ? (ts, v) values (?, ?)")
		if err != nil {
			t.Fatalf("PrepareInsert: %v", err)
		}
		if err := st.Bind(Binding{Rows: [][]any{{1, 2}}}); !errors.Is(err, ErrColumn) {
			t.Errorf("Bind without a table = %v, want ErrColumn", err)
		}
		if err := st.Bind(Binding{Table: "t", Rows: [][]any{{1}}}); !errors.Is(err, errs.ParInvalidColumnsNum) {
			t.Errorf("Bind with one value for two placeholders = %v, want a column-count error", err)
		}
		if err := st.Bind(Binding{Table: "t"}); !errors.Is(err, ErrRowLength) {
			t.Errorf("Bind with no rows = %v, want ErrRowLength", err)
		}
	})
	t.Run("named table", func(t *testing.T) {
		st, err := (&Client{}).PrepareInsert("insert into t (ts, v) values (now, ?)")
		if err != nil {
			t.Fatalf("PrepareInsert: %v", err)
		}
		if err := st.Bind(Binding{Table: "other", Rows: [][]any{{1}}}); !errors.Is(err, ErrColumn) {
			t.Errorf("Bind with a table the template already names = %v, want ErrColumn", err)
		}
		if err := st.Bind(Binding{Rows: [][]any{{1, 2}}}); !errors.Is(err, errs.ParInvalidColumnsNum) {
			t.Errorf("Bind with two values for one placeholder = %v, want a column-count error", err)
		}
	})
	t.Run("tags", func(t *testing.T) {
		st, err := (&Client{}).PrepareInsert("insert into ? using st tags (?, ?) (ts) values (?)")
		if err != nil {
			t.Fatalf("PrepareInsert: %v", err)
		}
		if err := st.Bind(Binding{Table: "c", Tags: []any{1}, Rows: [][]any{{1}}}); !errors.Is(err, errs.ParInvalidColumnsNum) {
			t.Errorf("Bind with one tag for two placeholders = %v, want a column-count error", err)
		}
		if err := st.Bind(Binding{Table: "c", Tags: []any{1, 2}, Rows: [][]any{{1}}}); err != nil {
			t.Errorf("Bind: %v", err)
		}
	})
	t.Run("after close", func(t *testing.T) {
		st, err := (&Client{}).PrepareInsert("insert into t (ts) values (?)")
		if err != nil {
			t.Fatalf("PrepareInsert: %v", err)
		}
		if err := st.Bind(Binding{Rows: [][]any{{1}}}); err != nil {
			t.Fatalf("Bind: %v", err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := st.Bind(Binding{Rows: [][]any{{1}}}); !errors.Is(err, ErrClosed) {
			t.Errorf("Bind after Close = %v, want ErrClosed", err)
		}
		if _, err := st.Exec(nil); !errors.Is(err, ErrClosed) {
			t.Errorf("Exec after Close = %v, want ErrClosed", err)
		}
	})
}

// TestStmt2LiteralsMatchTheEncoder is the frame a statement carrying every literal kind produces, read back
// against the table's own metadata.
func TestStmt2LiteralsMatchTheEncoder(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, wideDB)
			prec := e.db.Meta("wide").Precision
			st, err := e.c.PrepareInsert("insert into wr.wide (ts, b, i, bi, ut, d, v, n, sm)" +
				" values (now, TRUE, 42, 0xff, 0b101, 1.5, 'x''y', '中', -3)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			// One empty row set: the statement carries no placeholders, and binding it once is what says
			// to write it once.
			if err := st.Bind(Binding{Rows: [][]any{{}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			before := time.Now().Add(-time.Second)
			got, err := st.Exec(e.ctx)
			after := time.Now().Add(time.Second)
			if err != nil {
				t.Fatalf("Exec: %v", err)
			}
			if got != 1 {
				t.Errorf("Exec = %d rows, want 1", got)
			}
			if n := e.db.Rows("wide"); n != 1 {
				t.Errorf("the fake accepted %d rows, want 1", n)
			}

			tb := e.submit(t)
			if len(tb.Columns) != len(wideCols) {
				t.Fatalf("the frame has %d columns, want the %d the statement names", len(tb.Columns), len(wideCols))
			}
			// now is evaluated when the rows are built, in the unit the database was created with.
			if low, high := ticksOf(before, prec), ticksOf(after, prec); !inRange(int64Column(column(t, tb, 1))[0], low, high) {
				t.Errorf("now = %d ticks, outside [%d, %d]", int64Column(column(t, tb, 1))[0], low, high)
			}
			if b := column(t, tb, 2).Cells[0].Val; len(b) != 1 || b[0] != 1 {
				t.Errorf("TRUE arrived as % x, want 01", b)
			}
			if i := int32Column(column(t, tb, 3))[0]; i != 42 {
				t.Errorf("INT 42 arrived as %d", i)
			}
			if bi := int64Column(column(t, tb, 4))[0]; bi != 255 {
				t.Errorf("0xff arrived as %d, want 255 -- the base has to survive the scanner", bi)
			}
			if ut := column(t, tb, 5).Cells[0].Val; len(ut) != 1 || ut[0] != 5 {
				t.Errorf("0b101 arrived as % x, want 05", ut)
			}
			if d := float64At(column(t, tb, 6).Cells[0].Val); d != 1.5 {
				t.Errorf("DOUBLE 1.5 arrived as %v", d)
			}
			if v := stringColumn(column(t, tb, 7))[0]; v != "x'y" {
				t.Errorf("VARCHAR 'x''y' arrived as %q, want the doubled delimiter collapsed", v)
			}
			if n := column(t, tb, 8).Cells[0].Val; len(n) != 4 || binary.LittleEndian.Uint32(n) != 0x4e2d {
				t.Errorf("NCHAR 中 arrived as % x, want 2d4e0000", n)
			}
			if sm := int16(binary.LittleEndian.Uint16(column(t, tb, 9).Cells[0].Val)); sm != -3 {
				t.Errorf("SMALLINT -3 arrived as %d", sm)
			}

			// The two directions both servers allow, each measured live first: a number written into a
			// string column keeps its letters, and text written into a number column converts.
			st2, err := e.c.PrepareInsert("insert into wr.wide (ts, v, i, sm)" +
				" values ('2020-01-02 03:04:05.678+08:00', 8, '9', '7')")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := st2.Bind(Binding{Rows: [][]any{{}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if _, err := st2.Exec(e.ctx); err != nil {
				t.Fatalf("Exec: %v", err)
			}
			tb = e.submit(t)
			instant := time.Date(2020, 1, 2, 3, 4, 5, 678_000_000, time.FixedZone("", 8*3600))
			// The offset says east of Greenwich, so the stored instant is eight hours before the same
			// reading taken as UTC -- the sign a driver that copied Go's zone syntax would get backwards.
			if got := int64Column(column(t, tb, 1))[0]; got != ticksOf(instant, prec) {
				t.Errorf("the timestamp = %d ticks, want %d", got, ticksOf(instant, prec))
			}
			if v := stringColumn(column(t, tb, 7))[0]; v != "8" {
				t.Errorf("the number 8 in a VARCHAR arrived as %q, want the text as written", v)
			}
			if i := int32Column(column(t, tb, 3))[0]; i != 9 {
				t.Errorf("the text '9' in an INT arrived as %d, want 9", i)
			}
			if sm := int16(binary.LittleEndian.Uint16(column(t, tb, 9).Cells[0].Val)); sm != 7 {
				t.Errorf("the text '7' in a SMALLINT arrived as %d, want 7", sm)
			}
		})
	}
}

func TestStmt2BoundValuesReachTheSameEncoder(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, wideDB)
			st, err := e.c.PrepareInsert("insert into wr.wide (ts, i, v) values (?, ?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := st.Bind(Binding{Rows: [][]any{
				{time.Unix(1700000000, 0), int64(7), "hi"},
				{int64(1700000001000), nil, None},
			}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if got, err := st.Exec(e.ctx); err != nil || got != 2 {
				t.Fatalf("Exec = %d, %v", got, err)
			}
			tb := e.submit(t)
			// A frame built from a template carries the columns the statement names and no others, which is
			// what leaves a server default in place for the rest.
			if len(tb.Columns) != 3 {
				t.Fatalf("the frame has %d columns, want the 3 the statement names", len(tb.Columns))
			}
			if ticks := int64Column(column(t, tb, 1)); ticks[0] != 1700000000000 || ticks[1] != 1700000001000 {
				t.Errorf("timestamps = %v, want a time.Time and raw ticks to mean the same thing", ticks)
			}
			// Read the cells directly rather than through int32Column, which assumes every row has bytes.
			c3 := column(t, tb, 3)
			if kind := c3.Cells[1].Kind; kind != proto.CellNull {
				t.Errorf("a nil INT arrived as %v, want CellNull", kind)
			}
			if i := int32(binary.LittleEndian.Uint32(c3.Cells[0].Val)); i != 7 {
				t.Errorf("INT = %d, want 7", i)
			}
			if kind := column(t, tb, 7).Cells[1].Kind; kind != proto.CellNone {
				t.Errorf("None arrived as %v, want CellNone -- an omission, not a NULL", kind)
			}
			if v := stringColumn(column(t, tb, 7))[0]; v != "hi" {
				t.Errorf("VARCHAR = %q, want hi", v)
			}
		})
	}
}

func TestStmt2TableIsABoundName(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, pairsDB)
			// `insert into ?` carries no database of its own, so the session's is what the table is
			// looked up in -- Config.DB or a USE, which a native-only client gets here by assignment.
			e.c.db = "wr"
			st, err := e.c.PrepareInsert("insert into ? (ts, a, b) values (?, ?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := st.Bind(Binding{Table: "pairs", Rows: [][]any{{int64(1700000000000), 2, "x"}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if got, err := st.Exec(e.ctx); err != nil || got != 1 {
				t.Fatalf("Exec = %d, %v", got, err)
			}
			if n := e.db.Rows("pairs"); n != 1 {
				t.Errorf("the fake accepted %d rows into the bound table, want 1", n)
			}
			if tb := e.submit(t); tb.UID != e.db.Meta("pairs").TUID {
				t.Errorf("the frame carries uid %d, want the bound table's %d", tb.UID, e.db.Meta("pairs").TUID)
			}
		})
	}
}

// TestStmt2TbnameWritesEachChild is the reason a prepared insert may name a super table: the child comes from
// the data, so one bound row set lands in several tables, and a submit entry carries one table each.
func TestStmt2TbnameWritesEachChild(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, metersDB)
			st, err := e.c.PrepareInsert("insert into wr.meters (tbname, ts, current, phase)" +
				" values ('d1', ?, 1.5, 'a'), ('d2', ?, 2.5, 'b')")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := st.Bind(Binding{Rows: [][]any{{int64(1700000000000), int64(1700000001000)}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			got, err := st.Exec(e.ctx)
			if err != nil {
				t.Fatalf("Exec: %v", err)
			}
			if got != 2 {
				t.Errorf("Exec = %d rows, want 2", got)
			}
			for _, name := range []string{"d1", "d2"} {
				if n := e.db.Rows(name); n != 1 {
					t.Errorf("%s took %d rows, want 1", name, n)
				}
			}
			tbs := submitTables(t, e)
			if len(tbs) != 2 {
				t.Fatalf("the submit carried %d tables, want one per child", len(tbs))
			}
			// An auto-create frame carries uid 0, so the two entries are told apart by the value they
			// wrote rather than by the table they name.
			seen := map[float32]bool{}
			for i := range tbs {
				if tbs[i].AutoCreate == nil {
					t.Errorf("child %d carried no create request, though neither table existed", i)
					continue
				}
				if tbs[i].AutoCreate.STBName != "meters" {
					t.Errorf("child %d was created under %q, want meters", i, tbs[i].AutoCreate.STBName)
				}
				// No tag was written, so none is in the request: a child created by an insert has NULL tags.
				if n := len(tbs[i].AutoCreate.TagNames); n != 0 {
					t.Errorf("child %d carries %d tag names, want none", i, n)
				}
				if len(tbs[i].Columns) != 3 {
					t.Errorf("child %d has %d columns, want the 3 after tbname leaves the list", i, len(tbs[i].Columns))
				}
				cur := math.Float32frombits(binary.LittleEndian.Uint32(column(t, &tbs[i], 2).Cells[0].Val))
				seen[cur] = true
			}
			if !seen[1.5] || !seen[2.5] {
				t.Errorf("the children took currents %v, want 1.5 and 2.5", seen)
			}
		})
	}
}

func TestStmt2UsingPlacesTagsInTheSchemaOrder(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, metersDB)
			// The statement lists its tags in the opposite order to the super table, which is the whole point
			// of a named list: the create request has to carry them in the schema's order, not the text's.
			st, err := e.c.PrepareInsert("insert into wr.d7 using wr.meters (group_id, location)" +
				" tags (?, 'SF') (ts, current) values (?, ?)")
			if err != nil {
				t.Fatalf("PrepareInsert: %v", err)
			}
			if err := st.Bind(Binding{Tags: []any{7}, Rows: [][]any{{int64(1700000000000), 12.5}}}); err != nil {
				t.Fatalf("Bind: %v", err)
			}
			if got, err := st.Exec(e.ctx); err != nil || got != 1 {
				t.Fatalf("Exec = %d, %v", got, err)
			}
			tb := e.submit(t)
			if tb.AutoCreate == nil {
				t.Fatal("the write to a new child carried no create request")
			}
			if tb.AutoCreate.STBName != "meters" {
				t.Errorf("the create names stable %q, want meters", tb.AutoCreate.STBName)
			}
			names := tb.AutoCreate.TagNames
			if len(names) != 2 || names[0] != "location" || names[1] != "group_id" {
				t.Errorf("TagNames = %v, want the stable's own order", names)
			}
			if tb.AutoCreate.TagNum != uint8(len(stableTags)) {
				t.Errorf("TagNum = %d, want the stable's %d", tb.AutoCreate.TagNum, len(stableTags))
			}
			// struct STag is flags(int8) len(int16) nTag(int16) ver(int32), so the entry count sits at 3.
			if n := int(binary.LittleEndian.Uint16(tb.AutoCreate.Tags[3:5])); n != len(names) {
				t.Errorf("the blob counts %d entries for %d names", n, len(names))
			}
			if e.db.Meta("d7") == nil {
				t.Fatal("the fake did not create the child the statement asked for")
			}
			if n := e.db.Rows("d7"); n != 1 {
				t.Errorf("the child took %d rows, want 1", n)
			}
		})
	}
}

// TestBindTagsOrdersTheValues is the placement rule itself, without a connection: a positional list fills the
// schema's slots in order, a named list fills them where the names point.
func TestBindTagsOrdersTheValues(t *testing.T) {
	stb := &proto.TableMeta{Precision: types.Milli, Tags: []proto.Schema{
		{Type: types.VarChar, Bytes: 32, Name: "location", CID: 4},
		{Type: types.Int, Bytes: 4, Name: "group_id", CID: 5},
	}}
	cases := []struct {
		name string
		sql  string
		vals []any
		want []any
		bad  bool
	}{
		{"positional", "insert into c using st tags ('SF', 7) (ts) values (now)", nil,
			[]any{"SF", int64(7)}, false},
		{"reversed names", "insert into c using st (group_id, location) tags (7, 'SF') (ts) values (now)", nil,
			[]any{"SF", int64(7)}, false},
		{"partial", "insert into c using st (location) tags ('SF') (ts) values (now)", nil,
			[]any{"SF", nil}, false},
		// Positional means the stable's order, so the placeholder is location and the text is group_id --
		// which as a number column only works the other way round.
		{"bound", "insert into c using st tags ('SF', ?) (ts) values (now)", []any{9},
			[]any{"SF", 9}, false},
		{"too many", "insert into c using st tags (1, 2, 3) (ts) values (now)", nil, nil, true},
		{"unknown name", "insert into c using st (nope) tags (1) (ts) values (now)", nil, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tpl, err := par.ParseInsert(tc.sql)
			if err != nil {
				t.Fatalf("ParseInsert: %v", err)
			}
			got, err := bindTags(stb, tpl, tc.vals)
			if tc.bad {
				if err == nil {
					t.Fatalf("bindTags = %v, want a refusal", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("bindTags: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("bindTags = %v, want %v", got, tc.want)
			}
			for i := range got {
				if !sameValue(got[i], tc.want[i]) {
					t.Errorf("tag %d = %#v, want %#v", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestStmt2ExecRefusesBeforeWriting(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, wideDB)
			cases := []struct {
				name string
				sql  string
				vals []any
				want error
			}{
				{"unknown column", "insert into wr.wide (ts, nope) values (?, ?)", []any{int64(1), 2}, ErrColumn},
				{"width without a list", "insert into wr.wide values (?, ?)", []any{int64(1), 2},
					errs.ParInvalidColumnsNum},
				{"duration into an int", "insert into wr.wide (ts, i) values (?, ?)", []any{int64(1), "1s"},
					ErrValue},
				{"text that is no time", "insert into wr.wide (ts, i) values (?, ?)", []any{"Tuesday", 2},
					ErrValue},
				{"now into an int", "insert into wr.wide (i, ts) values (now, 1)", nil, ErrValue},
				{"calendar offset", "insert into wr.wide (ts, i) values (now-1y, ?)", []any{1}, ErrValue},
			}
			for _, tc := range cases {
				st, err := e.c.PrepareInsert(tc.sql)
				if err != nil {
					t.Fatalf("PrepareInsert(%q): %v", tc.sql, err)
				}
				if tc.vals != nil {
					if err := st.Bind(Binding{Rows: [][]any{tc.vals}}); err != nil {
						t.Fatalf("Bind(%q): %v", tc.sql, err)
					}
				} else if err := st.Bind(Binding{Rows: [][]any{{}}}); err != nil {
					t.Fatalf("Bind(%q): %v", tc.sql, err)
				}
				if _, err := st.Exec(e.ctx); !errors.Is(err, tc.want) {
					t.Errorf("Exec(%q) = %v, want %v", tc.sql, err, tc.want)
				}
			}
			// None of them reached the wire: a template the driver cannot turn into a row is refused before
			// the frame is built, so a caller does not pay a round trip to learn the statement was wrong.
			if n := e.count(t, msgtype.VndSubmit); n != 0 {
				t.Errorf("%d submits reached the fake, want none", n)
			}
		})
	}
}

func TestLiteralReadsTextAgainstTheColumn(t *testing.T) {
	when := time.Date(2021, 3, 4, 5, 6, 7, 0, time.UTC)
	cases := []struct {
		name string
		f    par.Field
		typ  types.Type
		want any
		bad  bool
	}{
		{"int into varchar", par.Field{Kind: par.FieldInt, Text: "42"}, types.VarChar, "42", false},
		{"hex into nchar", par.Field{Kind: par.FieldInt, Text: "0xff"}, types.NChar, "0xff", false},
		{"float into json", par.Field{Kind: par.FieldFloat, Text: "1.5e3"}, types.JSON, "1.5e3", false},
		{"bool into varchar", par.Field{Kind: par.FieldBool, Text: "TRUE"}, types.VarChar, "TRUE", false},
		{"bool into bool", par.Field{Kind: par.FieldBool, Text: "TRUE"}, types.Bool, true, false},
		// A bool literal in a number column still reaches the encoder as a Go bool, which is where both
		// servers' "invalid int data" is produced -- TestStmt2ExecRefusesBeforeWriting covers that leg.
		{"bool into bigint", par.Field{Kind: par.FieldBool, Text: "false"}, types.BigInt, false, false},
		{"duration into varchar", par.Field{Kind: par.FieldDur, Text: "1s"}, types.VarChar, "1s", false},
		{"duration into int", par.Field{Kind: par.FieldDur, Text: "1s"}, types.Int, nil, true},
		{"text into int", par.Field{Kind: par.FieldStr, Text: "9", Quote: '\''}, types.Int, int64(9), false},
		{"hex text into bigint", par.Field{Kind: par.FieldStr, Text: "0x10", Quote: '\''}, types.BigInt, int64(16), false},
		{"fraction into double", par.Field{Kind: par.FieldStr, Text: "1.5", Quote: '\''}, types.Double, 1.5, false},
		{"true into bool", par.Field{Kind: par.FieldStr, Text: "True", Quote: '\''}, types.Bool, true, false},
		{"word into int", par.Field{Kind: par.FieldStr, Text: "x", Quote: '\''}, types.Int, nil, true},
		{"null", par.Field{Kind: par.FieldNull}, types.Int, nil, false},
		{"float into timestamp", par.Field{Kind: par.FieldFloat, Text: "1.5e3"}, types.Timestamp, nil, true},
		{"int into timestamp", par.Field{Kind: par.FieldInt, Text: "1700000000000"}, types.Timestamp,
			int64(1700000000000), false},
		{"iso into timestamp", par.Field{Kind: par.FieldStr, Text: "2021-03-04T05:06:07Z", Quote: '\''},
			types.Timestamp, when.UnixMilli(), false},
		{"now into int", par.Field{Kind: par.FieldNow}, types.Int, nil, true},
		{"today into timestamp", par.Field{Kind: par.FieldToday}, types.Timestamp,
			localMidnight(2021, 3, 4).UnixMilli(), false},
		{"text into null", par.Field{Kind: par.FieldStr, Text: "x", Quote: '\''}, types.Null, nil, true},
		{"escaped quote", par.Field{Kind: par.FieldStr, Text: `a\'b`, Quote: '\''}, types.VarChar, "a'b", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := proto.Schema{Type: tc.typ, Bytes: 64, Name: "c"}
			got, err := literal(tc.f, s, types.Milli, when)
			if tc.bad {
				if err == nil {
					t.Fatalf("literal(%+v) = %#v, want a refusal", tc.f, got)
				}
				if !errors.Is(err, ErrValue) && !errors.Is(err, ErrRange) {
					t.Errorf("literal error %v, want it to name a value problem", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("literal: %v", err)
			}
			if !sameValue(got, tc.want) {
				t.Errorf("literal = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestUnescapeStringMatchesTrimString(t *testing.T) {
	cases := []struct{ in, delim, want string }{
		{"plain", "'", "plain"},
		{"it''s", "'", "it's"},
		{`a"b`, "'", `a"b`},
		{`tab\there`, "'", "tab\there"},
		{`nl\nhere`, "'", "nl\nhere"},
		{`cr\rhere`, "'", "cr\rhere"},
		{`back\\slash`, "'", `back\slash`},
		{`q\'quote`, "'", "q'quote"},
		{`dq\"quote`, "'", `dq"quote`},
		{`pct\%like`, "'", `pct\%like`},
		{`wild\_here`, "'", `wild\_here`},
		{`hex\xyz`, "'", `hex\xyz`},
		{`nul\0byte`, "'", `nul0byte`},
		// A doubled delimiter only collapses when it is the delimiter that opened the literal, and the
		// backslash branch is not limited to single quotes (parUtil.c:558 reads src[k+1] whatever delim is).
		{`a''b`, "`", `a''b`},
		{`a\'b`, "`", "a'b"},
		{"a``b", "`", "a`b"},
	}
	for _, tc := range cases {
		if got := unescapeString(tc.in, tc.delim[0]); got != tc.want {
			t.Errorf("unescapeString(%q, %q) = %q, want %q", tc.in, tc.delim, got, tc.want)
		}
	}
}

func TestParseIntAutoKeepsTheScannersBase(t *testing.T) {
	cases := []struct {
		text string
		want int64
		bad  bool
	}{
		{"42", 42, false},
		{"-42", -42, false},
		{"+42", 42, false},
		{"064", 64, false}, // decimal, not octal: the scanner reads digits, and Go's base 0 would not
		{"0xff", 255, false},
		{"0b1011", 11, false},
		{"0XFF", 0, true}, // the token's `case '0'` takes the lower-case prefixes only
		{"0x", 0, true},
		{"", 0, true},
		{"9223372036854775808", 0, true},
	}
	for _, tc := range cases {
		got, err := parseIntAuto(tc.text)
		if tc.bad {
			if err == nil {
				t.Errorf("parseIntAuto(%q) = %d, want a refusal", tc.text, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("parseIntAuto(%q): %v", tc.text, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseIntAuto(%q) = %d, want %d", tc.text, got, tc.want)
		}
	}
}

func TestDurationTicksAndTheCalendarUnits(t *testing.T) {
	cases := []struct {
		text string
		prec types.Precision
		want int64
		bad  bool
	}{
		{"1a", types.Milli, 1, false},
		{"1s", types.Milli, 1e3, false},
		{"-1s", types.Milli, -1e3, false},
		{"+2d", types.Milli, 2 * 864e5, false},
		{"1m", types.Milli, 6e4, false},
		{"1h", types.Milli, 36e5, false},
		{"1d", types.Milli, 864e5, false},
		{"1w", types.Milli, 6048e5, false},
		{"1b", types.Nano, 1, false},
		{"1u", types.Micro, 1, false},
		{"1s", types.Nano, 1e9, false},
		{"1b", types.Milli, 0, false}, // a nanosecond is below the unit the table stores
		{"1y", types.Milli, 0, true},
		{"1q", types.Milli, 0, true},
		{"1n", types.Milli, 0, true},
		{"1x", types.Milli, 0, true},
		{"s", types.Milli, 0, true},
		{"", types.Milli, 0, true},
		{int64MaxText + "d", types.Milli, 0, true},
	}
	for _, tc := range cases {
		got, err := durationTicks(tc.text, tc.prec)
		if tc.bad {
			if err == nil {
				t.Errorf("durationTicks(%q) = %d, want a refusal -- a calendar span is no fixed number of ticks",
					tc.text, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("durationTicks(%q): %v", tc.text, err)
			continue
		}
		if got != tc.want {
			t.Errorf("durationTicks(%q, %s) = %d, want %d", tc.text, tc.prec, got, tc.want)
		}
	}
}

func TestTimestampTicksShapes(t *testing.T) {
	at := time.Date(2021, 3, 4, 5, 6, 7, 0, time.UTC)
	cases := []struct {
		text string
		prec types.Precision
		want int64
		bad  bool
	}{
		{"1700000000000", types.Milli, 1700000000000, false},
		{"-1", types.Milli, -1, false},
		{"now", types.Milli, at.UnixMilli(), false},
		{"2021-03-04T05:06:07Z", types.Milli, at.UnixMilli(), false},
		{"2021-03-04 05:06:07z", types.Milli, at.UnixMilli(), false},
		{"2021-03-04 05:06:07+08:00", types.Milli, at.Add(-8 * time.Hour).UnixMilli(), false},
		{"2021-03-04 05:06:07-0800", types.Milli, at.Add(8 * time.Hour).UnixMilli(), false},
		{"2021-03-04 05:06:07+14", types.Milli, at.Add(-14 * time.Hour).UnixMilli(), false},
		{"2021-03-04 05:06:07.123456789Z", types.Milli, at.Add(123456 * time.Microsecond).UnixMilli(), false},
		{"2021-03-04 05:06:07.123456789Z", types.Micro, at.UnixMicro() + 123456, false},
		{"2021-03-04 05:06:07.123456789Z", types.Nano, at.UnixNano() + 123456789, false},
		{"2021-03-04 05:06:07.5Z", types.Milli, at.Add(500 * time.Millisecond).UnixMilli(), false},
		{"2021-03-04 05:06:07.9999999Z", types.Milli, at.Add(999 * time.Millisecond).UnixMilli(), false},
		{"2021-03-04", types.Milli, localMidnight(2021, 3, 4).UnixMilli(), false},
		{"2021-13-04", types.Milli, 0, true},
		{"2021-02-30", types.Milli, 0, true},
		{"2021-03-04 25:00:00", types.Milli, 0, true},
		{"2021-03-04 05:06", types.Milli, 0, true},
		{"2021-03-04x", types.Milli, 0, true},
		{"21-03-04 05:06:07Z", types.Milli, 0, true},
		{"2021-03-04 05:06:07+14:30", types.Milli, 0, true},
		{"2021-03-04 05:06:07+15", types.Milli, 0, true},
		{"2021-03-04 05:06:07 CET", types.Milli, 0, true},
		{"2021-03-04 .5Z", types.Milli, 0, true},
		{"", types.Milli, 0, true},
		{"not a time", types.Milli, 0, true},
	}
	for _, tc := range cases {
		got, err := timestampTicks(tc.text, tc.prec, at)
		if tc.bad {
			if err == nil {
				t.Errorf("timestampTicks(%q) = %d, want a refusal", tc.text, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("timestampTicks(%q): %v", tc.text, err)
			continue
		}
		if got != tc.want {
			t.Errorf("timestampTicks(%q, %s) = %d, want %d", tc.text, tc.prec, got, tc.want)
		}
	}
}

func TestStampTicksAppliesTheOffsetInTheUnitsDigits(t *testing.T) {
	now := time.Unix(1700000000, 500_000_000)
	for _, prec := range []types.Precision{types.Milli, types.Micro, types.Nano} {
		got, err := stampTicks(par.Field{Kind: par.FieldNow}, prec, now)
		if err != nil {
			t.Fatalf("now: %v", err)
		}
		if want := ticksOf(now, prec); got != want {
			t.Errorf("now at %s = %d, want %d", prec, got, want)
		}
		if got, err = stampTicks(par.Field{Kind: par.FieldNow, Offset: "-1s"}, prec, now); err != nil {
			t.Fatalf("now-1s: %v", err)
		} else if want := ticksOf(now.Add(-time.Second), prec); got != want {
			t.Errorf("now-1s at %s = %d, want %d", prec, got, want)
		}
		// A nanosecond offset in a millisecond or microsecond table is no offset at all: the interval is
		// converted to the column's unit before it is added, which divides it away (convertTimePrecision).
		if got, err = stampTicks(par.Field{Kind: par.FieldNow, Offset: "-1b"}, prec, now); err != nil {
			t.Fatalf("now-1b: %v", err)
		}
		want := ticksOf(now, prec)
		if prec == types.Nano {
			want--
		}
		if got != want {
			t.Errorf("now-1b at %s = %d, want %d", prec, got, want)
		}
		mid := localMidnight(now.Year(), int(now.Month()), now.Day())
		if got, err = stampTicks(par.Field{Kind: par.FieldToday}, prec, now); err != nil || got != ticksOf(mid, prec) {
			t.Errorf("today at %s = %d, %v, want %d", prec, got, err, ticksOf(mid, prec))
		}
	}
}

func TestConvertPrecisionSaturates(t *testing.T) {
	if got := convertPrecision(int64Max, types.Milli, types.Nano); got != int64Max {
		t.Errorf("the maximum scaled up = %d, want it to saturate rather than wrap", got)
	}
	if got := convertPrecision(-int64Max, types.Milli, types.Nano); got != -int64Max {
		t.Errorf("the minimum scaled up = %d, want it to saturate rather than wrap", got)
	}
	if got := convertPrecision(-1, types.Milli, types.Micro); got != -1000 {
		t.Errorf("-1ms in microseconds = %d, want -1000", got)
	}
	if got := convertPrecision(1001, types.Micro, types.Milli); got != 1 {
		t.Errorf("1001us in milliseconds = %d, want 1 -- truncation, not rounding", got)
	}
}

// ---- helpers ----

const int64MaxText = "9223372036854775807"

func localMidnight(year int, month int, day int) time.Time {
	return time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.Local)
}

func inRange(v, low, high int64) bool { return v >= low && v <= high }

func sameValue(got, want any) bool {
	if want == nil {
		return got == nil
	}
	switch w := want.(type) {
	case int:
		// A bound value reaches the batch untouched, so an int in the table means an int out of it.
		g, ok := got.(int)
		return ok && g == w
	case int64:
		g, ok := got.(int64)
		return ok && g == w
	case string:
		g, ok := got.(string)
		return ok && g == w
	case bool:
		g, ok := got.(bool)
		return ok && g == w
	case float64:
		g, ok := got.(float64)
		return ok && g == w
	}
	return false
}

func TestBindBatchValidationIsAtomicAndCanceledExecSendsNothing(t *testing.T) {
	c := &Client{native: &nativeSession{}, db: "db"}
	stmt, err := c.PrepareInsertWithOptions("insert into ? (ts, v) values (?, ?)", Stmt2Options{Interlace: true})
	if err != nil {
		t.Fatal(err)
	}
	bind := Binding{Table: "t", Rows: [][]any{{1, 2}}}
	if err := stmt.BindBatch(bind, Binding{Table: "t", Rows: [][]any{{1}}}); !errors.Is(err, errs.ParInvalidColumnsNum) {
		t.Fatalf("invalid batch: %v", err)
	}
	if count, err := stmt.Exec(context.Background()); err != nil || count != 0 {
		t.Fatalf("rejected bind left work behind: %d, %v", count, err)
	}
	if err := stmt.BindBatch(bind, bind); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if count, err := stmt.Exec(ctx); count != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled write: %d, %v", count, err)
	}
	if c.native.conns != nil {
		t.Fatal("a canceled batch touched the network")
	}
}
