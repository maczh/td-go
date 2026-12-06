package par

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/maczh/td-go/v3/errs"
)

// The helpers below keep the expected shapes in the tables readable: a template is a tree of Fields, and
// writing Field{Kind: FieldInt, Text: "1"} fifty times hides the thing under test.
func pr() Field { return Field{Kind: FieldParam} }
func nl() Field { return Field{Kind: FieldNull} }
func iv(text string) Field {
	return Field{Kind: FieldInt, Text: text}
}
func fv(text string) Field {
	return Field{Kind: FieldFloat, Text: text}
}

// sv is a single-quoted string; the test statements write their strings that way, and Quote is what the
// caller needs in order to collapse a doubled delimiter.
func sv(text string) Field { return Field{Kind: FieldStr, Text: text, Quote: '\''} }
func dv(text string) Field { return Field{Kind: FieldDur, Text: text} }
func bv(text string) Field { return Field{Kind: FieldBool, Text: text} }
func nw(offset string) Field {
	return Field{Kind: FieldNow, Offset: offset}
}
func td(offset string) Field {
	return Field{Kind: FieldToday, Offset: offset}
}

// The LIVE marker means that exact statement was run against both target generations in the fixture
// containers on 2026-12-04 and both answered the same way: Insert OK, or the error code named in the
// table. That check is what a port of a client-side parser cannot get from reading the C alone, since the
// grammar in sql.y and the hand-written insert path in parInsertSql.c do not always agree with each other.
func TestParseInsertValid(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want *Template
	}{
		{
			// LIVE: insert into t (ts, v) values (now, 1)
			name: "columns and one row",
			sql:  "insert into t (ts, v) values (now, 1)",
			want: &Template{
				Table:   "t",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			// LIVE: insert into tdgo_probe.t (ts, v) values (now, 7)
			name: "qualified target",
			sql:  "insert into db1.t (ts, v) values (now, 7)",
			want: &Template{
				Database: "db1",
				Table:    "t",
				Columns:  []string{"ts", "v"},
				Rows:     [][]Field{{nw(""), iv("7")}},
			},
		},
		{
			name: "no column list",
			sql:  "INSERT INTO t VALUES (now, 1, 2.5, 'x')",
			want: &Template{
				Table: "t",
				Rows:  [][]Field{{nw(""), iv("1"), fv("2.5"), sv("x")}},
			},
		},
		{
			// LIVE: insert into t (ts, v) values (now, 1)(now, 2) -- the comma is optional between groups.
			name: "rows without commas",
			sql:  "insert into t (ts, v) values (now, 1)(now, 2)",
			want: &Template{
				Table:   "t",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{nw(""), iv("1")}, {nw(""), iv("2")}},
			},
		},
		{
			// LIVE: insert into t (ts, v) values (now, 1),(now+1s, 2)
			name: "rows with commas",
			sql:  "insert into t (ts, v) values (now, 1),(now+1s, 2)",
			want: &Template{
				Table:   "t",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{nw(""), iv("1")}, {nw("+1s"), iv("2")}},
			},
		},
		{
			// LIVE: insert into ? ... is the stmt2 form; a plain client refuses it (parInsertSql.c:1752).
			name: "table name as a placeholder",
			sql:  "insert into ? (ts, v) values (?, ?)",
			want: &Template{
				TableIsParam: true,
				Columns:      []string{"ts", "v"},
				Rows:         [][]Field{{pr(), pr()}},
			},
		},
		{
			// LIVE: insert into c1 using st tags ('b', 2) values (now, 1)
			name: "auto-create with positional tags",
			sql:  "insert into ? using st tags (?, ?) (ts, v) values (?, ?)",
			want: &Template{
				TableIsParam: true,
				Stable:       "st",
				TagValues:    []Field{pr(), pr()},
				Columns:      []string{"ts", "v"},
				Rows:         [][]Field{{pr(), pr()}},
			},
		},
		{
			// LIVE: insert into c1 using st (lv, loc) tags (2, 'b') values (now, 1)
			name: "auto-create with named tags",
			sql:  "insert into c1 using st (lv, loc) tags (2, 'b') values (now, 1)",
			want: &Template{
				Table:     "c1",
				Stable:    "st",
				TagNames:  []string{"lv", "loc"},
				TagValues: []Field{iv("2"), sv("b")},
				Rows:      [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			// LIVE: insert into c2 using st (lv) tags (2) values (now, 1) -- a partial tag list is legal.
			name: "one named tag",
			sql:  "insert into c2 using st (lv) tags (2) values (now, 1)",
			want: &Template{
				Table:     "c2",
				Stable:    "st",
				TagNames:  []string{"lv"},
				TagValues: []Field{iv("2")},
				Rows:      [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			name: "qualified stable",
			sql:  "insert into tdgo_probe.c7 using tdgo_probe.st tags ('x', 7) values (now, 1)",
			want: &Template{
				Table:          "c7",
				Database:       "tdgo_probe",
				Stable:         "st",
				StableDatabase: "tdgo_probe",
				TagValues:      []Field{sv("x"), iv("7")},
				Rows:           [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			// LIVE: insert into st (tbname, ts, v) values ('c1', now, 1) -- tbname is a column name, not a
			// clause, so it must survive the name lookup as written.
			name: "tbname column",
			sql:  "insert into st (tbname, ts, v) values ('c1', now, 1)",
			want: &Template{
				Table:   "st",
				Columns: []string{"tbname", "ts", "v"},
				Rows:    [][]Field{{sv("c1"), nw(""), iv("1")}},
			},
		},
		{
			// LIVE: insert into `c8` using st tags ('x', 8) values (now, 1)
			name: "backquoted target",
			sql:  "insert into \x60c8\x60 using st tags ('x', 8) values (now, 1)",
			want: &Template{
				Table:     "c8",
				Stable:    "st",
				TagValues: []Field{sv("x"), iv("8")},
				Rows:      [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			// LIVE: insert into q (ts, count) values (now, 1) with an unquoted keyword column name, on both
			// generations. A reserved-word list of the C's own would refuse this on one release and not the
			// other, because the keyword tables differ (515 rows against 341).
			name: "keyword as a column name",
			sql:  "insert into q (ts, count) values (now, 1)",
			want: &Template{
				Table:   "q",
				Columns: []string{"ts", "count"},
				Rows:    [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			name: "literal forms",
			sql:  "insert into t values (null, true, -5, -1.5, 1.5e3, 0xff, 0b11, '2020-01-01 00:00:00', 'it''s', 1s)",
			want: &Template{
				Table: "t",
				Rows: [][]Field{{
					nl(), bv("true"), iv("-5"), fv("-1.5"), fv("1.5e3"),
					iv("0xff"), iv("0b11"), sv("2020-01-01 00:00:00"), sv("it''s"), dv("1s"),
				}},
			},
		},
		{
			// LIVE: insert into t values (now(), 1) and (now()-1s, 1)
			name: "call form of now",
			sql:  "insert into t (ts, v) values (now(), 1)",
			want: &Template{
				Table:   "t",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			// LIVE: insert into t (ts, v) values (today+1d, 1) and (now-1b, 1)
			name: "today with an offset",
			sql:  "insert into t (ts, v) values (today+1d, 1), (now-1b, 2)",
			want: &Template{
				Table:   "t",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{td("+1d"), iv("1")}, {nw("-1b"), iv("2")}},
			},
		},
		{
			name: "semicolon",
			sql:  "insert into t (ts, v) values (now, 1);",
			want: &Template{
				Table:   "t",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			name: "comments and newlines",
			sql:  "insert into t -- target\n  (ts, v) /* mid */ values (now, 1)",
			want: &Template{
				Table:   "t",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			// LIVE: `insert into db.`设备` (ts, v) values (now, 1)` on both generations, against a table
			// created the same way. The name arrives as TK_NK_ID, and unquoting is what leaves 设备 in it.
			name: "utf8 name",
			sql:  "insert into `设备` (ts, v) values (now, 1)",
			want: &Template{
				Table:   "设备",
				Columns: []string{"ts", "v"},
				Rows:    [][]Field{{nw(""), iv("1")}},
			},
		},
		{
			name: "upper case keywords",
			sql:  "INSERT INTO T USING ST TAGS (1) (TS) VALUES (NOW)",
			want: &Template{
				Table:     "T",
				Stable:    "ST",
				TagValues: []Field{iv("1")},
				Columns:   []string{"TS"},
				Rows:      [][]Field{{nw("")}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseInsert(tt.sql)
			if err != nil {
				t.Fatalf("ParseInsert(%q) = %v, want a template", tt.sql, err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ParseInsert(%q):\n got %+v\nwant %+v", tt.sql, *got, *tt.want)
			}
			if got.Rows == nil {
				t.Errorf("ParseInsert(%q) has no rows", tt.sql)
			}
		})
	}
}

func TestTemplateDerived(t *testing.T) {
	tests := []struct {
		sql       string
		auto      bool
		numParams int
	}{
		{"insert into t (ts, v) values (now, 1)", false, 0},
		{"insert into t (ts, v) values (?, ?)", false, 2},
		{"insert into ? using st tags (?, ?) (ts, v) values (?, ?)", true, 5},
		{"insert into c1 using st tags ('a', ?) values (now, ?)", true, 2},
		{"insert into ? (ts) values (?)", false, 2},
	}
	for _, tt := range tests {
		got, err := ParseInsert(tt.sql)
		if err != nil {
			t.Fatalf("ParseInsert(%q) = %v", tt.sql, err)
		}
		if got.AutoCreate() != tt.auto || got.NumParams() != tt.numParams {
			t.Errorf("%q: AutoCreate %v, NumParams %d; want %v, %d",
				tt.sql, got.AutoCreate(), got.NumParams(), tt.auto, tt.numParams)
		}
	}
}

// TestParseInsertErrors covers the refusals. Each case names the code the caller can test with
// errors.Is, and the ones marked LIVE also fail on both server generations, with the same code.
func TestParseInsertErrors(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		code errs.Code
		want string
	}{
		{
			name: "not an insert",
			sql:  "select * from t",
			code: errs.TscSqlSyntaxError, want: "expected INSERT",
		},
		{
			// LIVE: insert overwrite is a different statement; the client parser has no case for it.
			name: "insert overwrite",
			sql:  "insert overwrite t values (now, 1)",
			code: errs.TscSqlSyntaxError, want: "expected INTO",
		},
		{
			// LIVE: `insert into 设备 (ts, v) values (now, 1)` on both generations: 0x80002600, syntax error
			// near the name. The scanner's alias token (parTokenizer.c:908) is what `as` takes, not a table
			// name, so a non-ASCII name has to be backquoted -- which the valid case above covers.
			name: "unquoted utf8 name is an alias",
			sql:  "insert into 设备 (ts, v) values (now, 1)",
			code: errs.TscSqlSyntaxError, want: "expected a table name",
		},
		{
			// LIVE: `insert into t values (now, default)` on both generations: 0x80000216, invalid data or
			// symbol. DEFAULT belongs to CREATE TABLE.
			name: "default is not a value",
			sql:  "insert into t (ts, v) values (now, default)",
			code: errs.TscSqlSyntaxError, want: "expected a value",
		},
		{
			// LIVE: `insert into t (ts, v) values (now, 1.2.3.4)` on both: 0x80000216, invalid data or
			// symbol. The scanner makes one token of a dotted quad and the insert parser has no case for it.
			name: "ip literal is not a value",
			sql:  "insert into t (ts, v) values (now, 1.2.3.4)",
			code: errs.TscSqlSyntaxError, want: "expected a value",
		},
		{
			// LIVE: `insert into t (ts, v) values (now-1, 1)` on both: 0x80000216, invalid timestamp. A bare
			// number is not an interval (parInsertSql.c:478-480).
			name: "integer offset after now",
			sql:  "insert into t (ts, v) values (now-1, 1)",
			code: errs.TscSqlSyntaxError, want: "expected , or )",
		},
		{
			name: "sign before a keyword",
			sql:  "insert into t (ts, v) values (now, -null)",
			code: errs.TscSqlSyntaxError, want: "a sign must precede a number",
		},
		{
			name: "column list without a value list",
			sql:  "insert into t (ts, v)",
			code: errs.TscSqlSyntaxError, want: "expected VALUES",
		},
		{
			// LIVE: `insert into t (ts, v) values (now, 1) (now, 2, 3)` on both: 0x8000263F, illegal number
			// of columns.
			name: "row width differs",
			sql:  "insert into t (ts, v) values (now, 1) (now, 2, 3)",
			code: errs.ParInvalidColumnsNum, want: "2 columns but 3 values",
		},
		{
			// Without a column list the only rule left is that the groups agree with each other, which is
			// what a bind has to rely on.
			name: "rows disagree without a column list",
			sql:  "insert into t values (now, 1) (now)",
			code: errs.ParInvalidColumnsNum, want: "row 2 has 1 values",
		},
		{
			name: "fewer values than columns",
			sql:  "insert into t (ts, v) values (now)",
			code: errs.ParInvalidColumnsNum, want: "2 columns but 1 values",
		},
		{
			name: "more values than columns",
			sql:  "insert into t (ts) values (now, 1)",
			code: errs.ParInvalidColumnsNum, want: "1 columns but 2 values",
		},
		{
			name: "duplicated column",
			sql:  "insert into t (ts, ts) values (now, now)",
			code: errs.ParDuplicatedColumn, want: "ts",
		},
		{
			name: "duplicated tag name",
			sql:  "insert into c using st (a, a) tags (1, 2) values (now, 1)",
			code: errs.ParDuplicatedColumn, want: "a",
		},
		{
			name: "number as a column name",
			sql:  "insert into t (1, v) values (now, 1)",
			code: errs.TscSqlSyntaxError, want: "expected a column name",
		},
		{
			// Not the server's answer: both generations accept a second table clause (`... values (now, 1)
			// c5 using st tags ('y', 5) values (now, 2)`, confirmed live). td-go refuses it because a
			// prepared template binds one table, so the difference is a supported-subset limit with a code of
			// its own, not a claim that the statement is invalid SQL.
			name: "second table clause",
			sql:  "insert into c4 using st tags ('x', 4) values (now, 1) c5 using st tags ('y', 5) values (now, 2)",
			code: errs.TscSqlSyntaxError, want: "expected the end of the statement",
		},
		{
			name: "values with no group",
			sql:  "insert into t values",
			code: errs.TscSqlSyntaxError, want: "but the statement ends",
		},
		{
			name: "unterminated group",
			sql:  "insert into t (ts, v) values (now, 1",
			code: errs.TscSqlSyntaxError, want: "but the statement ends",
		},
		{
			name: "unterminated name list",
			sql:  "insert into t (ts, values (now)",
			code: errs.TscSqlSyntaxError, want: "expected a column name",
		},
		{
			name: "missing target",
			sql:  "insert into",
			code: errs.TscSqlSyntaxError, want: "expected a table name",
		},
		{
			name: "missing stable after using",
			sql:  "insert into t using tags (1) values (now)",
			code: errs.TscSqlSyntaxError, want: "expected a stable name",
		},
		{
			name: "placeholder stable",
			sql:  "insert into ? using ? tags (?) values (?)",
			code: errs.TscSqlSyntaxError, want: "expected a stable name",
		},
		{
			name: "empty column list",
			sql:  "insert into t () values (now)",
			code: errs.TscSqlSyntaxError, want: "empty column list",
		},
		{
			name: "empty value list",
			sql:  "insert into t (ts) values ()",
			code: errs.TscSqlSyntaxError, want: "empty value list",
		},
		{
			name: "illegal byte",
			sql:  "insert into t (ts) values [now]",
			code: errs.TscSqlSyntaxError, want: "unexpected byte",
		},
		{
			name: "unterminated string",
			sql:  "insert into t (ts, s) values (now, 'a)",
			code: errs.TscSqlSyntaxError, want: "unexpected byte",
		},
		{
			name: "trailing garbage",
			sql:  "insert into t (ts) values (now) where 1",
			code: errs.TscSqlSyntaxError, want: "expected the end of the statement",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseInsert(tt.sql)
			if err == nil {
				t.Fatalf("ParseInsert(%q) = %+v, want an error", tt.sql, *got)
			}
			if !errors.Is(err, tt.code) {
				t.Errorf("ParseInsert(%q) error %v is not %v", tt.sql, err, tt.code.Name())
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("ParseInsert(%q) error = %q, want it to mention %q", tt.sql, err.Error(), tt.want)
			}
		})
	}
}

// TestParseInsertAtNUL records that the scanner stops where the C stops. A caller that hands in a string
// with an embedded NUL gets the prefix parsed as a complete statement, which is the behaviour of every
// TDengine client and the reason a driver-side check belongs in td, not here.
func TestParseInsertAtNUL(t *testing.T) {
	got, err := ParseInsert("insert into t (ts, v) values (now, 1)\x00garbage")
	if err != nil {
		t.Fatalf("ParseInsert with an embedded NUL = %v", err)
	}
	if got.Table != "t" || len(got.Rows) != 1 {
		t.Errorf("parsed %+v, want the statement before the NUL", *got)
	}
}

// FuzzParseInsert asserts the parser does not panic and does not claim a row shape it cannot bind: any
// template it returns must have at least one row, equal row widths, and one column name per value when a
// column list was written. Those are the invariants td relies on without re-checking.
func FuzzParseInsert(f *testing.F) {
	seeds := []string{
		"insert into t (ts, v) values (now, 1)",
		"insert into ? using st tags (?, ?) (ts, v) values (?, ?)",
		"insert into db.t (tbname, ts) values ('a', now-1b)",
		"insert into t values (null,true,-5,-1.5,1.5e3,0xff,0b11,'x''y',1s,now(),today+1d)",
		"insert into t (a) values (1)(2),(3)",
		"insert into 表 values (now)",
		"insert into \x60c8\x60 using st (lv) tags (2) values (now, 1);",
		"insert", "insert into", "insert into t", "insert into t values",
		"insert into t (", "insert into t values (", "'", "`", "\x00",
		"insert into t (a,b) values (?,?)", "insert into t (a) values (now()())",
		strings.Repeat("a", 600), "insert into t (ts) values (1.2.3.4.5)",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, sql string) {
		tpl, err := ParseInsert(sql)
		if err != nil {
			if tpl != nil {
				t.Fatalf("ParseInsert(%q) returned both a template and %v", sql, err)
			}
			return
		}
		if len(tpl.Rows) == 0 {
			t.Fatalf("ParseInsert(%q) = %+v, want at least one row", sql, *tpl)
		}
		for i, row := range tpl.Rows {
			if len(row) != len(tpl.Rows[0]) {
				t.Fatalf("ParseInsert(%q): row %d has %d values, row 0 has %d",
					sql, i, len(row), len(tpl.Rows[0]))
			}
		}
		if len(tpl.Columns) > 0 && len(tpl.Columns) != len(tpl.Rows[0]) {
			t.Fatalf("ParseInsert(%q): %d columns, %d values per row",
				sql, len(tpl.Columns), len(tpl.Rows[0]))
		}
		if tpl.TableIsParam && tpl.Table != "" {
			t.Fatalf("ParseInsert(%q): the target is both a placeholder and %q", sql, tpl.Table)
		}
		if !tpl.AutoCreate() && (len(tpl.TagNames) > 0 || len(tpl.TagValues) > 0) {
			t.Fatalf("ParseInsert(%q): tags without USING: %+v", sql, *tpl)
		}
		for _, row := range tpl.Rows {
			for _, f := range row {
				if f.Kind == FieldNow || f.Kind == FieldToday {
					continue
				}
				if f.Offset != "" {
					t.Fatalf("ParseInsert(%q): %v carries the offset %q", sql, f.Kind, f.Offset)
				}
			}
		}
		if tpl.TagValues != nil {
			for _, f := range tpl.TagValues {
				if f.Kind == FieldParam {
					continue
				}
				if f.Kind == FieldDur && f.Offset != "" {
					t.Fatalf("ParseInsert(%q): a duration carries an offset", sql)
				}
			}
		}
	})
}
