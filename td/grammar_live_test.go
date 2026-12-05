package td

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/wsx"
)

// TestLiveInsertGrammarAgrees compares internal/par's insert grammar with what the servers accept, one
// statement at a time, on both generations.
//
// This is the check the C cannot give: the lemon grammar in sql.y and the hand-written path in
// parInsertSql.c do not always agree, and the reserved-word list differs between the generations (515
// keyword rows against 341). A template parser that is wrong in the accepting direction does not report an
// error -- it produces a submit frame carrying the wrong columns -- so the only authority is the server.
// Each case states both verdicts, and the groups where they legitimately differ are named rather than
// dropped:
//
//	two are the schema, which a client-side parser has not got: an unknown column name, a value whose text
//	does not fit the column's type, and the arity of a value list that carries no column list to compare
//	against. All three parse and fail live.
//	one is a statement a template cannot hold: the multi-table `values (...) c6 using ...` form is real SQL
//	that both servers take and a prepared insert does not support.
//
// The `?` cases are parse-only. A plain client refuses them (parInsertSql.c:1752), which is the reason
// stmt2 needs this parser at all.
func TestLiveInsertGrammarAgrees(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep, "")
			ctx := context.Background()
			for _, ddl := range []string{
				fmt.Sprintf("create table %s.t (ts timestamp, v int, d double, s nchar(20))", db),
				// A keyword as a column name. The DDL needs the backticks -- both generations refuse a bare
				// `count` there -- while the insert below deliberately omits them, which is the asymmetry a
				// reserved-word list copied from the wrong release gets backwards.
				fmt.Sprintf("create table %s.q (ts timestamp, `count` int)", db),
				fmt.Sprintf("create stable %s.st (ts timestamp, v int) tags (loc nchar(16), lv int)", db),
				// A name outside isIdChar's ASCII range has to be quoted: the scanner sends a bare one to the
				// alias branch (parTokenizer.c:908), which the grammar keeps for an `as` alias.
				fmt.Sprintf("create table %s.`\xe8\xae\xbe\xe5\xa4\x87` (ts timestamp, v int)", db),
			} {
				mustExec(t, c, ddl)
			}

			for _, tc := range grammarCases(db) {
				_, perr := par.ParseInsert(tc.sql)
				if tc.parseOnly {
					if perr != nil {
						t.Errorf("ParseInsert(%q) = %v, want a template", live.FirstLine(tc.sql), perr)
					}
					continue
				}
				_, lerr := c.Exec(ctx, tc.sql)
				if (perr == nil) != tc.parse || (lerr == nil) != tc.live {
					t.Errorf("%q:\n parse: accepted=%v err=%v\n live:  accepted=%v err=%v\n want:  %v/%v%s",
						live.FirstLine(tc.sql), perr == nil, perr, lerr == nil, lerr, tc.parse, tc.live, tc.note)
					continue
				}
				if tc.want == errs.Success || perr == nil {
					continue
				}
				// Where both refuse, they should refuse for the same reason. A server that answers a
				// different code than the parser reports is a divergence worth knowing about, not a
				// failure to hide: the message says which.
				if !errors.Is(perr, tc.want) {
					t.Errorf("%q: parse error %v is not %s, though the server said %s",
						live.FirstLine(tc.sql), perr, tc.want.Name(), serverOrNone(t, lerr))
				} else if sc, ok := serverErrorCode(lerr); ok && sc != tc.want {
					t.Logf("%q: both refused, the parser with %s and the server with %s",
						live.FirstLine(tc.sql), tc.want.Name(), sc.Name())
				}
			}
		})
	}
}

type gramCase struct {
	sql       string
	parse     bool      // ParseInsert accepts it
	live      bool      // the server executes it
	want      errs.Code // the code the parse error must carry, or errs.Success to skip the check
	parseOnly bool      // a stmt2 template, which plain SQL refuses
	note      string
}

func grammarCases(db string) []gramCase {
	// ReplaceAll rather than Sprintf: some statements carry no placeholder and others carry three, in
	// whichever order they read, and a positional verb turns that into noise in the statement itself.
	q := func(format string) gramCase { return gramCase{sql: strings.ReplaceAll(format, "%s", db)} }
	on := func(format string, want errs.Code) gramCase {
		c := q(format)
		c.parse, c.live, c.want = true, true, want
		return c
	}
	off := func(format string, want errs.Code, note string) gramCase {
		c := q(format)
		c.parse, c.live, c.want, c.note = false, false, want, " -- "+note
		return c
	}
	only := func(format string, want errs.Code, note string) gramCase {
		c := q(format)
		c.parse, c.live, c.want, c.note = true, false, want, " -- "+note
		return c
	}
	tpl := func(format string) gramCase {
		c := q(format)
		c.parse, c.parseOnly, c.note = true, true, " -- a template, not plain SQL"
		return c
	}

	return []gramCase{
		on("insert into %s.t (ts, v) values (now, 1)", errs.Success),
		on("insert into %s.t values (now, 1, 2.5, 'x')", errs.Success),
		on("insert into %s.t (ts, v) values (now, -5)", errs.Success),
		on("insert into %s.t (ts, d) values (now, -1.5)", errs.Success),
		on("insert into %s.t (ts, v) values (now(), 1)", errs.Success),
		on("insert into %s.t (ts, v) values (today+1d, 1)", errs.Success),
		on("insert into %s.t (ts, v) values (now-1b, 2)", errs.Success),
		on("insert into %s.t (ts, v) values (now, 1)(now, 2)", errs.Success),
		on("insert into %s.t (ts, v) values (now, 1),(now+1s, 2)", errs.Success),
		on("insert into %s.t (ts, s) values (now, 'it''s')", errs.Success),
		on("insert into %s.t (ts, v) values (now, 0xff)", errs.Success),
		on("insert into %s.t (ts, s) values (now, 'x')", errs.Success),
		on("insert into %s.t (ts, v) values (now, null)", errs.Success),
		on("insert into %s.q (ts, count) values (now, 1)", errs.Success),
		on("insert into %s.q (`ts`, `count`) values (now, 1)", errs.Success),
		on("insert into %s.`\xe8\xae\xbe\xe5\xa4\x87` (ts, v) values (now, 1)", errs.Success),
		off("insert into %s.\xe8\xae\xbe\xe5\xa4\x87 (ts, v) values (now, 1)", errs.TscSqlSyntaxError,
			"a bare non-ASCII word is the scanner's alias token, not a name"),
		on("insert into %s.st (tbname, ts, v) values ('c1', now, 1)", errs.Success),
		on("insert into %s.c2 using %s.st (lv) tags (2) values (now, 1)", errs.Success),
		on("insert into %s.c3 using %s.st tags ('x', 3) values (now, 1) (now+1s, 2)", errs.Success),

		off("insert into %s.t (ts, v) values (now, default)", errs.TscSqlSyntaxError,
			"DEFAULT belongs to CREATE TABLE"),
		off("insert into %s.t (ts, v) values (now, 1.2.3.4)", errs.TscSqlSyntaxError,
			"a dotted quad is one token and not a value"),
		off("insert into %s.t (ts, v) values (now-1, 1)", errs.TscSqlSyntaxError,
			"a bare number is not an interval"),
		off("insert into %s.t (ts, v) values (now, 1) (now, 2, 3)", errs.ParInvalidColumnsNum, "row width"),
		off("insert into %s.t (ts) values (now, 1)", errs.ParInvalidColumnsNum, ""),
		off("insert into %s.t (ts, v) values (now)", errs.ParInvalidColumnsNum, ""),
		off("insert into %s.t (ts, ts) values (now, now)", errs.ParDuplicatedColumn, ""),

		// NULL parses everywhere; only the primary timestamp refuses it.
		only("insert into %s.t (ts, v) values (null, 1)", errs.Success, "the primary timestamp is not NULLable"),
		only("insert into %s.t (v2) values (1)", errs.Success, "an unknown column is a schema question"),
		only("insert into %s.t (ts, v) values (now, true)", errs.Success, "a bool literal is not an INT"),
		only("insert into %s.t values (1.5e3, 1)", errs.Success, "an invalid timestamp still parses"),
		only("insert into %s.t values (now)", errs.Success,
			"with no column list, the value count meets the schema, which this parser has not got"),
		{sql: strings.ReplaceAll("insert into %s.c5 using %s.st tags ('x', 5) values (now, 1) %s.c6 using %s.st tags ('y', 6) values (now, 2)", "%s", db),
			live: true, note: " -- the multi-table form is SQL a template cannot hold"},

		tpl("insert into ? (ts, v) values (?, ?)"),
		tpl("insert into ? using %s.st tags (?, ?) (ts, v) values (?, ?)"),
	}
}

// serverOrNone names a refusal for a failure message without deciding it is an adapter error: a broken
// connection reports no TDengine code, and saying so beats failing inside a helper.
func serverOrNone(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		return "no error"
	}
	if c, ok := serverErrorCode(err); ok {
		return c.Name()
	}
	return "no TDengine code"
}

func serverErrorCode(err error) (errs.Code, bool) {
	var we *wsx.Error
	if errors.As(err, &we) {
		return we.TD, true
	}
	return 0, false
}
