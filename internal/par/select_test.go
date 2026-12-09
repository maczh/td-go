package par

import (
	"errors"
	"testing"
)

func TestParseSimpleSelectAggregateAliases(t *testing.T) {
	stmt, err := ParseSimpleSelect("select spread(v) as width, stddev(v) as sigma from t")
	if err != nil {
		t.Fatal(err)
	}
	if len(stmt.Aggs) != 2 || stmt.Aggs[0].Alias != "width" || stmt.Aggs[1].Alias != "sigma" {
		t.Fatalf("unexpected aggregate aliases: %+v", stmt.Aggs)
	}
}

func TestParseSimpleSelectStateWindowProjection(t *testing.T) {
	for _, sql := range []string{
		"select v from samples state_window(st)",
		"select * from samples state_window(st)",
	} {
		stmt, err := ParseSimpleSelect(sql)
		if err != nil {
			t.Fatalf("ParseSimpleSelect(%q): %v", sql, err)
		}
		if stmt.StateWindowColumn != "st" || len(stmt.Aggs) != 0 {
			t.Fatalf("ParseSimpleSelect(%q) = %+v, want state projection", sql, stmt)
		}
	}
}

func TestParseSimpleSelect(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want SelectStatement
	}{
		{"select * from db.`table`", SelectStatement{Database: "db", Table: "table", AllColumns: true}},
		{"SELECT ts, `value` FROM sensor", SelectStatement{Table: "sensor", Columns: []string{"ts", "value"}}},
		{"select ts from sensor;", SelectStatement{Table: "sensor", Columns: []string{"ts"}}},
	} {
		got, err := ParseSimpleSelect(tc.sql)
		if err != nil {
			t.Errorf("%q: %v", tc.sql, err)
			continue
		}
		if got.Database != tc.want.Database || got.Table != tc.want.Table || got.AllColumns != tc.want.AllColumns ||
			len(got.Columns) != len(tc.want.Columns) {
			t.Errorf("%q: got %+v, want %+v", tc.sql, got, tc.want)
			continue
		}
		for i := range got.Columns {
			if got.Columns[i] != tc.want.Columns[i] {
				t.Errorf("%q: columns %v, want %v", tc.sql, got.Columns, tc.want.Columns)
				break
			}
		}
	}
}

func TestParseSimpleSelectRejectsUnplannedClauses(t *testing.T) {
	for _, sql := range []string{"select sample(cur, 2) from t", "select percentile(cur, 101) from t", "select ts from t order by sample", "select ts from t; select * from u"} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted without a plan node", sql)
		}
	}
}

func TestParseSimpleSelectInPredicate(t *testing.T) {
	stmt, err := ParseSimpleSelect("select voltage from f1 where voltage in (221, 231)")
	if err != nil {
		t.Fatal(err)
	}
	if len(stmt.ColConds) != 1 || stmt.ColConds[0].Op != CondIn || len(stmt.ColConds[0].Values) != 2 ||
		stmt.ColConds[0].Values[0] != (Field{Kind: FieldInt, Text: "221"}) || stmt.ColConds[0].Values[1] != (Field{Kind: FieldInt, Text: "231"}) {
		t.Fatalf("IN condition = %+v", stmt.ColConds)
	}
	for _, sql := range []string{"select ts from f1 where ts in (1,2)", "select v from t where v in ()", "select v from t where v in (1,)", "select v from t where v in (1, 2"} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted", sql)
		}
	}
}

func TestParseSimpleSelectLikePredicate(t *testing.T) {
	stmt, err := ParseSimpleSelect("select voltage from meters where location like 'city1'")
	if err != nil {
		t.Fatal(err)
	}
	if len(stmt.ColConds) != 1 || stmt.ColConds[0].Op != CondLike ||
		stmt.ColConds[0].Val.Kind != FieldStr || stmt.ColConds[0].Val.Text != "city1" {
		t.Fatalf("LIKE condition = %+v", stmt.ColConds)
	}
}

func TestParseSimpleSelectBetweenPredicate(t *testing.T) {
	stmt, err := ParseSimpleSelect("select voltage from f1 where voltage between 220 and 230 and voltage > 200")
	if err != nil {
		t.Fatal(err)
	}
	if len(stmt.ColConds) != 2 || stmt.ColConds[0].Op != CondBetween || len(stmt.ColConds[0].Values) != 2 ||
		stmt.ColConds[0].Values[0].Text != "220" || stmt.ColConds[0].Values[1].Text != "230" || stmt.ColConds[1].Op != CondGt {
		t.Fatalf("BETWEEN conditions = %+v", stmt.ColConds)
	}
	for _, sql := range []string{"select ts from f1 where ts between 10 and 20", "select v from t where v between 1"} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted", sql)
		}
	}
}

func TestParseSimpleSelectRejectsNotEqualRelation(t *testing.T) {
	for _, sql := range []string{
		"select voltage from f1 where voltage != 221",
		"select voltage from f1 where voltage <> 221",
	} {
		if _, err := ParseSimpleSelect(sql); !errors.Is(err, ErrOutsideNativeSubset) {
			t.Errorf("not-equal relation %q error = %v, want ErrOutsideNativeSubset", sql, err)
		}
	}
}

func TestParseSimpleSelectRejectsGroupPlansStructurally(t *testing.T) {
	stmt, err := ParseSimpleSelect("select count(*) from t group by v")
	if err != nil || len(stmt.GroupBy) != 1 || stmt.GroupBy[0] != "v" {
		t.Errorf("GROUP BY parse = %+v, %v", stmt, err)
	}
	if _, err := ParseSimpleSelect("select count(*) from meters partition by group_id, location"); !errors.Is(err, ErrOutsideNativeSubset) {
		t.Errorf("PARTITION BY error = %v, want ErrOutsideNativeSubset", err)
	}
}

func TestParseSimpleSelectGroupOrderByKey(t *testing.T) {
	stmt, err := ParseSimpleSelect("select voltage, count(*) from f1 group by voltage order by voltage desc")
	if err != nil {
		t.Fatal(err)
	}
	if !stmt.OrderBy || !stmt.OrderDesc || stmt.OrderColumn != "voltage" {
		t.Fatalf("GROUP BY ordering = %+v, want voltage DESC", stmt)
	}
	for _, sql := range []string{
		"select ts from t order by voltage",
		"select voltage, count(*) from t group by voltage order by ts",
		"select voltage, count(*) from t group by voltage order by count",
	} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted without an ORDER BY plan", sql)
		}
	}
}

func TestParseSimpleSelectRejectsMalformedGroupSyntax(t *testing.T) {
	for _, sql := range []string{
		"select count(*) from t group v",
		"select count(*) from t group by",
		"select count(*) from t partition by v,",
	} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted with malformed grouping syntax", sql)
		}
	}
}

func TestParseSimpleSelectScalarArithmetic(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want ScalarProjection
	}{
		{"select v+1 from t", ScalarProjection{Column: "v", Operator: "+", Literal: "1"}},
		{"select v - 1.5 as shifted from t", ScalarProjection{Column: "v", Operator: "-", Literal: "1.5", Alias: "shifted"}},
		{"select v*2 from t", ScalarProjection{Column: "v", Operator: "*", Literal: "2"}},
		{"select v/2 from t", ScalarProjection{Column: "v", Operator: "/", Literal: "2"}},
		{"select v+other from t", ScalarProjection{Column: "v", Operator: "+", RightColumn: "other"}},
	} {
		stmt, err := ParseSimpleSelect(tc.sql)
		if err != nil {
			t.Errorf("%q parse error = %v", tc.sql, err)
			continue
		}
		if stmt.Scalar == nil || *stmt.Scalar != tc.want {
			t.Errorf("%q scalar = %+v, want %+v", tc.sql, stmt.Scalar, tc.want)
		}
	}
	for _, sql := range []string{
		"select v+other*2 from t",
		"select v+1, ts from t",
	} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted without a scalar expression plan", sql)
		}
	}
}

func TestParseSimpleSelectNestedScalarArithmetic(t *testing.T) {
	stmt, err := ParseSimpleSelect("select voltage + 1 * current as adjusted from f1")
	if err != nil {
		t.Fatal(err)
	}
	root := stmt.Scalar.Expr
	if root == nil || root.Op != "+" || root.Left == nil || root.Left.Column != "voltage" ||
		root.Right == nil || root.Right.Op != "*" || root.Right.Left.Literal != "1" || root.Right.Right.Column != "current" ||
		stmt.Scalar.Alias != "adjusted" {
		t.Fatalf("nested scalar AST = %+v", stmt.Scalar)
	}
	paren, err := ParseSimpleSelect("select voltage + (1 * current) as adjusted from f1")
	if err != nil || paren.Scalar.Expr == nil || paren.Scalar.Expr.Right.Op != "*" {
		t.Fatalf("parenthesized scalar = %+v, %v", paren, err)
	}
	leadingParen, err := ParseSimpleSelect("select (voltage + 1) * current as adjusted from f1")
	if err != nil || leadingParen.Scalar.Expr == nil || leadingParen.Scalar.Expr.Op != "*" || leadingParen.Scalar.Expr.Left.Op != "+" {
		t.Fatalf("leading parenthesized scalar = %+v, %v", leadingParen, err)
	}
	if _, err := ParseSimpleSelect("select voltage + 1 * current from f1"); !errors.Is(err, ErrOutsideNativeSubset) {
		t.Errorf("nested scalar without alias error = %v, want ErrOutsideNativeSubset", err)
	}
}

func TestParseSimpleSelectScalarSignedLiteral(t *testing.T) {
	stmt, err := ParseSimpleSelect("select voltage + -1 from f1")
	if err != nil {
		t.Fatal(err)
	}
	if stmt.Scalar == nil || stmt.Scalar.Literal != "-1" || stmt.Scalar.Operator != "+" {
		t.Fatalf("signed scalar literal = %+v, want voltage + -1", stmt.Scalar)
	}
	if _, err := ParseSimpleSelect("select voltage + -current as adjusted from f1"); err == nil {
		t.Fatal("unary sign on a column was accepted")
	}
	for _, sql := range []string{
		"select voltage + from f1",
		"select voltage + 1 * from f1",
		"select (voltage + 1 as adjusted from f1",
	} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("malformed scalar expression %q was accepted", sql)
		}
	}
}

func TestParseSimpleSelectAggs(t *testing.T) {
	got, err := ParseSimpleSelect("select sum(cur), count(*) from d1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Aggs) != 2 || got.Aggs[0] != (AggItem{Func: "sum", Col: "cur"}) || got.Aggs[1] != (AggItem{Func: "count", Col: "*"}) {
		t.Fatalf("aggs = %+v", got.Aggs)
	}
	if len(got.Columns) != 0 {
		t.Fatalf("columns = %v, want none", got.Columns)
	}
	got, err = ParseSimpleSelect("select avg(cur), min(vol), max(vol), first(note), last(note) from t")
	if err != nil {
		t.Fatal(err)
	}
	want := []AggItem{{Func: "avg", Col: "cur"}, {Func: "min", Col: "vol"}, {Func: "max", Col: "vol"}, {Func: "first", Col: "note"}, {Func: "last", Col: "note"}}
	if _, err := ParseSimpleSelect("select last_row(cur) from t"); err != nil {
		t.Fatalf("last_row rejected: %v", err)
	}
	if len(got.Aggs) != len(want) {
		t.Fatalf("aggs = %+v", got.Aggs)
	}
	for i := range want {
		if got.Aggs[i] != want[i] {
			t.Fatalf("aggs %d = %+v, want %+v", i, got.Aggs[i], want[i])
		}
	}
	got, err = ParseSimpleSelect("select count(vol) from t where cur > 2")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Aggs) != 1 || got.Aggs[0] != (AggItem{Func: "count", Col: "vol"}) || len(got.ColConds) != 1 {
		t.Fatalf("got %+v", got)
	}
}

func TestParseSimpleSelectPercentile(t *testing.T) {
	got, err := ParseSimpleSelect("select percentile(cur,50), apercentile(vol, 99.5) from off10")
	if err != nil {
		t.Fatal(err)
	}
	want := []AggItem{
		{Func: "percentile", Col: "cur", Percent: 50, PercentSet: true},
		{Func: "apercentile", Col: "vol", Percent: 99.5, PercentSet: true},
	}
	if len(got.Aggs) != len(want) {
		t.Fatalf("aggs = %+v", got.Aggs)
	}
	for i := range want {
		if got.Aggs[i] != want[i] {
			t.Fatalf("aggs %d = %+v, want %+v", i, got.Aggs[i], want[i])
		}
	}
}

func TestParseSimpleSelectLeastSquares(t *testing.T) {
	got, err := ParseSimpleSelect("select leastsquares(cur,0,1), leastsquares(vol, 1.5, 2) from off10")
	if err != nil {
		t.Fatal(err)
	}
	want := []AggItem{
		{Func: "leastsquares", Col: "cur", LSStart: 0, LSStep: 1, LSSet: true, LSArgs: "0,1"},
		{Func: "leastsquares", Col: "vol", LSStart: 1.5, LSStep: 2, LSSet: true, LSArgs: "1.5,2"},
	}
	if len(got.Aggs) != len(want) {
		t.Fatalf("aggs = %+v", got.Aggs)
	}
	for i := range want {
		if got.Aggs[i] != want[i] {
			t.Fatalf("aggs %d = %+v, want %+v", i, got.Aggs[i], want[i])
		}
	}
	for _, bad := range []string{
		"select leastsquares(cur) from t",
		"select leastsquares(cur,0) from t",
		"select leastsquares(cur,0,1,2) from t",
		"select leastsquares(cur,0 x) from t",
		"select leastsquares(*) from t",
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestParseSimpleSelectRateDerivative(t *testing.T) {
	got, err := ParseSimpleSelect("select rate(cur), irate(cur), derivative(vol,1000000000,1) from off10")
	if err != nil {
		t.Fatal(err)
	}
	want := []AggItem{
		{Func: "rate", Col: "cur"},
		{Func: "irate", Col: "cur"},
		{Func: "derivative", Col: "vol", Delta: 1000000000, IgnoreChange: 1, DeltaSet: true, DerivArgs: "1000000000,1"},
	}
	if len(got.Aggs) != len(want) {
		t.Fatalf("aggs = %+v", got.Aggs)
	}
	for i := range want {
		if got.Aggs[i] != want[i] {
			t.Fatalf("aggs %d = %+v, want %+v", i, got.Aggs[i], want[i])
		}
	}
	for _, bad := range []string{
		"select derivative(cur) from t",
		"select derivative(cur,1000000000) from t",
		"select derivative(cur,1000000000,1,2) from t",
		"select derivative(cur,1.5,1) from t",
		"select derivative(cur,1000000000,2) from t",
		"select derivative(*) from t",
		"select rate(cur,3) from t",
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestParseSimpleSelectStateFuncs(t *testing.T) {
	got, err := ParseSimpleSelect("select statecount(cur,ge,0.5), stateduration(vol, GE, 5) from off10")
	if err != nil {
		t.Fatal(err)
	}
	want := []AggItem{
		{Func: "statecount", Col: "cur", StateOper: "ge", StateThreshF: 0.5, StateSet: true, StateArgs: "ge,0.5"},
		{Func: "stateduration", Col: "vol", StateOper: "ge", StateThreshI: 5, StateThreshInt: true, StateSet: true, StateArgs: "ge,5"},
	}
	if len(got.Aggs) != len(want) {
		t.Fatalf("aggs = %+v", got.Aggs)
	}
	for i := range want {
		if got.Aggs[i] != want[i] {
			t.Fatalf("aggs %d = %+v, want %+v", i, got.Aggs[i], want[i])
		}
	}
	for _, bad := range []string{
		"select statecount(cur) from t",
		"select statecount(cur,ge) from t",
		"select statecount(cur,ge,0.5,2) from t",
		"select statecount(cur,xx,0.5) from t",
		"select statecount(cur,'ge',0.5) from t",
		"select statecount(cur,ge,abc) from t",
		"select statecount(*) from t",
		"select stateduration(vol,ge,5,1s) from t",
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestParseSimpleSelectQuotedTsBounds(t *testing.T) {
	got, err := ParseSimpleSelect("select count(*) from t where ts >= '2026-12-06 08:15:53.000' and ts < '2026-12-06 08:15:59'")
	if err != nil {
		t.Fatal(err)
	}
	if !got.StartTextSet || got.StartText != "2026-12-06 08:15:53.000" || got.StartStrict {
		t.Fatalf("start = %v/%q/%v", got.StartTextSet, got.StartText, got.StartStrict)
	}
	if !got.EndTextSet || got.EndText != "2026-12-06 08:15:59" || !got.EndStrict {
		t.Fatalf("end = %v/%q/%v", got.EndTextSet, got.EndText, got.EndStrict)
	}
	if got.StartKey != nil || got.EndKey != nil {
		t.Fatalf("quoted bounds must stay textual, got %v/%v", got.StartKey, got.EndKey)
	}
	for _, bad := range []string{
		"select count(*) from t where ts = '2026-12-06 08:15:53.000'",
		"select count(*) from t where ts > '2026-12-6 08:15:53.000'",
		"select count(*) from t where ts >= '2026-12-06T08:15:53.000'",
		"select count(*) from t where ts >= '2026-12-06 08:15:53.00'",
		"select count(*) from t where ts >= 'x'",
		"select count(*) from t where ts >= 100 and ts > '2026-12-06 08:15:53.000'",
		"select count(*) from t where ts >= '2026-12-06 08:15:53.000' and ts >= 100",
		"select count(*) from t where ts >= '2026-12-06 08:15:53.000' and ts >= '2026-12-06 08:15:54.000'",
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestParseSimpleSelectColConds(t *testing.T) {
	got, err := ParseSimpleSelect("select ts, cur from t where cur > 2.5 and vol < 90")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.ColConds) != 2 {
		t.Fatalf("got %+v", got.ColConds)
	}
	if got.ColConds[0].Col != "cur" || got.ColConds[0].Op != CondGt || got.ColConds[0].Val != (Field{Kind: FieldFloat, Text: "2.5"}) {
		t.Errorf("first cond = %+v", got.ColConds[0])
	}
	if got.ColConds[1].Col != "vol" || got.ColConds[1].Op != CondLt || got.ColConds[1].Val != (Field{Kind: FieldInt, Text: "90"}) {
		t.Errorf("second cond = %+v", got.ColConds[1])
	}
}

func TestParseSimpleSelectOrConditions(t *testing.T) {
	stmt, err := ParseSimpleSelect("select voltage from f1 where voltage < 222 or voltage > 230 and voltage < 240")
	if err != nil {
		t.Fatal(err)
	}
	if len(stmt.ColConds) != 3 || stmt.ColConds[0].Or || !stmt.ColConds[1].Or || stmt.ColConds[2].Or {
		t.Fatalf("WHERE joins = %+v, want left-to-right OR marker with AND after it", stmt.ColConds)
	}
	for _, sql := range []string{
		"select ts from t where ts > 10 or ts < 20",
		"select ts from t where voltage > 10 or ts < 20",
	} {
		if _, err := ParseSimpleSelect(sql); !errors.Is(err, ErrOutsideNativeSubset) {
			t.Errorf("%q error = %v, want ErrOutsideNativeSubset", sql, err)
		}
	}
}

func TestParseSimpleSelectStrictTimeBounds(t *testing.T) {
	got, err := ParseSimpleSelect("select ts from t where ts > 100 and ts < 200")
	if err != nil {
		t.Fatal(err)
	}
	if got.StartKey == nil || *got.StartKey != 101 || got.EndKey == nil || *got.EndKey != 199 {
		t.Fatalf("bounds = %v..%v, want 101..199", got.StartKey, got.EndKey)
	}
}

func TestParseSimpleSelectTopBot(t *testing.T) {
	got, err := ParseSimpleSelect("select top(vol,2), bottom(cur,3) from m6")
	if err != nil {
		t.Fatal(err)
	}
	want := []AggItem{{Func: "top", Col: "vol", K: 2, KSet: true}, {Func: "bottom", Col: "cur", K: 3, KSet: true}}
	if len(got.Aggs) != len(want) {
		t.Fatalf("aggs = %+v", got.Aggs)
	}
	for i := range want {
		if got.Aggs[i] != want[i] {
			t.Fatalf("aggs %d = %+v, want %+v", i, got.Aggs[i], want[i])
		}
	}
	for _, bad := range []string{
		"select top(vol) from m6",        // missing the count argument
		"select top(vol,0) from m6",      // out of range [1, 100]
		"select bottom(vol,101) from m6", // out of range [1, 100]
		"select top(vol,2.5) from m6",    // not an integer
		"select top(*,2) from m6",        // star operand
		"select bottom(note) from d10",   // missing count on a name arg
		"select count(*,2) from m6",      // single-arg function with a second argument
		"select top(vol,2 x) from m6",    // garbage before the closing paren
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestParseSimpleSelectOrderLimitOffset(t *testing.T) {
	for _, tc := range []struct {
		sql                   string
		orderBy, desc, limSet bool
		limit, offset         int64
	}{
		{"select ts from m6 order by ts", true, false, false, 0, 0},
		{"select ts from m6 order by ts asc limit 2", true, false, true, 2, 0},
		{"select ts from m6 order by ts desc limit 2", true, true, true, 2, 0},
		{"select ts from m6 order by ts desc limit 2 offset 3", true, true, true, 2, 3},
		{"select ts from m6 order by ts desc limit 3, 2", true, true, true, 2, 3},
		{"select ts from m6 limit 5", false, false, true, 5, 0},
	} {
		stmt, err := ParseSimpleSelect(tc.sql)
		if err != nil {
			t.Errorf("%q: %v", tc.sql, err)
			continue
		}
		if stmt.OrderBy != tc.orderBy || stmt.OrderDesc != tc.desc ||
			stmt.LimitSet != tc.limSet || stmt.Limit != tc.limit || stmt.Offset != tc.offset ||
			stmt.OffsetSet != (tc.offset > 0) {
			t.Errorf("%q: OrderBy=%v desc=%v limit(%v)=%d offset=%d", tc.sql,
				stmt.OrderBy, stmt.OrderDesc, stmt.LimitSet, stmt.Limit, stmt.Offset)
		}
	}
	for _, bad := range []string{
		"select ts from m6 order by ts limit",
		"select ts from m6 order by ts limit 2 offset",
		"select ts from m6 order by ts limit 2 offset x",
		"select ts from m6 order by ts limit 2 offset -1",
		"select ts from m6 order by ts limit 2, ",
		"select ts from m6 order by ts limit 2, 3, 4",
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q parsed, want syntax error", bad)
		}
	}
}

func TestParseSimpleSelectWindow(t *testing.T) {
	for _, tc := range []struct {
		sql                                    string
		interval, off, sliding, sessionGapText string
	}{
		{"select count(*) from t interval(2s)", "2s", "", "", ""},
		{"select count(*) from t interval(3s,1s)", "3s", "1s", "", ""},
		{"select count(*) from t interval(2s) sliding(1s)", "2s", "", "1s", ""},
		{"select count(*) from t where v > 3 interval(2s)", "2s", "", "", ""},
		{"select count(*) from t session(ts,2s)", "", "", "", "2s"},
		{"select count(*) from t session(ts,500a)", "", "", "", "500a"},
		{"SELECT count(v) FROM t INTERVAL(100b)", "100b", "", "", ""},
	} {
		stmt, err := ParseSimpleSelect(tc.sql)
		if err != nil {
			t.Errorf("%q: %v", tc.sql, err)
			continue
		}
		if stmt.Interval != tc.interval || stmt.IntervalOffset != tc.off ||
			stmt.Sliding != tc.sliding || stmt.SessionGap != tc.sessionGapText ||
			stmt.IntervalSet != (tc.interval != "") {
			t.Errorf("%q: interval=%q off=%q sliding=%q session=%q", tc.sql,
				stmt.Interval, stmt.IntervalOffset, stmt.Sliding, stmt.SessionGap)
		}
	}
	for _, bad := range []string{
		"select count(*) from t sliding(1s)",
		"select count(*) from t session(ts,2000)",
		"select count(*) from t session(v,2s)",
		"select count(*) from t session(ts)",
		"select count(*) from t session(ts,2s,3s)",
		"select count(*) from t interval(2x)",
		"select count(*) from t interval(ab)",
		"select count(*) from t interval(1000)",
		"select count(*) from t interval(2s fill none)",
		"select count(*) from t interval(2s) interval(3s)",
		"select count(*) from t interval(2s) sliding",
		"select count(*) from t interval(2s) sliding(1s) extra",
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q parsed, want syntax error", bad)
		}
	}
}

func TestParseSimpleSelectFill(t *testing.T) {
	for _, tc := range []struct {
		sql, mode, value string
	}{
		{"select count(*) from t interval(2s) fill(null)", "null", ""},
		{"select count(*) from t interval(2s) fill(value, 7)", "value", "7"},
		{"select count(*) from t interval(2s) fill(prev)", "prev", ""},
		{"select count(*) from t interval(2s) FILL(NEXT)", "next", ""},
		{"select count(*) from t interval(2s) fill(none)", "none", ""},
		{"select count(*) from t interval(2s) fill(linear)", "linear", ""},
		// The td layer is the SESSION+fill subset gate; the clause itself
		// parses after any window form.
		{"select count(*) from t session(ts,2s) fill(null)", "null", ""},
	} {
		stmt, err := ParseSimpleSelect(tc.sql)
		if err != nil {
			t.Errorf("%q: %v", tc.sql, err)
			continue
		}
		if !stmt.FillSet || stmt.FillMode != tc.mode || stmt.FillValue != tc.value {
			t.Errorf("%q: fill=%v/%q/%q", tc.sql, stmt.FillSet, stmt.FillMode, stmt.FillValue)
		}
	}
	for _, bad := range []string{
		"select count(*) from t fill(null)",
		"select count(*) from t interval(2s fill(null)",
		"select count(*) from t interval(2s) fill",
		"select count(*) from t interval(2s) fill()",
		"select count(*) from t interval(2s) fill(bogus)",
		"select count(*) from t interval(2s) fill(value)",
		"select count(*) from t interval(2s) fill(value 7)",
		"select count(*) from t interval(2s) fill(value, 1, 2)",
		"select count(*) from t interval(2s) fill(value, 'a')",
		"select count(*) from t interval(2s) fill(null",
		"select count(*) from t interval(2s) fill(null) fill(prev)",
	} {
		if _, err := ParseSimpleSelect(bad); err == nil {
			t.Errorf("%q parsed, want syntax error", bad)
		}
	}
}
