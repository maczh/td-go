package par

import "testing"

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
	for _, sql := range []string{"select ts from t where sample in (1, 2)", "select count(*) from t", "select ts from t order by sample", "select ts from t; select * from u"} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted without a plan node", sql)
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
	if got.ColConds[0] != (ColCond{Col: "cur", Op: CondGt, Val: Field{Kind: FieldFloat, Text: "2.5"}}) {
		t.Errorf("first cond = %+v", got.ColConds[0])
	}
	if got.ColConds[1] != (ColCond{Col: "vol", Op: CondLt, Val: Field{Kind: FieldInt, Text: "90"}}) {
		t.Errorf("second cond = %+v", got.ColConds[1])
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
