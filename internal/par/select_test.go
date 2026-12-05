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
	for _, sql := range []string{"select ts from t where sample > 1", "select count(*) from t", "select ts from t order by sample", "select ts from t; select * from u"} {
		if _, err := ParseSimpleSelect(sql); err == nil {
			t.Errorf("%q was accepted without a plan node", sql)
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
