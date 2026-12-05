package par

import "testing"

func TestParseDropTable(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want DropTableStatement
	}{
		{name: "single", sql: "drop table t", want: DropTableStatement{Targets: []DropTableTarget{{Table: "t"}}}},
		{name: "if exists qualified and list", sql: "drop table if exists db.t, db.u;", want: DropTableStatement{IfExists: true, Targets: []DropTableTarget{{Database: "db", Table: "t"}, {Database: "db", Table: "u"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseDropTable(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if got.IfExists != tc.want.IfExists || len(got.Targets) != len(tc.want.Targets) {
				t.Fatalf("parsed statement = %+v, want %+v", got, tc.want)
			}
			for i := range got.Targets {
				if got.Targets[i] != tc.want.Targets[i] {
					t.Errorf("target[%d] = %+v, want %+v", i, got.Targets[i], tc.want.Targets[i])
				}
			}
		})
	}
}
