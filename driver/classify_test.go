package driver

import (
	"testing"
)

func TestClassifyReadsTheLeadingKeyword(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want Op
	}{
		{"select 1", OpSelect},
		{"SELECT * FROM t", OpSelect},
		{"  \n\t show databases", OpShow},
		{"insert into t values (now, 1)", OpInsert},
		{"delete from t", OpDelete},
		{"update t set i = 1", OpUpdate},
		{"create table t (ts timestamp, i int)", OpCreate},
		{"drop database x", OpDrop},
		{"alter table t add column j int", OpAlter},
		{"use otherdb", OpUse},
		{"USE `odd-db`", OpUse},
		// Not a keyword this package names: the safe default, which routes as SQL.
		{"kill connection 3", OpOther},
		{"(select 1)", OpOther},
		{"", OpOther},
		{"   ", OpOther},
		{"1select 1", OpOther},
	} {
		if got := Classify(tc.sql); got != tc.want {
			t.Errorf("Classify(%q) = %s, want %s", tc.sql, got, tc.want)
		}
	}
}

func TestClassifyIgnoresComments(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{"-- a comment\nselect 1", "select"},
		{"-- comment with the word insert\nselect 1", "select"},
		{"/* block */ select 1", "select"},
		{"/* unterminated", "other"},
		{"# hash comment\nshow databases", "show"},
		{"/* two */ /* comments */\n-- and a line\ninsert into t values (1)", "insert"},
	} {
		if got := Classify(tc.sql); got.String() != tc.want {
			t.Errorf("Classify(%q) = %s, want %s", tc.sql, got, tc.want)
		}
	}
}

// A word inside a literal is data, not a keyword. Getting this wrong is what would route
// a statement by something the server never parsed as a keyword.
func TestClassifyIgnoresQuotedWords(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{"select 'delete from t'", "select"},
		{"select \"drop\" from t", "select"},
		{"select `update` from t", "select"},
		{"-- 'not a comment'\nshow tables", "show"},
		{"/* 'insert */ select 1", "select"},
	} {
		if got := Classify(tc.sql); got.String() != tc.want {
			t.Errorf("Classify(%q) = %s, want %s", tc.sql, got, tc.want)
		}
	}
}

// A statement that begins with a literal has no keyword before it, and the scanner must
// not walk into the quotes to find one.
func TestClassifyStopsAtALeadingLiteral(t *testing.T) {
	if got := Classify("'select' = 'select'"); got != OpOther {
		t.Errorf("Classify of a leading literal = %s, want %s", got, OpOther)
	}
}

func TestPlaceholdersSkipsQuotesAndComments(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want int
	}{
		{"select 1", 0},
		{"select ?", 1},
		{"select ?, ?", 2},
		{"select '?'", 0},
		{"select '?' where a = ?", 1},
		{"select `?` where a = ? and b = `?`", 1},
		{"select '?' -- ?\n, ?", 1},
		{"select /* ? */ '?' , ?", 1},
		{"insert into t values ('it''s ?', ?)", 1},
		{"select '\\'' , ?", 1},
	} {
		if got := len(placeholders(tc.sql)); got != tc.want {
			t.Errorf("placeholders(%q) = %d, want %d", tc.sql, got, tc.want)
		}
	}
}
