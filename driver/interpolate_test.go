package driver

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	sqlDriver "database/sql/driver"
)

func args(vs ...any) []sqlDriver.NamedValue {
	out := make([]sqlDriver.NamedValue, len(vs))
	for i, v := range vs {
		out[i] = sqlDriver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}

func TestInterpolateWritesNumbersBare(t *testing.T) {
	for _, tc := range []struct {
		v    any
		want string
	}{
		{int64(42), "42"},
		{int8(-8), "-8"},
		{uint8(255), "255"},
		{int(1) << 40, "1099511627776"},
		{uint64(1) << 63, "9223372036854775808"},
		{float64(1.5), "1.5"},
		{float32(0.25), "0.25"},
		{1e300, "1e+300"},
		{nil, "NULL"},
		{true, "true"},
		{false, "false"},
	} {
		got, err := interpolate("select ?", args(tc.v))
		if err != nil {
			t.Errorf("interpolate of %#v: %v", tc.v, err)
			continue
		}
		if want := "select " + tc.want; got != want {
			t.Errorf("interpolate of %#v = %q, want %q", tc.v, got, want)
		}
	}
}

func TestInterpolateQuotesStrings(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"abc", "'abc'"},
		{"", "''"},
		{`it's`, `'it\'s'`},
		{`a''b`, `'a\'\'b'`},
		{`back\slash`, `'back\\slash'`},
		{"tab\there", "'tab\\there'"},
		{"new\nline", "'new\\nline'"},
		{"cr\r", "'cr\\r'"},
		{"中文", `'中文'`},
		// A number-shaped string stays a string, or a VARCHAR key would be written as an
		// integer and match the wrong column value.
		{"0", "'0'"},
	} {
		got, err := interpolate("select ?", args(tc.in))
		if err != nil {
			t.Errorf("interpolate(%q): %v", tc.in, err)
			continue
		}
		if want := "select " + tc.want; got != want {
			t.Errorf("interpolate of %q = %q, want %q", tc.in, got, want)
		}
	}
}

// An argument must not be able to end the literal it is written into. This is the one
// behaviour the official WebSocket driver gets wrong, so it is asserted directly rather
// than left to the escaping table above.
func TestInterpolateCannotBreakOutOfALiteral(t *testing.T) {
	const hostile = `x'; DROP TABLE sensitive; -- `
	got, err := interpolate("select * from t where a = ?", args(hostile))
	if err != nil {
		t.Fatal(err)
	}
	if want := `select * from t where a = 'x\'; DROP TABLE sensitive; -- '`; got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	// Re-scanning the rendered statement is the real test: the escaped quote is inside a
	// literal, so no placeholder and no dangling delimiter survives.
	if n := len(placeholders(got)); n != 0 {
		t.Errorf("%d placeholders survive in %q", n, got)
	}
	// One literal: scanning the text, the value's own quote is escaped, so it never opens
	// a second literal.
	var literals int
	for i := 0; i < len(got); {
		if got[i] != '\'' {
			i++
			continue
		}
		literals++
		i = skipQuoted(got, i, '\'')
	}
	if literals != 1 {
		t.Errorf("%d literals in %q, want the one that holds the argument", literals, got)
	}
}

func TestInterpolateOfTime(t *testing.T) {
	tm := time.Date(2023, 11, 15, 4, 18, 39, 488789123, time.FixedZone("+08", 8*3600))
	got, err := interpolate("insert into t values (?)", args(tm))
	if err != nil {
		t.Fatal(err)
	}
	if want := "insert into t values ('2023-11-15T04:18:39.488789123+08:00')"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	// A whole second drops the fraction, which the server parses either way.
	got, err = interpolate("?", args(time.Date(2023, 1, 2, 3, 4, 5, 0, time.UTC)))
	if err != nil {
		t.Fatal(err)
	}
	if got != "'2023-01-02T03:04:05Z'" {
		t.Errorf("got %q", got)
	}
	var nilTM *time.Time
	if _, err := interpolate("?", args(nilTM)); err == nil {
		t.Error("a nil *time.Time was accepted")
	}
}

func TestInterpolateOfBytes(t *testing.T) {
	got, err := interpolate("select ?", args([]byte("文本")))
	if err != nil {
		t.Fatal(err)
	}
	if got != "select '文本'" {
		t.Errorf("got %q", got)
	}
	// Bytes that are not text have no honest SQL form: a VARBINARY literal is hex, which
	// only a caller who knows the column type can ask for.
	if _, err := interpolate("select ?", args([]byte{0x01, 0xff, 0xfe})); err == nil {
		t.Error("invalid UTF-8 was accepted")
	}
	if _, err := interpolate("select ?", args([]byte{0x61, 0x00})); err == nil {
		t.Error("a NUL byte was accepted")
	}
	if _, err := interpolate("select ?", args("a\x00b")); !strings.Contains(err.Error(), "NUL") {
		t.Errorf("a NUL in a string err = %v, want it to name NUL", err)
	}
}

func TestInterpolateRefusesWhatItCannotRender(t *testing.T) {
	type notSQL struct{ A int }
	if _, err := interpolate("?", args(notSQL{1})); !errors.Is(err, ErrArgType) {
		t.Errorf("err = %v, want ErrArgType", err)
	}
	if _, err := interpolate("?", args(math.NaN())); !errors.Is(err, ErrArgType) {
		t.Errorf("NaN err = %v, want ErrArgType", err)
	}
	if _, err := interpolate("?", args(math.Inf(1))); !errors.Is(err, ErrArgType) {
		t.Errorf("+Inf err = %v, want ErrArgType", err)
	}
	if _, err := interpolate("select ?", args(float64(1), float64(2))); !errors.Is(err, ErrArgCount) {
		t.Errorf("too many args err = %v, want ErrArgCount", err)
	}
	if _, err := interpolate("? + ?", args(int64(1))); !errors.Is(err, ErrArgCount) {
		t.Errorf("too few args err = %v, want ErrArgCount", err)
	}
	// A ? that only appears inside a literal is not one, so the count disagrees and the
	// statement is refused instead of being sent with an argument nowhere to go.
	if _, err := interpolate("select '?'", args(int64(1))); !errors.Is(err, ErrArgCount) {
		t.Errorf("err = %v, want ErrArgCount", err)
	}
}

func TestInterpolateLeavesAStatementWithoutArgsAlone(t *testing.T) {
	const q = "select * from t where s = '?'"
	got, err := interpolate(q, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != q {
		t.Errorf("got %q, want the text unchanged", got)
	}
}

func TestInterpolateBoundsTheStatement(t *testing.T) {
	_, err := interpolate("select ?", args(strings.Repeat("x", MaxSQLLen)))
	if err == nil || !strings.Contains(err.Error(), "limit") {
		t.Errorf("err = %v, want the length limit named", err)
	}
	// Exactly at the limit is allowed, since the boundary is the server's.
	if _, err := interpolate("select ?", args(strings.Repeat("x", MaxSQLLen-9))); err != nil {
		t.Errorf("a statement at the limit: %v", err)
	}
}
