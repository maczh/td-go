package td

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

func TestClient2xQualify(t *testing.T) {
	c := &Client2x{acctID: "0", db: "demo"}
	if got := c.qualifyDB("mydb"); got != "0.mydb" {
		t.Fatalf("qualifyDB = %q", got)
	}
	if got := c.qualifyDB("0.mydb"); got != "0.mydb" {
		t.Fatalf("qualifyDB idempotent = %q", got)
	}
	full, err := c.qualifyTable("", "tbl")
	if err != nil || full != "0.demo.tbl" {
		t.Fatalf("qualifyTable unqualified = %q err %v", full, err)
	}
	full, err = c.qualifyTable("other", "tbl")
	if err != nil || full != "0.other.tbl" {
		t.Fatalf("qualifyTable with db = %q err %v", full, err)
	}
	full, err = c.qualifyTable("", "x.tbl")
	if err != nil || full != "0.x.tbl" {
		t.Fatalf("qualifyTable dotted = %q err %v", full, err)
	}
	c2 := &Client2x{acctID: "0"}
	if _, err := c2.qualifyTable("", "tbl"); err == nil {
		t.Fatal("unqualified table with no session db must fail")
	}
}

func TestClient2xBindFields(t *testing.T) {
	c := &Client2x{}
	schema := []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "v", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
		{Name: "s", Type: proto.LegacyTypeBinary, Bytes: 16, ColId: 2},
	}
	// Positional: values land in schema order.
	vals, err := c.bindFields(schema, nil, []par.Field{
		{Kind: par.FieldInt, Text: "100"},
		{Kind: par.FieldInt, Text: "7"},
		{Kind: par.FieldStr, Text: "hi"},
	}, 0)
	if err != nil || len(vals) != 3 || vals[0] != int64(100) || vals[1] != int64(7) || vals[2] != "hi" {
		t.Fatalf("positional vals = %#v err %v", vals, err)
	}
	// Named, out of order: values land at their schema position.
	vals, err = c.bindFields(schema, []string{"s", "ts"}, []par.Field{
		{Kind: par.FieldStr, Text: "z"},
		{Kind: par.FieldInt, Text: "5"},
	}, 0)
	if err != nil || vals[0] != int64(5) || vals[0].(int64) != 5 || vals[2] != "z" || vals[1] != nil {
		t.Fatalf("named vals = %#v err %v", vals, err)
	}
	if _, err := c.bindFields(schema, []string{"nope"}, []par.Field{{Kind: par.FieldInt, Text: "1"}}, 0); !errors.Is(err, Err2xOutsideSubset) {
		t.Fatalf("unknown column err = %v", err)
	}
	// Tag-style columns have schema-wide ColIds; binding must stay positional.
	tags := []proto.LegacyField{
		{Name: "loc", Type: proto.LegacyTypeBinary, Bytes: 64, ColId: 3},
		{Name: "gid", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 4},
	}
	vals, err = c.bindFields(tags, nil, []par.Field{
		{Kind: par.FieldStr, Text: "here"},
		{Kind: par.FieldInt, Text: "9"},
	}, 0)
	if err != nil || vals[0] != "here" || vals[1] != int64(9) {
		t.Fatalf("tag vals = %#v err %v", vals, err)
	}
}

func TestResolveStmtTsBounds(t *testing.T) {
	loc := time.Local
	base := time.Date(2026, 12, 6, 8, 15, 53, 0, loc).UnixMilli() // 1796544953000 at +08:00
	stmt, err := par.ParseSimpleSelect("select count(*) from t where ts > '2026-12-06 08:15:53.000' and ts <= '2026-12-06 08:15:59'")
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveStmtTsBounds(stmt, types.Milli); err != nil {
		t.Fatal(err)
	}
	if stmt.StartKey == nil || *stmt.StartKey != base+1 {
		t.Fatalf("milli start = %v", stmt.StartKey)
	}
	if stmt.EndKey == nil || *stmt.EndKey != time.Date(2026, 12, 6, 8, 15, 59, 0, loc).UnixMilli() {
		t.Fatalf("milli end = %v", stmt.EndKey)
	}
	micro, err := par.ParseSimpleSelect("select count(*) from t where ts > '2026-12-06 08:15:53.500' interval(2s)")
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveStmtTsBounds(micro, types.Micro); err != nil {
		t.Fatal(err)
	}
	if micro.StartKey == nil || *micro.StartKey != (base+500)*1000+1 {
		t.Fatalf("micro start = %v, want %d", micro.StartKey, (base+500)*1000+1)
	}
}

func TestLegacyFieldValueNowNeedsIntTs(t *testing.T) {
	col := proto.LegacyField{Name: "ts", Type: proto.LegacyTypeTime}
	v, err := legacyFieldValue(col, par.Field{Kind: par.FieldNow}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := v.(int64); !ok || n <= 0 {
		t.Fatalf("now = %#v", v)
	}
	if _, err := legacyFieldValue(col, par.Field{Kind: par.FieldNow, Offset: "-1s"}, 0); !errors.Is(err, Err2xOutsideSubset) {
		t.Fatalf("now offset err = %v", err)
	}
	if _, err := legacyFieldValue(proto.LegacyField{Name: "x", Type: proto.LegacyTypeInt}, par.Field{Kind: par.FieldNow}, 0); err == nil {
		t.Fatal("now into an INT column must fail")
	}
}

func TestLegacyTypeOf(t *testing.T) {
	if got := legacyTypeOf(proto.LegacyTypeTime); got != types.Timestamp {
		t.Fatalf("time = %v", got)
	}
	if got := legacyTypeOf(proto.LegacyTypeBinary); got != types.VarChar {
		t.Fatalf("binary = %v", got)
	}
	if got := legacyTypeOf(99); got != types.Null {
		t.Fatalf("unknown = %v", got)
	}
}

// TestLegacyFillSlot pins the fillVal int64 array conversion the 2.6 client
// performs (captured wts/08..12): setNullN's width sentinel written into the
// calloc'd slot (upper bytes stay zero) for NULL, and tVariantDump's
// width-truncated integer / IEEE-bit form for VALUE, rejecting each width's
// INT*_MIN (the null sentinel) and out-of-range literals like the C does.
func TestLegacyFillSlot(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  int16
		v    int64
		want int64
		bad  bool
	}{
		{"null/tiny", int16(proto.LegacyTypeTinyInt), 0, 0x80, false},
		{"null/small", int16(proto.LegacyTypeSmallInt), 0, 0x8000, false},
		{"null/int", int16(proto.LegacyTypeInt), 0, 0x80000000, false},
		{"null/bigint", int16(proto.LegacyTypeBigInt), 0, -1 << 63, false},
		{"null/time", int16(proto.LegacyTypeTime), 0, -1 << 63, false},
		{"null/float", int16(proto.LegacyTypeFloat), 0, 0x7FF00000, false},
		{"null/double", int16(proto.LegacyTypeDouble), 0, 0x7FFFFF0000000000, false},
		{"null/binary", int16(proto.LegacyTypeBinary), 0, 0, true},
		{"val/bigint", int16(proto.LegacyTypeBigInt), 7, 7, false},
		{"val/bigint-min", int16(proto.LegacyTypeBigInt), math.MinInt64, 0, true},
		{"val/int-neg", int16(proto.LegacyTypeInt), -3, 0xFFFFFFFD, false},
		{"val/int-min", int16(proto.LegacyTypeInt), math.MinInt32, 0, true},
		{"val/small-ok", int16(proto.LegacyTypeSmallInt), -3, 0xFFFD, false},
		{"val/small-over", int16(proto.LegacyTypeSmallInt), 40000, 0, true},
		{"val/tiny-ok", int16(proto.LegacyTypeTinyInt), -3, 0xFD, false},
		{"val/tiny-min", int16(proto.LegacyTypeTinyInt), math.MinInt8, 0, true},
		{"val/time", int16(proto.LegacyTypeTime), 12345, 12345, false},
		{"val/double", int16(proto.LegacyTypeDouble), 7, int64(math.Float64bits(7)), false},
		{"val/float", int16(proto.LegacyTypeFloat), 7, int64(math.Float32bits(7)), false},
		{"val/binary", int16(proto.LegacyTypeBinary), 7, 0, true},
	} {
		ft := int16(1)
		if strings.HasPrefix(tc.name, "val/") {
			ft = 2
		}
		got, err := legacyFillSlot(ft, tc.typ, tc.v)
		if tc.bad {
			if err == nil {
				t.Errorf("%s: accepted, want reject", tc.name)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s: got %#x want %#x", tc.name, got, tc.want)
		}
	}
	if _, err := legacyFillSlot(1, int16(proto.LegacyTypeBinary), 0); !errors.Is(err, Err2xOutsideSubset) {
		t.Fatalf("binary NULL fill err = %v", err)
	}
}

func TestLegacyFillRangeTooLarge(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		start, end, interval int64
		want                 bool
	}{
		{name: "full timestamp span", start: math.MinInt64, end: math.MaxInt64, interval: 1, want: true},
		{name: "reversed short span", start: 10, end: 9, interval: 1},
		{name: "reversed at limit", start: 10_000_000, end: 0, interval: 1, want: true},
		{name: "at limit", start: 0, end: 10_000_000, interval: 1, want: true},
		{name: "below limit", start: 0, end: 9_999_999, interval: 1},
		{name: "full span reversed", start: math.MaxInt64, end: math.MinInt64, interval: 1, want: true},
		{name: "invalid interval", start: 0, end: 1, interval: 0, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := legacyFillRangeTooLarge(tc.start, tc.end, tc.interval); got != tc.want {
				t.Fatalf("legacyFillRangeTooLarge() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLegacyStateWindowTypeSupported(t *testing.T) {
	for _, tc := range []struct {
		typ  uint8
		want bool
	}{
		{proto.LegacyTypeBool, true}, {proto.LegacyTypeTinyInt, true},
		{proto.LegacyTypeSmallInt, true}, {proto.LegacyTypeInt, true},
		{proto.LegacyTypeBigInt, true}, {proto.LegacyTypeUTinyInt, true},
		{proto.LegacyTypeUSmallInt, true}, {proto.LegacyTypeUInt, true},
		{proto.LegacyTypeUBigInt, true}, {proto.LegacyTypeFloat, false},
		{proto.LegacyTypeDouble, false}, {proto.LegacyTypeBinary, false},
		{proto.LegacyTypeTime, false}, {proto.LegacyTypeNChar, false},
		{proto.LegacyTypeJSON, false},
	} {
		if got := legacyStateWindowTypeSupported(tc.typ); got != tc.want {
			t.Errorf("legacyStateWindowTypeSupported(%d) = %v, want %v", tc.typ, got, tc.want)
		}
	}
}

func TestLegacyStateWindowAggregateSupported(t *testing.T) {
	for _, tc := range []struct {
		name string
		want bool
	}{
		{"count", true}, {"sum", true}, {"avg", true}, {"min", true},
		{"max", true}, {"first", true}, {"last", true}, {"spread", true},
		{"csum", false}, {"mavg", false}, {"histogram", false},
	} {
		if got := legacyStateWindowAggregateSupported(tc.name); got != tc.want {
			t.Errorf("legacyStateWindowAggregateSupported(%q) = %v, want %v", tc.name, got, tc.want)
		}
	}
}
