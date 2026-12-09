package td

import (
	"context"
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

func TestLegacy2xFanoutLimit(t *testing.T) {
	for _, tc := range []struct {
		limit, offset int64
		want          int64
		bad           bool
	}{
		{limit: 7, offset: 3, want: 10},
		{limit: 0, offset: 0, want: 0},
		{limit: math.MaxInt64, offset: 1, bad: true},
		{limit: -1, offset: 0, bad: true},
		{limit: 1, offset: -1, bad: true},
		{limit: math.MaxInt64, offset: 0, want: math.MaxInt64},
	} {
		got, err := legacy2xFanoutLimit(tc.limit, tc.offset)
		if tc.bad {
			if err == nil {
				t.Errorf("limit=%d offset=%d: got %d, want error", tc.limit, tc.offset, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("limit=%d offset=%d: got %d, %v; want %d", tc.limit, tc.offset, got, err, tc.want)
		}
	}
}

func TestLegacy2xMergeTimestampValidation(t *testing.T) {
	if got, err := legacy2xMergeTs(proto.LegacyTableRow{int64(42)}, 0); err != nil || got != 42 {
		t.Fatalf("legacy2xMergeTs(int64) = %d, %v; want 42, nil", got, err)
	}
	for _, row := range []proto.LegacyTableRow{{nil}, {int32(42)}, {"42"}, {[]byte("42")}} {
		if got, err := legacy2xMergeTs(row, 0); err == nil || !errors.Is(err, Err2xWireFormat) {
			t.Errorf("legacy2xMergeTs(%T) = %d, %v; want wire-format error", row[0], got, err)
		}
	}
	for _, index := range []int{-1, 1} {
		if _, err := legacy2xMergeTs(proto.LegacyTableRow{int64(42)}, index); !errors.Is(err, Err2xWireFormat) {
			t.Errorf("legacy2xMergeTs index %d error = %v, want Err2xWireFormat", index, err)
		}
	}
}

func TestRows2xCloseReportsUnreleasableFanoutHandles(t *testing.T) {
	r := &Rows2x{subs: []legacy2xSub{{vgroup: 1, qhandle: 10}, {vgroup: 2, qhandle: 20}}}
	if err := r.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Close error = %v, want ErrClosed", err)
	}
	if !errors.Is(r.Err(), ErrClosed) {
		t.Fatalf("Rows2x.Err = %v, want ErrClosed", r.Err())
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close error = %v, want nil", err)
	}
}

type legacy2xFetchCall struct {
	vgroup int32
	handle uint64
	free   bool
}

type legacy2xFetchFake struct {
	calls []legacy2xFetchCall
	err   error
	rsp   proto.LegacyRetrieveRsp
}

func (*legacy2xFetchFake) QueryLegacy(context.Context, []byte) (proto.LegacyQueryRsp, error) {
	return proto.LegacyQueryRsp{}, errors.New("unexpected query request")
}

func (f *legacy2xFetchFake) FetchLegacy(_ context.Context, vgroup int32, handle uint64, free bool) (proto.LegacyRetrieveRsp, error) {
	f.calls = append(f.calls, legacy2xFetchCall{vgroup: vgroup, handle: handle, free: free})
	if f.err != nil {
		return proto.LegacyRetrieveRsp{}, f.err
	}
	if f.rsp.Data != nil {
		return f.rsp, nil
	}
	return proto.LegacyRetrieveRsp{Completed: 1}, nil
}

func TestRows2xReleaseActiveDeduplicatesAndSkipsCompletedHandles(t *testing.T) {
	fake := &legacy2xFetchFake{}
	r := &Rows2x{
		conn: fake,
		subs: []legacy2xSub{
			{vgroup: 1, qhandle: 10},
			{vgroup: 1, qhandle: 10}, // duplicate subquery handle
			{vgroup: 2, qhandle: 20},
			{vgroup: 3, qhandle: 30, done: true},
		},
		seq: &legacy2xSeq{vgroup: 2, qhandle: 20}, // duplicate across plan variants
		merge: &legacy2xMerge{legs: []legacy2xMergeLeg{
			{vgroup: 4, qhandle: 40},
			{vgroup: 3, qhandle: 30, done: true},
		}},
	}
	if err := r.releaseActive(); err != nil {
		t.Fatalf("releaseActive error = %v", err)
	}
	want := []legacy2xFetchCall{{1, 10, true}, {2, 20, true}, {4, 40, true}}
	if len(fake.calls) != len(want) {
		t.Fatalf("release calls = %#v, want %#v", fake.calls, want)
	}
	for i := range want {
		if fake.calls[i] != want[i] {
			t.Fatalf("release call %d = %#v, want %#v", i, fake.calls[i], want[i])
		}
	}
	if r.subs != nil || r.seq != nil || r.merge != nil {
		t.Fatal("releaseActive retained query plan handles")
	}
}

func TestRows2xFailJoinsFetchAndReleaseErrors(t *testing.T) {
	fetchErr := errors.New("fetch failed")
	cleanupErr := errors.New("release failed")
	fake := &legacy2xFetchFake{err: cleanupErr}
	r := &Rows2x{conn: fake, subs: []legacy2xSub{{vgroup: 2, qhandle: 20}}}
	if r.fail(fetchErr) {
		t.Fatal("fail unexpectedly advanced rows")
	}
	if !errors.Is(r.Err(), fetchErr) || !errors.Is(r.Err(), cleanupErr) {
		t.Fatalf("Rows2x.Err = %v, want both primary and cleanup errors", r.Err())
	}
	if len(fake.calls) != 1 || fake.calls[0] != (legacy2xFetchCall{2, 20, true}) {
		t.Fatalf("release calls = %#v, want one free request", fake.calls)
	}
}

type legacy2xMidFetchFailFake struct {
	calls []legacy2xFetchCall
	reads int
}

type legacy2xEmptyThenFailFake struct {
	calls []legacy2xFetchCall
}

func (*legacy2xEmptyThenFailFake) QueryLegacy(context.Context, []byte) (proto.LegacyQueryRsp, error) {
	return proto.LegacyQueryRsp{}, errors.New("unexpected query request")
}

func (f *legacy2xEmptyThenFailFake) FetchLegacy(_ context.Context, vgroup int32, handle uint64, free bool) (proto.LegacyRetrieveRsp, error) {
	f.calls = append(f.calls, legacy2xFetchCall{vgroup: vgroup, handle: handle, free: free})
	if free {
		return proto.LegacyRetrieveRsp{Completed: 1}, nil
	}
	if vgroup == 1 {
		return proto.LegacyRetrieveRsp{Completed: 1, Data: []byte{0, 0, 0, 0}}, nil
	}
	return proto.LegacyRetrieveRsp{}, errors.New("next leg fetch failed")
}

func (*legacy2xMidFetchFailFake) QueryLegacy(context.Context, []byte) (proto.LegacyQueryRsp, error) {
	return proto.LegacyQueryRsp{}, errors.New("unexpected query request")
}

func (f *legacy2xMidFetchFailFake) FetchLegacy(_ context.Context, vgroup int32, handle uint64, free bool) (proto.LegacyRetrieveRsp, error) {
	f.calls = append(f.calls, legacy2xFetchCall{vgroup: vgroup, handle: handle, free: free})
	if !free {
		f.reads++
		if f.reads == 1 {
			return proto.LegacyRetrieveRsp{}, errors.New("first leg fetch failed")
		}
	}
	return proto.LegacyRetrieveRsp{Completed: 1}, nil
}

func TestRows2xMergedFetchFailureReleasesEveryActiveLeg(t *testing.T) {
	fake := &legacy2xMidFetchFailFake{}
	r := &Rows2x{
		conn: fake,
		merge: &legacy2xMerge{limit: -1, legs: []legacy2xMergeLeg{
			{vgroup: 1, qhandle: 10},
			{vgroup: 2, qhandle: 20},
			{vgroup: 3, qhandle: 30},
		}},
	}
	if r.Next(context.Background()) {
		t.Fatal("Next advanced despite a failed leg fetch")
	}
	if r.Err() == nil || !strings.Contains(r.Err().Error(), "first leg fetch failed") {
		t.Fatalf("Rows2x.Err = %v, want first-leg FETCH error; reads=%d calls=%#v", r.Err(), fake.reads, fake.calls)
	}
	want := []legacy2xFetchCall{
		{vgroup: 1, handle: 10},
		{vgroup: 1, handle: 10, free: true},
		{vgroup: 2, handle: 20, free: true},
		{vgroup: 3, handle: 30, free: true},
	}
	if len(fake.calls) != len(want) {
		t.Fatalf("fetch calls = %#v, want %#v", fake.calls, want)
	}
	for i := range want {
		if fake.calls[i] != want[i] {
			t.Fatalf("fetch call %d = %#v, want %#v", i, fake.calls[i], want[i])
		}
	}
	if r.merge != nil {
		t.Fatal("failed Rows2x retained merge handles")
	}
}

func TestRows2xMergedFetchSkipsEmptyVgroupLegs(t *testing.T) {
	fake := &legacy2xFetchFake{rsp: proto.LegacyRetrieveRsp{Completed: 1, Data: []byte{0, 0, 0, 0}}}
	r := &Rows2x{
		conn: fake,
		merge: &legacy2xMerge{limit: -1, legs: []legacy2xMergeLeg{
			{vgroup: 1, qhandle: 10},
			{vgroup: 2, qhandle: 20},
		}},
	}
	if r.Next(context.Background()) {
		t.Fatal("Next advanced despite both vgroup legs being empty")
	}
	if r.Err() != nil {
		t.Fatalf("Rows2x.Err = %v, want nil for empty legs", r.Err())
	}
	want := []legacy2xFetchCall{{vgroup: 1, handle: 10}, {vgroup: 2, handle: 20}}
	if len(fake.calls) != len(want) {
		t.Fatalf("fetch calls = %#v, want %#v", fake.calls, want)
	}
	for i := range want {
		if fake.calls[i] != want[i] {
			t.Fatalf("fetch call %d = %#v, want %#v", i, fake.calls[i], want[i])
		}
	}
}

func TestRows2xMergedFetchFailureSkipsCompletedEmptyLeg(t *testing.T) {
	fake := &legacy2xEmptyThenFailFake{}
	r := &Rows2x{
		conn: fake,
		merge: &legacy2xMerge{limit: -1, legs: []legacy2xMergeLeg{
			{vgroup: 1, qhandle: 10},
			{vgroup: 2, qhandle: 20},
			{vgroup: 3, qhandle: 30},
		}},
	}
	if r.Next(context.Background()) {
		t.Fatal("Next advanced despite a failed later leg")
	}
	if r.Err() == nil || !strings.Contains(r.Err().Error(), "next leg fetch failed") {
		t.Fatalf("Rows2x.Err = %v, want next-leg FETCH error", r.Err())
	}
	want := []legacy2xFetchCall{
		{vgroup: 1, handle: 10},
		{vgroup: 2, handle: 20},
		{vgroup: 2, handle: 20, free: true},
		{vgroup: 3, handle: 30, free: true},
	}
	if len(fake.calls) != len(want) {
		t.Fatalf("fetch calls = %#v, want %#v", fake.calls, want)
	}
	for i := range want {
		if fake.calls[i] != want[i] {
			t.Fatalf("fetch call %d = %#v, want %#v", i, fake.calls[i], want[i])
		}
	}
}

func TestRows2xMergedContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := &Rows2x{merge: &legacy2xMerge{}}
	if r.Next(ctx) {
		t.Fatal("canceled merged rows unexpectedly advanced")
	}
	if !errors.Is(r.Err(), context.Canceled) {
		t.Fatalf("Rows2x.Err = %v, want context.Canceled", r.Err())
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
