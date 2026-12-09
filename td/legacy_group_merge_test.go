package td

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/maczh/td-go/v2/proto"
)

func TestEncodeLegacyGroupKeyIsTypedAndStable(t *testing.T) {
	a, err := encodeLegacyGroupKey(proto.LegacyTableRow{int64(7), "x"}, []int{0, 1})
	if err != nil {
		t.Fatal(err)
	}
	b, err := encodeLegacyGroupKey(proto.LegacyTableRow{int64(7), "x"}, []int{0, 1})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatalf("same group values encoded differently: %x != %x", a, b)
	}
	c, err := encodeLegacyGroupKey(proto.LegacyTableRow{uint64(7), "x"}, []int{0, 1})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(a, c) {
		t.Fatal("signed and unsigned group values must remain distinct")
	}
}

func TestEncodeLegacyGroupKeyRejectsInvalidInput(t *testing.T) {
	if _, err := encodeLegacyGroupKey(proto.LegacyTableRow{int64(1)}, nil); err == nil {
		t.Fatal("empty group key accepted")
	}
	if _, err := encodeLegacyGroupKey(proto.LegacyTableRow{int64(1)}, []int{1}); err == nil {
		t.Fatal("out-of-range group column accepted")
	}
}

func TestMergeLegacyGroupRowsIsStable(t *testing.T) {
	legs := []legacyGroupMergeLeg{
		{rows: []proto.LegacyTableRow{{"a", int64(1)}, {"c", int64(3)}}, keys: [][]byte{[]byte("a"), []byte("c")}},
		{rows: []proto.LegacyTableRow{{"a", int64(2)}, {"b", int64(4)}}, keys: [][]byte{[]byte("a"), []byte("b")}},
	}
	rows, err := mergeLegacyGroupRows(legs)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 4 || rows[0][1] != int64(1) || rows[1][1] != int64(2) || rows[2][1] != int64(4) || rows[3][1] != int64(3) {
		t.Fatalf("unexpected merged rows: %#v", rows)
	}
}

func TestMergeLegacyGroupedPartials(t *testing.T) {
	rows, err := mergeLegacyGroupedPartials(
		[]proto.LegacyTableRow{{"a", int64(1), int64(2)}, {"b", int64(1), int64(3)}, {"a", int64(1), int64(4)}},
		[]int{0},
		[]proto.LegacyQueryCol{{Fn: 0}, {Fn: 1}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0][0] != "a" || rows[0][1] != int64(2) || rows[0][2] != int64(6) || rows[1][0] != "b" {
		t.Fatalf("unexpected grouped partials: %#v", rows)
	}
}

func TestLegacyGroupedPartialMergerConsumesRowsIncrementally(t *testing.T) {
	merger := newLegacyGroupedPartialMerger(
		[]int{0},
		[]proto.LegacyQueryCol{{Fn: 0}, {Fn: 1}},
	)
	for _, row := range []proto.LegacyTableRow{
		{"a", int64(1), int64(2)},
		{"b", int64(1), int64(3)},
		{"a", int64(1), int64(4)},
	} {
		if err := merger.Add(row); err != nil {
			t.Fatal(err)
		}
	}
	rows := merger.Rows()
	if len(rows) != 2 || rows[0][0] != "a" || rows[0][1] != int64(2) || rows[0][2] != int64(6) || rows[1][0] != "b" {
		t.Fatalf("incremental grouped partials = %#v", rows)
	}
}

func TestLegacyGroupedPartialMergerCopiesByteSliceKeys(t *testing.T) {
	key := []byte("group-a")
	merger := newLegacyGroupedPartialMerger([]int{0}, nil)
	if err := merger.Add(proto.LegacyTableRow{key}); err != nil {
		t.Fatal(err)
	}
	copy(key, "changed")
	rows := merger.Rows()
	if len(rows) != 1 || string(rows[0][0].([]byte)) != "group-a" {
		t.Fatalf("byte-slice group key retained fetch buffer: %#v", rows)
	}
	rows[0][0].([]byte)[0] = 'X'
	if again := merger.Rows(); len(again) != 1 || string(again[0][0].([]byte)) != "group-a" {
		t.Fatalf("mutating returned group rows changed merger state: %#v", again)
	}
}

func TestLegacyGroupedPartialMergerRejectsShortAndUnsupportedPartials(t *testing.T) {
	merger := newLegacyGroupedPartialMerger([]int{0}, []proto.LegacyQueryCol{{Fn: 0}})
	if err := merger.Add(proto.LegacyTableRow{"key"}); err == nil {
		t.Fatal("short grouped partial row was accepted")
	}
	unsupported := newLegacyGroupedPartialMerger([]int{0}, []proto.LegacyQueryCol{{Fn: 99}})
	if err := unsupported.Add(proto.LegacyTableRow{"key", int64(1)}); err == nil {
		t.Fatal("unsupported grouped aggregate function was accepted")
	}
}

func TestLegacyGroupedPartialMergerCombinesMixedAggregatePartials(t *testing.T) {
	avg := func(sum float64, count int64) []byte {
		b := make([]byte, 16)
		binary.LittleEndian.PutUint64(b, math.Float64bits(sum))
		binary.LittleEndian.PutUint64(b[8:], uint64(count))
		return b
	}
	extrema := func(value int32) []byte {
		b := make([]byte, 5)
		binary.LittleEndian.PutUint32(b, uint32(value))
		b[4] = ','
		return b
	}
	spread := func(min, max float64) []byte {
		b := make([]byte, 17)
		binary.LittleEndian.PutUint64(b, math.Float64bits(min))
		binary.LittleEndian.PutUint64(b[8:], math.Float64bits(max))
		b[16] = 1
		return b
	}
	firstLast := func(value int32, ts int64) []byte {
		b := make([]byte, 20)
		binary.LittleEndian.PutUint32(b, uint32(value))
		b[4] = ','
		binary.LittleEndian.PutUint64(b[12:], uint64(ts))
		return b
	}
	aggs := []proto.LegacyQueryCol{
		{Fn: 0},
		{Fn: 1, Type: int16(proto.LegacyTypeInt)},
		{Fn: 2},
		{Fn: 3, ColType: int16(proto.LegacyTypeInt), ColBytes: 4},
		{Fn: 4, ColType: int16(proto.LegacyTypeInt), ColBytes: 4},
		{Fn: proto.LegacyFuncSpread},
		{Fn: proto.LegacyFuncFirstDst, ColType: int16(proto.LegacyTypeInt), ColBytes: 4},
		{Fn: proto.LegacyFuncLastDst, ColType: int16(proto.LegacyTypeInt), ColBytes: 4},
	}
	merger := newLegacyGroupedPartialMerger([]int{0}, aggs)
	for _, row := range []proto.LegacyTableRow{
		{"east", int64(2), int64(10), avg(10, 2), extrema(5), extrema(5), spread(1, 5), firstLast(11, 100), firstLast(11, 100)},
		{"east", int64(3), int64(20), avg(20, 3), extrema(3), extrema(8), spread(0, 10), firstLast(22, 90), firstLast(22, 90)},
	} {
		if err := merger.Add(row); err != nil {
			t.Fatal(err)
		}
	}
	got := merger.Rows()
	if len(got) != 1 || len(got[0]) != 9 {
		t.Fatalf("mixed aggregate rows = %#v", got)
	}
	want := []any{"east", int64(5), int64(30), float64(6), int32(3), int32(8), float64(10), int32(22), int32(11)}
	for i := range want {
		if got[0][i] != want[i] {
			t.Errorf("merged column %d = %#v, want %#v", i, got[0][i], want[i])
		}
	}
}

func TestSortLegacyGroupedRowsUsesTypedKeysAndNullOrder(t *testing.T) {
	rows := []proto.LegacyTableRow{{int64(10)}, {int64(2)}, {nil}, {int64(-1)}}
	if err := sortLegacyGroupedRows(rows, []int{0}, false); err != nil {
		t.Fatal(err)
	}
	want := []any{nil, int64(-1), int64(2), int64(10)}
	for i := range want {
		if rows[i][0] != want[i] {
			t.Fatalf("ascending rows = %#v, want key %v at %d", rows, want[i], i)
		}
	}
	if err := sortLegacyGroupedRows(rows, []int{0}, true); err != nil {
		t.Fatal(err)
	}
	want = []any{int64(10), int64(2), int64(-1), nil}
	for i := range want {
		if rows[i][0] != want[i] {
			t.Fatalf("descending rows = %#v, want key %v at %d", rows, want[i], i)
		}
	}
}

func TestSortLegacyGroupedRowsRejectsMismatchedKeyTypes(t *testing.T) {
	rows := []proto.LegacyTableRow{{int64(1)}, {"1"}}
	if err := sortLegacyGroupedRows(rows, []int{0}, false); err == nil {
		t.Fatal("mismatched key types accepted")
	}
}

func TestLegacyGroupFieldResolvesStableTagIndex(t *testing.T) {
	meta := proto.LegacyTableMeta{
		Columns: []proto.LegacyField{{Name: "ts", ColId: 0}, {Name: "v", ColId: 1}},
		Tags:    []proto.LegacyField{{Name: "gid", ColId: 2}},
	}
	field, index, tag, ok := legacyGroupField(meta, "GID")
	if !ok || !tag || index != 0 || field.ColId != 2 {
		t.Fatalf("tag group field = %+v, index=%d, tag=%v, ok=%v", field, index, tag, ok)
	}
	col, index, tag, ok := legacyGroupField(meta, "v")
	if !ok || tag || index != 1 || col.ColId != 1 {
		t.Fatalf("column group field = %+v, index=%d, tag=%v, ok=%v", col, index, tag, ok)
	}
	if _, _, _, ok := legacyGroupField(meta, "missing"); ok {
		t.Fatal("unknown group field resolved")
	}
}
