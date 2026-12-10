package td

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/maczh/td-go/v2/proto"
)

func modePartial(entries ...struct {
	value int32
	count int64
}) []byte {
	b := make([]byte, 4+len(entries)*12)
	binary.LittleEndian.PutUint32(b, uint32(len(entries)))
	for i, e := range entries {
		o := 4 + i*12
		binary.LittleEndian.PutUint64(b[o:], uint64(e.count))
		binary.LittleEndian.PutUint32(b[o+8:], uint32(e.value))
	}
	return b
}

func TestLegacy2xModePartialMergeAndValidation(t *testing.T) {
	var acc legacy2xAggAcc
	acc.col = proto.LegacyQueryCol{Fn: proto.LegacyFuncMode, ColType: int16(proto.LegacyTypeInt), ColBytes: 4}
	if err := acc.add(modePartial(struct {
		value int32
		count int64
	}{1, 2}, struct {
		value int32
		count int64
	}{2, 3})); err != nil {
		t.Fatal(err)
	}
	if err := acc.add(modePartial(struct {
		value int32
		count int64
	}{1, 4})); err != nil {
		t.Fatal(err)
	}
	if got := acc.finish(); got != int32(1) {
		t.Fatalf("merged mode = %#v, want int32(1)", got)
	}
	if err := acc.add([]byte{1, 0, 0, 0, 1}); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("truncated mode partial error = %v, want Err2xWireFormat", err)
	}
}

func TestLegacy2xStableModePartialMatchesClientNullResult(t *testing.T) {
	var acc legacy2xAggAcc
	acc.col = proto.LegacyQueryCol{Type: int16(proto.LegacyTypeBinary), Fn: proto.LegacyFuncMode, ColType: int16(proto.LegacyTypeInt), ColBytes: 4}
	partial := modePartial(struct {
		value int32
		count int64
	}{7, 2})
	if err := acc.add(partial); err != nil {
		t.Fatalf("validate stable MODE partial: %v", err)
	}
	if got := acc.finish(); got != nil {
		t.Fatalf("stable MODE result = %#v, want NULL per 2.6 C client", got)
	}
}

func TestLegacy2xModePartialWidthMatchesClientLimit(t *testing.T) {
	for _, tc := range []struct {
		bytes int32
		want  int32
	}{
		{bytes: 4, want: 120004},
		{bytes: 100, want: 1 << 20},
		{bytes: (1 << 20) + 1, want: 1 << 20},
		{bytes: 1 << 20, want: 1 << 20},
	} {
		if got := legacy2xModePartialBytes(tc.bytes); got != tc.want {
			t.Fatalf("mode partial width for input %d = %d, want %d", tc.bytes, got, tc.want)
		}
	}
}

func legacyRatePartial(firstValue float64, firstKey int64, lastValue float64, lastKey int64, correction float64, hasResult byte) []byte {
	b := make([]byte, 48)
	binary.LittleEndian.PutUint64(b, math.Float64bits(correction))
	binary.LittleEndian.PutUint64(b[8:], math.Float64bits(firstValue))
	binary.LittleEndian.PutUint64(b[16:], uint64(firstKey))
	binary.LittleEndian.PutUint64(b[24:], math.Float64bits(lastValue))
	binary.LittleEndian.PutUint64(b[32:], uint64(lastKey))
	b[40] = hasResult
	return b
}

func TestLegacy2xRatePartialFinalizeAndValidation(t *testing.T) {
	var acc legacy2xAggAcc
	acc.col = proto.LegacyQueryCol{Fn: proto.LegacyFuncRate, ParamK: 0}
	partial := legacyRatePartial(10, 1000, 20, 1500, 0, ',')
	if err := acc.add(partial); err != nil {
		t.Fatal(err)
	}
	if got := acc.finish(); got != float64(20) {
		t.Fatalf("millisecond rate = %#v, want 20", got)
	}
	acc.col.ParamK = 1 // microsecond database ticks
	partial = legacyRatePartial(10, 1_000_000, 20, 1_500_000, 0, ',')
	if err := acc.add(partial); err != nil {
		t.Fatal(err)
	}
	if got := acc.finish(); got != float64(20) {
		t.Fatalf("microsecond rate = %#v, want 20", got)
	}
	if err := acc.add(make([]byte, 47)); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("short RATE partial error = %v, want Err2xWireFormat", err)
	}
	badIRate := legacyRatePartial(10, 1, 20, 2, 0, ',')
	badIRate[41] = 1
	if err := acc.add(badIRate); !errors.Is(err, Err2xOutsideSubset) {
		t.Fatalf("IRATE partial error = %v, want Err2xOutsideSubset", err)
	}
	var empty legacy2xAggAcc
	empty.col = proto.LegacyQueryCol{Fn: proto.LegacyFuncRate}
	if got := empty.finish(); got != nil {
		t.Fatalf("empty RATE = %#v, want NULL", got)
	}
}

func TestLegacy2xAggregateMergeDistinguishesNullFromMalformed(t *testing.T) {
	for _, tc := range []struct {
		name  string
		col   proto.LegacyQueryCol
		bad   any
		empty any
	}{
		{
			name:  "min",
			col:   proto.LegacyQueryCol{Fn: 3, ColBytes: 4, ColType: int16(proto.LegacyTypeInt)},
			bad:   []byte{1, 2, 3},
			empty: []byte{0, 0, 0, 0, 0}, // DATA_SET_FLAG is clear: this vnode has no result.
		},
		{
			name:  "spread",
			col:   proto.LegacyQueryCol{Fn: proto.LegacyFuncSpread},
			bad:   []byte{1, 2, 3},
			empty: make([]byte, 17), // hasResult is clear.
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var acc legacy2xAggAcc
			acc.col = tc.col
			if err := acc.add(nil); err != nil || acc.finish() != nil {
				t.Fatalf("NULL partial: add error = %v, result = %#v", err, acc.finish())
			}
			if err := acc.add(tc.empty); err != nil || acc.finish() != nil {
				t.Fatalf("empty partial: add error = %v, result = %#v", err, acc.finish())
			}
			if err := acc.add(tc.bad); !errors.Is(err, Err2xWireFormat) {
				t.Fatalf("malformed partial error = %v, want Err2xWireFormat", err)
			}
		})
	}
}

func TestLegacy2xNumericAggregatePartialValidation(t *testing.T) {
	var count legacy2xAggAcc
	count.col = proto.LegacyQueryCol{Fn: 0}
	if err := count.add(int64(2)); err != nil {
		t.Fatal(err)
	}
	if err := count.add(int64(3)); err != nil || count.finish() != int64(5) {
		t.Fatalf("count merge = %v, err=%v; want 5", count.finish(), err)
	}
	if err := count.add("not a numeric partial"); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("invalid COUNT partial error = %v, want Err2xWireFormat", err)
	}
	if err := count.add(float64(1)); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("floating COUNT partial error = %v, want Err2xWireFormat", err)
	}
	if err := count.add(int64(-1)); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("negative COUNT partial error = %v, want Err2xWireFormat", err)
	}

	var overflow legacy2xAggAcc
	overflow.col = proto.LegacyQueryCol{Fn: 0}
	if err := overflow.add(int64(math.MaxInt64)); err != nil {
		t.Fatal(err)
	}
	if err := overflow.add(int64(1)); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("overflowing COUNT partial error = %v, want Err2xWireFormat", err)
	}
}

func TestLegacy2xAveragePartialRejectsNegativeAndOverflowCounts(t *testing.T) {
	partial := func(count int64) []byte {
		b := make([]byte, 16)
		binary.LittleEndian.PutUint64(b, math.Float64bits(10))
		binary.LittleEndian.PutUint64(b[8:], uint64(count))
		return b
	}
	for _, tc := range []struct {
		name string
		vals [][]byte
	}{
		{name: "negative", vals: [][]byte{partial(-1)}},
		{name: "overflow", vals: [][]byte{partial(math.MaxInt64), partial(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var acc legacy2xAggAcc
			acc.col = proto.LegacyQueryCol{Fn: 2}
			for i, value := range tc.vals {
				err := acc.add(value)
				if i < len(tc.vals)-1 && err != nil {
					t.Fatal(err)
				}
				if i == len(tc.vals)-1 && !errors.Is(err, Err2xWireFormat) {
					t.Fatalf("final average partial error = %v, want Err2xWireFormat", err)
				}
			}
		})
	}
}

func TestLegacy2xSumPartialRejectsInvalidResultFlag(t *testing.T) {
	var acc legacy2xAggAcc
	acc.col = proto.LegacyQueryCol{Fn: 1, Type: int16(proto.LegacyTypeBinary), ColType: int16(proto.LegacyTypeInt)}
	partial := make([]byte, 9)
	partial[8] = 2
	if err := acc.add(partial); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("invalid SUM result flag error = %v, want Err2xWireFormat", err)
	}
	partial[8] = ','
	if err := acc.add(partial); err != nil {
		t.Fatalf("DATA_SET_FLAG comma sentinel was rejected: %v", err)
	}
}

func TestLegacy2xFirstLastAccumulatorCopiesWinningValue(t *testing.T) {
	partial := make([]byte, 20)
	binary.LittleEndian.PutUint32(partial, 42)
	partial[4] = ','
	binary.LittleEndian.PutUint64(partial[12:], 100)
	var acc legacy2xAggAcc
	acc.col = proto.LegacyQueryCol{Fn: proto.LegacyFuncFirstDst, ColType: int16(proto.LegacyTypeInt), ColBytes: 4}
	if err := acc.add(partial); err != nil {
		t.Fatal(err)
	}
	for i := range partial {
		partial[i] = 0
	}
	if got := acc.finish(); got != int32(42) {
		t.Fatalf("FIRST result after input buffer reuse = %#v, want int32(42)", got)
	}
}

func TestLegacy2xHyperLogLogPartialMerge(t *testing.T) {
	var acc legacy2xAggAcc
	acc.col = proto.LegacyQueryCol{Fn: proto.LegacyFuncHyperLogLog}
	if err := acc.add(make([]byte, legacy2xHLLBuckets)); err != nil {
		t.Fatal(err)
	}
	if got := acc.finish(); got != uint64(0) {
		t.Fatalf("empty sketch estimate = %#v, want uint64(0)", got)
	}
	left, right := make([]byte, legacy2xHLLBuckets), make([]byte, legacy2xHLLBuckets)
	left[7], right[7] = 2, 5
	left[12], right[12] = 4, 1
	if err := acc.add(left); err != nil {
		t.Fatal(err)
	}
	if err := acc.add(right); err != nil {
		t.Fatal(err)
	}
	merged := make([]byte, legacy2xHLLBuckets)
	merged[7], merged[12] = 5, 4
	if got, want := acc.finish(), legacy2xHLLCount(merged); got != want {
		t.Fatalf("merged estimate = %#v, want %#v", got, want)
	}
	if err := acc.add(make([]byte, legacy2xHLLBuckets-1)); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("short sketch error = %v, want Err2xWireFormat", err)
	}
	badRank := make([]byte, legacy2xHLLBuckets)
	badRank[3] = 52
	if err := acc.add(badRank); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("invalid rank error = %v, want Err2xWireFormat", err)
	}
}
