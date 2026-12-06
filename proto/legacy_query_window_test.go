package proto

// INTERVAL/SESSION window request goldens: tcpdump captures of the taos CLI
// against the docker 2.6.0.12 (testdata/legacy_q_iv_*.bin,
// legacy_q_session_*.bin, table win10 of tdgo_fan6, uid 0x000900000102b87d,
// tid 1, vgroup 9). Every window plan carries the TS func16 expression as the
// first output (res 9/8, interBytes 0, resColId 0), keeps the aggregate
// expressions byte-identical to their non-window forms, clears simpleAgg,
// forces the STableIdInfo key to INT64_MIN, and ends with the single window
// operator OP_TimeWindow (11) or OP_SessionWindow (12) in place of
// OP_Aggregate. An INTERVAL's unit letters are serialized even when the
// sliding/offset values are zero; a SESSION zeroes the whole SInterval side
// and only carries the gap in SSessionWindow.

import (
	"os"
	"testing"
)

func TestEncodeLegacyQueryWindowGoldens(t *testing.T) {
	const winUID, winTID, winVG = uint64(2533274807351421), int32(1), int32(9)
	tsExpr := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8, Agg: true, Fn: legacyFuncTs, ColType: 9, ColBytes: 8}
	countStar := LegacyQueryCol{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncCount, ColType: 9, ColBytes: 8}
	intv := func(iv, sl, of int64) *LegacyQueryWindow {
		return &LegacyQueryWindow{Interval: iv, IntervalUnit: 's', Sliding: sl, SlidingUnit: 's', Offset: of, OffsetUnit: 's'}
	}
	sess := func(gap int64) *LegacyQueryWindow {
		return &LegacyQueryWindow{SessionGap: gap}
	}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_iv_count.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  " select count(*) from win10 interval(2s);",
		}},
		{"testdata/legacy_q_iv_count_offset.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(3000, 3000, 1000),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  " select count(*) from win10 interval(3s,1s);",
		}},
		{"testdata/legacy_q_iv_count_sliding.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 1000, 0),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  " select count(*) from win10 interval(2s) sliding(1s);",
		}},
		{"testdata/legacy_q_iv_count_sum.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Cols: []LegacyQueryCol{tsExpr, countStar,
				{ColID: 1, Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncSum, ColType: 4, ColBytes: 4}},
			SQL: " select count(*), sum(v) from win10 interval(2s);",
		}},
		{"testdata/legacy_q_iv_first_last.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(3000, 3000, 0),
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncFirst, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncLast, ColType: 4, ColBytes: 4}},
			SQL: " select first(v), last(v) from win10 interval(3s);",
		}},
		{"testdata/legacy_q_iv_first_last_sliding.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(3000, 1000, 0),
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncFirst, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncLast, ColType: 4, ColBytes: 4}},
			SQL: " select first(v), last(v) from win10 interval(3s) sliding(1s);",
		}},
		{"testdata/legacy_q_iv_6agg.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			TimeWindowInterpo: true, // twa in the plan: timeWindowInterpoRequired
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 1, Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncCount, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncSum, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncAvg, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncMin, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncMax, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncTwa, ColType: 4, ColBytes: 4}},
			SQL: " select count(v), sum(v), avg(v), min(v), max(v), twa(v) from win10 interval(2s);",
		}},
		{"testdata/legacy_q_iv_count_filter.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Cols:       []LegacyQueryCol{tsExpr, countStar},
			FilterCols: []LegacyQueryCol{{ColID: 1, Type: 4, Bytes: 4}},
			ColCond:    mustTree(t, gt(LegacyRelGreater, col(1, LegacyTypeInt, 4, "v"), ival(3))),
			SQL:        " select count(*) from win10 where v > 3 interval(2s);",
		}},
		{"testdata/legacy_q_session_count.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: sess(2000),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  " select count(*) from win10 session(ts,2s);",
		}},
		{"testdata/legacy_q_session_count_a.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: sess(500),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  " select count(*) from win10 session(ts,500a);",
		}},
	} {
		got, err := EncodeLegacyQuery(tc.in)
		if err != nil {
			t.Fatalf("%s: %v", tc.file, err)
		}
		want, err := os.ReadFile(tc.file)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Errorf("%s: encoded %d bytes, capture has %d", tc.file, len(got), len(want))
			continue
		}
		for i := range got {
			if got[i] != want[i] {
				t.Errorf("%s: byte %d: got %02x want %02x", tc.file, i, got[i], want[i])
				break
			}
		}
	}
}
