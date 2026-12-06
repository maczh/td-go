package proto

// Super-table INTERVAL window fan-out request goldens: tcpdump captures of the
// taos CLI against the docker 2.6.0.12 (testdata/legacy_q_sw_*.bin, the stable
// tdgo_sw.sw, uid 0xf5bbd4848a0367c7, vgroups 11/12; the vg11 leg is stored,
// the vg12 legs differ only in the SMsgHead vgId byte). Every window leg keeps
// the stable uid in STableIdInfo with tid 0 and key INT64_MIN, replaces the
// aggregate operator with OP_MultiTableTimeInterval (15), keeps the selectivity
// expressions in their stable fan-out partial form (fn25/26, BINARY results),
// projects tbname as TSDB_FUNC_TAG_DUMMY (18) with the PROJECTION_QUERY bit
// set, and appends OP_Limit to the operator array when a LIMIT is present.

import (
	"os"
	"testing"
)

func TestEncodeLegacyQueryStableWindowGoldens(t *testing.T) {
	const swUID, swVG = uint64(0xf5bbd4848a0367c7), int32(11)
	tsExpr := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8, Agg: true, Fn: legacyFuncTs, ColType: 9, ColBytes: 8}
	countStar := LegacyQueryCol{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncCount, ColType: 9, ColBytes: 8}
	intv := func(iv, sl, of int64) *LegacyQueryWindow {
		return &LegacyQueryWindow{Interval: iv, IntervalUnit: 's', Sliding: sl, SlidingUnit: 's', Offset: of, OffsetUnit: 's'}
	}
	cityTag := LegacyQueryCol{ColID: 3, Type: 8, Bytes: 10, Tag: true}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_sw_count.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(2000, 2000, 0),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_sw.sw interval(2s);",
		}},
		{"testdata/legacy_q_sw_4agg.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(3000, 3000, 0),
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 1, Type: 8, Bytes: 20, Agg: true, Fn: legacyFuncFirstDst, ColType: 6, ColBytes: 4},
				{ColID: 1, Type: 8, Bytes: 20, Agg: true, Fn: legacyFuncLastDst, ColType: 6, ColBytes: 4},
				{ColID: 2, Type: 8, Bytes: 16, Agg: true, Fn: legacyFuncSum, ColType: 4, ColBytes: 4},
				countStar},
			SQL: "select first(cur),last(cur),sum(vol),count(*) from tdgo_sw.sw interval(3s);",
		}},
		{"testdata/legacy_q_sw_colcond.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(2000, 2000, 0),
			Cols:       []LegacyQueryCol{tsExpr, countStar},
			FilterCols: []LegacyQueryCol{{ColID: 2, Type: 4, Bytes: 4}},
			ColCond:    mustTree(t, gt(LegacyRelGreater, col(2, LegacyTypeInt, 4, "vol"), ival(25))),
			SQL:        "select count(*) from tdgo_sw.sw where vol>25 interval(2s);",
		}},
		{"testdata/legacy_q_sw_tagcond.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(2000, 2000, 0),
			Cols:    []LegacyQueryCol{tsExpr, countStar},
			TagCols: []LegacyQueryCol{cityTag},
			TagCond: mustTree(t, gt(LegacyRelEqual, col(3, LegacyTypeBinary, 10, "city"), sval("a"))),
			SQL:     "select count(*) from tdgo_sw.sw where city='a' interval(2s);",
		}},
		{"testdata/legacy_q_sw_offset.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(2000, 2000, 1000),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_sw.sw interval(2s,1s);",
		}},
		{"testdata/legacy_q_sw_sliding.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(4000, 2000, 0),
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_sw.sw interval(4s) sliding(2s);",
		}},
		{"testdata/legacy_q_sw_limit.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(2000, 2000, 0),
			Limit: 3,
			Cols:  []LegacyQueryCol{tsExpr, countStar},
			SQL:   "select count(*) from tdgo_sw.sw interval(2s) limit 3;",
		}},
		{"testdata/legacy_q_sw_minmaxavg.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(3000, 3000, 0),
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 2, Type: 8, Bytes: 8, Agg: true, Fn: legacyFuncMin, ColType: 4, ColBytes: 4},
				{ColID: 2, Type: 8, Bytes: 8, Agg: true, Fn: legacyFuncMax, ColType: 4, ColBytes: 4},
				{ColID: 2, Type: 8, Bytes: 16, Agg: true, Fn: legacyFuncAvg, ColType: 4, ColBytes: 4}},
			SQL: "select min(vol),max(vol),avg(vol) from tdgo_sw.sw interval(3s);",
		}},
		{"testdata/legacy_q_sw_tbname_first.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(2000, 2000, 0),
			IncludeTbname: true,
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 1, Type: 8, Bytes: 20, Agg: true, Fn: legacyFuncFirstDst, ColType: 6, ColBytes: 4}},
			SQL: "select tbname,first(cur) from tdgo_sw.sw interval(2s);",
		}},
		{"testdata/legacy_q_sw_spread.bin", LegacyQueryInput{
			VGroupId: swVG, UID: swUID, Order: 1, Aggregate: true, StableScan: true, Window: intv(2000, 2000, 0),
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 2, Type: 8, Bytes: 24, Agg: true, Fn: legacyFuncSpread, ColType: 4, ColBytes: 4}},
			SQL: "select spread(vol) from tdgo_sw.sw interval(2s);",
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
