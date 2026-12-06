package proto

import (
	"encoding/binary"
	"os"
	"testing"
)

// nval is an NCHAR VALUE leaf: the C client converts the SQL literal with
// taosMbsToUcs4 and the serialized payload is UCS-4 code points (the captured
// tagCond of `where note = '北京'` carries 17 53 00 00 ac 4e 00 00).
func nval(s string) *LegacyExprNode {
	runes := []rune(s)
	b := make([]byte, 0, 4*len(runes))
	for _, r := range runes {
		b = binary.LittleEndian.AppendUint32(b, uint32(r))
	}
	return &LegacyExprNode{Val: &LegacyExprVal{NType: uint32(LegacyTypeNChar), Text: string(b)}}
}

// The captures below are SQueryTableMsg bodies of the 2.6.0.12 C client for
// selectivity-function and NCHAR-tag statements (tcpdump of taos against the
// docker 2.6.0.12, testdata/legacy_q_agg_*.bin and legacy_q_tag_nchar_*.bin).
// Encoding the same inputs must reproduce them byte for byte: the aggregate
// expressions (COUNT funcId 0 / SUM funcId 1 with BIGINT/DOUBLE result
// typing), the queryType without PROJECTION_QUERY, the ts-first derived
// tableCols read set, and the NCHAR tag projection and tagCond literal.
func TestEncodeLegacyQueryAggGoldens(t *testing.T) {
	const d1UID, d1TID = uint64(1688849877061629), int32(1)
	const m6UID = uint64(17489292474156338304)
	const msUID = uint64(18446744073709551616 - 917072480743398606)
	tsCol := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8}
	curCol := LegacyQueryCol{ColID: 1, Type: 6, Bytes: 4}
	countStar := LegacyQueryCol{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8}
	noteTag := LegacyQueryCol{ColID: 2, Type: 10, Bytes: 66, Tag: true}
	noteTagCol := LegacyQueryCol{ColID: 2, Type: 10, Bytes: 66}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_agg_count_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{countStar},
			SQL:  "select count(*) from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_agg_count_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{countStar},
			SQL:  " select count(*) from tdgo_fan6.m6;",
		}},
		{"testdata/legacy_q_agg_sum_count.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: 1, ColType: 6, ColBytes: 4},
				countStar,
			},
			SQL: " select sum(cur), count(*) from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_agg_colcond.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols:       []LegacyQueryCol{countStar},
			FilterCols: []LegacyQueryCol{curCol},
			ColCond:    mustTree(t, gt(LegacyRelGreater, col(1, LegacyTypeFloat, 4, "cur"), ival(2))),
			SQL:        " select count(*) from tdgo_fan6.d1 where cur > 2;",
		}},
		{"testdata/legacy_q_tag_nchar_cond.bin", LegacyQueryInput{
			VGroupId: 8, UID: msUID, TID: 0, Order: 1, StableScan: true,
			Cols:    []LegacyQueryCol{tsCol, noteTag},
			TagCols: []LegacyQueryCol{noteTagCol},
			TagCond: mustTree(t, gt(LegacyRelEqual, col(2, LegacyTypeNChar, 66, "note"), nval("北京"))),
			SQL:     " select ts, note from tdgo_fan6.ms where note = '北京';",
		}},
		{"testdata/legacy_q_tag_nchar_prj.bin", LegacyQueryInput{
			VGroupId: 8, UID: msUID, TID: 0, Order: 1, StableScan: true,
			Cols:    []LegacyQueryCol{noteTag, curCol},
			TagCols: []LegacyQueryCol{noteTagCol},
			SQL:     " select note, cur from tdgo_fan6.ms;",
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

// The captures below extend the aggregate goldens to avg/min/max/first/last
// (tcpdump of taos against the docker 2.6.0.12, testdata/legacy_q_agg_{avg,
// minmax,firstlast,last,first,mix}*.bin). avg carries DOUBLE/8 on a child
// table but the 16-byte SAvgInfo partial (BINARY/16) in a super-table fan-out;
// min/max carry the value plus the 4-byte DATA_SET_FLAG (sizeof ','), and
// first/last switch to the FIRST_DST/LAST_DST partials (BINARY/colBytes+16,
// the SFirstLastInfo tail) on the fan-out. last() additionally serializes its
// DESC scan order as tVariant param[0] and sets needReverseScan.
func TestEncodeLegacyQueryAgg2Goldens(t *testing.T) {
	const d1UID, d1TID = uint64(1688849877061629), int32(1)
	const m6UID = uint64(17489292474156338304)
	const d10UID, d10TID = uint64(2251799847287836), int32(2)
	const off10UID, off10TID = uint64(2251799880916913), int32(4)
	curCol := func(ty int16, bytes int32, fn int16) LegacyQueryCol {
		return LegacyQueryCol{ColID: 1, Type: ty, Bytes: bytes, Agg: true, Fn: fn, ColType: 6, ColBytes: 4}
	}
	volCol := func(ty int16, bytes int32, fn int16) LegacyQueryCol {
		return LegacyQueryCol{ColID: 2, Type: ty, Bytes: bytes, Agg: true, Fn: fn, ColType: 4, ColBytes: 4}
	}
	noteCol := func(fn int16) LegacyQueryCol {
		return LegacyQueryCol{ColID: 1, Type: 8, Bytes: 18, Agg: true, Fn: fn, ColType: 8, ColBytes: 18}
	}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_agg_avg_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(7, 8, legacyFuncAvg)},
			SQL:  "select avg(cur) from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_agg_avg_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(8, 16, legacyFuncAvg)},
			SQL:  "select avg(cur) from tdgo_fan6.m6;",
		}},
		{"testdata/legacy_q_agg_minmax_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(6, 4, legacyFuncMin), curCol(6, 4, legacyFuncMax)},
			SQL:  "select min(cur), max(cur) from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_agg_minmax_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{volCol(8, 8, legacyFuncMin), volCol(8, 8, legacyFuncMax)},
			SQL:  "select min(vol), max(vol) from tdgo_fan6.m6;",
		}},
		{"testdata/legacy_q_agg_firstlast_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(6, 4, legacyFuncFirst), curCol(6, 4, legacyFuncLast)},
			SQL:  "select first(cur), last(cur) from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_agg_firstlast_note_child.bin", LegacyQueryInput{
			VGroupId: 8, UID: d10UID, TID: d10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{noteCol(legacyFuncFirst), noteCol(legacyFuncLast)},
			SQL:  "select first(note), last(note) from tdgo_fan6.d10;",
		}},
		{"testdata/legacy_q_agg_last_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(6, 4, legacyFuncLast)},
			SQL:  "select last(cur) from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_agg_first_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{volCol(8, 20, legacyFuncFirstDst)},
			SQL:  "select first(vol) from tdgo_fan6.m6;",
		}},
		{"testdata/legacy_q_agg_last_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{volCol(8, 20, legacyFuncLastDst)},
			SQL:  "select last(vol) from tdgo_fan6.m6;",
		}},
		{"testdata/legacy_q_agg_mix_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{
				curCol(8, 16, legacyFuncAvg), curCol(8, 8, legacyFuncMin), curCol(8, 8, legacyFuncMax),
			},
			SQL: "select avg(cur), min(cur), max(cur) from tdgo_fan6.m6;",
		}},
		// Row functions: OP_RowDataScan scan, the auto TS_DUMMY ts expression
		// (resColId 0), qType 0x08, no simpleAgg. Elapsed keeps the
		// selectivity form with interBytes 24 and @26 timeWindowInterpo.
		{"testdata/legacy_q_row_diff.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncTsDummy, ColType: 9, ColBytes: 8, RowInterBytes: 8},
				{ColID: 1, Type: 6, Bytes: 4, Fn: legacyFuncDiff, ColType: 6, ColBytes: 4},
			},
			SQL: "select diff(cur) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_row_csum.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncTsDummy, ColType: 9, ColBytes: 8, RowInterBytes: 8},
				{ColID: 2, Type: 5, Bytes: 8, Fn: legacyFuncCsum, ColType: 4, ColBytes: 4},
			},
			SQL: "select csum(vol) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_row_mavg.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncTsDummy, ColType: 9, ColBytes: 8},
				{ColID: 1, Type: 7, Bytes: 8, Fn: legacyFuncMavg, ColType: 6, ColBytes: 4, ParamK: 3},
			},
			SQL: "select mavg(cur,3) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_row_elapsed.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true, TimeWindowInterpo: true,
			Cols: []LegacyQueryCol{{ColID: 0, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncElapsed, ColType: 9, ColBytes: 8}},
			SQL:  "select elapsed(ts) from tdgo_fan6.off10;",
		}},
		// TWA(fn 14): DOUBLE result, interBytes=48 (STwaInfo) and
		// timeWindowInterpo@26 set; 2.6 bars twa on a super table.
		{"testdata/legacy_q_agg_twa.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true, TimeWindowInterpo: true,
			Cols: []LegacyQueryCol{curCol(7, 8, legacyFuncTwa)},
			SQL:  "select twa(cur) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_agg_twa_count.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true, TimeWindowInterpo: true,
			Cols: []LegacyQueryCol{
				curCol(7, 8, legacyFuncTwa),
				{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
			},
			SQL: "select twa(cur), count(*) from tdgo_fan6.off10;",
		}},
		// HyperLogLog(fn 50): single/normal-table final form, UBIGINT result,
		// interBytes 16384 (SHyperLogLogInfo registers); stables take the
		// 0x16 multi-round BINARY-partial plan (outside this subset).
		{"testdata/legacy_q_hll.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 1, Type: 14, Bytes: 8, Agg: true, Fn: legacyFuncHll, ColType: 6, ColBytes: 4}},
			SQL:  "select hyperloglog(cur) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_hll_int.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 2, Type: 14, Bytes: 8, Agg: true, Fn: legacyFuncHll, ColType: 4, ColBytes: 4}},
			SQL:  "select hyperloglog(vol) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_hll_count.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 1, Type: 14, Bytes: 8, Agg: true, Fn: legacyFuncHll, ColType: 6, ColBytes: 4},
				{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
			},
			SQL: "select hyperloglog(cur), count(*) from tdgo_fan6.off10;",
		}},
		// Mode(fn 40): single-table final form, result takes the operand
		// type/width; interBytes=(sizeof(ModeUnit 8)+colBytes)*10000+4 capped
		// at 1MiB. Stables go through the 0x16 BINARY-partial multi-round.
		{"testdata/legacy_q_mode_float.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 1, Type: 6, Bytes: 4, Agg: true, Fn: legacyFuncMode, ColType: 6, ColBytes: 4}},
			SQL:  "select mode(cur) from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_mode_binary.bin", LegacyQueryInput{
			VGroupId: 8, UID: d10UID, TID: d10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 1, Type: 8, Bytes: 18, Agg: true, Fn: legacyFuncMode, ColType: 8, ColBytes: 18}},
			SQL:  "select mode(note) from tdgo_fan6.d10;",
		}},
		{"testdata/legacy_q_mode_int.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 2, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncMode, ColType: 4, ColBytes: 4}},
			SQL:  "select mode(vol) from tdgo_fan6.off10;",
		}},
		// LeastSquares(fn 15): single/normal-table final form (2.6 bars it on
		// stables). BINARY/128 result holding the "{slop:%f, intercept:%f}"
		// VARSTR, interBytes sizeof(SLeastsquaresInfo)=128, and the start/step
		// pair as two 16-byte DOUBLE tVariants at expr+688/+704.
		{"testdata/legacy_q_leastsquares.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 1, Type: 8, Bytes: 128, Agg: true, Fn: legacyFuncLeastSqr, ColType: 6, ColBytes: 4, ParamD: 0, ParamD2: 1}},
			SQL:  "select leastsquares(cur,0,1) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_leastsquares_vol.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 2, Type: 8, Bytes: 128, Agg: true, Fn: legacyFuncLeastSqr, ColType: 4, ColBytes: 4, ParamD: 1, ParamD2: 2}},
			SQL:  "select leastsquares(vol,1,2) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_leastsquares_count.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 1, Type: 8, Bytes: 128, Agg: true, Fn: legacyFuncLeastSqr, ColType: 6, ColBytes: 4, ParamD: 0, ParamD2: 1},
				{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
			},
			SQL: "select leastsquares(cur,0,1), count(*) from tdgo_fan6.off10;",
		}},
		// Percentile(fn 6)/APercentile(fn 7): single/normal-table final form
		// only, the 2.6 client rejects both for super table queries. DOUBLE
		// result with the bound as a DOUBLE tVariant param; interBytes is
		// SPerctInfo's 40 and apercentile's 1000-entry reservoir form 9304.
		{"testdata/legacy_q_agg_percentile.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncPercentile, ColType: 6, ColBytes: 4, ParamD: 50}},
			SQL:  "select percentile(cur,50) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_agg_percentile_int.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 2, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncPercentile, ColType: 4, ColBytes: 4, ParamD: 50}},
			SQL:  "select percentile(vol,50) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_apercentile.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncAPerct, ColType: 6, ColBytes: 4, ParamD: 50}},
			SQL:  "select apercentile(cur,50) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_agg_percentile_count.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncPercentile, ColType: 6, ColBytes: 4, ParamD: 50},
				{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
			},
			SQL: "select percentile(cur,50), count(*) from tdgo_fan6.off10;",
		}},
		// Spread(fn 13): DOUBLE result, interBytes=24 (SSpreadInfo
		// {min,max,hasResult}); the stable fan-out emits one BINARY 24
		// partial per vnode. spread(ts) uses the ts operand (colId 0).
		{"testdata/legacy_q_agg_spread_ts.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 0, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncSpread, ColType: 9, ColBytes: 8}},
			SQL:  "select spread(ts) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_agg_spread_cur.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(7, 8, legacyFuncSpread)},
			SQL:  "select spread(cur) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_agg_spread_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 0, Type: 8, Bytes: 24, Agg: true, Fn: legacyFuncSpread, ColType: 9, ColBytes: 8}},
			SQL:  "select spread(ts) from tdgo_fan6.m6;",
		}},
		{"testdata/legacy_q_agg_spread_count.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				curCol(7, 8, legacyFuncSpread),
				{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
			},
			SQL: "select spread(cur), count(*) from tdgo_fan6.off10;",
		}},
		// Single-table stddev(fn 5): DOUBLE result with the 32-byte
		// SStddevInfo interBytes; the ts < X bound arrives as X-1.
		{"testdata/legacy_q_agg_stddev_child.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(7, 8, legacyFuncStddev)},
			SQL:  "select stddev(cur) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_agg_stddev_count.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				curCol(7, 8, legacyFuncStddev),
				{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
			},
			SQL: "select stddev(cur), count(*) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_agg_stddev_window.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(7, 8, legacyFuncStddev)},
			Skey: 1796544950003, Ekey: 1796544950007,
			SQL: "select stddev(cur) from tdgo_fan6.off10 where ts >= 1796544950003 and ts < 1796544950008;",
		}},
		// Rate(fn 29)/IRate(fn 30): selectivity single-row DOUBLE on child
		// tables (stables take the 0x16 multi-round partial). irate adds the
		// raw database precision as its single BIGINT tVariant param.
		{"testdata/legacy_q_rate.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{curCol(7, 8, legacyFuncRate)},
			SQL:  "select rate(cur) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_irate.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncIRate, ColType: 6, ColBytes: 4, ParamK: 0}},
			SQL:  "select irate(cur) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_rate_count.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				curCol(7, 8, legacyFuncRate),
				{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
			},
			SQL: "select rate(cur), count(*) from tdgo_fan6.off10;",
		}},
		// Derivative(fn 32): the diff-family row shape (TS_DUMMY ts expr + row
		// scan) with the client tick-converted delta and the ignore-change flag
		// as two BIGINT params (delta input is microseconds; the ms database
		// turns 1000000000us into 1000 ticks).
		{"testdata/legacy_q_derivative.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncTsDummy, ColType: 9, ColBytes: 8, RowInterBytes: 8},
				{ColID: 1, Type: 7, Bytes: 8, Fn: legacyFuncDerivative, ColType: 6, ColBytes: 4, ParamK: 1000, ParamK2: 1},
			},
			SQL: "select derivative(cur,1000000000,1) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_derivative_vol.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncTsDummy, ColType: 9, ColBytes: 8, RowInterBytes: 8},
				{ColID: 2, Type: 7, Bytes: 8, Fn: legacyFuncDerivative, ColType: 4, ColBytes: 4, ParamK: 2000, ParamK2: 0},
			},
			SQL: "select derivative(vol,2000000000,0) from tdgo_fan6.off10;",
		}},
		// StateCount(fn 42)/StateDuration(fn 43): the row-scan plan prefixes two
		// TSDB_FUNC_PRJ expressions (ts with resColId 0, the operand as a
		// numbered intermediate) instead of the diff-family TS_DUMMY, carries
		// the operator as a BINARY tVariant whose string rides after the expr
		// blocks, the threshold as BIGINT/DOUBLE per literal kind, and
		// stateduration a third BIGINT unit-tick param (1s of ms ticks).
		{"testdata/legacy_q_statecount.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncPrj, ColType: 9, ColBytes: 8, RowInterBytes: 8, ResColZero: true},
				{ColID: 1, Type: 6, Bytes: 4, Fn: legacyFuncPrj, ColType: 6, ColBytes: 4},
				{ColID: 1, Type: 5, Bytes: 8, Fn: legacyFuncStateCount, ColType: 6, ColBytes: 4, StateOper: "ge", StateThreshF: 0.5},
			},
			SQL: "select statecount(cur,ge,0.5) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_stateduration.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncPrj, ColType: 9, ColBytes: 8, RowInterBytes: 8, ResColZero: true},
				{ColID: 1, Type: 6, Bytes: 4, Fn: legacyFuncPrj, ColType: 6, ColBytes: 4},
				{ColID: 1, Type: 5, Bytes: 8, Fn: legacyFuncStateDuration, ColType: 6, ColBytes: 4, StateOper: "ge", StateThreshF: 0.5, StateUnitTicks: 1000},
			},
			SQL: "select stateduration(cur,ge,0.5) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_statecount_vol.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncPrj, ColType: 9, ColBytes: 8, RowInterBytes: 8, ResColZero: true},
				{ColID: 2, Type: 4, Bytes: 4, Fn: legacyFuncPrj, ColType: 4, ColBytes: 4},
				{ColID: 2, Type: 5, Bytes: 8, Fn: legacyFuncStateCount, ColType: 4, ColBytes: 4, StateOper: "ge", StateThreshI: 5, StateThreshInt: true},
			},
			SQL: "select statecount(vol,ge,5) from tdgo_fan6.off10;",
		}},
		{"testdata/legacy_q_stateduration_vol.bin", LegacyQueryInput{
			VGroupId: 8, UID: off10UID, TID: off10TID, Order: 1, RowScan: true,
			Cols: []LegacyQueryCol{
				{ColID: 0, Type: 9, Bytes: 8, Fn: legacyFuncPrj, ColType: 9, ColBytes: 8, RowInterBytes: 8, ResColZero: true},
				{ColID: 2, Type: 4, Bytes: 4, Fn: legacyFuncPrj, ColType: 4, ColBytes: 4},
				{ColID: 2, Type: 5, Bytes: 8, Fn: legacyFuncStateDuration, ColType: 4, ColBytes: 4, StateOper: "ge", StateThreshI: 5, StateThreshInt: true, StateUnitTicks: 1000},
			},
			SQL: "select stateduration(vol,ge,5) from tdgo_fan6.off10;",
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

// The captures below are SQueryTableMsg bodies of the 2.6.0.12 C client for
// last_row (tcpdump of taos against the docker 2.6.0.12, testdata/
// legacy_q_agg_lastrow_*.bin). last_row keeps funcId 10 on the super-table
// fan-out (no FIRST_DST/LAST_DST transmutation, no DESC tVariant parameter,
// no reverse scan), plans a single-stage STABLE_QUERY (queryType 0x10) and
// ends its operator chain in OP_Merge(0) instead of an aggregate operator.
// The stable result typing is the BINARY value+SFirstLastInfo partial
// (operand bytes + 16); the single-table form returns the operand value.
func TestEncodeLegacyQueryLastRowGoldens(t *testing.T) {
	const d1UID, d1TID = uint64(1688849877061629), int32(1)
	const m6UID = uint64(17489292474156338304)
	const d10UID, d10TID = uint64(2251799847287836), int32(2)
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_agg_lastrow_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 1, Type: 6, Bytes: 4, Agg: true, Fn: legacyFuncLastRow, ColType: 6, ColBytes: 4},
			},
			SQL: " select last_row(cur) from d1;",
		}},
		{"testdata/legacy_q_agg_lastrow_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 2, Type: 8, Bytes: 20, Agg: true, Fn: legacyFuncLastRow, ColType: 4, ColBytes: 4},
			},
			SQL: " select last_row(vol) from m6;",
		}},
		{"testdata/legacy_q_agg_lastrow_note_child.bin", LegacyQueryInput{
			VGroupId: 8, UID: d10UID, TID: d10TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 1, Type: 8, Bytes: 18, Agg: true, Fn: legacyFuncLastRow, ColType: 8, ColBytes: 18},
			},
			SQL: " select last_row(note) from d10;",
		}},
		{"testdata/legacy_q_agg_lastrow_mix_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{
				{ColID: 1, Type: 8, Bytes: 20, Agg: true, Fn: legacyFuncLastRow, ColType: 6, ColBytes: 4},
				{ColID: 2, Type: 8, Bytes: 20, Agg: true, Fn: legacyFuncLastRow, ColType: 4, ColBytes: 4},
			},
			SQL: " select last_row(cur), last_row(vol) from m6;",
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

// TestEncodeLegacyQueryTopBotGoldens replays the top/bottom captures (tcpdump
// of taos against the docker 2.6.0.12, testdata/legacy_q_agg_{top,bottom}*.bin).
// Top/bottom set the topBotQuery header byte, plan an explicit TSDB_FUNC_TS
// expression before the function (unlike the other selectivity functions),
// serialize the row count as a BIGINT tVariant param[0], and size the
// STopBotInfo partial as 16 + 40*k (STopBotInfo header, k-slot pointer array,
// k tValuePairs). The super-table form returns that partial as BINARY; the
// single-table form keeps the operand type. A tagCond top query adds the tag
// column section and the pushed-down condition tree with a BINARY literal.
func TestEncodeLegacyQueryTopBotGoldens(t *testing.T) {
	const d1UID, d1TID = uint64(1688849877061629), int32(1)
	const m6UID = uint64(17489292474156338304)
	tsExpr := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8, Agg: true, Fn: 16, ColType: 9, ColBytes: 8}
	topVol := LegacyQueryCol{ColID: 2, Type: 8, Bytes: 96, Agg: true, Fn: legacyFuncTop, ColType: 4, ColBytes: 4, ParamK: 2}
	bottomVol := LegacyQueryCol{ColID: 2, Type: 8, Bytes: 96, Agg: true, Fn: legacyFuncBottom, ColType: 4, ColBytes: 4, ParamK: 2}
	cityTagCol := LegacyQueryCol{ColID: 3, Type: 8, Bytes: 18}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_agg_top_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{tsExpr, topVol},
			SQL:  " select top(vol,2) from m6;",
		}},
		{"testdata/legacy_q_agg_bottom_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols: []LegacyQueryCol{tsExpr, bottomVol},
			SQL:  " select bottom(vol,2) from m6;",
		}},
		{"testdata/legacy_q_agg_top_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID, Order: 1, Aggregate: true,
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 1, Type: 6, Bytes: 4, Agg: true, Fn: legacyFuncTop, ColType: 6, ColBytes: 4, ParamK: 2}},
			SQL: " select top(cur,2) from d1;",
		}},
		{"testdata/legacy_q_agg_top_tagcond_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, Aggregate: true,
			Cols:    []LegacyQueryCol{tsExpr, topVol},
			TagCols: []LegacyQueryCol{cityTagCol},
			TagCond: mustTree(t, gt(LegacyRelEqual, col(3, LegacyTypeBinary, 18, "city"), sval("bj"))),
			SQL:     " select top(vol,2) from m6 where city='bj';",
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
