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
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"testing"
)

func TestEncodeLegacyStateWindowPlan(t *testing.T) {
	const uid = 42
	b, err := EncodeLegacyQuery(LegacyQueryInput{
		UID: uid, TID: 1, VGroupId: 3, Order: 1, Aggregate: true,
		StateWindow: true,
		GroupCols:   []LegacyGroupCol{{ColID: 7, ColIdx: 2}},
		Cols:        []LegacyQueryCol{{Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncCount, ColType: 9, ColBytes: 8}},
		FilterCols:  []LegacyQueryCol{{ColID: 7, Type: 4, Bytes: 4}},
		SQL:         "select count(*) from samples state_window(st)",
	})
	if err != nil {
		t.Fatal(err)
	}
	be := binary.BigEndian
	op := int(be.Uint32(b[185:]))
	group := op - 71
	if b[34] != 1 || be.Uint64(b[109:]) != 0 || be.Uint32(b[117:]) != 0 ||
		be.Uint16(b[133:]) != 1 || be.Uint16(b[137:]) != 1 ||
		be.Uint32(b[217:]) != 1 || be.Uint32(b[op:]) != legacyOpStateWindow ||
		be.Uint64(b[group-legacyTableIdInfoLen:]) != uid ||
		be.Uint16(b[group:]) != 7 || be.Uint16(b[group+2:]) != 2 ||
		!bytes.Equal(b[group+4:op], make([]byte, 67)) {
		t.Fatal("incorrect STATE_WINDOW scan, group descriptor or operator")
	}
}

func TestEncodeLegacyStateWindowProjectionPlan(t *testing.T) {
	b, err := EncodeLegacyQuery(LegacyQueryInput{
		Order: 1, StateWindow: true,
		GroupCols:  []LegacyGroupCol{{ColID: 7, ColIdx: 2}},
		Cols:       []LegacyQueryCol{{ColID: 2, Type: 4, Bytes: 4}},
		FilterCols: []LegacyQueryCol{{ColID: 7, Type: 4, Bytes: 4}},
		SQL:        "select v from samples state_window(st)",
	})
	if err != nil {
		t.Fatal(err)
	}
	be := binary.BigEndian
	op := int(be.Uint32(b[185:]))
	if b[34] != 1 || be.Uint32(b[165:]) != legacyQueryTypeTablePrj ||
		be.Uint32(b[213:]) != 1 || be.Uint32(b[op:]) != legacyOpStateWindow {
		t.Fatal("projection STATE_WINDOW did not encode a single state-window operator")
	}
}

func TestEncodeLegacyStateWindowProjectionLimitOrder(t *testing.T) {
	b, err := EncodeLegacyQuery(LegacyQueryInput{
		Order: 1, StateWindow: true, Limit: 2,
		GroupCols: []LegacyGroupCol{{ColID: 7, ColIdx: 2}},
		Cols:      []LegacyQueryCol{{ColID: 2, Type: 4, Bytes: 4}},
	})
	if err != nil {
		t.Fatal(err)
	}
	be := binary.BigEndian
	op := int(be.Uint32(b[185:]))
	if be.Uint32(b[213:]) != 2 || be.Uint32(b[op:]) != legacyOpStateWindow ||
		be.Uint32(b[op+4:]) != legacyOpLimit {
		t.Fatal("STATE_WINDOW projection LIMIT must follow the state-window operator")
	}
}

func TestEncodeLegacyStateWindowLastAndLimit(t *testing.T) {
	b, err := EncodeLegacyQuery(LegacyQueryInput{
		Order: 1, Aggregate: true, StateWindow: true, Limit: 1, Offset: 1,
		GroupCols: []LegacyGroupCol{{ColID: 7, ColIdx: 2}},
		Cols: []LegacyQueryCol{{ColID: 1, Type: 4, Bytes: 4, Agg: true,
			Fn: legacyFuncLast, ColType: 4, ColBytes: 4}},
	})
	if err != nil {
		t.Fatal(err)
	}
	be := binary.BigEndian
	op := int(be.Uint32(b[185:]))
	expr := op - 71 - legacyTableIdInfoLen - legacyExprBlockLen
	if b[33] != 0 || be.Uint32(b[217:]) != 1 || be.Uint64(b[expr+696:]) != 1 ||
		be.Uint32(b[op:]) != legacyOpStateWindow || be.Uint32(b[op+4:]) != legacyOpLimit {
		t.Fatal("STATE_WINDOW LAST must use ascending scan and apply LIMIT after aggregation")
	}
}

func TestEncodeLegacyQueryPreviousResult(t *testing.T) {
	in := LegacyQueryInput{
		SQL:  "select v from t",
		Cols: []LegacyQueryCol{{ColID: 1, Type: 4, Bytes: 4}},
	}
	base, err := EncodeLegacyQuery(in)
	if err != nil {
		t.Fatal(err)
	}
	in.PrevResult = []byte{1, 0, 2}
	got, err := EncodeLegacyQuery(in)
	if err != nil {
		t.Fatal(err)
	}
	oldOp := int(binary.BigEndian.Uint32(base[185:]))
	newOp := int(binary.BigEndian.Uint32(got[185:]))
	if newOp != oldOp+len(in.PrevResult) ||
		int(binary.BigEndian.Uint32(got[209:])) != len(in.PrevResult) ||
		int(binary.BigEndian.Uint32(got)) != len(got) ||
		!bytes.Equal(got[oldOp:newOp], in.PrevResult) ||
		!bytes.Equal(got[newOp:], base[oldOp:]) {
		t.Fatal("previous result must extend the query immediately before the operator array")
	}
}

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
		// wts/01..12: INTERVAL/SESSION plans with WHERE ts bounds and the
		// FILL clause (single-table). ts predicates collapse into the
		// window's skey/ekey (strict > moves +1ms, strict < moves −1ms);
		// FILL switches header fillType@171, appends one be64 fill value per
		// output expression after the STableIdInfo block, and pushes
		// OP_Fill(13) behind OP_TimeWindow(11). fill(NULL) stores the typed
		// null sentinel INT64_MIN in every non-ts slot, fill(PREV)/fill(NEXT)
		// leave the array zeroed, fill(VALUE,7) carries the literal in the
		// bigint column, and fill(NONE) keeps the unfilled message form.
		{"testdata/legacy_q_ivts_ge.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Skey: 1796544953000,
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:53.000' interval(2s);",
		}},
		{"testdata/legacy_q_ivts_lt.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Ekey: 1796544955999,
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_fan6.win10 where ts < '2026-12-06 08:15:56.000' interval(2s);",
		}},
		{"testdata/legacy_q_ivts_range_sum.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(3000, 3000, 0),
			Skey: 1796544952000, Ekey: 1796544957999,
			Cols: []LegacyQueryCol{tsExpr, countStar,
				{ColID: 1, Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncSum, ColType: 4, ColBytes: 4}},
			SQL: "select count(*),sum(v) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:52.000' and ts < '2026-12-06 08:15:58.000' interval(3s);",
		}},
		{"testdata/legacy_q_ivts_gt_firstlast.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(3000, 3000, 0),
			Skey: 1796544952501,
			Cols: []LegacyQueryCol{tsExpr,
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncFirst, ColType: 4, ColBytes: 4},
				{ColID: 1, Type: 4, Bytes: 4, Agg: true, Fn: legacyFuncLast, ColType: 4, ColBytes: 4}},
			SQL: "select first(v),last(v) from tdgo_fan6.win10 where ts > '2026-12-06 08:15:52.500' interval(3s);",
		}},
		{"testdata/legacy_q_sess_ts.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: sess(2000),
			Skey: 1796544951000,
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:51.000' session(ts,2s);",
		}},
		{"testdata/legacy_q_ivts_offset.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 1000),
			Skey: 1796544953000,
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:53.000' interval(2s,1s);",
		}},
		{"testdata/legacy_q_ivts_colcond.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Skey:       1796544953000,
			Cols:       []LegacyQueryCol{tsExpr, countStar},
			FilterCols: []LegacyQueryCol{{ColID: 1, Type: 4, Bytes: 4}},
			ColCond:    mustTree(t, gt(LegacyRelGreater, col(1, LegacyTypeInt, 4, "v"), ival(3))),
			SQL:        "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:53.000' and v > 3 interval(2s);",
		}},
		{"testdata/legacy_q_fill_null.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Skey: 1796544944000, Ekey: 1796544953000, FillType: 1,
			FillVals: []int64{0, -1 << 63},
			Cols:     []LegacyQueryCol{tsExpr, countStar},
			SQL:      "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(null);",
		}},
		{"testdata/legacy_q_fill_value.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Skey: 1796544944000, Ekey: 1796544953000, FillType: 2,
			FillVals: []int64{0, 7},
			Cols:     []LegacyQueryCol{tsExpr, countStar},
			SQL:      "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(value, 7);",
		}},
		{"testdata/legacy_q_fill_prev.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Skey: 1796544944000, Ekey: 1796544953000, FillType: 4,
			FillVals: []int64{0, 0, 0},
			Cols: []LegacyQueryCol{tsExpr, countStar,
				{ColID: 1, Type: 7, Bytes: 8, Agg: true, Fn: legacyFuncAvg, ColType: 4, ColBytes: 4}},
			SQL: "select count(*),avg(v) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(prev);",
		}},
		{"testdata/legacy_q_fill_none.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Skey: 1796544944000, Ekey: 1796544953000,
			Cols: []LegacyQueryCol{tsExpr, countStar},
			SQL:  "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(none);",
		}},
		{"testdata/legacy_q_fill_next.bin", LegacyQueryInput{
			VGroupId: winVG, UID: winUID, TID: winTID, Order: 1, Aggregate: true, Window: intv(2000, 2000, 0),
			Skey: 1796544944000, Ekey: 1796544953000, FillType: 5,
			FillVals: []int64{0, 0},
			Cols:     []LegacyQueryCol{tsExpr, countStar},
			SQL:      "select count(*) from tdgo_fan6.win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(next);",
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

// TestLegacyColumnValuesNaNNull pins the fetch-decoder rule that a 2.6 NULL
// float/double cell — quiet NaN as the server's fill path writes it, or the
// signaling-NaN sentinel setNullN leaves in an int64 slot — decodes to nil,
// exactly how the C client's IS_NULL_F/IS_NULL_DP (isnan) macros report it.
func TestLegacyColumnValuesNaNNull(t *testing.T) {
	lo := binary.LittleEndian
	dblk := make([]byte, 32)
	lo.PutUint64(dblk[0:], math.Float64bits(1.5))
	lo.PutUint64(dblk[8:], 0x7FFFFF0000000000)  // TSDB_DATA_DOUBLE_NULL
	lo.PutUint64(dblk[16:], 0x8000000000000000) // signaling form in an int64 slot
	dcol := LegacyQueryCol{Type: int16(LegacyTypeDouble), Bytes: 8}
	dout := rowsOf(3)
	if err := legacyColumnValues(dblk, dcol, 8, 0, 3, dout); err != nil {
		t.Fatal(err)
	}
	if dout[0][0] != 1.5 || dout[1][0] != nil || dout[2][0] != nil {
		t.Fatalf("double cells = %#v", dout)
	}
	fblk := make([]byte, 12)
	lo.PutUint32(fblk[0:], math.Float32bits(2.5))
	lo.PutUint32(fblk[4:], 0x7FF00000) // TSDB_DATA_FLOAT_NULL
	lo.PutUint32(fblk[8:], 0x80000000) // signaling form in an int32 slot
	fcol := LegacyQueryCol{Type: int16(LegacyTypeFloat), Bytes: 4}
	fout := rowsOf(3)
	if err := legacyColumnValues(fblk, fcol, 4, 0, 3, fout); err != nil {
		t.Fatal(err)
	}
	if fout[0][0] != float32(2.5) || fout[1][0] != nil || fout[2][0] != nil {
		t.Fatalf("float cells = %#v", fout)
	}
}

func rowsOf(n int) []LegacyTableRow {
	out := make([]LegacyTableRow, n)
	for i := range out {
		out[i] = make(LegacyTableRow, 1)
	}
	return out
}
