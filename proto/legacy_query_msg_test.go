package proto

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"testing"
)

func TestEncodeLegacyQueryScalarArithmeticExpression(t *testing.T) {
	tree, err := EncodeLegacyExprTree(&LegacyExprNode{
		Op:         LegacyArithmeticAdd,
		Left:       &LegacyExprNode{Col: &LegacyExprCol{ColID: 2, Type: LegacyTypeInt, Bytes: 4, Name: "voltage"}},
		Right:      &LegacyExprNode{Val: &LegacyExprVal{NType: uint32(LegacyTypeBigInt), I64: 1}},
		ResultType: uint16(LegacyTypeDouble), ResultBytes: 8, HasResult: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	body, err := EncodeLegacyQuery(LegacyQueryInput{
		UID: 2, TID: 1, SQL: "select voltage+1 from f1",
		ReadCols: []LegacyQueryCol{
			{ColID: 0, Type: int16(LegacyTypeTime), Bytes: 8},
			{ColID: 2, Type: int16(LegacyTypeInt), Bytes: 4},
		},
		Cols: []LegacyQueryCol{{
			ColID: -5000, ColIndex: 0, ColIndexSet: true,
			Type: int16(LegacyTypeDouble), Bytes: 8, ColType: int16(LegacyTypeTime), ColBytes: 8,
			Fn: LegacyFuncScalarExpr, ScalarExpr: tree,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	expr := legacyQueryFixedLen + 2*legacyColumnInfoLen
	if got := int16(binary.BigEndian.Uint16(body[expr+130:])); got != -5000 {
		t.Fatalf("scalar colId = %d, want -5000", got)
	}
	if got := int16(binary.BigEndian.Uint16(body[expr+132:])); got != 0 {
		t.Fatalf("scalar colIndex = %d, want source index 0", got)
	}
	if got := binary.BigEndian.Uint16(body[expr+664:]); got != LegacyFuncScalarExpr {
		t.Fatalf("scalar functionId = %d, want %d", got, LegacyFuncScalarExpr)
	}
	if got := binary.BigEndian.Uint16(body[expr+680:]); got != 1 {
		t.Fatalf("scalar numOfParams = %d, want 1", got)
	}
	if got := binary.BigEndian.Uint32(body[expr+688:]); got != uint32(LegacyTypeBinary) {
		t.Fatalf("scalar param type = %d, want BINARY", got)
	}
	if got := binary.BigEndian.Uint32(body[expr+692:]); got != uint32(len(tree)) {
		t.Fatalf("scalar param length = %d, want %d", got, len(tree))
	}
	param := expr + legacyExprBlockLen
	if !bytes.Equal(body[param:param+len(tree)], tree) {
		t.Fatalf("scalar param bytes = %x, want %x", body[param:param+len(tree)], tree)
	}
}

// TestEncodeLegacyQueryGolden pins EncodeLegacyQuery against a tcpdump capture
// of the 2.6.0.12 C client running `select * from tdgo_ins.d3;` (tdgo_ins is a
// stable with child table d3: ts TIMESTAMP, current FLOAT, voltage INT).
func TestEncodeLegacyQueryGolden(t *testing.T) {
	golden, err := os.ReadFile("testdata/legacy_query_select.bin")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	got, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 32,
		UID:      9007199288384338,
		TID:      2,
		Cols: []LegacyQueryCol{
			{ColID: 0, Type: 9, Bytes: 8}, // ts TIMESTAMP
			{ColID: 1, Type: 6, Bytes: 4}, // current FLOAT
			{ColID: 2, Type: 4, Bytes: 4}, // voltage INT
		},
		SQL:   "select * from tdgo_ins.d3;",
		Order: 1,
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !bytes.Equal(got, golden) {
		for i := range golden {
			if i >= len(got) || got[i] != golden[i] {
				t.Fatalf("first byte mismatch at %d: got 0x%02x want 0x%02x (len got=%d golden=%d)",
					i, got[i], golden[i], len(got), len(golden))
			}
		}
		t.Fatalf("length mismatch: got %d want %d", len(got), len(golden))
	}
}

// TestEncodeLegacyQueryDescGolden pins the ORDER BY ts DESC + LIMIT wire form:
// the ts window is handed to the vnode swapped (skey=+Inf, ekey=-Inf), the
// STableIdInfo key is the swapped scan start, and the operator array grows an
// OP_Limit entry (without it the 2.6 server ignores the limit field).
// Captured from `select ts, voltage from tdgo_ins.t1 order by ts desc limit 2;`.
func TestEncodeLegacyQueryDescGolden(t *testing.T) {
	golden, err := os.ReadFile("testdata/legacy_query_desc_limit.bin")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	got, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 32,
		UID:      9007199271606709,
		TID:      1,
		Cols: []LegacyQueryCol{
			{ColID: 0, Type: 9, Bytes: 8}, // ts TIMESTAMP
			{ColID: 2, Type: 4, Bytes: 4}, // voltage INT
		},
		SQL:   "select ts, voltage from tdgo_ins.t1 order by ts desc limit 2;",
		Order: 2,
		Limit: 2,
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !bytes.Equal(got, golden) {
		for i := range golden {
			if i >= len(got) || got[i] != golden[i] {
				t.Fatalf("first byte mismatch at %d: got 0x%02x want 0x%02x (len got=%d golden=%d)",
					i, got[i], golden[i], len(got), len(golden))
			}
		}
		t.Fatalf("length mismatch: got %d want %d", len(got), len(golden))
	}
}

// TestDecodeLegacyFetchGolden decodes the captured FETCH_RSP(6) for the golden
// query (one row: current=9.9, voltage=210) including the trailing
// STableIdInfo resume key.
func TestDecodeLegacyFetchGolden(t *testing.T) {
	raw, err := os.ReadFile("testdata/legacy_fetch_rsp.bin")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	rsp, err := DecodeLegacyRetrieveRsp(raw)
	if err != nil {
		t.Fatalf("decode rsp: %v", err)
	}
	if rsp.Rows != 1 || rsp.Completed != 1 || rsp.Compressed != 0 {
		t.Fatalf("rsp header = rows %d completed %d compressed %d", rsp.Rows, rsp.Completed, rsp.Compressed)
	}
	if rsp.Precision != 0 {
		t.Fatalf("precision = %d, want 0 (ms)", rsp.Precision)
	}
	cols := []LegacyQueryCol{{ColID: 0, Type: 9, Bytes: 8}, {ColID: 1, Type: 6, Bytes: 4}, {ColID: 2, Type: 4, Bytes: 4}}
	rows, tis, err := DecodeLegacyProjectionRows(rsp, cols)
	if err != nil {
		t.Fatalf("decode rows: %v", err)
	}
	if len(rows) != 1 || len(tis) != 1 {
		t.Fatalf("got %d rows, %d table infos", len(rows), len(tis))
	}
	if got, ok := rows[0][1].(float32); !ok || got != 9.9 {
		t.Fatalf("current = %v, want 9.9", rows[0][1])
	}
	if got, ok := rows[0][2].(int32); !ok || got != 210 {
		t.Fatalf("voltage = %v, want 210", rows[0][2])
	}
	ts, ok := rows[0][0].(int64)
	if !ok || ts <= 0 {
		t.Fatalf("ts = %v", rows[0][0])
	}
	if tis[0].UID != 9007199288384338 || tis[0].TID != 2 || tis[0].Key != ts+1 {
		t.Fatalf("table info = %+v, want uid 9007199288384338 tid 2 key ts+1", tis[0])
	}
}

// TestDecodeLegacyQueryRspGolden pins the QUERY_RSP(4) handle decode.
func TestDecodeLegacyQueryRspGolden(t *testing.T) {
	raw, err := os.ReadFile("testdata/legacy_query_rsp.bin")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	rsp, err := DecodeLegacyQueryRsp(raw)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if rsp.QHandle != 19002109142122506 {
		t.Fatalf("qhandle = %d", rsp.QHandle)
	}
}

// TestEncodeLegacyQueryOffsetRequiresLimit pins the 2.x grammar rule: the C
// SQLparser rejects OFFSET without LIMIT (error 534), so the encoder must
// refuse to build an OP_Limit the server can never have produced.
func TestEncodeLegacyQueryOffsetRequiresLimit(t *testing.T) {
	_, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 35, UID: 1, TID: 1,
		Cols:   []LegacyQueryCol{{ColID: 0, Type: 9, Bytes: 8}},
		SQL:    "select ts from tdgo_ins.t1 offset 2",
		Order:  1,
		Offset: 2,
	})
	if err == nil {
		t.Fatal("offset without limit encoded")
	}
	if _, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 35, UID: 1, TID: 1,
		Cols:   []LegacyQueryCol{{ColID: 0, Type: 9, Bytes: 8}},
		SQL:    "select ts from tdgo_ins.t1 limit 2 offset 2",
		Order:  1,
		Limit:  2,
		Offset: 2,
	}); err != nil {
		t.Fatalf("limit with offset rejected: %v", err)
	}
}

// TestEncodeLegacyQueryStableGolden pins the super-table fan-out message: the
// C client sends one SQueryTableMsg per vgroup (only the vgroup id differs)
// with the tbname pseudo-column as the first output expression and
// SUBQUERY|STABLE_QUERY|PROJECTION as the query type. Captured from
// `select tbname, ts, cur from m6;` over a three-vgroup stable.
func TestEncodeLegacyQueryStableGolden(t *testing.T) {
	golden, err := os.ReadFile("testdata/legacy_query_stable.bin")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	got, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 6,
		UID:      17489292474156338304,
		Cols: []LegacyQueryCol{
			{ColID: 0, Type: 9, Bytes: 8}, // ts TIMESTAMP
			{ColID: 1, Type: 6, Bytes: 4}, // cur FLOAT
		},
		SQL:           " select tbname, ts, cur from m6;",
		Order:         1,
		IncludeTbname: true,
		StableScan:    true,
	})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if !bytes.Equal(got, golden) {
		for i := range golden {
			if i >= len(got) || got[i] != golden[i] {
				t.Fatalf("first byte mismatch at %d: got 0x%02x want 0x%02x (len got=%d golden=%d)",
					i, got[i], golden[i], len(got), len(golden))
			}
		}
		t.Fatalf("length mismatch: got %d want %d", len(got), len(golden))
	}
}

// TestDecodeLegacyAggPartialRawCells covers the Raw flag: the 2.6 vnode
// writes the super-table fan-out partials of avg/min/max/firstDst/lastDst as
// raw structs into the BINARY slot (no VARSTR header). The payloads below are
// the exact fetch bodies captured from the docker 2.6.0.12 for
// select avg(cur), min(vol), max(vol), first(vol) from m6 (one vgroup).
func TestDecodeLegacyAggPartialRawCells(t *testing.T) {
	avg := []byte{0x00, 0x00, 0x00, 0x04, 0x00, 0x00, 0x26, 0x40,
		0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00} // + BE table count 0
	rsp := LegacyRetrieveRsp{Rows: 1, Data: avg}
	rows, _, err := DecodeLegacyProjectionRows(rsp, []LegacyQueryCol{
		{ColID: 1, Type: 8, Bytes: 16, Agg: true, Fn: LegacyFuncAvg, ColType: 6, ColBytes: 4, Raw: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	b, ok := rows[0][0].([]byte)
	if !ok || len(b) != 16 {
		t.Fatalf("avg partial = %T %v", rows[0][0], rows[0][0])
	}
	if lo := binary.LittleEndian; math.Float64frombits(lo.Uint64(b)) <= 10.9 || lo.Uint64(b[8:]) != 4 {
		t.Fatalf("avg partial = % x", b)
	}
	// Without Raw the same cell is VARSTR-decoded (length prefix 0x0000 ->
	// empty string), which is what previously broke the fan-out merge.
	rows, _, err = DecodeLegacyProjectionRows(rsp, []LegacyQueryCol{
		{ColID: 1, Type: 8, Bytes: 16, Agg: true, Fn: LegacyFuncAvg, ColType: 6, ColBytes: 4},
	})
	if err != nil {
		t.Fatal(err)
	}
	if s, ok := rows[0][0].(string); !ok || s != "" {
		t.Fatalf("non-raw avg partial = %T %v", rows[0][0], rows[0][0])
	}
	mm := []byte{0x0a, 0x00, 0x00, 0x00, 0x2c, 0x00, 0x00, 0x00,
		0x28, 0x00, 0x00, 0x00, 0x2c, 0x00, 0x00, 0x00,
		0x00, 0x00, 0x00, 0x00}
	rows, _, err = DecodeLegacyProjectionRows(LegacyRetrieveRsp{Rows: 1, Data: mm}, []LegacyQueryCol{
		{ColID: 2, Type: 8, Bytes: 8, Agg: true, Fn: LegacyFuncMin, ColType: 4, ColBytes: 4, Raw: true},
		{ColID: 2, Type: 8, Bytes: 8, Agg: true, Fn: LegacyFuncMax, ColType: 4, ColBytes: 4, Raw: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	if lo := binary.LittleEndian; lo.Uint32(rows[0][0].([]byte)) != 10 || lo.Uint32(rows[0][1].([]byte)) != 40 {
		t.Fatalf("min/max partials = % x / % x", rows[0][0], rows[0][1])
	}
}
