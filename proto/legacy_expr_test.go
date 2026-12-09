package proto

import (
	"bytes"
	"encoding/hex"
	"math"
	"os"
	"testing"
)

// goldenBlob is the decoded colCond tree shared by the tree unit test and the
// full-message goldens below.
func gt(op uint8, l, r *LegacyExprNode) *LegacyExprNode {
	return &LegacyExprNode{Op: op, Left: l, Right: r}
}

func col(id int16, typ uint8, bytes uint16, name string) *LegacyExprNode {
	return &LegacyExprNode{Col: &LegacyExprCol{ColID: id, Type: typ, Bytes: bytes, Name: name}}
}

func ival(v int64) *LegacyExprNode {
	return &LegacyExprNode{Val: &LegacyExprVal{NType: uint32(LegacyTypeBigInt), I64: v}}
}

func dval(v float64) *LegacyExprNode {
	return &LegacyExprNode{Val: &LegacyExprVal{NType: uint32(LegacyTypeDouble), I64: int64(math.Float64bits(v))}}
}

func sval(v string) *LegacyExprNode {
	return &LegacyExprNode{Val: &LegacyExprVal{NType: uint32(LegacyTypeBinary), Text: v}}
}

func TestEncodeLegacyExprTree(t *testing.T) {
	for _, tc := range []struct {
		name string
		node *LegacyExprNode
		hex  string
	}{
		{"cur>2", gt(LegacyRelGreater, col(1, LegacyTypeFloat, 4, "cur"), ival(2)),
			"01020002010004000603006375720006000400040500000002000000000000000500080000000000"},
		{"cur>0.5", gt(LegacyRelGreater, col(1, LegacyTypeFloat, 4, "cur"), dval(0.5)),
			"010200020100040006030063757200060004000407000000000000000000e03f0700080000000000"},
		{"vol>=5 and vol<90", gt(LegacyRelationAnd,
			gt(LegacyRelGreaterEq, col(2, LegacyTypeInt, 4, "vol"), ival(5)),
			gt(LegacyRelLess, col(2, LegacyTypeInt, 4, "vol"), ival(90))),
			"010b000105000202000400040300766f6c00040004000405000000050000000000000005000800000000000101000202000400040300766f6c000400040004050000005a00000000000000050008000000000000000000"},
		{"note='ab'", gt(LegacyRelEqual, col(1, LegacyTypeBinary, 18, "note"), sval("ab")),
			"01030002010012000804006e6f7465000800120004080000000200000061620800040000000000"},
	} {
		got, err := EncodeLegacyExprTree(tc.node)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		want, err := hex.DecodeString(tc.hex)
		if err != nil {
			t.Fatalf("%s: bad hex: %v", tc.name, err)
		}
		if string(got) != string(want) {
			t.Errorf("%s:\n got %x\nwant %x", tc.name, got, want)
		}
	}
}

func TestEncodeLegacyArithmeticExprTree(t *testing.T) {
	n := &LegacyExprNode{
		Op:         LegacyArithmeticAdd,
		Left:       &LegacyExprNode{Col: &LegacyExprCol{ColID: 2, Type: LegacyTypeInt, Bytes: 4, Name: "voltage"}},
		Right:      &LegacyExprNode{Val: &LegacyExprVal{NType: uint32(LegacyTypeBigInt), I64: 1}},
		ResultType: uint16(LegacyTypeDouble), ResultBytes: 8, HasResult: true,
	}
	got, err := EncodeLegacyExprTree(n)
	if err != nil {
		t.Fatal(err)
	}
	col := []byte{legacyExprNodeCol, 2, 0, 4, 0, LegacyTypeInt, 7, 0, 'v', 'o', 'l', 't', 'a', 'g', 'e', 0, LegacyTypeInt, 0, 4, 0}
	val := []byte{legacyExprNodeValue, LegacyTypeBigInt, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, LegacyTypeBigInt, 0, 8, 0}
	want := append([]byte{legacyExprNodeExpr, LegacyArithmeticAdd, 0}, col...)
	want = append(want, val...)
	want = append(want, LegacyTypeDouble, 0, 8, 0)
	if !bytes.Equal(got, want) {
		t.Fatalf("arithmetic tree = %x, want %x", got, want)
	}
}

// The five captures below are SQueryTableMsg bodies written by the 2.6.0.12 C
// client for colCond queries (tcpdump of taos against the docker 2.6.0.12,
// testdata/cli_q*.bin, bin_1.bin, mix_2.bin). Encoding the same inputs must
// reproduce them byte for byte.
func TestEncodeLegacyQueryColCondGoldens(t *testing.T) {
	const d1UID, d1TID = uint64(1688849877061629), int32(1)
	tsCol := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8}
	curCol := LegacyQueryCol{ColID: 1, Type: 6, Bytes: 4}
	volCol := LegacyQueryCol{ColID: 2, Type: 4, Bytes: 4}
	noteCol := LegacyQueryCol{ColID: 1, Type: 8, Bytes: 18}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/cli_q_float.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID,
			Order: 1, Cols: []LegacyQueryCol{tsCol, curCol}, SQL: "select ts, cur from tdgo_fan6.d1 where cur > 0.5;",
			ColCond: mustTree(t, gt(LegacyRelGreater, col(1, LegacyTypeFloat, 4, "cur"), dval(0.5))),
		}},
		{"testdata/cli_q1.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID,
			Order: 1, Cols: []LegacyQueryCol{tsCol, volCol}, SQL: "select ts, vol from tdgo_fan6.d1 where vol >= 5 and vol < 90;",
			ColCond: mustTree(t, gt(LegacyRelationAnd,
				gt(LegacyRelGreaterEq, col(2, LegacyTypeInt, 4, "vol"), ival(5)),
				gt(LegacyRelLess, col(2, LegacyTypeInt, 4, "vol"), ival(90)))),
		}},
		{"testdata/cli_q2.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: d1TID,
			Order: 1, Cols: []LegacyQueryCol{tsCol}, ReadCols: []LegacyQueryCol{tsCol, curCol},
			SQL:     " select ts from tdgo_fan6.d1 where cur > 2;",
			ColCond: mustTree(t, gt(LegacyRelGreater, col(1, LegacyTypeFloat, 4, "cur"), ival(2))),
		}},
		{"testdata/bin_1.bin", LegacyQueryInput{
			VGroupId: 8, UID: 2251799847287836, TID: 2,
			Order: 1, Cols: []LegacyQueryCol{tsCol, noteCol}, SQL: " select ts, note from tdgo_fan6.d10 where note = 'ab';",
			ColCond: mustTree(t, gt(LegacyRelEqual, col(1, LegacyTypeBinary, 18, "note"), sval("ab"))),
		}},
		{"testdata/mix_2.bin", LegacyQueryInput{
			VGroupId: 6, UID: 17489292474156338304, TID: 0, Order: 1,
			Cols:       []LegacyQueryCol{tsCol, curCol},
			ReadCols:   []LegacyQueryCol{tsCol, curCol, volCol},
			SQL:        " select ts, cur from tdgo_fan6.m6 where cur > 2.5 and vol < 90;",
			StableScan: true,
			ColCond: mustTree(t, gt(LegacyRelationAnd,
				gt(LegacyRelGreater, col(1, LegacyTypeFloat, 4, "cur"), dval(2.5)),
				gt(LegacyRelLess, col(2, LegacyTypeInt, 4, "vol"), ival(90)))),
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

func mustTree(t *testing.T, n *LegacyExprNode) []byte {
	t.Helper()
	b, err := EncodeLegacyExprTree(n)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
