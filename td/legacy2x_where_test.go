package td

import (
	"bytes"
	"math"
	"testing"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
)

func TestQueryCondBuildsSqlOrPrecedence(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select voltage from f1 where voltage < 222 or voltage > 230 and voltage < 240")
	if err != nil {
		t.Fatal(err)
	}
	meta := proto.LegacyTableMeta{Columns: []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
	}}
	got, _, _, _, err := queryCondOf(stmt, meta)
	if err != nil {
		t.Fatal(err)
	}
	condition := func(op uint8, value int64) *proto.LegacyExprNode {
		return &proto.LegacyExprNode{
			Op: op,
			Left: &proto.LegacyExprNode{Col: &proto.LegacyExprCol{
				ColID: 1, Type: proto.LegacyTypeInt, Bytes: 4, Name: "voltage",
			}},
			Right: &proto.LegacyExprNode{Val: &proto.LegacyExprVal{NType: uint32(proto.LegacyTypeBigInt), I64: value}},
		}
	}
	want, err := proto.EncodeLegacyExprTree(&proto.LegacyExprNode{
		Op: proto.LegacyRelationOr, Left: condition(proto.LegacyRelLess, 222),
		Right: &proto.LegacyExprNode{Op: proto.LegacyRelationAnd,
			Left: condition(proto.LegacyRelGreater, 230), Right: condition(proto.LegacyRelLess, 240)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("WHERE tree = %x, want %x", got, want)
	}
}

func TestQueryCondRejectsOrAcrossStoredAndTagColumns(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select voltage from meters where voltage > 10 or group_id = 2")
	if err != nil {
		t.Fatal(err)
	}
	meta := proto.LegacyTableMeta{
		TableType: proto.LegacyTableSuper,
		Columns:   []proto.LegacyField{{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0}, {Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1}},
		Tags:      []proto.LegacyField{{Name: "group_id", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 2}},
	}
	if _, _, _, _, err := queryCondOf(stmt, meta); err == nil {
		t.Fatal("OR across stored columns and tags was accepted")
	}
}

func TestQueryCondRejectsLikeOnNumericColumn(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select voltage from f1 where voltage like 22")
	if err != nil {
		t.Fatal(err)
	}
	meta := proto.LegacyTableMeta{Columns: []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
	}}
	if _, _, _, _, err := queryCondOf(stmt, meta); err == nil {
		t.Fatal("LIKE on an integer column was accepted")
	}
}

func TestLegacyCondValRejectsLiteralColumnTypeMismatches(t *testing.T) {
	for _, tc := range []struct {
		field proto.LegacyField
		value par.Field
	}{
		{proto.LegacyField{Name: "v", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1}, par.Field{Kind: par.FieldStr, Text: "1"}},
		{proto.LegacyField{Name: "s", Type: proto.LegacyTypeBinary, Bytes: 16, ColId: 1}, par.Field{Kind: par.FieldInt, Text: "1"}},
		{proto.LegacyField{Name: "b", Type: proto.LegacyTypeBool, Bytes: 1, ColId: 1}, par.Field{Kind: par.FieldInt, Text: "1"}},
	} {
		if _, err := legacyCondVal(tc.field, tc.value); err == nil {
			t.Errorf("legacyCondVal(%s, %+v) accepted mismatched literal", tc.field.Name, tc.value)
		}
	}
}

func TestBuildLegacyNestedScalarExprAndSchemaOrderedReadSet(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select voltage + 1 * current as adjusted from f1")
	if err != nil {
		t.Fatal(err)
	}
	meta := proto.LegacyTableMeta{Columns: []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "current", Type: proto.LegacyTypeFloat, Bytes: 4, ColId: 1},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 2},
	}}
	got, reads, err := buildLegacyScalarExpr(stmt.Scalar.Expr, meta)
	if err != nil {
		t.Fatal(err)
	}
	if len(reads) != 3 || reads[0].ColID != 0 || reads[1].ColID != 1 || reads[2].ColID != 2 {
		t.Fatalf("scalar read columns = %+v, want schema order [0 1 2]", reads)
	}
	col := func(id int16, typ uint8, size uint16, name string) *proto.LegacyExprNode {
		return &proto.LegacyExprNode{Col: &proto.LegacyExprCol{ColID: id, Type: typ, Bytes: size, Name: name}}
	}
	val := &proto.LegacyExprNode{Val: &proto.LegacyExprVal{NType: uint32(proto.LegacyTypeBigInt), I64: 1}}
	want, err := proto.EncodeLegacyExprTree(&proto.LegacyExprNode{
		Op: proto.LegacyArithmeticAdd, Left: col(2, proto.LegacyTypeInt, 4, "voltage"),
		Right: &proto.LegacyExprNode{Op: proto.LegacyArithmeticMul, Left: val, Right: col(1, proto.LegacyTypeFloat, 4, "current"),
			ResultType: uint16(proto.LegacyTypeDouble), ResultBytes: 8, HasResult: true},
		ResultType: uint16(proto.LegacyTypeDouble), ResultBytes: 8, HasResult: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("nested scalar tree = %x, want %x", got, want)
	}
}

func TestBuildLegacyScalarExprRejectsMalformedNodes(t *testing.T) {
	meta := proto.LegacyTableMeta{Columns: []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
	}}
	for name, node := range map[string]*par.ScalarExprNode{
		"column with operator":  {Column: "voltage", Op: "+", Left: &par.ScalarExprNode{Literal: "1"}},
		"operator with literal": {Op: "+", Literal: "1", Left: &par.ScalarExprNode{Column: "voltage"}, Right: &par.ScalarExprNode{Literal: "1"}},
		"missing operand":       {Op: "+", Left: &par.ScalarExprNode{Column: "voltage"}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := buildLegacyScalarExpr(node, meta); err == nil {
				t.Fatalf("malformed expression %+v was accepted", node)
			}
		})
	}
}

func TestBuildLegacyScalarExprEncodesFractionalLiteral(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select (voltage + 2.5) * current as ratio from f1")
	if err != nil {
		t.Fatal(err)
	}
	meta := proto.LegacyTableMeta{Columns: []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
		{Name: "current", Type: proto.LegacyTypeFloat, Bytes: 4, ColId: 2},
	}}
	got, reads, err := buildLegacyScalarExpr(stmt.Scalar.Expr, meta)
	if err != nil {
		t.Fatal(err)
	}
	col := &proto.LegacyExprNode{Col: &proto.LegacyExprCol{ColID: 1, Type: proto.LegacyTypeInt, Bytes: 4, Name: "voltage"}}
	value := &proto.LegacyExprNode{Val: &proto.LegacyExprVal{NType: uint32(proto.LegacyTypeDouble), I64: int64(math.Float64bits(2.5))}}
	want, err := proto.EncodeLegacyExprTree(&proto.LegacyExprNode{
		Op: proto.LegacyArithmeticMul,
		Left: &proto.LegacyExprNode{Op: proto.LegacyArithmeticAdd, Left: col, Right: value,
			ResultType: uint16(proto.LegacyTypeDouble), ResultBytes: 8, HasResult: true},
		Right:      &proto.LegacyExprNode{Col: &proto.LegacyExprCol{ColID: 2, Type: proto.LegacyTypeFloat, Bytes: 4, Name: "current"}},
		ResultType: uint16(proto.LegacyTypeDouble), ResultBytes: 8, HasResult: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) || len(reads) != 3 || reads[1].ColID != 1 || reads[2].ColID != 2 {
		t.Fatalf("scalar expression = %x reads=%+v, want %x and [ts voltage current]", got, reads, want)
	}
}

func TestBuildLegacyScalarExprRejectsUnknownAndNonNumericColumns(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select voltage + 1 * current as adjusted from f1")
	if err != nil {
		t.Fatal(err)
	}
	for _, meta := range []proto.LegacyTableMeta{
		{Columns: []proto.LegacyField{{Name: "ts", Type: proto.LegacyTypeTime, ColId: 0}}},
		{Columns: []proto.LegacyField{
			{Name: "ts", Type: proto.LegacyTypeTime, ColId: 0},
			{Name: "voltage", Type: proto.LegacyTypeBinary, Bytes: 16, ColId: 1},
			{Name: "current", Type: proto.LegacyTypeFloat, Bytes: 4, ColId: 2},
		}},
	} {
		if _, _, err := buildLegacyScalarExpr(stmt.Scalar.Expr, meta); err == nil {
			t.Errorf("invalid scalar metadata %+v was accepted", meta.Columns)
		}
	}
}

func TestQueryCondExpandsInAsGroupedEqualityOrs(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select voltage from f1 where voltage in (221, 231) and voltage < 240")
	if err != nil {
		t.Fatal(err)
	}
	meta := proto.LegacyTableMeta{Columns: []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
	}}
	got, _, _, _, err := queryCondOf(stmt, meta)
	if err != nil {
		t.Fatal(err)
	}
	condition := func(op uint8, value int64) *proto.LegacyExprNode {
		return &proto.LegacyExprNode{
			Op: op,
			Left: &proto.LegacyExprNode{Col: &proto.LegacyExprCol{
				ColID: 1, Type: proto.LegacyTypeInt, Bytes: 4, Name: "voltage",
			}},
			Right: &proto.LegacyExprNode{Val: &proto.LegacyExprVal{NType: uint32(proto.LegacyTypeBigInt), I64: value}},
		}
	}
	want, err := proto.EncodeLegacyExprTree(&proto.LegacyExprNode{
		Op: proto.LegacyRelationAnd,
		Left: &proto.LegacyExprNode{Op: proto.LegacyRelationOr,
			Left: condition(proto.LegacyRelEqual, 221), Right: condition(proto.LegacyRelEqual, 231)},
		Right: condition(proto.LegacyRelLess, 240),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("IN WHERE tree = %x, want %x", got, want)
	}
}

func TestQueryCondExpandsBetweenToInclusiveBounds(t *testing.T) {
	stmt, err := par.ParseSimpleSelect("select voltage from f1 where voltage between 220 and 230")
	if err != nil {
		t.Fatal(err)
	}
	meta := proto.LegacyTableMeta{Columns: []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
	}}
	got, _, _, _, err := queryCondOf(stmt, meta)
	if err != nil {
		t.Fatal(err)
	}
	comparison := func(op uint8, value int64) *proto.LegacyExprNode {
		return &proto.LegacyExprNode{
			Op: op,
			Left: &proto.LegacyExprNode{Col: &proto.LegacyExprCol{
				ColID: 1, Type: proto.LegacyTypeInt, Bytes: 4, Name: "voltage",
			}},
			Right: &proto.LegacyExprNode{Val: &proto.LegacyExprVal{NType: uint32(proto.LegacyTypeBigInt), I64: value}},
		}
	}
	want, err := proto.EncodeLegacyExprTree(&proto.LegacyExprNode{
		Op:   proto.LegacyRelationAnd,
		Left: comparison(proto.LegacyRelGreaterEq, 220), Right: comparison(proto.LegacyRelLessEqual, 230),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("BETWEEN WHERE tree = %x, want %x", got, want)
	}
}
