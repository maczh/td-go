package proto

import (
	"encoding/binary"
	"errors"
	"strings"
	"testing"
)

func TestEncodeLegacyQueryRejectsMalformedGroupColumn(t *testing.T) {
	cases := []LegacyGroupCol{
		{ColID: -1, ColIdx: 0, Name: "v"},
		{ColID: 1, ColIdx: -1, Name: "v"},
		{ColID: 1, ColIdx: 0, Name: strings.Repeat("v", 65)},
		{ColID: 1, ColIdx: 0, Name: "v\x00"},
	}
	for _, group := range cases {
		_, err := EncodeLegacyQuery(LegacyQueryInput{
			Cols:      []LegacyQueryCol{{ColID: 0, Type: int16(LegacyTypeTime), Bytes: 8}},
			GroupCols: []LegacyGroupCol{group},
		})
		if !errors.Is(err, ErrBadLegacyGroupColumn) {
			t.Fatalf("group %+v: error = %v, want ErrBadLegacyGroupColumn", group, err)
		}
	}
}

func TestEncodeLegacyQueryRejectsInvalidGroupOrder(t *testing.T) {
	_, err := EncodeLegacyQuery(LegacyQueryInput{
		Cols:           []LegacyQueryCol{{ColID: 0, Type: int16(LegacyTypeTime), Bytes: 8}},
		GroupCols:      []LegacyGroupCol{{ColID: 1, ColIdx: 1, Name: "v"}},
		GroupOrderType: 3,
	})
	if !errors.Is(err, ErrBadLegacyGroupColumn) {
		t.Fatalf("error = %v, want ErrBadLegacyGroupColumn", err)
	}
}

func TestEncodeLegacyQueryGroupDescendingOrder(t *testing.T) {
	body, err := EncodeLegacyQuery(LegacyQueryInput{
		Cols:           []LegacyQueryCol{{ColID: 1, Type: int16(LegacyTypeInt), Bytes: 4}, {ColID: 0, Type: int16(LegacyTypeBigInt), Bytes: 8, Agg: true}},
		GroupCols:      []LegacyGroupCol{{ColID: 1, ColIdx: 1, Name: "v"}},
		GroupOrderType: 2,
		Aggregate:      true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.BigEndian.Uint16(body[137:139]); got != 2 {
		t.Fatalf("groupOrderType = %d, want TSDB_ORDER_DESC (2)", got)
	}
}

func TestLegacyGroupPlanCopiesAndValidates(t *testing.T) {
	in := LegacyQueryInput{
		TID:            3,
		GroupOrderType: 1,
		GroupCols:      []LegacyGroupCol{{ColID: 2, ColIdx: 4, Name: "group_id"}},
	}
	plan, err := in.GroupPlan()
	if err != nil {
		t.Fatal(err)
	}
	if plan.TableIndex != 3 || plan.OrderType != 1 || len(plan.Columns) != 1 || plan.Columns[0].Name != "group_id" {
		t.Fatalf("unexpected group plan: %+v", plan)
	}
	in.GroupCols[0].Name = "mutated"
	if plan.Columns[0].Name != "group_id" {
		t.Fatal("group plan retained input backing storage")
	}
}

func TestLegacyGroupByColumnFlag(t *testing.T) {
	body, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 1, UID: 2, TID: 3, SQL: "select g,count(*) from t group by g",
		Cols:      []LegacyQueryCol{{ColID: 1, Type: int16(LegacyTypeInt), Bytes: 4}, {ColID: 0, Type: int16(LegacyTypeBigInt), Bytes: 8, Agg: true}},
		GroupCols: []LegacyGroupCol{{ColID: 1, ColIdx: 1, Name: "g"}}, GroupByColumn: true, Aggregate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if body[24] != 1 {
		t.Fatalf("groupbyColumn flag = %d, want 1", body[24])
	}
	operatorOffset := len(body) - len("select g,count(*) from t group by g") - legacyQueryTLVLen - 4
	if got := binary.BigEndian.Uint32(body[operatorOffset:]); got != legacyOpGroupBy {
		t.Fatalf("normal GROUP BY operator = %d, want OP_Groupby (%d)", got, legacyOpGroupBy)
	}
}

func TestLegacyStableGroupPlanCarriesVgroupGroupColumns(t *testing.T) {
	body, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 1, UID: 2, SQL: "select g,count(*) from st group by g", Order: 1,
		ReadCols: []LegacyQueryCol{
			{ColID: 0, Type: int16(LegacyTypeTime), Bytes: 8},
			{ColID: 1, Type: int16(LegacyTypeFloat), Bytes: 4},
		},
		Cols: []LegacyQueryCol{
			{ColID: 4, Type: int16(LegacyTypeInt), Bytes: 4, Tag: true, TagIndex: 1, GroupKey: true, Fn: LegacyFuncTag},
			{ColID: 0, Type: int16(LegacyTypeBigInt), Bytes: 8, Agg: true},
			{ColID: 4, Type: int16(LegacyTypeInt), Bytes: 4, Tag: true, TagIndex: 1, Fn: LegacyFuncTag},
		},
		TagCols:       []LegacyQueryCol{{ColID: 4, Type: int16(LegacyTypeInt), Bytes: 4}},
		GroupCols:     []LegacyGroupCol{{ColID: 4, ColIdx: 1, Flag: 1, Name: "group_id"}},
		GroupByColumn: false, GroupOrderType: 1, Aggregate: true, StableScan: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if body[21] != 1 || body[24] != 0 || body[25] != 1 {
		t.Fatalf("stable/tag-group/tag-results flags = %d/%d/%d, want 1/0/1", body[21], body[24], body[25])
	}
	if got := binary.BigEndian.Uint16(body[133:]); got != 1 {
		t.Fatalf("numOfGroupCols = %d, want 1", got)
	}
	if got := binary.BigEndian.Uint16(body[137:]); got != 1 {
		t.Fatalf("tag groupOrderType = %d, want TSDB_ORDER_ASC (1)", got)
	}
	if binary.BigEndian.Uint16(body[71:]) != 1 || binary.BigEndian.Uint16(body[73:]) != 0 ||
		binary.BigEndian.Uint16(body[75:]) != 2 {
		t.Fatalf("stable grouped scan order/column/read count = %d/%d/%d", binary.BigEndian.Uint16(body[71:]), binary.BigEndian.Uint16(body[73:]), binary.BigEndian.Uint16(body[75:]))
	}
	const groupOffset = legacyQueryFixedLen + 2*legacyColumnInfoLen + 3*legacyExprBlockLen + legacyTableIdInfoLen
	if got := binary.BigEndian.Uint16(body[groupOffset:]); got != 4 {
		t.Fatalf("group colId = %d, want 4", got)
	}
	if got := binary.BigEndian.Uint16(body[groupOffset+2:]); got != 1 {
		t.Fatalf("group tag index = %d, want 1", got)
	}
	if got := binary.BigEndian.Uint16(body[groupOffset+4:]); got != 1 {
		t.Fatalf("group flag = %d, want TSDB_COL_TAG (1)", got)
	}
	for _, b := range body[groupOffset+71 : groupOffset+71+legacyStableGroupTailLen] {
		if b != 0 {
			t.Fatalf("stable SGroupbyExpr reserved tail is not zero padded")
		}
	}
	qType := binary.BigEndian.Uint32(body[165:])
	if want := uint32(legacyQueryTypeStablePrj | legacyQueryTypeStableSub); qType != want {
		t.Fatalf("stable group query type = %#x, want %#x", qType, want)
	}
	const exprBase = legacyQueryFixedLen + 2*legacyColumnInfoLen // tag keys are not in the vnode read set
	if got := binary.BigEndian.Uint16(body[exprBase+664:]); got != LegacyFuncTag {
		t.Fatalf("stable grouped tag function = %d, want TAG (%d)", got, LegacyFuncTag)
	}
	if got := binary.BigEndian.Uint16(body[exprBase+132:]); got != 1 {
		t.Fatalf("group tag expression index = %d, want relative tag-schema index 1", got)
	}
	if binary.BigEndian.Uint16(body[exprBase+680:]) != 0 {
		t.Fatalf("stable TAGPRJ group key unexpectedly has %d params", binary.BigEndian.Uint16(body[exprBase+680:]))
	}
	if got := binary.BigEndian.Uint16(body[exprBase+2*legacyExprBlockLen+664:]); got != LegacyFuncTag {
		t.Fatalf("hidden stable group tag function = %d, want TAG (%d)", got, LegacyFuncTag)
	}
	if got := binary.BigEndian.Uint16(body[exprBase+2*legacyExprBlockLen+132:]); got != 1 {
		t.Fatalf("hidden group tag expression index = %d, want 1", got)
	}
	if got := binary.BigEndian.Uint16(body[169:]); got != 3 {
		t.Fatalf("stable grouped output count = %d, want 3", got)
	}
	operatorOffset := len(body) - len("select g,count(*) from st group by g") - legacyQueryTLVLen - 4
	if got := binary.BigEndian.Uint32(body[operatorOffset:]); got != legacyOpMultiTableAgg {
		t.Fatalf("stable GROUP BY operator = %d, want OP_MultiTableAggregate (%d)", got, legacyOpMultiTableAgg)
	}
}

func TestLegacyGroupKeyProjectionParams(t *testing.T) {
	body, err := EncodeLegacyQuery(LegacyQueryInput{
		VGroupId: 1, UID: 2, TID: 3, SQL: "select g,count(*) from t group by g",
		Cols:      []LegacyQueryCol{{ColID: 1, Type: int16(LegacyTypeInt), Bytes: 4, GroupKey: true}, {ColID: 0, Type: int16(LegacyTypeBigInt), Bytes: 8, Agg: true}},
		GroupCols: []LegacyGroupCol{{ColID: 1, ColIdx: 1, Name: "g"}}, GroupByColumn: true, Aggregate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// The first expression starts at the fixed header; GroupKey mirrors
	// doAddGroupColumnForSubquery's one INT parameter with value 1.
	const exprBase = legacyQueryFixedLen + 2*legacyColumnInfoLen
	if binary.BigEndian.Uint16(body[exprBase+680:]) != 1 || binary.BigEndian.Uint64(body[exprBase+696:]) != 1 {
		t.Fatalf("group key params missing: num=%d value=%d", binary.BigEndian.Uint16(body[exprBase+680:]), binary.BigEndian.Uint64(body[exprBase+696:]))
	}
}
