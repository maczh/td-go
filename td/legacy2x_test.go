package td

import (
	"errors"
	"testing"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

func TestClient2xQualify(t *testing.T) {
	c := &Client2x{acctID: "0", db: "demo"}
	if got := c.qualifyDB("mydb"); got != "0.mydb" {
		t.Fatalf("qualifyDB = %q", got)
	}
	if got := c.qualifyDB("0.mydb"); got != "0.mydb" {
		t.Fatalf("qualifyDB idempotent = %q", got)
	}
	full, err := c.qualifyTable("", "tbl")
	if err != nil || full != "0.demo.tbl" {
		t.Fatalf("qualifyTable unqualified = %q err %v", full, err)
	}
	full, err = c.qualifyTable("other", "tbl")
	if err != nil || full != "0.other.tbl" {
		t.Fatalf("qualifyTable with db = %q err %v", full, err)
	}
	full, err = c.qualifyTable("", "x.tbl")
	if err != nil || full != "0.x.tbl" {
		t.Fatalf("qualifyTable dotted = %q err %v", full, err)
	}
	c2 := &Client2x{acctID: "0"}
	if _, err := c2.qualifyTable("", "tbl"); err == nil {
		t.Fatal("unqualified table with no session db must fail")
	}
}

func TestClient2xBindFields(t *testing.T) {
	c := &Client2x{}
	schema := []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8, ColId: 0},
		{Name: "v", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 1},
		{Name: "s", Type: proto.LegacyTypeBinary, Bytes: 16, ColId: 2},
	}
	// Positional: values land in schema order.
	vals, err := c.bindFields(schema, nil, []par.Field{
		{Kind: par.FieldInt, Text: "100"},
		{Kind: par.FieldInt, Text: "7"},
		{Kind: par.FieldStr, Text: "hi"},
	}, 0)
	if err != nil || len(vals) != 3 || vals[0] != int64(100) || vals[1] != int64(7) || vals[2] != "hi" {
		t.Fatalf("positional vals = %#v err %v", vals, err)
	}
	// Named, out of order: values land at their schema position.
	vals, err = c.bindFields(schema, []string{"s", "ts"}, []par.Field{
		{Kind: par.FieldStr, Text: "z"},
		{Kind: par.FieldInt, Text: "5"},
	}, 0)
	if err != nil || vals[0] != int64(5) || vals[0].(int64) != 5 || vals[2] != "z" || vals[1] != nil {
		t.Fatalf("named vals = %#v err %v", vals, err)
	}
	if _, err := c.bindFields(schema, []string{"nope"}, []par.Field{{Kind: par.FieldInt, Text: "1"}}, 0); !errors.Is(err, Err2xOutsideSubset) {
		t.Fatalf("unknown column err = %v", err)
	}
	// Tag-style columns have schema-wide ColIds; binding must stay positional.
	tags := []proto.LegacyField{
		{Name: "loc", Type: proto.LegacyTypeBinary, Bytes: 64, ColId: 3},
		{Name: "gid", Type: proto.LegacyTypeInt, Bytes: 4, ColId: 4},
	}
	vals, err = c.bindFields(tags, nil, []par.Field{
		{Kind: par.FieldStr, Text: "here"},
		{Kind: par.FieldInt, Text: "9"},
	}, 0)
	if err != nil || vals[0] != "here" || vals[1] != int64(9) {
		t.Fatalf("tag vals = %#v err %v", vals, err)
	}
}

func TestLegacyFieldValueNowNeedsIntTs(t *testing.T) {
	col := proto.LegacyField{Name: "ts", Type: proto.LegacyTypeTime}
	v, err := legacyFieldValue(col, par.Field{Kind: par.FieldNow}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := v.(int64); !ok || n <= 0 {
		t.Fatalf("now = %#v", v)
	}
	if _, err := legacyFieldValue(col, par.Field{Kind: par.FieldNow, Offset: "-1s"}, 0); !errors.Is(err, Err2xOutsideSubset) {
		t.Fatalf("now offset err = %v", err)
	}
	if _, err := legacyFieldValue(proto.LegacyField{Name: "x", Type: proto.LegacyTypeInt}, par.Field{Kind: par.FieldNow}, 0); err == nil {
		t.Fatal("now into an INT column must fail")
	}
}

func TestLegacyTypeOf(t *testing.T) {
	if got := legacyTypeOf(proto.LegacyTypeTime); got != types.Timestamp {
		t.Fatalf("time = %v", got)
	}
	if got := legacyTypeOf(proto.LegacyTypeBinary); got != types.VarChar {
		t.Fatalf("binary = %v", got)
	}
	if got := legacyTypeOf(99); got != types.Null {
		t.Fatalf("unknown = %v", got)
	}
}
