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
