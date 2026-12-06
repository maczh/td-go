package proto

import (
	"os"
	"testing"
)

// The five bodies below are SQueryTableMsg captures of tag-projection and
// tag-filter queries written by the 2.6.0.12 C client (tcpdump of taos
// against the docker 2.6.0.12, /tmp/cap2/tag.pcap and /tmp/colwalk/cli_q3).
// They pin the tagCols section (numOfTags), the tagCond expr-tree blob, the
// TSDB_FUNC_TAGPRJ expression form, and the hasTagResults flag rule: the flag
// is set when a tag is projected, not when it only appears in a condition.
func TestEncodeLegacyQueryTagGoldens(t *testing.T) {
	const d1UID = uint64(1688849877061629)
	const m6UID = uint64(17489292474156338304)
	tsCol := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8}
	curCol := LegacyQueryCol{ColID: 1, Type: 6, Bytes: 4}
	cityCol := LegacyQueryCol{ColID: 3, Type: 8, Bytes: 18, Tag: true}
	cityTag := LegacyQueryCol{ColID: 3, Type: 8, Bytes: 18}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_tagprj_child.bin", LegacyQueryInput{
			VGroupId: 6, UID: d1UID, TID: 1, Order: 1,
			Cols: []LegacyQueryCol{tsCol, cityCol}, TagCols: []LegacyQueryCol{cityTag},
			SQL: "select ts, city from tdgo_fan6.d1;",
		}},
		{"testdata/legacy_q_tagprj_stable.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true, IncludeTbname: true,
			Cols: []LegacyQueryCol{tsCol, cityCol}, TagCols: []LegacyQueryCol{cityTag},
			SQL: " select tbname, ts, city from tdgo_fan6.m6;",
		}},
		{"testdata/legacy_q_tagcond.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true,
			Cols: []LegacyQueryCol{tsCol}, TagCols: []LegacyQueryCol{cityTag},
			TagCond: mustTree(t, gt(LegacyRelEqual, col(3, LegacyTypeBinary, 18, "city"), sval("b"))),
			SQL:     " select ts from tdgo_fan6.m6 where city = 'b';",
		}},
		{"testdata/legacy_q_tagcond_cjk.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true,
			Cols: []LegacyQueryCol{tsCol, cityCol}, TagCols: []LegacyQueryCol{cityTag},
			TagCond: mustTree(t, gt(LegacyRelEqual, col(3, LegacyTypeBinary, 18, "city"), sval("北京"))),
			SQL:     " select ts, city from tdgo_fan6.m6 where city = '北京';",
		}},
		{"testdata/legacy_q_col_tagcond.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, TID: 0, Order: 1, StableScan: true,
			Cols:    []LegacyQueryCol{tsCol, curCol},
			ColCond: mustTree(t, gt(LegacyRelGreater, col(1, LegacyTypeFloat, 4, "cur"), dval(2.5))),
			TagCols: []LegacyQueryCol{cityTag},
			TagCond: mustTree(t, gt(LegacyRelEqual, col(3, LegacyTypeBinary, 18, "city"), sval("e"))),
			SQL:     " select ts, cur from tdgo_fan6.m6 where cur > 2.5 and city = 'e';",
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
