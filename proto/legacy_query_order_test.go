package proto

import (
	"os"
	"testing"
)

// TestEncodeLegacyQueryOrderGoldens replays the super-table projection
// ORDER BY captures (tcpdump of taos against the docker 2.6.0.12,
// testdata/legacy_q_order_*.bin). An ordered fan-out inserts OP_Order(25)
// between OP_Project(7) and OP_Limit(9) in the trailing operator array,
// rewrites the per-vgroup LIMIT to SQL limit+offset while pinning OFFSET to
// 0 (the client applies the global offset after the merge), and keeps the
// DESC window/progress-key swap (tsBuf skey/ekey and the tableId progress
// value exchange INT64_MIN/INT64_MAX). ORDER BY without LIMIT carries no
// OP_Limit and a -1 wire limit.
func TestEncodeLegacyQueryOrderGoldens(t *testing.T) {
	const m6UID = uint64(17489292474156338304)
	tsCol := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8}
	curCol := LegacyQueryCol{ColID: 1, Type: 6, Bytes: 4}
	for _, tc := range []struct {
		file string
		in   LegacyQueryInput
	}{
		{"testdata/legacy_q_order_asc_limit.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, OrderBy: true, Limit: 2,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 order by ts asc limit 2;",
		}},
		{"testdata/legacy_q_order_desc_limit.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 2, StableScan: true, OrderBy: true, Limit: 2,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 order by ts desc limit 2;",
		}},
		{"testdata/legacy_q_order_desc_limit_offset.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 2, StableScan: true, OrderBy: true, Limit: 5,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 order by ts desc limit 2 offset 3;",
		}},
		{"testdata/legacy_q_order_asc_nolimit.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, OrderBy: true,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 order by ts asc;",
		}},
		// Child-table LIMIT+OFFSET passes both through verbatim (no
		// rewrite), keeps the [OP_Project, OP_Limit] chain, and never
		// carries OP_Order.
		{"testdata/legacy_q_child_limit_offset.bin", LegacyQueryInput{
			VGroupId: 8, UID: 2251799880912735, TID: 4, Order: 1, Limit: 3, Offset: 4,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.d20 order by ts asc limit 3 offset 4;",
		}},
		// Super-table LIMIT without ORDER BY: one plain fan-out message
		// (0x52, no STABLE_SUBQUERY bit, no OP_Order) per vgroup as needed,
		// each carrying only the rows still missing from the SQL limit.
		{"testdata/legacy_q_stable_limit3.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, Limit: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 limit 3;",
		}},
		{"testdata/legacy_q_stable_limit7_vg6.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, Limit: 7,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 limit 7;",
		}},
		{"testdata/legacy_q_stable_limit7_vg7.bin", LegacyQueryInput{
			VGroupId: 7, UID: m6UID, Order: 1, StableScan: true, Limit: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 limit 7;",
		}},
		// Super-table LIMIT+OFFSET sequential legs: the first vnode takes
		// both verbatim, the next leg only the rows still missing.
		{"testdata/legacy_q_stable_limitoffset_vg6.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, Limit: 4, Offset: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 limit 4 offset 3;",
		}},
		{"testdata/legacy_q_stable_limitoffset_vg7.bin", LegacyQueryInput{
			VGroupId: 7, UID: m6UID, Order: 1, StableScan: true, Limit: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select ts, cur from tdgo_fan6.m6 limit 4 offset 3;",
		}},
		// Super-table LIMIT (with and without OFFSET) sequential legs
		// carrying tbname: identical wire deltas to the plain-projection
		// form (0x52, [OP_Project, OP_Limit], first-leg offset); tbname
		// rides the tag-side expression and the numOfTags section.
		{"testdata/legacy_q_tbname_limit3.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, IncludeTbname: true, Limit: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 3;",
		}},
		{"testdata/legacy_q_tbname_limit7_vg6.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, IncludeTbname: true, Limit: 7,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 7;",
		}},
		{"testdata/legacy_q_tbname_limit7_vg7.bin", LegacyQueryInput{
			VGroupId: 7, UID: m6UID, Order: 1, StableScan: true, IncludeTbname: true, Limit: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 7;",
		}},
		{"testdata/legacy_q_tbname_limitoffset_vg6.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, IncludeTbname: true, Limit: 4, Offset: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 4 offset 3;",
		}},
		{"testdata/legacy_q_tbname_limitoffset_vg7.bin", LegacyQueryInput{
			VGroupId: 7, UID: m6UID, Order: 1, StableScan: true, IncludeTbname: true, Limit: 3,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 limit 4 offset 3;",
		}},
		// Ordered fan-out carrying the tbname pseudo-column: same operator
		// and queryType deltas as the plain ordered form; tbname rides the
		// tag-side expression and the numOfTags section, tableCols keeps
		// only the stored columns.
		{"testdata/legacy_q_tbname_order_limit.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, OrderBy: true, IncludeTbname: true, Limit: 4,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 order by ts limit 4;",
		}},
		{"testdata/legacy_q_tbname_order_nolimit.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 1, StableScan: true, OrderBy: true, IncludeTbname: true,
			Cols: []LegacyQueryCol{tsCol, curCol},
			SQL:  "select tbname, ts, cur from tdgo_fan6.m6 order by ts;",
		}},
		{"testdata/legacy_q_tbname_order_desc_limit.bin", LegacyQueryInput{
			VGroupId: 6, UID: m6UID, Order: 2, StableScan: true, OrderBy: true, IncludeTbname: true, Limit: 3,
			Cols: []LegacyQueryCol{tsCol, {ColID: 2, Type: 4, Bytes: 4}},
			SQL:  "select tbname, ts, vol from tdgo_fan6.m6 order by ts desc limit 3;",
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
