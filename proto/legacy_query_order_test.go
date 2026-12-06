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
