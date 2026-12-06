package proto

import (
	"os"
	"testing"
)

func TestHarnessDump2(t *testing.T) {
	tsExpr := LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8, Agg: true, Fn: legacyFuncTs, ColType: 9, ColBytes: 8}
	countStar := LegacyQueryCol{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: legacyFuncCount, ColType: 9, ColBytes: 8}
	bound := ` where ts >= "2026-12-06 08:15:44.000" and ts <= "2026-12-06 08:15:53.000" interval(2s)`
	in := LegacyQueryInput{VGroupId: 11, UID: 0xf5bbd4848a0367c7, Order: 1, Aggregate: true, StableScan: true,
		Window:   &LegacyQueryWindow{Interval: 2000, IntervalUnit: 's', Sliding: 2000, SlidingUnit: 's'},
		Skey:     1796544944000, Ekey: 1796544953000,
		Cols:     []LegacyQueryCol{tsExpr, countStar},
		SQL:      " select count(*) from sw" + bound + ";"}
	got, _ := EncodeLegacyQuery(in)
	want, _ := os.ReadFile("testdata/legacy_q_sw_tsbound.bin")
	for i := 0; i < min(len(got), len(want)); i++ {
		if got[i] != want[i] {
			t.Logf("diff @%d got %02x(%q) want %02x(%q)", i, got[i], string(got[i]), want[i], string(want[i]))
		}
	}
	t.Logf("got[70:100]  % x", got[70:100])
	t.Logf("want[70:100] % x", want[70:100])
	t.Logf("want name %q", want[75:105])
	t.Logf("got name %q", got[75:105])
}
