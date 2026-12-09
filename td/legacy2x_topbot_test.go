package td

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/maczh/td-go/v2/proto"
)

// topBotPartial builds the STopBotInfo BINARY cell one vnode emits for a
// top/bottom fan-out partial row: int32 num @0, res pointer @8, k-slot result
// pointer array @16, then num 32-byte tValuePairs {tVariant, timestamp,
// pTags} at 16+8k, exactly the layout captured from the 2.6.0.12 C client.
type testTopPair struct {
	val any
	ts  int64
}

func topBotPartial(k int, pairs ...testTopPair) []byte {
	lo := binary.LittleEndian
	b := make([]byte, 16+8*k+32*len(pairs))
	lo.PutUint32(b, uint32(len(pairs)))
	for i, p := range pairs {
		o := 16 + 8*k + 32*i
		var nType uint32
		var union uint64
		switch x := p.val.(type) {
		case int32:
			nType, union = uint32(proto.LegacyTypeInt), uint64(int64(x))
		case int64:
			nType, union = uint32(proto.LegacyTypeBigInt), uint64(x)
		case float32:
			nType, union = uint32(proto.LegacyTypeFloat), math.Float64bits(float64(x))
		case float64:
			nType, union = uint32(proto.LegacyTypeDouble), math.Float64bits(x)
		}
		lo.PutUint32(b[o:], nType)
		lo.PutUint32(b[o+4:], 8)
		lo.PutUint64(b[o+8:], union)
		lo.PutUint64(b[o+16:], uint64(p.ts))
	}
	return b
}

func TestParseLegacyTopBotPartial(t *testing.T) {
	col := proto.LegacyQueryCol{Fn: proto.LegacyFuncTop, ColType: int16(proto.LegacyTypeInt), ColBytes: 4, ParamK: 2}
	b := topBotPartial(2,
		struct {
			val any
			ts  int64
		}{int32(90), 9},
		struct {
			val any
			ts  int64
		}{int32(80), 8},
	)
	pairs, err := parseLegacyTopBotPartial(b, col)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 2 || pairs[0].val != int32(90) || pairs[0].ts != 9 || pairs[1].val != int32(80) || pairs[1].ts != 8 {
		t.Fatalf("pairs = %+v", pairs)
	}

	fcol := proto.LegacyQueryCol{Fn: proto.LegacyFuncTop, ColType: int16(proto.LegacyTypeFloat), ColBytes: 4, ParamK: 1}
	fb := topBotPartial(1, testTopPair{float32(1.1), 5})
	fp, err := parseLegacyTopBotPartial(fb, fcol)
	if err != nil {
		t.Fatal(err)
	}
	if len(fp) != 1 || fp[0].val != float32(1.1) || fp[0].ts != 5 {
		t.Fatalf("float pairs = %+v", fp)
	}

	// A vgroup with no qualifying rows reports num = 0 and contributes nothing.
	empty := make([]byte, 16+8*2)
	if pairs, err := parseLegacyTopBotPartial(empty, col); err != nil || len(pairs) != 0 {
		t.Fatalf("empty partial: pairs = %+v, err = %v", pairs, err)
	}

	// num beyond the declared slot array is a corrupt frame, not a clamp.
	bad := topBotPartial(1, testTopPair{int32(1), 1})
	binary.LittleEndian.PutUint32(bad, 2)
	if _, err := parseLegacyTopBotPartial(bad, col); err == nil {
		t.Fatal("truncated pair list accepted")
	}
	negative := make([]byte, 16+8*2)
	binary.LittleEndian.PutUint32(negative, ^uint32(0))
	if _, err := parseLegacyTopBotPartial(negative, col); !errors.Is(err, Err2xWireFormat) {
		t.Fatalf("negative pair count error = %v, want Err2xWireFormat", err)
	}
}

func TestLegacy2xTopBotSelect(t *testing.T) {
	topCol := proto.LegacyQueryCol{Fn: proto.LegacyFuncTop, ColType: int16(proto.LegacyTypeInt), ParamK: 2}
	botCol := proto.LegacyQueryCol{Fn: proto.LegacyFuncBottom, ColType: int16(proto.LegacyTypeInt), ParamK: 2}
	mk := func(vals []int, tss []int64) []legacy2xTopPair {
		ps := make([]legacy2xTopPair, len(vals))
		for i, v := range vals {
			ps[i] = legacy2xTopPair{val: int32(v), ts: tss[i]}
		}
		return ps
	}
	got := legacy2xTopBotSelect(mk([]int{10, 90, 20, 80}, []int64{1, 2, 3, 4}), topCol)
	if len(got) != 2 || got[0].val != int32(80) || got[1].val != int32(90) {
		t.Fatalf("top(vol,2) = %+v, want ascending 80, 90", got)
	}
	got = legacy2xTopBotSelect(mk([]int{10, 90, 20, 80}, []int64{1, 2, 3, 4}), botCol)
	if len(got) != 2 || got[0].val != int32(10) || got[1].val != int32(20) {
		t.Fatalf("bottom(vol,2) = %+v, want ascending 10, 20", got)
	}
	// Fewer rows than k keeps them all, still value-ascending.
	got = legacy2xTopBotSelect(mk([]int{7, 3}, []int64{1, 2}), topCol)
	if len(got) != 2 || got[0].val != int32(3) || got[1].val != int32(7) {
		t.Fatalf("top over 2 rows with k=2 = %+v", got)
	}
}
