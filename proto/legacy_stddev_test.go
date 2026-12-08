package proto

import (
	"encoding/hex"
	"math"
	"testing"
)

func TestEncodeLegacyStddevMeans(t *testing.T) {
	means := []LegacyStddevMean{
		{ColID: 7, Value: 1.5},
		{ColID: 7, Value: 99},
		{ColID: 9, Null: true},
	}
	got, err := EncodeLegacyStddevMeansChecked(means)
	if err != nil {
		t.Fatal(err)
	}
	if legacy := EncodeLegacyStddevMeans(means); string(legacy) != string(got) {
		t.Fatalf("legacy encoding = %x, checked encoding = %x", legacy, got)
	}
	const want = "01000000000002000000" +
		"070001000000000000000000f83f0000000000000080" +
		"0900010000000000000000ffff7f0000000000000080"
	if hex.EncodeToString(got) != want {
		t.Fatalf("encoded means = %x, want %s", got, want)
	}
	if got := EncodeLegacyStddevMeans(nil); got != nil {
		t.Fatalf("empty first round encoded as %x", got)
	}
}

func TestEncodeLegacyStddevMeansRejectsNegativeColumnID(t *testing.T) {
	if _, err := EncodeLegacyStddevMeansChecked([]LegacyStddevMean{{ColID: -1, Value: 1}}); err == nil {
		t.Fatal("accepted negative mean column ID")
	}
}

func TestMergeLegacyStddevDstRejectsNegativeSquaredDeviation(t *testing.T) {
	for _, res := range []float64{-1, math.NaN()} {
		partial := EncodeLegacyStddevDstPartial(LegacyStddevDstPartial{Num: 1, Res: res})
		if _, err := MergeLegacyStddevDstPartials([][]byte{partial}); err != ErrBadLegacyStddevPartial {
			t.Fatalf("merge error for res %v = %v, want %v", res, err, ErrBadLegacyStddevPartial)
		}
	}
}

func TestMergeLegacyStddevDstZeroCountRepresentsNull(t *testing.T) {
	partial := EncodeLegacyStddevDstPartial(LegacyStddevDstPartial{})
	got, err := MergeLegacyStddevDstPartials([][]byte{partial})
	if err != nil {
		t.Fatal(err)
	}
	if !math.IsNaN(got) {
		t.Fatalf("zero-count result = %v, want NaN for NULL", got)
	}
}

func TestMergeLegacyStddevDstRejectsCountOverflow(t *testing.T) {
	partials := [][]byte{
		EncodeLegacyStddevDstPartial(LegacyStddevDstPartial{Num: math.MaxInt64}),
		EncodeLegacyStddevDstPartial(LegacyStddevDstPartial{Num: 1}),
	}
	if _, err := MergeLegacyStddevDstPartials(partials); err != ErrBadLegacyStddevPartial {
		t.Fatalf("overflow merge error = %v, want %v", err, ErrBadLegacyStddevPartial)
	}
}

func TestEncodeLegacyStddevWindowMeans(t *testing.T) {
	before, after := int64(-10), int64(20)
	got, err := EncodeLegacyStddevMeansChecked([]LegacyStddevMean{
		{ColID: 7, Value: 2, WindowStart: &after},
		{ColID: 7, Value: 1, WindowStart: &before},
		{ColID: 7, Value: 99, WindowStart: &after},
	})
	if err != nil {
		t.Fatal(err)
	}
	const want = "01000000000001000000070002000000" +
		"000000000000f03ff6ffffffffffffff" +
		"00000000000000401400000000000000"
	if hex.EncodeToString(got) != want {
		t.Fatalf("encoded window means = %x, want %s", got, want)
	}
}
