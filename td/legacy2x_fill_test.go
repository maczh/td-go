package td

import (
	"errors"
	"testing"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

func fillFixture() ([]proto.LegacyQueryCol, []Field, *proto.LegacyQueryWindow) {
	cols := []proto.LegacyQueryCol{
		{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8},
		{ColID: 1, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: 0},
		{ColID: 2, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: 1},
	}
	fields := []Field{
		{Name: "ts", Type: types.Timestamp, Bytes: 8},
		{Name: "count(*)", Type: types.BigInt, Bytes: 8},
		{Name: "sum(v)", Type: types.BigInt, Bytes: 8},
	}
	win := &proto.LegacyQueryWindow{Interval: 200, IntervalUnit: 'a', Sliding: 200, SlidingUnit: 'a', OffsetUnit: 'a'}
	return cols, fields, win
}

func TestLegacy2xFillWindowsNullAndGlobalPage(t *testing.T) {
	cols, fields, win := fillFixture()
	stmt := &par.SelectStatement{FillSet: true, FillMode: "null", OffsetSet: true, Offset: 1, LimitSet: true, Limit: 2}
	rows, err := legacy2xFillWindows([]proto.LegacyTableRow{{int64(1000), int64(12), int64(99)}}, cols, fields, stmt, win, 1000, 1999, types.Milli)
	if err != nil {
		t.Fatal(err)
	}
	want := []proto.LegacyTableRow{{int64(1200), nil, nil}, {int64(1400), nil, nil}}
	if len(rows) != len(want) {
		t.Fatalf("rows = %#v, want %#v", rows, want)
	}
	for i := range want {
		for j := range want[i] {
			if rows[i][j] != want[i][j] {
				t.Fatalf("rows[%d][%d] = %#v, want %#v", i, j, rows[i][j], want[i][j])
			}
		}
	}
}

func TestLegacy2xFillWindowsPrevNextAndValue(t *testing.T) {
	cols, fields, win := fillFixture()
	input := []proto.LegacyTableRow{{int64(1000), int64(12), int64(99)}, {int64(1600), int64(3), int64(30)}}
	for _, tc := range []struct {
		mode string
		want []proto.LegacyTableRow
	}{
		{mode: "prev", want: []proto.LegacyTableRow{
			{int64(1000), int64(12), int64(99)}, {int64(1200), int64(12), int64(99)},
			{int64(1400), int64(12), int64(99)}, {int64(1600), int64(3), int64(30)},
			{int64(1800), int64(3), int64(30)},
		}},
		{mode: "next", want: []proto.LegacyTableRow{
			{int64(1000), int64(12), int64(99)}, {int64(1200), int64(3), int64(30)},
			{int64(1400), int64(3), int64(30)}, {int64(1600), int64(3), int64(30)},
			{int64(1800), nil, nil},
		}},
		{mode: "value", want: []proto.LegacyTableRow{
			{int64(1000), int64(12), int64(99)}, {int64(1200), int64(7), int64(7)},
			{int64(1400), int64(7), int64(7)}, {int64(1600), int64(3), int64(30)},
			{int64(1800), int64(7), int64(7)},
		}},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			stmt := &par.SelectStatement{FillSet: true, FillMode: tc.mode, FillValue: "7"}
			got, err := legacy2xFillWindows(input, cols, fields, stmt, win, 1000, 1999, types.Milli)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %d rows, want %d", len(got), len(tc.want))
			}
			for i := range tc.want {
				for j := range tc.want[i] {
					if got[i][j] != tc.want[i][j] {
						t.Fatalf("row %d col %d = %#v, want %#v", i, j, got[i][j], tc.want[i][j])
					}
				}
			}
		})
	}
}

func TestLegacy2xFillWindowAlignmentAndBounds(t *testing.T) {
	_, _, win := fillFixture()
	for _, tc := range []struct {
		ts   int64
		want int64
	}{
		{ts: 1000, want: 1000},
		{ts: 1199, want: 1000},
		{ts: 1200, want: 1200},
	} {
		got, err := legacy2xWindowStart(tc.ts, win, types.Milli)
		if err != nil || got != tc.want {
			t.Errorf("windowStart(%d) = %d, %v; want %d", tc.ts, got, err, tc.want)
		}
	}
	calendar := *win
	calendar.IntervalUnit, calendar.SlidingUnit = 'n', 'n'
	if _, err := legacy2xWindowStart(1000, &calendar, types.Milli); !errors.Is(err, Err2xOutsideSubset) {
		t.Fatalf("calendar window error = %v, want Err2xOutsideSubset", err)
	}
}

func TestLegacy2xFillWindowsEmptyInputAndNone(t *testing.T) {
	cols, fields, win := fillFixture()
	for _, mode := range []string{"null", "prev", "next", "value"} {
		t.Run(mode+"-empty", func(t *testing.T) {
			stmt := &par.SelectStatement{FillSet: true, FillMode: mode, FillValue: "7"}
			got, err := legacy2xFillWindows(nil, cols, fields, stmt, win, 1000, 1399, types.Milli)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 2 || got[0][0] != int64(1000) || got[1][0] != int64(1200) {
				t.Fatalf("empty-input fill = %#v, want two aligned windows", got)
			}
			for i, row := range got {
				for j := 1; j < len(row); j++ {
					if row[j] != nil && mode != "value" {
						t.Errorf("row %d column %d = %#v, want NULL", i, j, row[j])
					}
					if mode == "value" && row[j] != int64(7) {
						t.Errorf("row %d column %d = %#v, want 7", i, j, row[j])
					}
				}
			}
		})
	}
	t.Run("none-keeps-only-present-windows", func(t *testing.T) {
		stmt := &par.SelectStatement{FillSet: true, FillMode: "none", OffsetSet: true, Offset: 1}
		input := []proto.LegacyTableRow{{int64(1000), int64(12), int64(99)}, {int64(1400), int64(2), int64(3)}}
		got, err := legacy2xFillWindows(input, cols, fields, stmt, win, 1000, 1599, types.Milli)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0][0] != int64(1400) {
			t.Fatalf("FILL(NONE) = %#v, want only the second present window", got)
		}
	})
}
