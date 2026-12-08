package proto

import "testing"

func TestLegacyStateWindowIteratorSplitsAndFlushes(t *testing.T) {
	var it LegacyStateWindowIterator
	it.Push(10, []byte("a"))
	it.Push(20, []byte("a"))
	it.EndBlock()
	it.Push(30, []byte("b"))
	it.Push(40, []byte("b"))
	it.EndResult()

	got := make([]LegacyStateWindowResult, 0, 2)
	for {
		r, ok := it.Pop()
		if !ok {
			break
		}
		got = append(got, r)
		if pending := it.Pending(); pending != 2-len(got) {
			t.Fatalf("pending after %d pops = %d, want %d", len(got), pending, 2-len(got))
		}
	}
	if len(got) != 2 {
		t.Fatalf("got %d windows, want 2: %#v", len(got), got)
	}
	if r, ok := it.Pop(); ok || r != (LegacyStateWindowResult{}) {
		t.Fatalf("empty Pop() = (%#v, %v), want zero result and false", r, ok)
	}
	if got[0] != (LegacyStateWindowResult{Start: 10, End: 20, Rows: 2}) {
		t.Fatalf("first window = %#v", got[0])
	}
	if got[1] != (LegacyStateWindowResult{Start: 30, End: 40, Rows: 2}) {
		t.Fatalf("second window = %#v", got[1])
	}
}

func TestLegacyStateWindowIteratorRejectsBadRow(t *testing.T) {
	var it LegacyStateWindowIterator
	if err := it.PushRow(LegacyTableRow{"not-ts", "a"}, 0, 1); err != ErrBadLegacyStateWindowRow {
		t.Fatalf("error = %v, want %v", err, ErrBadLegacyStateWindowRow)
	}
}

func TestLegacyStateWindowIteratorAcceptsScalarAndNullValues(t *testing.T) {
	var it LegacyStateWindowIterator
	values := []any{true, int8(1), int16(2), int32(3), int64(4), uint64(5), nil}
	for i, value := range values {
		row := LegacyTableRow{int64(i + 1), value}
		if err := it.PushRow(row, 0, 1); err != nil {
			t.Fatalf("PushRow(%v): %v", row, err)
		}
	}
	it.EndResult()
	if it.Pending() != len(values) {
		t.Fatalf("pending windows = %d, want %d", it.Pending(), len(values))
	}
}

func TestLegacyStateWindowIteratorRejectsUnsupportedStateTypes(t *testing.T) {
	var it LegacyStateWindowIterator
	for _, value := range []any{float32(1), float64(1), "text", []byte("text")} {
		if err := it.PushRow(LegacyTableRow{int64(1), value}, 0, 1); err != ErrBadLegacyStateWindowRow {
			t.Errorf("PushRow state type %T error = %v, want %v", value, err, ErrBadLegacyStateWindowRow)
		}
	}
}
