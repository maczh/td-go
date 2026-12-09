package proto

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// ErrBadLegacyStateWindowRow reports a projection row that cannot be used by
// the state-window operator (missing timestamp/state value or wrong types).
var ErrBadLegacyStateWindowRow = errors.New("proto: bad legacy state-window row")

// ErrLegacyStateWindowTooManyRows reports a state window that cannot fit the
// 2.6 wire operator's signed 32-bit row counter.
var ErrLegacyStateWindowTooManyRows = errors.New("proto: legacy state-window row count overflow")

const legacyStateWindowMaxRows = int32(^uint32(0) >> 1)

// LegacyStateWindowState mirrors the long-lived fields of TDengine 2.6's
// SStateWindowOperatorInfo. It is deliberately transport-independent: the
// query layer can carry it across FETCH blocks without exposing C layout or
// retaining pointers into a decoded result block.
type LegacyStateWindowState struct {
	WindowStart int64
	WindowEnd   int64
	Rows        int32
	ColumnIndex int32
	StartRow    int32
	Previous    []byte
	RepeatScan  bool
}

// LegacyStateWindowResult is an immutable completed state-window range.
type LegacyStateWindowResult struct {
	Start int64
	End   int64
	Rows  int32
}

// LegacyStateWindowIterator folds timestamp/value pairs into completed state
// windows while preserving the current window across FETCH blocks.
type LegacyStateWindowIterator struct {
	State LegacyStateWindowState
	Queue []LegacyStateWindowResult
}

// EndBlock marks the end of a vnode result block. A non-empty current window
// remains open for the next block; RepeatScan records that continuation.
func (it *LegacyStateWindowIterator) EndBlock() {
	if it == nil || it.State.Rows == 0 {
		return
	}
	it.State.MarkRepeatScan()
}

// Push consumes one row and queues the previous window when the state changes.
func (it *LegacyStateWindowIterator) Push(ts int64, value []byte) {
	if it == nil {
		return
	}
	old := it.State
	if old.Rows > 0 && !bytes.Equal(old.Previous, value) {
		if r, ok := old.CloseWindow(); ok {
			it.Queue = append(it.Queue, r)
		}
		// Keep Previous for the comparison performed by Observe, but reset
		// the row-local counters.  Without this, the next state window would
		// inherit the preceding window's Rows and StartRow.
		it.State.BeginNextWindow()
	}
	it.State.Observe(ts, value)
}

// PushRow consumes a decoded legacy row. tsIndex and stateIndex refer to the
// projection positions, allowing the FETCH decoder to stay agnostic of window
// semantics. State values must be NULL, bool, or integer scalars, matching the
// 2.6 client's STATE_WINDOW type check.
func (it *LegacyStateWindowIterator) PushRow(row LegacyTableRow, tsIndex, stateIndex int) error {
	if it == nil || tsIndex < 0 || stateIndex < 0 || tsIndex >= len(row) || stateIndex >= len(row) {
		return ErrBadLegacyStateWindowRow
	}
	ts, ok := row[tsIndex].(int64)
	if !ok {
		return ErrBadLegacyStateWindowRow
	}
	value, ok := encodeLegacyStateValue(row[stateIndex])
	if !ok {
		return ErrBadLegacyStateWindowRow
	}
	if it.State.Rows < 0 || it.State.Rows == legacyStateWindowMaxRows {
		return ErrLegacyStateWindowTooManyRows
	}
	it.Push(ts, value)
	return nil
}

// PushRows consumes one decoded FETCH block. The state is intentionally kept
// open across blocks; callers should pass endBlock=true after the block so
// NeedsRepeatScan accurately reflects the C operator's continuation state.
func (it *LegacyStateWindowIterator) PushRows(rows []LegacyTableRow, tsIndex, stateIndex int, endBlock bool) error {
	if it == nil {
		return ErrBadLegacyStateWindowRow
	}
	for _, row := range rows {
		if err := it.PushRow(row, tsIndex, stateIndex); err != nil {
			return err
		}
	}
	if endBlock {
		it.EndBlock()
	}
	return nil
}

// encodeLegacyStateValue gives the bool/integer state types accepted by the
// 2.6 client a stable byte representation. NULL is a valid state; floats and
// varlen values are excluded by validateStateWindowNode.
func encodeLegacyStateValue(v any) ([]byte, bool) {
	out := make([]byte, 9)
	switch x := v.(type) {
	case nil:
		return []byte{0}, true
	case bool:
		out[0] = 1
		if x {
			out[1] = 1
		}
		return out[:2], true
	case int8:
		out[0], out[1] = 2, byte(x)
		return out[:2], true
	case int16:
		out[0] = 3
		binary.LittleEndian.PutUint16(out[1:], uint16(x))
		return out[:3], true
	case int32:
		out[0] = 4
		binary.LittleEndian.PutUint32(out[1:], uint32(x))
		return out[:5], true
	case int64:
		out[0] = 5
		binary.LittleEndian.PutUint64(out[1:], uint64(x))
		return out[:9], true
	case uint64:
		out[0] = 6
		binary.LittleEndian.PutUint64(out[1:], x)
		return out[:9], true
	default:
		return nil, false
	}
}

// CloseAndStart closes the current window and resets row-local state for the
// next one. It is called by the block decoder when a state transition is known.
func (it *LegacyStateWindowIterator) CloseAndStart() (LegacyStateWindowResult, bool) {
	if it == nil {
		return LegacyStateWindowResult{}, false
	}
	r, ok := it.State.CloseWindow()
	it.State.BeginNextWindow()
	return r, ok
}

// Pop returns the oldest completed window, if one is queued. It consumes the
// queue head directly so draining many windows does not shift the tail each time.
func (it *LegacyStateWindowIterator) Pop() (LegacyStateWindowResult, bool) {
	if it == nil || len(it.Queue) == 0 {
		return LegacyStateWindowResult{}, false
	}
	r := it.Queue[0]
	it.Queue[0] = LegacyStateWindowResult{}
	it.Queue = it.Queue[1:]
	if len(it.Queue) == 0 {
		it.Queue = it.Queue[:0]
	}
	return r, true
}

// Flush queues the final in-progress window at end-of-result.
func (it *LegacyStateWindowIterator) Flush() {
	if it == nil {
		return
	}
	if r, ok := it.State.CloseWindow(); ok {
		it.Queue = append(it.Queue, r)
	}
	it.State.BeginNextWindow()
}

// EndResult closes the result stream and queues its final window.
func (it *LegacyStateWindowIterator) EndResult() { it.Flush() }

// Reset discards queued windows and all in-progress state before reusing the
// iterator for another vnode result.
func (it *LegacyStateWindowIterator) Reset() {
	if it == nil {
		return
	}
	it.Queue = it.Queue[:0]
	it.State.Reset()
}

// Pending reports how many completed windows are ready for consumption.
func (it *LegacyStateWindowIterator) Pending() int {
	if it == nil {
		return 0
	}
	return len(it.Queue)
}

// Current returns a copy of the in-progress operator state. Previous is
// cloned so callers cannot mutate the comparison value while a FETCH loop is
// still active.
func (it *LegacyStateWindowIterator) Current() LegacyStateWindowState {
	if it == nil {
		return LegacyStateWindowState{}
	}
	s := it.State
	s.Previous = append([]byte(nil), it.State.Previous...)
	return s
}

// Reset releases the previous state value while retaining the object for the
// next vnode block, matching the C operator's repeat-scan lifecycle.
func (s *LegacyStateWindowState) Reset() {
	if s == nil {
		return
	}
	s.WindowStart = 0
	s.WindowEnd = 0
	s.Rows = 0
	s.ColumnIndex = 0
	s.StartRow = 0
	s.Previous = s.Previous[:0]
	s.RepeatScan = false
}

// Observe consumes one state-column value. It returns true when the value
// starts a new state window. The caller supplies the row timestamp because the
// operator state itself does not decode the timestamp column.
func (s *LegacyStateWindowState) Observe(ts int64, value []byte) bool {
	if s == nil {
		return true
	}
	newWindow := s.Rows == 0 || !bytes.Equal(s.Previous, value)
	if newWindow {
		s.WindowStart = ts
		s.StartRow = s.Rows
	}
	s.WindowEnd = ts
	s.Rows++
	s.Previous = append(s.Previous[:0], value...)
	s.RepeatScan = false
	return newWindow
}

// CloseWindow snapshots the current window before the caller starts the next
// one. An empty state has no result.
func (s *LegacyStateWindowState) CloseWindow() (LegacyStateWindowResult, bool) {
	if s == nil || s.Rows == 0 {
		return LegacyStateWindowResult{}, false
	}
	return LegacyStateWindowResult{Start: s.WindowStart, End: s.WindowEnd, Rows: s.Rows}, true
}

// BeginNextWindow resets row-local state while retaining the previous value
// only when the caller explicitly wants to continue comparing against it.
func (s *LegacyStateWindowState) BeginNextWindow() {
	if s == nil {
		return
	}
	s.WindowStart = 0
	s.WindowEnd = 0
	s.Rows = 0
	s.StartRow = 0
	s.RepeatScan = false
}

// MarkRepeatScan records that the current vnode block ended before the state
// window was finalized, matching the C operator's reptScan flag.
func (s *LegacyStateWindowState) MarkRepeatScan() {
	if s != nil {
		s.RepeatScan = true
	}
}

// NeedsRepeatScan reports whether the next FETCH block must continue the
// current state window.
func (s *LegacyStateWindowState) NeedsRepeatScan() bool {
	return s != nil && s.RepeatScan
}
