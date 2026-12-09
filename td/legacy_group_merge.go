package td

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sort"

	"github.com/maczh/td-go/v2/proto"
)

type legacyGroupMergeLeg struct {
	rows []proto.LegacyTableRow
	keys [][]byte
	pos  int
}

type legacyGroupedBucket struct {
	key  proto.LegacyTableRow
	accs []legacy2xAggAcc
}

// legacyGroupedPartialMerger consumes vnode partial rows as they are fetched,
// retaining only one accumulator per distinct group instead of every raw row.
type legacyGroupedPartialMerger struct {
	keyIndexes []int
	aggCols    []proto.LegacyQueryCol
	buckets    map[string]*legacyGroupedBucket
	order      []*legacyGroupedBucket
}

func newLegacyGroupedPartialMerger(keyIndexes []int, aggCols []proto.LegacyQueryCol) *legacyGroupedPartialMerger {
	return &legacyGroupedPartialMerger{
		keyIndexes: append([]int(nil), keyIndexes...),
		aggCols:    append([]proto.LegacyQueryCol(nil), aggCols...),
		buckets:    make(map[string]*legacyGroupedBucket),
	}
}

func (m *legacyGroupedPartialMerger) Add(row proto.LegacyTableRow) error {
	need := len(m.keyIndexes) + len(m.aggCols)
	if len(row) < need {
		return fmt.Errorf("td: grouped partial row has %d columns, need %d: %w", len(row), need, Err2xWireFormat)
	}
	key, err := encodeLegacyGroupKey(row, m.keyIndexes)
	if err != nil {
		return err
	}
	id := string(key)
	b := m.buckets[id]
	if b == nil {
		b = &legacyGroupedBucket{key: make(proto.LegacyTableRow, len(m.keyIndexes)), accs: make([]legacy2xAggAcc, len(m.aggCols))}
		for i, index := range m.keyIndexes {
			value := row[index]
			if raw, ok := value.([]byte); ok {
				value = append([]byte(nil), raw...)
			}
			b.key[i] = value
		}
		for i := range m.aggCols {
			b.accs[i].col = m.aggCols[i]
		}
		m.buckets[id] = b
		m.order = append(m.order, b)
	}
	for i := range m.aggCols {
		valueIndex := len(m.keyIndexes) + i
		if err := b.accs[i].add(row[valueIndex]); err != nil {
			return err
		}
	}
	return nil
}

func (m *legacyGroupedPartialMerger) Rows() []proto.LegacyTableRow {
	out := make([]proto.LegacyTableRow, 0, len(m.order))
	for _, b := range m.order {
		row := append(proto.LegacyTableRow(nil), b.key...)
		for i, key := range row {
			if raw, ok := key.([]byte); ok {
				row[i] = append([]byte(nil), raw...)
			}
		}
		for i := range b.accs {
			row = append(row, b.accs[i].finish())
		}
		out = append(out, row)
	}
	return out
}

// mergeLegacyGroupedPartials is the slice convenience wrapper used by tests.
func mergeLegacyGroupedPartials(rows []proto.LegacyTableRow, keyIndexes []int, aggCols []proto.LegacyQueryCol) ([]proto.LegacyTableRow, error) {
	merger := newLegacyGroupedPartialMerger(keyIndexes, aggCols)
	for _, row := range rows {
		if err := merger.Add(row); err != nil {
			return nil, err
		}
	}
	return merger.Rows(), nil
}

// sortLegacyGroupedRows applies the group-key order before a caller slices the
// globally merged result for OFFSET/LIMIT. Group keys have already passed
// encodeLegacyGroupKey, so unsupported cell types are rejected there.
func sortLegacyGroupedRows(rows []proto.LegacyTableRow, keyIndexes []int, descending bool) error {
	if len(keyIndexes) == 0 {
		return fmt.Errorf("td: group sort needs at least one key column")
	}
	for _, row := range rows {
		if _, err := encodeLegacyGroupKey(row, keyIndexes); err != nil {
			return err
		}
	}
	// Validate homogeneous key types before sorting. Returning an error from a
	// sort comparator can violate its ordering contract, so reject mixed types
	// before the comparator is invoked.
	for _, index := range keyIndexes {
		var representative any
		for _, row := range rows {
			value := row[index]
			if value == nil {
				continue
			}
			if representative == nil {
				representative = value
				continue
			}
			if _, err := compareLegacyGroupValue(representative, value); err != nil {
				return err
			}
		}
	}
	var sortErr error
	sort.SliceStable(rows, func(i, j int) bool {
		for _, index := range keyIndexes {
			cmp, err := compareLegacyGroupValue(rows[i][index], rows[j][index])
			if err != nil {
				sortErr = err
				return false
			}
			if cmp != 0 {
				if descending {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return false
	})
	return sortErr
}

func compareLegacyGroupValue(a, b any) (int, error) {
	if a == nil || b == nil {
		switch {
		case a == nil && b == nil:
			return 0, nil
		case a == nil:
			return -1, nil
		default:
			return 1, nil
		}
	}
	switch x := a.(type) {
	case bool:
		y, ok := b.(bool)
		if !ok {
			break
		}
		if x == y {
			return 0, nil
		}
		if !x {
			return -1, nil
		}
		return 1, nil
	case int8:
		if y, ok := b.(int8); ok {
			return cmpLegacyInt64(int64(x), int64(y)), nil
		}
	case int16:
		if y, ok := b.(int16); ok {
			return cmpLegacyInt64(int64(x), int64(y)), nil
		}
	case int32:
		if y, ok := b.(int32); ok {
			return cmpLegacyInt64(int64(x), int64(y)), nil
		}
	case int64:
		if y, ok := b.(int64); ok {
			return cmpLegacyInt64(x, y), nil
		}
	case uint64:
		if y, ok := b.(uint64); ok {
			if x < y {
				return -1, nil
			}
			if x > y {
				return 1, nil
			}
			return 0, nil
		}
	case float32:
		if y, ok := b.(float32); ok {
			return cmpLegacyFloat64(float64(x), float64(y)), nil
		}
	case float64:
		if y, ok := b.(float64); ok {
			return cmpLegacyFloat64(x, y), nil
		}
	case string:
		if y, ok := b.(string); ok {
			return bytes.Compare([]byte(x), []byte(y)), nil
		}
	case []byte:
		if y, ok := b.([]byte); ok {
			return bytes.Compare(x, y), nil
		}
	}
	return 0, fmt.Errorf("td: incompatible group key types %T and %T", a, b)
}

func cmpLegacyInt64(a, b int64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func cmpLegacyFloat64(a, b float64) int {
	if math.IsNaN(a) {
		if math.IsNaN(b) {
			return 0
		}
		return -1
	}
	if math.IsNaN(b) {
		return 1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// mergeLegacyGroupRows performs a stable k-way merge of already group-key-
// sorted vnode legs. Equal keys preserve leg order and row order, matching the
// deterministic tie behavior required before aggregate partial merging.
func mergeLegacyGroupRows(legs []legacyGroupMergeLeg) ([]proto.LegacyTableRow, error) {
	var out []proto.LegacyTableRow
	for {
		best := -1
		for i := range legs {
			if legs[i].pos >= len(legs[i].rows) || legs[i].pos >= len(legs[i].keys) {
				continue
			}
			if best < 0 || bytes.Compare(legs[i].keys[legs[i].pos], legs[best].keys[legs[best].pos]) < 0 {
				best = i
			}
		}
		if best < 0 {
			return out, nil
		}
		out = append(out, legs[best].rows[legs[best].pos])
		legs[best].pos++
	}
}

// encodeLegacyGroupKey creates a deterministic, type-tagged key for the
// client-side 2.6 GROUP BY merge. Length prefixes keep adjacent values
// unambiguous and preserve NULL as distinct from a zero scalar.
func encodeLegacyGroupKey(row proto.LegacyTableRow, indexes []int) ([]byte, error) {
	if len(indexes) == 0 {
		return nil, fmt.Errorf("td: group merge needs at least one key column")
	}
	key := make([]byte, 0, len(indexes)*10)
	for _, index := range indexes {
		if index < 0 || index >= len(row) {
			return nil, fmt.Errorf("td: group key column index %d is outside row width %d", index, len(row))
		}
		value := row[index]
		switch v := value.(type) {
		case nil:
			key = append(key, 0)
		case bool:
			key = append(key, 1, legacyGroupBoolByte(v))
		case int8:
			key = append(key, 2, byte(v))
		case int16:
			key = append(key, 3)
			var b [2]byte
			binary.LittleEndian.PutUint16(b[:], uint16(v))
			key = append(key, b[:]...)
		case int32:
			key = append(key, 4)
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], uint32(v))
			key = append(key, b[:]...)
		case int64:
			key = append(key, 5)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], uint64(v))
			key = append(key, b[:]...)
		case uint64:
			key = append(key, 6)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], v)
			key = append(key, b[:]...)
		case float32:
			key = append(key, 7)
			var b [4]byte
			binary.LittleEndian.PutUint32(b[:], math.Float32bits(v))
			key = append(key, b[:]...)
		case float64:
			key = append(key, 8)
			var b [8]byte
			binary.LittleEndian.PutUint64(b[:], math.Float64bits(v))
			key = append(key, b[:]...)
		case string:
			key = appendLegacyGroupBytes(key, 9, []byte(v))
		case []byte:
			key = appendLegacyGroupBytes(key, 10, v)
		default:
			return nil, fmt.Errorf("td: unsupported group key type %T", value)
		}
	}
	return key, nil
}

func appendLegacyGroupBytes(dst []byte, tag byte, value []byte) []byte {
	dst = append(dst, tag)
	var n [4]byte
	binary.LittleEndian.PutUint32(n[:], uint32(len(value)))
	dst = append(dst, n[:]...)
	return append(dst, value...)
}

func legacyGroupBoolByte(v bool) byte {
	if v {
		return 1
	}
	return 0
}
