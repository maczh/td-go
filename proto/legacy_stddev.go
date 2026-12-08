package proto

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
)

// LegacyStddevMean holds a first-round average for an ungrouped super-table
// query. A nil WindowStart denotes the unwindowed key.
type LegacyStddevMean struct {
	ColID       int16
	Value       float64
	Null        bool
	WindowStart *int64
}

// EncodeLegacyStddevMeans encodes the single-group subset of the
// 2.6 interResToBinary format for LegacyQueryInput.PrevResult. It returns nil
// when the checked encoder rejects an oversized payload; new callers should
// use EncodeLegacyStddevMeansChecked to retain the error.
func EncodeLegacyStddevMeans(means []LegacyStddevMean) []byte {
	b, _ := EncodeLegacyStddevMeansChecked(means)
	return b
}

// EncodeLegacyStddevMeansChecked encodes the 2.6 multi-round result and
// rejects payloads that cannot fit the legacy query body or its wire counts.
func EncodeLegacyStddevMeansChecked(means []LegacyStddevMean) ([]byte, error) {
	if len(means) == 0 {
		return nil, nil
	}
	le := binary.LittleEndian
	var b []byte
	type pair struct {
		key  int64
		bits uint64
	}
	type column struct {
		id      int16
		rows    map[int64]pair
		ordered []pair
	}
	var columns []column
	index := make(map[int16]int)
	total := int64(10) // group count, tag length, and column count
	for _, mean := range means {
		if mean.ColID < 0 {
			return nil, fmt.Errorf("proto: invalid negative stddev mean column ID %d", mean.ColID)
		}
		i, exists := index[mean.ColID]
		if !exists {
			if total > LegacyQueryBodyLimit-6 {
				return nil, fmt.Errorf("proto: legacy stddev means exceed 16 MiB")
			}
			i = len(columns)
			index[mean.ColID] = i
			columns = append(columns, column{id: mean.ColID, rows: make(map[int64]pair)})
			total += 6 // column ID and row count
		}
		key := int64(math.MinInt64)
		if mean.WindowStart != nil {
			key = *mean.WindowStart
		}
		bits := math.Float64bits(mean.Value)
		if mean.Null {
			bits = 0x7fffff0000000000 // TSDB_DATA_DOUBLE_NULL
		}
		if _, duplicate := columns[i].rows[key]; !duplicate {
			if total > LegacyQueryBodyLimit-16 {
				return nil, fmt.Errorf("proto: legacy stddev means exceed 16 MiB")
			}
			columns[i].rows[key] = pair{key: key, bits: bits}
			total += 16
		}
	}
	for i := range columns {
		rows := make([]pair, 0, len(columns[i].rows))
		for _, row := range columns[i].rows {
			rows = append(rows, row)
		}
		// The ascending vnode scan lets the second-round reader binary-search
		// each window start in this serialized list.
		slices.SortStableFunc(rows, func(a, b pair) int { return cmp.Compare(a.key, b.key) })
		columns[i].ordered = rows
		columns[i].rows = nil
	}
	b = make([]byte, 0, int(total))
	b = le.AppendUint32(b, 1)
	b = le.AppendUint16(b, 0)
	b = le.AppendUint32(b, uint32(len(columns)))
	for _, col := range columns {
		b = le.AppendUint16(b, uint16(col.id))
		b = le.AppendUint32(b, uint32(len(col.ordered)))
		for _, row := range col.ordered {
			b = le.AppendUint64(b, row.bits)
			b = le.AppendUint64(b, uint64(row.key))
		}
	}
	if int64(len(b)) != total {
		return nil, fmt.Errorf("proto: stddev means encoded length %d differs from planned length %d", len(b), total)
	}
	return b, nil
}

// LegacyStddevDstPartial is the TDengine 2.x super-table STDDEV_DST result
// (SStddevdstInfo in qAggMain.c), computed using the preliminary global mean.
// The wire struct is native
// little-endian and intentionally contains no Go padding.
type LegacyStddevDstPartial struct {
	Num int64
	Res float64
}

var ErrBadLegacyStddevPartial = errors.New("proto: invalid legacy stddev partial")

// EncodeLegacyStddevDstPartial serializes the 16-byte SStddevdstInfo payload.
func EncodeLegacyStddevDstPartial(p LegacyStddevDstPartial) []byte {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint64(b[0:8], uint64(p.Num))
	binary.LittleEndian.PutUint64(b[8:16], math.Float64bits(p.Res))
	return b
}

// DecodeLegacyStddevDstPartial decodes one raw BINARY result cell. Extra bytes
// are rejected because a shifted partial would otherwise corrupt the following
// result column while appearing to be a valid aggregate.
func DecodeLegacyStddevDstPartial(b []byte) (LegacyStddevDstPartial, error) {
	if len(b) != 16 {
		return LegacyStddevDstPartial{}, ErrBadLegacyStddevPartial
	}
	return LegacyStddevDstPartial{
		Num: int64(binary.LittleEndian.Uint64(b[:8])),
		Res: math.Float64frombits(binary.LittleEndian.Uint64(b[8:])),
	}, nil
}

// MergeLegacyStddevDstPartials combines the second-round vnode results and
// returns the final standard deviation. The C client accumulates the count and
// squared-deviation sum before its second-stage finalizer performs sqrt(res/n).
// A zero count returns NaN to represent the NULL produced by the C finalizer.
func MergeLegacyStddevDstPartials(partials [][]byte) (float64, error) {
	var n int64
	var res float64
	for _, raw := range partials {
		p, err := DecodeLegacyStddevDstPartial(raw)
		if err != nil {
			return 0, err
		}
		if p.Num < 0 || math.IsNaN(p.Res) || p.Res < 0 {
			return 0, ErrBadLegacyStddevPartial
		}
		if p.Num > int64(^uint64(0)>>1)-n {
			return 0, ErrBadLegacyStddevPartial
		}
		n += p.Num
		res += p.Res
	}
	if n == 0 {
		return math.NaN(), nil
	}
	return math.Sqrt(res / float64(n)), nil
}
