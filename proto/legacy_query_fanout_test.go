package proto

import (
	"encoding/binary"
	"math"
	"testing"
)

// The payloads below replay the FETCH_RSP data regions observed live on the
// docker TDengine 2.6.0.12 (td-go-td260, scripts/td260dbg + the aggregate
// probe). A super-table fan-out aggregate writes every output column's
// interResult (legacyAggInterBytes per row) instead of its result value, so
// the vnode can hand the client mergeable partial results
// (tscMergeSubqueryRes):
//
//	count: int64 partial == the result itself, Bytes 8 == interBytes 8
//	sum:   SSumInfo { union {int64 isum; double dsum}; int8 hasResult } = 16B
//	avg:   SAvgInfo { double sum; int64 num }                        = 16B
//	min/max: value + DATA_SET_FLAG (sizeof ',')                       = +4B
//
// count therefore keeps the standard layout (data + table-info section) and
// only sum-family fan-outs grow the payload; no response header flag marks
// the fan-out form, so DecodeLegacyProjectionRows infers the layout from the
// trailing table-info section consistency.

var (
	sumDoubleCol = LegacyQueryCol{ColID: 1, Type: int16(LegacyTypeDouble), Bytes: 8, Agg: true, Fn: legacyFuncSum, ColType: int16(LegacyTypeDouble), ColBytes: 8}
	sumIntCol    = LegacyQueryCol{ColID: 1, Type: int16(LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: legacyFuncSum, ColType: int16(LegacyTypeInt), ColBytes: 4}
	countStarCol = LegacyQueryCol{ColID: 0, Type: int16(LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: legacyFuncCount}
)

// sSumInfoTail builds the 8 bytes that follow the value slot in a sum
// fan-out region: the SSumInfo.hasResult byte (DATA_SET_FLAG ',' when the
// partial is set) plus three padding bytes and the trailing union padding.
func sSumInfoTail() []byte {
	b := binary.LittleEndian.AppendUint32(nil, ',') // hasResult + padding
	return binary.LittleEndian.AppendUint32(b, 0)   // union padding
}

func fanoutRsp(data []byte) LegacyRetrieveRsp {
	return LegacyRetrieveRsp{Rows: 1, Completed: 1, Data: data}
}

// TestDecodeLegacyStableSumFanOutDouble replays the live capture of
// `select sum(val) from dbdbg.sd` (one vgroup, one child row set summing to
// 3.5): data = double 3.5, SSumInfo {3.5, DATA_SET_FLAG}, table count 0.
// Before the fix the driver parsed the DATA_SET_FLAG word as the big-endian
// table count (0x2C000000 = 738197504) and rejected the payload.
func TestDecodeLegacyStableSumFanOutDouble(t *testing.T) {
	data := binary.LittleEndian.AppendUint64(nil, math.Float64bits(3.5))
	data = append(data, sSumInfoTail()...)
	data = binary.BigEndian.AppendUint32(data, 0) // nTables 0
	rows, tis, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{sumDoubleCol})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(rows) != 1 || len(tis) != 0 {
		t.Fatalf("got %d rows, %d table infos, want 1/0", len(rows), len(tis))
	}
	if got, ok := rows[0][0].(float64); !ok || got != 3.5 {
		t.Fatalf("sum = %#v, want float64(3.5)", rows[0][0])
	}
}

// TestDecodeLegacyStableSumFanOutInt pins the SSumInfo union: an INT operand
// partial carries int64 isum, and the driver's BIGINT result typing decodes
// it without conversion.
func TestDecodeLegacyStableSumFanOutInt(t *testing.T) {
	data := binary.LittleEndian.AppendUint64(nil, 147)
	data = append(data, sSumInfoTail()...)
	data = binary.BigEndian.AppendUint32(data, 0)
	rows, _, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{sumIntCol})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got, ok := rows[0][0].(int64); !ok || got != 147 {
		t.Fatalf("sum = %#v, want int64(147)", rows[0][0])
	}
}

// TestDecodeLegacyStableSumFanOutNotSet pins the NULL rule: a partial whose
// DATA_SET_FLAG byte is unset decodes as SQL NULL even though the value slot
// is zero (not the type's NULL pattern).
func TestDecodeLegacyStableSumFanOutNotSet(t *testing.T) {
	data := make([]byte, 0, 20)
	data = binary.LittleEndian.AppendUint64(data, 0)
	data = binary.LittleEndian.AppendUint64(data, 0) // hasResult unset
	data = binary.BigEndian.AppendUint32(data, 0)
	rows, _, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{sumDoubleCol})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if rows[0][0] != nil {
		t.Fatalf("sum = %#v, want nil (DATA_SET_FLAG unset)", rows[0][0])
	}
}

// TestDecodeLegacyStableCountFanOut pins the count layout: the int64 partial
// equals the result width, the payload keeps the standard data + table-info
// form and must keep decoding exactly as before the fix.
func TestDecodeLegacyStableCountFanOut(t *testing.T) {
	data := binary.LittleEndian.AppendUint64(nil, 2)
	data = binary.BigEndian.AppendUint32(data, 0)
	rows, tis, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{countStarCol})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(rows) != 1 || len(tis) != 0 {
		t.Fatalf("got %d rows, %d table infos, want 1/0", len(rows), len(tis))
	}
	if got, ok := rows[0][0].(int64); !ok || got != 2 {
		t.Fatalf("count = %#v, want int64(2)", rows[0][0])
	}
}

// TestDecodeLegacyStableSumCountFanOut replays a mixed fan-out: count's
// 8-byte partial then sum's 16-byte SSumInfo, then the empty table-info
// section. Both offsets must line up so neither column shifts.
func TestDecodeLegacyStableSumCountFanOut(t *testing.T) {
	data := binary.LittleEndian.AppendUint64(nil, 2) // count partial
	data = binary.LittleEndian.AppendUint64(data, math.Float64bits(3.5))
	data = append(data, sSumInfoTail()...)
	data = binary.BigEndian.AppendUint32(data, 0)
	rows, _, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{countStarCol, sumDoubleCol})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got, ok := rows[0][0].(int64); !ok || got != 2 {
		t.Fatalf("count = %#v, want int64(2)", rows[0][0])
	}
	if got, ok := rows[0][1].(float64); !ok || got != 3.5 {
		t.Fatalf("sum = %#v, want float64(3.5)", rows[0][1])
	}
}

// TestDecodeLegacyStableSumFanOutWithTableInfo checks the fan-out inference
// against a non-empty table-info section: the layout must be chosen by
// consistency, not by assuming the section is always empty.
func TestDecodeLegacyStableSumFanOutWithTableInfo(t *testing.T) {
	data := binary.LittleEndian.AppendUint64(nil, math.Float64bits(3.5))
	data = append(data, sSumInfoTail()...)
	data = binary.BigEndian.AppendUint32(data, 1) // one STableIdInfo entry
	data = binary.BigEndian.AppendUint64(data, 9007199288384338)
	data = binary.BigEndian.AppendUint32(data, 2)
	data = binary.BigEndian.AppendUint64(data, 1737072000001)
	rows, tis, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{sumDoubleCol})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got, ok := rows[0][0].(float64); !ok || got != 3.5 {
		t.Fatalf("sum = %#v, want float64(3.5)", rows[0][0])
	}
	if len(tis) != 1 || tis[0].UID != 9007199288384338 || tis[0].TID != 2 || tis[0].Key != 1737072000001 {
		t.Fatalf("table info = %+v, want one entry for uid 9007199288384338", tis)
	}
}

// TestDecodeLegacySingleTableSumStaysStandard pins the regression guard: a
// single-table aggregate fetch (value + table count, no interResult region)
// must keep the standard layout — the fan-out inference must not misfire
// when the standard section already explains the whole remainder.
func TestDecodeLegacySingleTableSumStaysStandard(t *testing.T) {
	data := binary.LittleEndian.AppendUint64(nil, math.Float64bits(7.5))
	data = binary.BigEndian.AppendUint32(data, 0)
	rows, tis, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{sumDoubleCol})
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(rows) != 1 || len(tis) != 0 {
		t.Fatalf("got %d rows, %d table infos, want 1/0", len(rows), len(tis))
	}
	if got, ok := rows[0][0].(float64); !ok || got != 7.5 {
		t.Fatalf("sum = %#v, want float64(7.5)", rows[0][0])
	}
}

// TestDecodeLegacyStableSumFanOutTruncated checks a payload cut inside the
// fan-out region errors instead of silently shifting the table-info parse.
func TestDecodeLegacyStableSumFanOutTruncated(t *testing.T) {
	data := binary.LittleEndian.AppendUint64(nil, math.Float64bits(3.5))
	data = append(data, sSumInfoTail()...) // table count missing
	if _, _, err := DecodeLegacyProjectionRows(fanoutRsp(data), []LegacyQueryCol{sumDoubleCol}); err == nil {
		t.Fatal("truncated fan-out payload decoded without error")
	}
}
