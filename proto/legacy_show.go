package proto

import (
	"encoding/binary"
	"fmt"
	"math"
)

// TDengine 2.6.0.12 CM_SHOW(91) messages, from taosmsg.h ver-2.6.0.12.
const (
	legacyShowMsgFixedLen = 48   // sizeof(SShowMsg): extend(1) type(1) db(44) payloadLen(2)
	legacyShowRspMetaLen  = 9    // extend(1) + qhandle(8) before STableMetaMsg
	legacyMetaMsgFixedLen = 1165 // fixed STableMetaMsg before schema[]: through sTableName(237)+suid(8)
)

// 2.6 _mgmt_table ids used by the driver (enum _mgmt_table, taosmsg.h; in
// 2.6 "show stables" is served under the legacy METRIC id, see mnodeTable.c).
const (
	LegacyShowAccts   uint8 = 0
	LegacyShowUsers   uint8 = 1
	LegacyShowDBs     uint8 = 2
	LegacyShowTables  uint8 = 3
	LegacyShowDNodes  uint8 = 4
	LegacyShowMNodes  uint8 = 5
	LegacyShowVGroups uint8 = 6
	LegacyShowStables uint8 = 7
	LegacyShowQueries uint8 = 9
	LegacyShowStreams uint8 = 10
	LegacyShowConns   uint8 = 12
)

// EncodeLegacyShow serializes SShowMsg. db must be the full name
// "acctId.dbName"; pattern is the optional LIKE payload (only meaningful for
// table/stable shows), matching tscBuildShowMsg.
func EncodeLegacyShow(showType uint8, db, pattern string) ([]byte, error) {
	if len(db) >= legacyDBFQNameLen {
		return nil, fmt.Errorf("proto: legacy show db name %q must be < %d bytes", db, legacyDBFQNameLen)
	}
	if len(pattern) > 0xFFFF {
		return nil, fmt.Errorf("proto: legacy show pattern is %d bytes, exceeds 65535", len(pattern))
	}
	b := make([]byte, legacyShowMsgFixedLen+len(pattern))
	b[1] = showType
	copy(b[2:], db)
	binary.BigEndian.PutUint16(b[46:], uint16(len(pattern)))
	copy(b[legacyShowMsgFixedLen:], pattern)
	return b, nil
}

// LegacyShowRsp is the parsed CM_SHOW response: query handle for CM_RETRIEVE
// plus the column schema of the show result.
type LegacyShowRsp struct {
	QHandle   uint64
	Precision uint8
	Columns   []LegacyField
}

// DecodeLegacyShowRsp parses SShowRsp (extend + qhandle + STableMetaMsg).
func DecodeLegacyShowRsp(b []byte) (LegacyShowRsp, error) {
	if len(b) < legacyShowRspMetaLen+legacyMetaMsgFixedLen {
		return LegacyShowRsp{}, fmt.Errorf("proto: legacy show response has %d bytes, want %d", len(b), legacyShowRspMetaLen+legacyMetaMsgFixedLen)
	}
	r := LegacyShowRsp{QHandle: binary.BigEndian.Uint64(b[1:])}
	m := b[legacyShowRspMetaLen:]
	// STableMetaMsg: numOfTags at 242, precision at 243, numOfColumns at 246,
	// schema starts at 1157 (verified against the packed struct).
	numOfTags := int(m[242])
	numOfCols := int(int16(binary.BigEndian.Uint16(m[246:])))
	r.Precision = m[243]
	if numOfCols <= 0 || numOfCols > 1024 || numOfTags < 0 {
		return LegacyShowRsp{}, fmt.Errorf("proto: legacy show meta has %d columns, %d tags", numOfCols, numOfTags)
	}
	if len(m) < legacyMetaMsgFixedLen+(numOfCols+numOfTags)*legacySchemaLen {
		return LegacyShowRsp{}, fmt.Errorf("proto: legacy show meta truncated for %d columns", numOfCols+numOfTags)
	}
	r.Columns = make([]LegacyField, 0, numOfCols)
	sp := m[legacyMetaMsgFixedLen:]
	for i := 0; i < numOfCols; i++ {
		name := cutAtNUL(sp[1:66])
		r.Columns = append(r.Columns, LegacyField{Name: name, Type: sp[0], Bytes: int16(binary.BigEndian.Uint16(sp[68:]))})
		sp = sp[legacySchemaLen:]
	}
	return r, nil
}

// DecodeLegacyShowRows decodes the column-major show result block written by
// the mnode retrieve callbacks (data + offset[col]*cap + bytes[col]*row):
// fixed-size columns are stored in host order, binary/nchar columns use the
// 2-byte-length varstr form.
func DecodeLegacyShowRows(data []byte, cols []LegacyField, rows int32) ([][]any, error) {
	if rows < 0 {
		return nil, fmt.Errorf("proto: negative show row count %d", rows)
	}
	var total int
	for _, c := range cols {
		width := max(1, legacyTypeBytes(c.Type))
		if c.Type == LegacyTypeBinary || c.Type == LegacyTypeNChar {
			width = 2
		}
		if int(c.Bytes) < width {
			return nil, fmt.Errorf("proto: show column %q has invalid width %d", c.Name, c.Bytes)
		}
		total += int(c.Bytes)
	}
	if rows > 0 && (total == 0 || int64(total)*int64(rows) > int64(len(data))) {
		return nil, fmt.Errorf("proto: show block needs %d bytes, have %d", int64(total)*int64(rows), len(data))
	}
	out := make([][]any, rows)
	for i := range out {
		out[i] = make([]any, len(cols))
	}
	var off int
	for ci, c := range cols {
		stride := c.Bytes
		for ri := int32(0); ri < rows; ri++ {
			p := data[off+int(stride)*int(ri):]
			switch c.Type {
			case LegacyTypeBool:
				out[ri][ci] = p[0] != 0
			case LegacyTypeTinyInt:
				out[ri][ci] = int64(int8(p[0]))
			case LegacyTypeUTinyInt:
				out[ri][ci] = int64(p[0])
			case LegacyTypeSmallInt:
				out[ri][ci] = int64(int16(binary.LittleEndian.Uint16(p)))
			case LegacyTypeUSmallInt:
				out[ri][ci] = int64(binary.LittleEndian.Uint16(p))
			case LegacyTypeInt:
				out[ri][ci] = int64(int32(binary.LittleEndian.Uint32(p)))
			case LegacyTypeFloat:
				out[ri][ci] = float64(math.Float32frombits(binary.LittleEndian.Uint32(p)))
			case LegacyTypeBigInt, LegacyTypeTime:
				out[ri][ci] = int64(binary.LittleEndian.Uint64(p))
			case LegacyTypeDouble:
				out[ri][ci] = math.Float64frombits(binary.LittleEndian.Uint64(p))
			case LegacyTypeBinary:
				n := int(binary.LittleEndian.Uint16(p))
				if n > int(stride)-2 || n < 0 {
					return nil, fmt.Errorf("proto: show varstr len %d exceeds column width %d", n, stride)
				}
				out[ri][ci] = string(p[2 : 2+n])
			case LegacyTypeNChar:
				n := int(binary.LittleEndian.Uint16(p))
				if n > int(stride)-2 || n < 0 {
					return nil, fmt.Errorf("proto: show varstr len %d exceeds column width %d", n, stride)
				}
				// 2.x nchar payloads are UCS-4 little-endian code points.
				out[ri][ci] = decodeLegacyUCS4(p[2 : 2+n])
			default:
				// Unknown or zero-length column: pass the raw bytes through.
				out[ri][ci] = append([]byte(nil), p[:stride]...)
			}
		}
		off += int(stride) * int(rows)
	}
	return out, nil
}

// Legacy 2.x data types continuing the taos.h numbering (see LegacyTypeBool).
const (
	LegacyTypeUTinyInt  uint8 = 11
	LegacyTypeUSmallInt uint8 = 12
	LegacyTypeUInt      uint8 = 13
	LegacyTypeUBigInt   uint8 = 14
)

// decodeLegacyUCS4 converts a 2.x nchar payload (UCS-4 little-endian code
// points) to a UTF-8 string.
func decodeLegacyUCS4(b []byte) string {
	runes := make([]rune, 0, len(b)/4)
	for i := 0; i+4 <= len(b); i += 4 {
		v := binary.LittleEndian.Uint32(b[i:])
		if v == 0 {
			break
		}
		runes = append(runes, rune(v))
	}
	return string(runes)
}
