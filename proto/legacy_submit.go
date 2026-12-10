package proto

import (
	"encoding/binary"
	"fmt"
	"math"
)

// TDengine 2.6.0.12 CM_TABLE_META(81) / CM_SUBMIT(1) messages, from
// taosmsg.h and the client writers tscProcessTableMetaRsp,
// tscMergeTableDataBlocks and trimDataBlock (raw SMemRow payload).
const (
	legacyFQDNLen         = 128
	legacyMaxReplica      = 5
	legacyEpLen           = legacyFQDNLen + 2 // SEpAddrMsg: fqdn + port(u16)
	legacyVgroupMsgLen    = 1 + 4 + 1 + legacyMaxReplica*legacyEpLen
	legacyTableMetaFixed  = 1165 // STableMetaMsg through suid, before schema[]
	legacyTableInfoMsgLen = 1 + legacyDBLen + 2
	legacySubmitBlkHdrLen = 8 + 4 + 4 + 4 + 4 + 4 + 2
	legacySubmitMsgHdrLen = 4 + 4 + 1 + 4 + 4 // SMsgHead + extend + length + numOfBlocks
	legacySubmitDescLen   = 4                 // SMsgDesc: numOfVnodes
	legacyDataDataRowHdr  = 4                 // SDataRow: len(u16) + version(i16)
)

// table types of STableMetaMsg.tableType (taosdef.h, 2.6):
// TSDB_SUPER_TABLE=0, TSDB_CHILD_TABLE=1, TSDB_NORMAL_TABLE=2.
const (
	LegacyTableSuper  uint8 = 0
	LegacyTableChild  uint8 = 1
	LegacyTableNormal uint8 = 2
)

// LegacyEp is one vnode replica endpoint from SVgroupMsg.
type LegacyEp struct {
	FQDN string
	Port uint16
}

// LegacyTableMeta is the parsed STableMetaMsg: identity needed to address a
// vnode for CM_SUBMIT plus the column/tag schema for row encoding.
type LegacyTableMeta struct {
	TableFName string
	TableType  uint8
	Precision  uint8
	Update     uint8
	NumOfCols  int16
	NumOfTags  uint8
	SVersion   int16
	TVersion   int16
	Tid        int32
	Uid        uint64
	VGroupID   int32
	VGroupEps  []LegacyEp
	STableName string
	SUid       uint64
	Columns    []LegacyField
	Tags       []LegacyField
}

// EncodeLegacyTableMetaReq serializes STableInfoMsg. tagData is the
// serialized STagData for auto-create-child requests (see
// EncodeLegacyTagData); pass nil when autoCreate is false.
func EncodeLegacyTableMetaReq(table string, autoCreate bool, tagData []byte) ([]byte, error) {
	if len(table) == 0 || len(table) >= legacyDBLen {
		return nil, fmt.Errorf("proto: legacy table meta name %q must be 1..%d bytes", table, legacyDBLen-1)
	}
	b := make([]byte, legacyTableInfoMsgLen+len(tagData))
	copy(b[1:], table)
	if autoCreate {
		b[1+legacyDBLen] = 0
		b[2+legacyDBLen] = 1 // createFlag BE = 1
		copy(b[legacyTableInfoMsgLen:], tagData)
	}
	return b, nil
}

// DecodeLegacyTableMetaRsp parses STableMetaMsg (network order in the message,
// converted as in tableMetaMsgConvert).
func DecodeLegacyTableMetaRsp(b []byte) (LegacyTableMeta, error) {
	var m LegacyTableMeta
	if len(b) < legacyTableMetaFixed {
		return m, fmt.Errorf("proto: legacy table meta has %d bytes, want %d", len(b), legacyTableMetaFixed)
	}
	m.TableFName = cutAtNUL(b[5 : 5+legacyDBLen]) // after extend(1) + contLen(4)
	m.NumOfTags = b[242]
	m.Precision = b[243]
	m.Update = b[244]
	m.TableType = b[245]
	m.NumOfCols = int16(binary.BigEndian.Uint16(b[246:]))
	m.SVersion = int16(binary.BigEndian.Uint16(b[248:]))
	m.TVersion = int16(binary.BigEndian.Uint16(b[250:]))
	m.Tid = int32(binary.BigEndian.Uint32(b[252:]))
	m.Uid = binary.BigEndian.Uint64(b[256:])
	// SVgroupMsg at 264: extend(1) vgId(4 BE) numOfEps(1) epAddr[5]
	vg := b[264:]
	m.VGroupID = int32(binary.BigEndian.Uint32(vg[1:]))
	numOfEps := int(vg[5])
	if numOfEps < 0 || numOfEps > legacyMaxReplica {
		return m, fmt.Errorf("proto: legacy table meta vgroup has %d eps", numOfEps)
	}
	for i := 0; i < numOfEps; i++ {
		ep := vg[6+i*legacyEpLen:]
		m.VGroupEps = append(m.VGroupEps, LegacyEp{FQDN: cutAtNUL(ep[:legacyFQDNLen]), Port: binary.BigEndian.Uint16(ep[legacyFQDNLen:])})
	}
	m.STableName = cutAtNUL(b[264+legacyVgroupMsgLen : 264+legacyVgroupMsgLen+legacyDBLen])
	m.SUid = binary.BigEndian.Uint64(b[264+legacyVgroupMsgLen+legacyDBLen:])
	if m.NumOfCols <= 0 || m.NumOfCols > 1024 || m.NumOfTags > 128 {
		return m, fmt.Errorf("proto: legacy table meta has %d columns, %d tags", m.NumOfCols, m.NumOfTags)
	}
	total := int(m.NumOfCols) + int(m.NumOfTags)
	if len(b) < legacyTableMetaFixed+total*legacySchemaLen {
		return m, fmt.Errorf("proto: legacy table meta truncated for %d schema entries", total)
	}
	sp := b[legacyTableMetaFixed:]
	for i := 0; i < total; i++ {
		f := LegacyField{Name: cutAtNUL(sp[1:66]), Type: sp[0], Bytes: int16(binary.BigEndian.Uint16(sp[68:])), ColId: int16(binary.BigEndian.Uint16(sp[66:]))}
		if i < int(m.NumOfCols) {
			m.Columns = append(m.Columns, f)
		} else {
			m.Tags = append(m.Tags, f)
		}
		sp = sp[legacySchemaLen:]
	}
	return m, nil
}

// legacyTKey encodes a timestamp into the SDataRow TKEY form (bit63 = value
// negative, bit62 = delete flag), clamped to the valid key range.
func legacyTKey(ts int64) uint64 {
	const (
		negFlag uint64 = 1 << 63
		filter  uint64 = ^(uint64(1)<<63 | uint64(1)<<62)
	)
	var k uint64
	if ts < 0 {
		k = uint64(-(ts + 1)) + 1 // |ts| without overflow on math.MinInt64
		k |= negFlag
	} else {
		k = uint64(ts)
	}
	return k&filter | (k & negFlag)
}

// EncodeLegacyMemRow serializes one raw SMemRow (type byte 0 + SDataRow) for
// the given column schema. cols[0] must be the timestamp column. Supported
// value types per LegacyField.Type: nil (column null), bool, int64, float64,
// string (binary), []byte (binary), time.Time-free int64 timestamps.
func EncodeLegacyMemRow(cols []LegacyField, sversion int16, ts int64, vals []any) ([]byte, error) {
	if len(cols) == 0 {
		return nil, fmt.Errorf("proto: legacy memrow needs at least the timestamp column")
	}
	if cols[0].Type != LegacyTypeTime {
		return nil, fmt.Errorf("proto: legacy memrow first column must be timestamp, got type %d", cols[0].Type)
	}
	if len(vals) != len(cols)-1 {
		return nil, fmt.Errorf("proto: legacy memrow has %d data columns, got %d values", len(cols)-1, len(vals))
	}
	flen := 0
	for _, c := range cols {
		flen += legacyTypeBytes(c.Type)
	}
	row := make([]byte, legacyDataDataRowHdr+flen)
	binary.LittleEndian.PutUint64(row[legacyDataDataRowHdr:], legacyTKey(ts))
	body := row
	off := legacyDataDataRowHdr + 8 // tuple position of cols[1]
	for i, c := range cols[1:] {
		v := vals[i]
		switch c.Type {
		case LegacyTypeBinary, LegacyTypeNChar:
			var data []byte
			if v != nil {
				var err error
				data, err = legacyVarBytes(c, v)
				if err != nil {
					return nil, err
				}
			}
			binary.LittleEndian.PutUint32(row[off:], uint32(len(body))) // dataRow-absolute varstr position
			varblk := make([]byte, 2+len(data))
			binary.LittleEndian.PutUint16(varblk, uint16(len(data)))
			copy(varblk[2:], data)
			body = append(body, varblk...)
		default:
			if err := legacyPutFixedLE(row[off:], c.Type, v); err != nil {
				return nil, fmt.Errorf("proto: legacy memrow column %q: %w", c.Name, err)
			}
		}
		off += legacyTypeBytes(c.Type)
	}
	binary.LittleEndian.PutUint16(row, uint16(len(body)))
	binary.LittleEndian.PutUint16(row[2:], uint16(sversion))
	head := append([]byte{0}, row...)
	return append(head, body[len(row):]...), nil
}

// legacyTypeBytes mirrors TYPE_BYTES[type] from ttypes.c: fixed columns store
// their width, binary/nchar store a 2-byte tuple offset in the fixed section.
func legacyTypeBytes(t uint8) int {
	switch t {
	case LegacyTypeBool, LegacyTypeTinyInt, LegacyTypeUTinyInt, LegacyTypeJSON:
		return 1
	case LegacyTypeSmallInt, LegacyTypeUSmallInt:
		return 2
	case LegacyTypeInt, LegacyTypeUInt, LegacyTypeFloat, LegacyTypeBinary, LegacyTypeNChar:
		// VarDataOffsetT is int32 (ttype.h), so var columns occupy a 4-byte
		// tuple offset.
		return 4
	case LegacyTypeBigInt, LegacyTypeUBigInt, LegacyTypeTime, LegacyTypeDouble:
		return 8
	}
	return 0
}

func legacyVarBytes(c LegacyField, v any) ([]byte, error) {
	switch s := v.(type) {
	case string:
		b := []byte(s)
		if c.Type == LegacyTypeNChar {
			b = legacyEncodeUCS4(s)
		}
		if len(b) > int(c.Bytes)-2 {
			return nil, fmt.Errorf("proto: legacy value %d bytes exceeds column %q width %d", len(b), c.Name, c.Bytes-2)
		}
		return b, nil
	case []byte:
		if len(s) > int(c.Bytes)-2 {
			return nil, fmt.Errorf("proto: legacy value %d bytes exceeds column %q width %d", len(s), c.Name, c.Bytes-2)
		}
		return s, nil
	default:
		return nil, fmt.Errorf("proto: legacy var column %q wants string or []byte, got %T", c.Name, v)
	}
}

func legacyPutFixedLE(p []byte, t uint8, v any) error {
	putI := func(bits int, u uint64) {
		switch bits {
		case 1:
			p[0] = byte(u)
		case 2:
			binary.LittleEndian.PutUint16(p, uint16(u))
		case 4:
			binary.LittleEndian.PutUint32(p, uint32(u))
		case 8:
			binary.LittleEndian.PutUint64(p, u)
		}
	}
	putF := func(bits int, f float64) {
		switch bits {
		case 4:
			binary.LittleEndian.PutUint32(p, math.Float32bits(float32(f)))
		case 8:
			binary.LittleEndian.PutUint64(p, math.Float64bits(f))
		}
	}
	if v == nil { // typed null markers from taosdef.h
		switch t {
		case LegacyTypeBool:
			p[0] = 0x02
		case LegacyTypeTinyInt:
			p[0] = 0x80
		case LegacyTypeUTinyInt:
			p[0] = 0xFF
		case LegacyTypeSmallInt:
			putI(2, 0x8000)
		case LegacyTypeUSmallInt:
			putI(2, 0xFFFF)
		case LegacyTypeInt:
			putI(4, 0x80000000)
		case LegacyTypeUInt:
			putI(4, 0xFFFFFFFF)
		case LegacyTypeBigInt, LegacyTypeTime:
			putI(8, 0x8000000000000000)
		case LegacyTypeUBigInt:
			putI(8, 0xFFFFFFFFFFFFFFFF)
		case LegacyTypeFloat:
			putI(4, 0x7FF00000)
		case LegacyTypeDouble:
			putI(8, 0x7FFFFF0000000000)
		default:
			return fmt.Errorf("proto: unsupported legacy null column type %d", t)
		}
		return nil
	}
	switch t {
	case LegacyTypeBool:
		b, ok := v.(bool)
		if !ok {
			return fmt.Errorf("want bool, got %T", v)
		}
		putI(1, uint64(boolByte(b)))
	case LegacyTypeTinyInt:
		n, ok := v.(int64)
		if !ok {
			return fmt.Errorf("want int64, got %T", v)
		}
		putI(1, uint64(int8(n)))
	case LegacyTypeUTinyInt:
		n, err := legacyUnsignedValue(v)
		if err != nil {
			return err
		}
		putI(1, n)
	case LegacyTypeSmallInt:
		n, ok := v.(int64)
		if !ok {
			return fmt.Errorf("want int64, got %T", v)
		}
		putI(2, uint64(int16(n)))
	case LegacyTypeUSmallInt:
		n, err := legacyUnsignedValue(v)
		if err != nil {
			return err
		}
		putI(2, n)
	case LegacyTypeInt:
		n, ok := v.(int64)
		if !ok {
			return fmt.Errorf("want int64, got %T", v)
		}
		putI(4, uint64(int32(n)))
	case LegacyTypeUInt:
		n, err := legacyUnsignedValue(v)
		if err != nil {
			return err
		}
		putI(4, n)
	case LegacyTypeBigInt, LegacyTypeTime:
		n, ok := v.(int64)
		if !ok {
			return fmt.Errorf("want int64, got %T", v)
		}
		putI(8, uint64(n))
	case LegacyTypeUBigInt:
		n, err := legacyUnsignedValue(v)
		if err != nil {
			return err
		}
		putI(8, n)
	case LegacyTypeFloat:
		f, ok := v.(float64)
		if !ok {
			return fmt.Errorf("want float64, got %T", v)
		}
		putF(4, f)
	case LegacyTypeDouble:
		f, ok := v.(float64)
		if !ok {
			return fmt.Errorf("want float64, got %T", v)
		}
		putF(8, f)
	default:
		return fmt.Errorf("proto: unsupported legacy column type %d", t)
	}
	return nil
}

func legacyUnsignedValue(v any) (uint64, error) {
	switch n := v.(type) {
	case uint64:
		return n, nil
	case int64: // Keep compatibility with callers that already pass signed values.
		return uint64(n), nil
	default:
		return 0, fmt.Errorf("want uint64 or int64, got %T", v)
	}
}

// legacyEncodeUCS4 renders a Go string as a 2.x nchar payload (UCS-4 little-
// endian code points, no terminator).
func legacyEncodeUCS4(s string) []byte {
	r := []rune(s)
	b := make([]byte, 4*len(r))
	for i, v := range r {
		binary.LittleEndian.PutUint32(b[i*4:], uint32(v))
	}
	return b
}

// EncodeLegacySubmitBlk wraps pre-encoded memrows into one SSubmitBlk.
func EncodeLegacySubmitBlk(uid uint64, tid int32, sversion int16, rows [][]byte) []byte {
	var dataLen int
	for _, r := range rows {
		dataLen += len(r)
	}
	b := make([]byte, legacySubmitBlkHdrLen+dataLen)
	binary.BigEndian.PutUint64(b[0:], uid)
	binary.BigEndian.PutUint32(b[8:], uint32(tid))
	// b[12:16] flag = 0 (data block)
	binary.BigEndian.PutUint32(b[16:], uint32(int32(sversion)))
	binary.BigEndian.PutUint32(b[20:], uint32(dataLen))
	// b[24:28] schemaLen = 0 (no attached schema)
	binary.BigEndian.PutUint16(b[28:], uint16(int16(len(rows))))
	p := b[legacySubmitBlkHdrLen:]
	for _, r := range rows {
		copy(p, r)
		p = p[len(r):]
	}
	return b
}

// EncodeLegacySubmit assembles SMsgDesc + SSubmitMsg for one vgroup, matching
// the payload tscBuildDelDataMsg/tscMergeTableDataBlocks hand to the rpc layer.
func EncodeLegacySubmit(vgID int32, blocks [][]byte) []byte {
	var blocksLen int
	for _, blk := range blocks {
		blocksLen += len(blk)
	}
	contLen := legacySubmitMsgHdrLen + blocksLen
	b := make([]byte, legacySubmitDescLen+contLen)
	binary.BigEndian.PutUint32(b[0:], 1) // SMsgDesc numOfVnodes (single-vgroup batch)
	p := b[legacySubmitDescLen:]
	binary.BigEndian.PutUint32(p[0:], uint32(contLen))
	binary.BigEndian.PutUint32(p[4:], uint32(vgID))
	// p[8] extend = 0
	binary.BigEndian.PutUint32(p[9:], uint32(contLen)) // length mirrors contLen
	binary.BigEndian.PutUint32(p[13:], uint32(len(blocks)))
	p = p[legacySubmitMsgHdrLen:]
	for _, blk := range blocks {
		copy(p, blk)
		p = p[len(blk):]
	}
	return b
}

// EncodeLegacyKVRow serializes an SKVRow over the given tag schema (tdAddColToKVRow
// + tdGetKVRowFromBuilder): header (len, ncols) + SColIdx[colId,offset] +
// values, host order, values sorted by colId (schema order already is). This
// is the tag blob of an auto-create STagData (serializeTagData payload).
func EncodeLegacyKVRow(tags []LegacyField, vals []any) ([]byte, error) {
	if len(tags) != len(vals) {
		return nil, fmt.Errorf("proto: legacy kvrow has %d tags, got %d values", len(tags), len(vals))
	}
	values := make([]byte, 0, 64)
	idx := make([]byte, 4*len(tags))
	for i, t := range tags {
		v := vals[i]
		var enc []byte
		switch t.Type {
		case LegacyTypeBinary, LegacyTypeNChar:
			var data []byte
			if v != nil {
				var err error
				data, err = legacyVarBytes(t, v)
				if err != nil {
					return nil, err
				}
			}
			enc = make([]byte, 2+len(data))
			binary.LittleEndian.PutUint16(enc, uint16(len(data)))
			copy(enc[2:], data)
		default:
			enc = make([]byte, legacyTypeBytes(t.Type))
			if err := legacyPutFixedLE(enc, t.Type, v); err != nil {
				return nil, fmt.Errorf("proto: legacy kvrow tag %q: %w", t.Name, err)
			}
		}
		binary.LittleEndian.PutUint16(idx[4*i:], uint16(t.ColId))
		binary.LittleEndian.PutUint16(idx[4*i+2:], uint16(len(values)))
		values = append(values, enc...)
	}
	row := make([]byte, 4+4*len(tags)+len(values))
	binary.LittleEndian.PutUint16(row, uint16(len(row)))
	binary.LittleEndian.PutUint16(row[2:], uint16(len(tags)))
	copy(row[4:], idx)
	copy(row[4+4*len(tags):], values)
	return row, nil
}

// LegacySubmitRsp is the parsed SShellSubmitRspMsg.
type LegacySubmitRsp struct {
	Code         int32
	NumOfRows    int32
	AffectedRows int32
	FailedRows   int32
	NumOfTables  int32
}

// DecodeLegacySubmitRsp parses the network-order response header.
func DecodeLegacySubmitRsp(b []byte) (LegacySubmitRsp, error) {
	if len(b) < 1+20 {
		return LegacySubmitRsp{}, fmt.Errorf("proto: legacy submit response has %d bytes, want 21", len(b))
	}
	return LegacySubmitRsp{
		Code:         int32(binary.BigEndian.Uint32(b[1:])),
		NumOfRows:    int32(binary.BigEndian.Uint32(b[5:])),
		AffectedRows: int32(binary.BigEndian.Uint32(b[9:])),
		FailedRows:   int32(binary.BigEndian.Uint32(b[13:])),
		NumOfTables:  int32(binary.BigEndian.Uint32(b[17:])),
	}, nil
}

// EncodeLegacyDeleteBlk encodes the 2.6 control block for an inclusive time-range delete.
func EncodeLegacyDeleteBlk(uid uint64, tid int32, version int16, start, end int64, stable bool) []byte {
	var control [24]byte
	command := uint32(1) // CMD_DELETE_DATA
	if stable {
		command |= 0x10000 // FLAG_SUPER_TABLE
	}
	binary.BigEndian.PutUint32(control[:], command)
	binary.BigEndian.PutUint64(control[4:], uint64(start))
	binary.BigEndian.PutUint64(control[12:], uint64(end))
	b := EncodeLegacySubmitBlk(uid, tid, version, [][]byte{control[:]})
	b[12] = 1 // FLAG_BLK_CONTROL is assigned in host order by tscBuildDelDataMsg.
	return b
}
