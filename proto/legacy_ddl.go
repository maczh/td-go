package proto

import (
	"encoding/binary"
	"fmt"
)

// TDengine 2.6.0.12 mnode DDL messages, from taosmsg.h ver-2.6.0.12 (packed
// region). Wire names are full names: db is "acctId.dbName" (44 bytes,
// legacyAcctLen+33) and a table is "acctId.dbName.tableName" (237 bytes,
// legacyDBLen), matching tNameExtractFullName.
const (
	legacyDBFQNameLen    = 44  // TSDB_ACCT_ID_LEN(11) + TSDB_DB_NAME_LEN(33)
	legacyColNameLen     = 65  // TSDB_COL_NAME_LEN
	legacySchemaLen      = 70  // sizeof(SSchema): type(1) name(65) colId(2) bytes(2)
	legacyCreateDBLen    = 105 // sizeof(SCreateDbMsg)
	legacyDropDBLen      = 239 // sizeof(SDropDbMsg)
	legacyCreateTbHdrLen = 9   // sizeof(SCMCreateTableMsg): extend(1) numOfTables(4) contLen(4)
	legacyCreateTbMsgLen = 266 // fixed sizeof(SCreateTableMsg) before schema+sql
	legacyDropTbLen      = 240 // sizeof(SCMDropTableMsg)
)

// LegacyField is one SSchema entry of a 2.x table or super table schema.
// Tags follow columns, as in tscBuildCreateTableMsg. ColId is only known from
// server responses (create requests leave it 0 like the C client).
type LegacyField struct {
	Name  string
	Type  uint8
	Bytes int16
	ColId int16
}

// LegacyCreateDBReq is SCreateDbMsg. Zero numeric options are sent as -1 so
// mnodeSetDefaultDbCfg applies the server's own defaults, exactly like an
// omitted option in the C client.
type LegacyCreateDBReq struct {
	DB           string // full name "acctId.dbName"
	IgnoreExists bool
	Precision    int8 // 0 milli, 1 micro, 2 nano; negative means server default
	Quorum       int
	Days         int
	Keep0        int
	Keep1        int
	Keep2        int
	MinRows      int
	MaxRows      int
	Fsync        int
	CommitTimeMs int
	CacheBlockMB int
	TotalBlocks  int
	Replica      int
	Update       int
	CacheLastRow int
	Compression  int
	WALLevel     int
}

// legacyPutI32 writes v in network order (the C builder htonl()s every int32).
func legacyPutI32(b []byte, v int) {
	binary.BigEndian.PutUint32(b, uint32(int32(v)))
}

// legacyI32 maps an unset (0) option to the server-default sentinel -1.
func legacyI32(v int) int {
	if v == 0 {
		return -1
	}
	return v
}

func legacyI8(v int) int8 {
	if v == 0 {
		return -1
	}
	return int8(v)
}

// EncodeLegacyCreateDB serializes SCreateDbMsg. Field order and byte order
// follow setCreateDBOption/setKeepOption in tscSQLParser.c: all int32 fields
// are htonl'ed, partitions htons'ed, maxTables is fixed to -1 in 2.6, and keep
// fields default to -1.
func EncodeLegacyCreateDB(r LegacyCreateDBReq) ([]byte, error) {
	if len(r.DB) == 0 || len(r.DB) >= legacyDBFQNameLen {
		return nil, fmt.Errorf("proto: legacy create db name %q must be 1..%d bytes", r.DB, legacyDBFQNameLen-1)
	}
	b := make([]byte, legacyCreateDBLen)
	copy(b[1:1+legacyDBFQNameLen], r.DB)
	legacyPutI32(b[45:], legacyI32(r.CacheBlockMB)) // cacheBlockSize (MB)
	legacyPutI32(b[49:], legacyI32(r.TotalBlocks))  // totalBlocks
	legacyPutI32(b[53:], -1)                        // maxTables: server default
	legacyPutI32(b[57:], legacyI32(r.Days))         // daysPerFile
	legacyPutI32(b[61:], legacyI32(r.Keep0))        // daysToKeep0
	legacyPutI32(b[65:], legacyI32(r.Keep1))        // daysToKeep1
	legacyPutI32(b[69:], legacyI32(r.Keep2))        // daysToKeep2
	legacyPutI32(b[73:], legacyI32(r.MinRows))      // minRowsPerFileBlock
	legacyPutI32(b[77:], legacyI32(r.MaxRows))      // maxRowsPerFileBlock
	legacyPutI32(b[81:], legacyI32(r.CommitTimeMs)) // commitTime
	legacyPutI32(b[85:], legacyI32(r.Fsync))        // fsyncPeriod
	if r.Precision < 0 {
		b[89] = 0xff // int8 -1: server default precision
	} else {
		b[89] = uint8(r.Precision)
	}
	b[90] = byte(legacyI8(r.Compression))
	b[91] = byte(legacyI8(r.WALLevel))
	b[92] = byte(legacyI8(r.Replica))
	b[93] = byte(legacyI8(r.Quorum))
	if r.IgnoreExists {
		b[94] = 1
	}
	b[95] = byte(legacyI8(r.Update))
	b[96] = byte(legacyI8(r.CacheLastRow))
	b[97] = 0                                      // dbType TSDB_DB_TYPE_DEFAULT
	binary.BigEndian.PutUint16(b[98:], ^uint16(0)) // partitions unset (-1)
	// b[100:105] reserve stays zero
	return b, nil
}

// EncodeLegacyDropDB serializes SDropDbMsg (also the CM_USE_DB layout).
func EncodeLegacyDropDB(db string, ignoreNotExists bool) ([]byte, error) {
	if len(db) == 0 || len(db) >= legacyDBLen {
		return nil, fmt.Errorf("proto: legacy drop db name %q must be 1..%d bytes", db, legacyDBLen-1)
	}
	b := make([]byte, legacyDropDBLen)
	copy(b[1:], db)
	if ignoreNotExists {
		b[1+legacyDBLen] = 1
	}
	return b, nil
}

// LegacyUseDB is the CM_USE_DB (69) body: SDropDbMsg without the flag.
func LegacyUseDB(db string) []byte {
	b := make([]byte, legacyDropDBLen)
	copy(b[1:], db)
	return b
}

// EncodeLegacyCreateTable serializes SCMCreateTableMsg carrying one
// SCreateTableMsg with its schema and optional SQL text, as
// tscBuildCreateTableMsg does for a plain table or a super table (tags follow
// columns in the schema array; numOfTags counts only the trailing entries).
func EncodeLegacyCreateTable(table string, cols, tags []LegacyField, ignoreExists bool, sql string) ([]byte, error) {
	if len(table) == 0 || len(table) >= legacyDBLen {
		return nil, fmt.Errorf("proto: legacy create table name %q must be 1..%d bytes", table, legacyDBLen-1)
	}
	nCols, nTags := len(cols), len(tags)
	if nCols == 0 {
		return nil, fmt.Errorf("proto: legacy create table %s has no columns", table)
	}
	if nCols+nTags > 1024 {
		return nil, fmt.Errorf("proto: legacy create table %s has %d fields, exceeds 1024", table, nCols+nTags)
	}
	schema := append(append([]LegacyField{}, cols...), tags...)
	if len(sql) > 0 && len(sql)+1 > 65535 {
		return nil, fmt.Errorf("proto: legacy create table sql is %d bytes, exceeds 65535", len(sql))
	}
	msgLen := legacyCreateTbMsgLen + len(schema)*legacySchemaLen + len(sql) + 1
	b := make([]byte, legacyCreateTbHdrLen+msgLen)
	binary.BigEndian.PutUint32(b[1:], 1) // numOfTables
	binary.BigEndian.PutUint32(b[5:], uint32(int32(len(b))))

	p := b[legacyCreateTbHdrLen:]
	binary.BigEndian.PutUint32(p[1:], uint32(int32(msgLen)))
	copy(p[5:], table)
	if ignoreExists {
		p[5+legacyDBLen] = 1
	}
	// p[6+legacyDBLen] getMeta = 0
	binary.BigEndian.PutUint16(p[7+legacyDBLen:], uint16(int16(nTags)))
	binary.BigEndian.PutUint16(p[9+legacyDBLen:], uint16(int16(nCols)))
	binary.BigEndian.PutUint16(p[11+legacyDBLen:], uint16(int16(len(sql)+1)))
	// p[13+legacyDBLen : 29+legacyDBLen] reserved (16) stays zero.
	sp := p[legacyCreateTbMsgLen:]
	for _, f := range schema {
		if len(f.Name) == 0 || len(f.Name) >= legacyColNameLen {
			return nil, fmt.Errorf("proto: legacy schema column name %q invalid", f.Name)
		}
		if !legacyValidTypeSize(f.Type, f.Bytes) {
			return nil, fmt.Errorf("proto: legacy schema column %s: bad type %d size %d", f.Name, f.Type, f.Bytes)
		}
		sp[0] = f.Type
		copy(sp[1:], f.Name)
		// colId stays zero, as in the C builder (calloc'ed payload).
		binary.BigEndian.PutUint16(sp[68:], uint16(f.Bytes))
		sp = sp[legacySchemaLen:]
	}
	copy(sp, sql)
	// sp[len(sql)] stays the NUL terminator the C client appends.
	return b, nil
}

// Legacy 2.6 TAOS_FIELD type ids (taos.h ver-2.6.0.12; JSON is the last type).
const (
	LegacyTypeBool     uint8 = 1
	LegacyTypeTinyInt  uint8 = 2
	LegacyTypeSmallInt uint8 = 3
	LegacyTypeInt      uint8 = 4
	LegacyTypeBigInt   uint8 = 5
	LegacyTypeFloat    uint8 = 6
	LegacyTypeDouble   uint8 = 7
	LegacyTypeBinary   uint8 = 8
	LegacyTypeTime     uint8 = 9
	LegacyTypeNChar    uint8 = 10
	LegacyTypeJSON     uint8 = 15
)

func legacyValidTypeSize(t uint8, bytes int16) bool {
	if t < LegacyTypeBool || t > LegacyTypeJSON || bytes <= 0 {
		return false
	}
	return true
}

// EncodeLegacyDropTable serializes SCMDropTableMsg.
func EncodeLegacyDropTable(table string, isSuper, ignoreNotExists bool) ([]byte, error) {
	if len(table) == 0 || len(table) >= legacyDBLen {
		return nil, fmt.Errorf("proto: legacy drop table name %q must be 1..%d bytes", table, legacyDBLen-1)
	}
	b := make([]byte, legacyDropTbLen)
	copy(b[1:], table)
	if isSuper {
		b[1+legacyDBLen] = 1
	}
	if ignoreNotExists {
		b[2+legacyDBLen] = 1
	}
	return b, nil
}

// SAlterTableMsg.type values, the TSDB_ALTER_TABLE_* defines in taosmsg.h at
// ver-2.6.0.12.
const (
	LegacyAlterAddTag       uint16 = 1
	LegacyAlterDropTag      uint16 = 2
	LegacyAlterChangeTag    uint16 = 3
	LegacyAlterUpdateTag    uint16 = 4
	LegacyAlterAddColumn    uint16 = 5
	LegacyAlterDropColumn   uint16 = 6
	LegacyAlterChangeCol    uint16 = 7
	LegacyAlterModifyTagCol uint16 = 8
)

// EncodeLegacyAlterTable serializes SAlterTableMsg. The schema array carries
// only the affected fields; for add/modify tag operations the serialized
// STagData blobs (see EncodeLegacyTagData) follow the schema and tagValLen
// covers that trailing region.
func EncodeLegacyAlterTable(table, db string, op uint16, fields []LegacyField, tagVals []byte) ([]byte, error) {
	if len(table) == 0 || len(table) >= legacyDBLen {
		return nil, fmt.Errorf("proto: legacy alter table name %q must be 1..%d bytes", table, legacyDBLen-1)
	}
	if len(db) == 0 || len(db) >= legacyDBFQNameLen {
		return nil, fmt.Errorf("proto: legacy alter db name %q must be 1..%d bytes", db, legacyDBFQNameLen-1)
	}
	hdr := 1 + legacyDBLen + legacyDBFQNameLen + 2 + 2 + 4
	b := make([]byte, hdr+len(fields)*legacySchemaLen+len(tagVals))
	copy(b[1:], table)
	copy(b[1+legacyDBLen:], db)
	binary.BigEndian.PutUint16(b[1+legacyDBLen+legacyDBFQNameLen:], op)
	binary.BigEndian.PutUint16(b[3+legacyDBLen+legacyDBFQNameLen:], uint16(int16(len(fields))))
	binary.BigEndian.PutUint32(b[5+legacyDBLen+legacyDBFQNameLen:], uint32(int32(len(tagVals))))
	sp := b[hdr:]
	for _, f := range fields {
		if len(f.Name) == 0 || len(f.Name) >= legacyColNameLen {
			return nil, fmt.Errorf("proto: legacy schema column name %q invalid", f.Name)
		}
		sp[0] = f.Type
		copy(sp[1:], f.Name)
		binary.BigEndian.PutUint16(sp[68:], uint16(f.Bytes))
		sp = sp[legacySchemaLen:]
	}
	copy(sp, tagVals)
	return b, nil
}

// EncodeLegacyTagData serializes the STagData framing used by create-child
// table (serializeTagData in tscUtil.c): name length, name, data length, data,
// all int32 in network order.
func EncodeLegacyTagData(fullTableName string, vals []byte) []byte {
	b := make([]byte, 4+len(fullTableName)+4+len(vals))
	binary.BigEndian.PutUint32(b, uint32(int32(len(fullTableName))))
	off := 4
	off += copy(b[off:], fullTableName)
	binary.BigEndian.PutUint32(b[off:], uint32(int32(len(vals))))
	copy(b[off+4:], vals)
	return b
}
