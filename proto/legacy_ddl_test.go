package proto

import (
	"encoding/binary"
	"testing"
)

func TestLegacyCreateDBWireLayout(t *testing.T) {
	b, err := EncodeLegacyCreateDB(LegacyCreateDBReq{DB: "0.demo", IgnoreExists: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 105 {
		t.Fatalf("create db len=%d, want sizeof(SCreateDbMsg)=105", len(b))
	}
	if got := string(b[1:8]); got != "0.demo\x00" {
		t.Fatalf("db field=%q", got)
	}
	for i, off := range []int{45, 49, 53, 57, 61, 65, 69, 73, 77, 81, 85} {
		if v := int32(binary.BigEndian.Uint32(b[off:])); v != -1 {
			t.Fatalf("unset int32 option %d at %d = %d, want -1", i, off, v)
		}
	}
	// int8 sentinels: compression/walLevel/replications/quorum/update/cacheLastRow
	for _, off := range []int{90, 91, 92, 93, 95, 96} {
		if b[off] != 0xff {
			t.Fatalf("sentinel at %d = %d, want 0xff", off, b[off])
		}
	}
	if b[89] != 0 || b[94] != 1 || b[97] != 0 || binary.BigEndian.Uint16(b[98:]) != ^uint16(0) {
		t.Fatalf("flags wrong: precision=%d ignoreExist=%d dbType=%d partitions=%#x", b[89], b[94], b[97], binary.BigEndian.Uint16(b[98:]))
	}
}

func TestLegacyCreateDBExplicitOptions(t *testing.T) {
	b, err := EncodeLegacyCreateDB(LegacyCreateDBReq{DB: "0.demo", Days: 10, Keep0: 30, Keep1: 60, Keep2: 90, Precision: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got := int32(binary.BigEndian.Uint32(b[57:])); got != 10 {
		t.Fatalf("daysPerFile=%d", got)
	}
	for i, off := range []int{61, 65, 69} {
		if want := int32(30 * (i + 1)); int32(binary.BigEndian.Uint32(b[off:])) != want {
			t.Fatalf("keep %d=%d, want %d", i, int32(binary.BigEndian.Uint32(b[off:])), want)
		}
	}
	if b[89] != 1 {
		t.Fatalf("precision=%d, want 1 (micro)", b[89])
	}
}

func TestLegacyCreateTableWireLayout(t *testing.T) {
	cols := []LegacyField{{Name: "ts", Type: LegacyTypeTime, Bytes: 8}, {Name: "v", Type: LegacyTypeInt, Bytes: 4}}
	tags := []LegacyField{{Name: "loc", Type: LegacyTypeBinary, Bytes: 16}}
	sql := "create table t (ts timestamp, v int)"
	b, err := EncodeLegacyCreateTable("0.demo.t", cols, tags, true, sql)
	if err != nil {
		t.Fatal(err)
	}
	nSchema := 3
	msgLen := legacyCreateTbMsgLen + nSchema*legacySchemaLen + len(sql) + 1
	if len(b) != legacyCreateTbHdrLen+msgLen {
		t.Fatalf("len=%d, want %d", len(b), legacyCreateTbHdrLen+msgLen)
	}
	if binary.BigEndian.Uint32(b[1:]) != 1 || int32(binary.BigEndian.Uint32(b[5:])) != int32(len(b)) {
		t.Fatalf("SCMCreateTableMsg header wrong: numOfTables=%d contLen=%d", binary.BigEndian.Uint32(b[1:]), int32(binary.BigEndian.Uint32(b[5:])))
	}
	p := b[legacyCreateTbHdrLen:]
	if int32(binary.BigEndian.Uint32(p[1:])) != int32(msgLen) {
		t.Fatalf("inner len=%d, want %d", int32(binary.BigEndian.Uint32(p[1:])), msgLen)
	}
	if got := cutAtNUL(p[5 : 5+legacyDBLen]); got != "0.demo.t" {
		t.Fatalf("tableName=%q", got)
	}
	if p[242] != 1 || p[243] != 0 {
		t.Fatalf("igExists=%d getMeta=%d", p[242], p[243])
	}
	if binary.BigEndian.Uint16(p[244:]) != 1 || binary.BigEndian.Uint16(p[246:]) != 2 {
		t.Fatalf("numOfTags=%d numOfColumns=%d", binary.BigEndian.Uint16(p[244:]), binary.BigEndian.Uint16(p[246:]))
	}
	if int(binary.BigEndian.Uint16(p[248:])) != len(sql)+1 {
		t.Fatalf("sqlLen=%d", binary.BigEndian.Uint16(p[248:]))
	}
	sp := p[legacyCreateTbMsgLen:]
	for i, f := range append(append([]LegacyField{}, cols...), tags...) {
		o := sp[i*legacySchemaLen:]
		if o[0] != f.Type || cutAtNUL(o[1:66]) != f.Name || binary.BigEndian.Uint16(o[66:]) != 0 {
			t.Fatalf("schema %d wrong: type=%d name=%q colId=%d", i, o[0], cutAtNUL(o[1:66]), binary.BigEndian.Uint16(o[66:]))
		}
		if binary.BigEndian.Uint16(o[68:]) != uint16(f.Bytes) {
			t.Fatalf("schema %d bytes=%d, want %d", i, binary.BigEndian.Uint16(o[68:]), f.Bytes)
		}
	}
	rest := sp[nSchema*legacySchemaLen:]
	if string(rest[:len(sql)]) != sql || rest[len(sql)] != 0 {
		t.Fatalf("sql tail=%q", rest)
	}
}

func TestLegacyDropDBTableWireLayout(t *testing.T) {
	b, err := EncodeLegacyDropDB("0.demo", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 239 || b[1] != '0' || b[1+legacyDBLen] != 1 {
		t.Fatalf("drop db layout wrong: len=%d first=%c flag=%d", len(b), b[1], b[1+legacyDBLen])
	}
	b, err = EncodeLegacyDropTable("0.demo.t", true, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 240 || b[1+legacyDBLen] != 1 || b[2+legacyDBLen] != 0 {
		t.Fatalf("drop table layout wrong: len=%d super=%d ig=%d", len(b), b[1+legacyDBLen], b[2+legacyDBLen])
	}
}

func TestLegacyShowMsgWireLayout(t *testing.T) {
	b, err := EncodeLegacyShow(LegacyShowTables, "0.demo", "%a%")
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != legacyShowMsgFixedLen+3 {
		t.Fatalf("len=%d", len(b))
	}
	if b[1] != LegacyShowTables || cutAtNUL(b[2:46]) != "0.demo" || binary.BigEndian.Uint16(b[46:]) != 3 {
		t.Fatalf("fields: type=%d db=%q payloadLen=%d", b[1], cutAtNUL(b[2:46]), binary.BigEndian.Uint16(b[46:]))
	}
	// sizeof(SShowMsg) must stay 48 or every offset shifts.
	if legacyShowMsgFixedLen != 1+1+44+2 {
		t.Fatal("show msg fixed length drifted")
	}
}

func TestLegacyDecodeShowRsp(t *testing.T) {
	cols := []LegacyField{{Name: "table_name", Type: LegacyTypeBinary, Bytes: 196}, {Name: "created_time", Type: LegacyTypeTime, Bytes: 8}}
	b := make([]byte, legacyShowRspMetaLen+legacyMetaMsgFixedLen+len(cols)*legacySchemaLen)
	binary.BigEndian.PutUint64(b[1:], 0x1122334455667788)
	m := b[legacyShowRspMetaLen:]
	m[242] = 0 // numOfTags
	m[243] = 0 // precision
	binary.BigEndian.PutUint16(m[246:], uint16(len(cols)))
	sp := m[legacyMetaMsgFixedLen:]
	for i, f := range cols {
		o := sp[i*legacySchemaLen:]
		o[0] = f.Type
		copy(o[1:], f.Name)
		binary.BigEndian.PutUint16(o[68:], uint16(f.Bytes))
	}
	rsp, err := DecodeLegacyShowRsp(b)
	if err != nil {
		t.Fatal(err)
	}
	if rsp.QHandle != 0x1122334455667788 || len(rsp.Columns) != 2 || rsp.Columns[0].Name != "table_name" || rsp.Columns[1].Bytes != 8 {
		t.Fatalf("decoded show rsp = %+v", rsp)
	}
}

func TestLegacyDecodeShowRows(t *testing.T) {
	// Mirror mnodeRetrieveShowTables column-major layout: name varstr column
	// then created_time int64 column.
	cols := []LegacyField{{Name: "table_name", Type: LegacyTypeBinary, Bytes: 12}, {Name: "created_time", Type: LegacyTypeTime, Bytes: 8}}
	rows := int32(2)
	data := make([]byte, (12+8)*rows)
	data[0] = 5
	copy(data[2:], "alpha")
	data[12] = 4
	copy(data[14:], "beta")
	o1 := int32(12) * rows
	binary.LittleEndian.PutUint64(data[o1:], 1000)
	binary.LittleEndian.PutUint64(data[o1+8:], 2000)
	got, err := DecodeLegacyShowRows(data, cols, rows)
	if err != nil {
		t.Fatal(err)
	}
	if got[0][0] != "alpha" || got[1][0] != "beta" || got[0][1].(int64) != 1000 || got[1][1].(int64) != 2000 {
		t.Fatalf("rows=%v", got)
	}
}

func TestLegacyAlterTableWireLayout(t *testing.T) {
	b, err := EncodeLegacyAlterTable("0.demo.meters", "0.demo", LegacyAlterAddTag, []LegacyField{{Name: "region", Type: LegacyTypeBinary, Bytes: 16}}, []byte{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 290+legacySchemaLen+3 {
		t.Fatalf("len=%d, want %d", len(b), 290+legacySchemaLen+3)
	}
	if binary.BigEndian.Uint16(b[282:]) != LegacyAlterAddTag || binary.BigEndian.Uint16(b[284:]) != 1 || int32(binary.BigEndian.Uint32(b[286:])) != 3 {
		t.Fatalf("header fields wrong: type=%d cols=%d tagLen=%d", binary.BigEndian.Uint16(b[282:]), binary.BigEndian.Uint16(b[284:]), int32(binary.BigEndian.Uint32(b[286:])))
	}
}
