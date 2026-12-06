package proto

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestLegacyMemRowWireLayout(t *testing.T) {
	// Reference rows captured from a C taos client CM_SUBMIT payload
	// (schema: ts timestamp, v int, s binary(16)).
	cols := []LegacyField{
		{Name: "ts", Type: LegacyTypeTime, Bytes: 8},
		{Name: "v", Type: LegacyTypeInt, Bytes: 4},
		{Name: "s", Type: LegacyTypeBinary, Bytes: 16},
	}
	r, err := EncodeLegacyMemRow(cols, 0, 0x1a248a67fe8, []any{nil, "b{}"})
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{
		0x00, 0x19, 0x00, 0x00, 0x00,
		0xe8, 0x7f, 0xa6, 0x48, 0xa2, 0x01, 0x00, 0x00, // TKEY
		0x00, 0x00, 0x00, 0x80, // int null
		0x14, 0x00, 0x00, 0x00, // varstr tuple position (int32)
		0x03, 0x00, 'b', '{', '}',
	}
	if !bytes.Equal(r, want) {
		t.Fatalf("memrow bytes\n got %x\nwant %x", r, want)
	}
	if n := binary.LittleEndian.Uint16(r[1:]); int(n) != len(r)-1 {
		t.Fatalf("row len field %d, dataRow is %d", n, len(r)-1)
	}
}

func TestLegacyMemRowBinaryNullIsEmpty(t *testing.T) {
	cols := []LegacyField{
		{Name: "ts", Type: LegacyTypeTime, Bytes: 8},
		{Name: "s", Type: LegacyTypeBinary, Bytes: 8},
	}
	r, err := EncodeLegacyMemRow(cols, 3, 1000, []any{nil})
	if err != nil {
		t.Fatal(err)
	}
	if r[0] != 0 {
		t.Fatalf("memrow type byte = %d, want SMEM_ROW_DATA", r[0])
	}
	if v := binary.LittleEndian.Uint32(r[1+4+8:]); v != 4+12 {
		t.Fatalf("var offset = %d, want %d", v, 4+12)
	}
	if n := binary.LittleEndian.Uint16(r[1+4+8+4:]); n != 0 {
		t.Fatalf("null binary length = %d, want 0", n)
	}
	if v := binary.LittleEndian.Uint16(r[3:]); v != 3 {
		t.Fatalf("sversion field = %d, want 3", v)
	}
}

func TestLegacySubmitEnvelope(t *testing.T) {
	cols := []LegacyField{
		{Name: "ts", Type: LegacyTypeTime, Bytes: 8},
		{Name: "v", Type: LegacyTypeSmallInt, Bytes: 2},
	}
	row, err := EncodeLegacyMemRow(cols, 0, 1796528867328, []any{int64(7)})
	if err != nil {
		t.Fatal(err)
	}
	blk := EncodeLegacySubmitBlk(0x1122334455667788, 9, 0, [][]byte{row})
	if len(blk) != legacySubmitBlkHdrLen+len(row) {
		t.Fatalf("blk len %d", len(blk))
	}
	if uid := binary.BigEndian.Uint64(blk); uid != 0x1122334455667788 {
		t.Fatalf("uid BE = %x", uid)
	}
	if tid := int32(binary.BigEndian.Uint32(blk[8:])); tid != 9 {
		t.Fatalf("tid BE = %d", tid)
	}
	if dl := int32(binary.BigEndian.Uint32(blk[20:])); dl != int32(len(row)) {
		t.Fatalf("dataLen BE = %d, want %d", dl, len(row))
	}
	if nr := binary.BigEndian.Uint16(blk[28:]); nr != 1 {
		t.Fatalf("numOfRows BE = %d", nr)
	}
	if sc := int32(binary.BigEndian.Uint32(blk[24:])); sc != 0 {
		t.Fatalf("schemaLen = %d, want 0 for raw payload", sc)
	}

	body := EncodeLegacySubmit(42, [][]byte{blk})
	if n := int32(binary.BigEndian.Uint32(body)); n != 1 {
		t.Fatalf("SMsgDesc numOfVnodes = %d", n)
	}
	cont := body[legacySubmitDescLen:]
	if cl := int32(binary.BigEndian.Uint32(cont)); cl != int32(len(cont)) {
		t.Fatalf("contLen = %d, actual %d", cl, len(cont))
	}
	if vg := int32(binary.BigEndian.Uint32(cont[4:])); vg != 42 {
		t.Fatalf("vgId = %d", vg)
	}
	if ln := int32(binary.BigEndian.Uint32(cont[9:])); ln != int32(len(cont)) {
		t.Fatalf("length = %d (mirrors contLen)", ln)
	}
	if nb := int32(binary.BigEndian.Uint32(cont[13:])); nb != 1 {
		t.Fatalf("numOfBlocks = %d", nb)
	}
	if !bytes.Equal(cont[legacySubmitMsgHdrLen:], blk) {
		t.Fatal("blk not embedded verbatim")
	}
}

func TestLegacySubmitRspDecode(t *testing.T) {
	b := make([]byte, 21)
	binary.BigEndian.PutUint32(b[1:], 0x80000500)
	binary.BigEndian.PutUint32(b[5:], 10)
	binary.BigEndian.PutUint32(b[9:], 8)
	binary.BigEndian.PutUint32(b[13:], 2)
	binary.BigEndian.PutUint32(b[17:], 1)
	rsp, err := DecodeLegacySubmitRsp(b)
	if err != nil {
		t.Fatal(err)
	}
	if want := int32(-2147482368); rsp.Code != want || rsp.NumOfRows != 10 || rsp.AffectedRows != 8 || rsp.FailedRows != 2 || rsp.NumOfTables != 1 {
		t.Fatalf("rsp = %+v", rsp)
	}
}

func TestLegacyKVRowWireLayout(t *testing.T) {
	tags := []LegacyField{
		{Name: "location", Type: LegacyTypeBinary, Bytes: 64, ColId: 4},
		{Name: "group_id", Type: LegacyTypeInt, Bytes: 4, ColId: 5},
	}
	row, err := EncodeLegacyKVRow(tags, []any{"CA", int64(42)})
	if err != nil {
		t.Fatal(err)
	}
	// [len u16][ncols i16] + 2*SColIdx{colId,offset} + varstr("CA": 2+2) + i32
	if len(row) != 4+8+4+4 {
		t.Fatalf("len = %d", len(row))
	}
	if n := binary.LittleEndian.Uint16(row); int(n) != len(row) {
		t.Fatalf("len field = %d", n)
	}
	if nc := int16(binary.LittleEndian.Uint16(row[2:])); nc != 2 {
		t.Fatalf("ncols = %d", nc)
	}
	if cid := int16(binary.LittleEndian.Uint16(row[4:])); cid != 4 {
		t.Fatalf("first colId = %d", cid)
	}
	if off := binary.LittleEndian.Uint16(row[6:]); off != 0 {
		t.Fatalf("first offset = %d", off)
	}
	if off := binary.LittleEndian.Uint16(row[10:]); off != 4 {
		t.Fatalf("second offset = %d", off)
	}
	if v := binary.LittleEndian.Uint32(row[4+8+4+2:]); v != 42 {
		t.Fatalf("group_id = %d", v)
	}
}

func TestLegacyTableMetaReq(t *testing.T) {
	b, err := EncodeLegacyTableMetaReq("0.demo.meters", true, []byte{9, 9})
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != legacyTableInfoMsgLen+2 {
		t.Fatalf("len = %d", len(b))
	}
	if got := string(bytes.TrimRight(b[1:1+legacyDBLen], "\x00")); got != "0.demo.meters" {
		t.Fatalf("fname = %q", got)
	}
	if cf := binary.BigEndian.Uint16(b[1+legacyDBLen:]); cf != 1 {
		t.Fatalf("createFlag = %d", cf)
	}
	if b[legacyTableInfoMsgLen] != 9 {
		t.Fatal("tag data not appended")
	}
}
