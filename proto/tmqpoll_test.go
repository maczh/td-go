package proto

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"reflect"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

const goldTmqPoll336 = "0000005000000003440000001472656164696e67733a312e7374625f72656164" +
	"00010007000000921000000000000011100f0e0d0c0b0ae80300000000000011" +
	"63000000000000000000000000100000" // 80 bytes

const goldTmqPoll344 = "00000058000000034c0000001472656164696e67733a312e7374625f72656164" +
	"00010007000000921000000000000011100f0e0d0c0b0ae80300000000000011" +
	"630000000000000000000000001000000068e5cf8b010000" // 88 bytes

const goldTmqPollSnapshot = "0000006200000003560000001472656164696e67733a312e7374625f72656164" +
	"00010107000000921000000000000011100f0e0d0c0b0ae80300000000000012" +
	"d2040000000000000068e5cf8b01000008087769646765742d37000000000010" +
	"0000" // 98 bytes

const goldTmqPollReset = "00000048000000033c0000001472656164696e67733a312e7374625f72656164" +
	"00010007000000921000000000000011100f0e0d0c0b0ae803000000000000ff" +
	"0000000000100000" // 72 bytes

const goldTmqPollRaw = "0000005000000003440000001472656164696e67733a312e7374625f72656164" +
	"00010007000000921000000000000011100f0e0d0c0b0ae80300000000000011" +
	"63000000000000000008010101000000" // 80 bytes

const goldTmqDataEmpty = "00000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"0011630000000000000011650000000000000000000000f40100000000000000" // 64 bytes

const goldTmqData336 = "00000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"001163000000000000001165000000000000000100000001001801000200abab" +
	"abababababababababababababababababab03743100f401000000000000" // 94 bytes

const goldTmqDataShort = "00000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"0011630000000000000011650000000000000000000000" // 55 bytes

const goldTmqDataBlocks = "00000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"001163000000000000001165000000000000000200000001001801000200abab" +
	"abababababababababababababababababab037431001801000200ababababab" +
	"ababababababababababababababab03743200fa0000000000000001" // 124 bytes

const goldTmqDataSchema = "00000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"001163000000000000001165000000000000000100000001011801000200abab" +
	"abababababababababababababababababab0402090110020374730005001004" +
	"027600037431000000000000000000" // 111 bytes

const goldTmqDataSnap = "00000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"001207000000000000000168e5cf8b010000052a000000000000001207000000" +
	"000000000268e5cf8b010000052b000000000000000100000000011801000200" +
	"abababababababababababababababababababab040209011002037473000500" +
	"1004027600000000000000000001" // 142 bytes

const goldTmqDataErr = "00060600000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"0011630000000000000011650000000000000000000000" // 55 bytes

const goldTmqTaosx = "03000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"001163000000000000001165000000000000000100000001011801000200abab" +
	"abababababababababababababababababab0402090110020374730005001004" +
	"0276000374310001000000106372656174652d7461626c652d72657101" // 125 bytes

const goldTmqTaosxNoCreate = "03000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"00116300000000000000116500000000000000000000000000000000" // 60 bytes

const goldTmqRaw = "06000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"0011630000000000000011650000000000000002000000789c00000000000000" +
	"0000000000000000000000000000000000000000000000" // 87 bytes

// tmqBlock is a serialized SSDataBlock as a query result would carry one -- the poll answer does not
// interpret these bytes, it hands them to the same block parser (tmsg.c:23737).
var tmqBlock = append([]byte{0x01, 0x00, 0x02, 0x00}, bytes.Repeat([]byte{0xab}, 20)...)

// tmqCols is the two-column schema the fixture answers carry: TS and one BIGINT, as tEncodeSSchemaWrapper
// writes them with the widths the client's raw-block parser expects.
func tmqCols() []Schema {
	return []Schema{
		{Type: types.Timestamp, Flags: 1, Bytes: 8, CID: 1, Name: "ts"},
		{Type: types.BigInt, Flags: 0, Bytes: 8, CID: 2, Name: "v"},
	}
}

func tmqWrapper() *SchemaWrapper {
	return &SchemaWrapper{NCols: 2, Version: 1, Cols: tmqCols()}
}

// tmqPollReq is the poll the fixtures describe: one vgroup of one topic, read from a WAL version.
func tmqPollReq() *PollReq {
	return &PollReq{
		VgID:        3,
		SubKey:      SubKey("readings", "1.stb_read"),
		WithTbName:  true,
		Epoch:       7,
		ReqID:       4242,
		ConsumerID:  0x0A0B0C0D0E0F1011,
		Timeout:     1000,
		ReqOffset:   LogOffsetAt(99),
		MinPollRows: 4096,
	}
}

func TestEncodePollReq(t *testing.T) {
	snap := tmqPollReq()
	snap.UseSnapshot = true
	snap.ReqOffset = OffsetVal{Type: SnapshotData, Ver: TQOffsetEncVer, UID: 1234, TS: 1700000000000,
		PKType: types.VarChar, PK: []byte("widget-7")}

	reset := tmqPollReq()
	reset.ReqOffset = OffsetVal{Type: ResetLatest}

	raw := tmqPollReq()
	raw.EnableBatchMeta = true
	raw.RawData = true
	raw.SourceExcluded = ReqFromTaoX
	raw.MinPollRows = 1

	full := tmqPollReq()
	full.StartTs = 1700000000000

	for _, tc := range []struct {
		name string
		req  *PollReq
		tail bool
		want string
	}{
		{"3.3.6.0", tmqPollReq(), false, goldTmqPoll336},
		{"3.4", full, true, goldTmqPoll344},
		{"snapshot read", snap, false, goldTmqPollSnapshot},
		{"reset directive", reset, false, goldTmqPollReset},
		{"raw, batched, taox excluded", raw, false, goldTmqPollRaw},
	} {
		got, err := tc.req.Encode(tc.tail)
		if err != nil {
			t.Errorf("%s: Encode: %v", tc.name, err)
			continue
		}
		want := mustHex(t, tc.want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %d encoded bytes, want %d\ngot  %s\nwant %s",
				tc.name, len(got), len(want), hex.EncodeToString(got), hex.EncodeToString(want))
			continue
		}
		back, err := DecodePollReq(got, tc.tail)
		if err != nil {
			t.Errorf("%s: DecodePollReq: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(back, tc.req) {
			t.Errorf("%s: round trip lost a field\n got %+v\nwant %+v", tc.name, back, tc.req)
		}
	}
}

// TestPollReqHead pins the inner SMsgHead: contLen covers itself, in network order, and vgId is the only field
// a driver sets by hand (tmsg.c:20104-20116).
func TestPollReqHead(t *testing.T) {
	got, err := tmqPollReq().Encode(false)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if n := binary.BigEndian.Uint32(got); int(n) != len(got) {
		t.Errorf("contLen %d for %d bytes", n, len(got))
	}
	if vg := binary.BigEndian.Uint32(got[4:]); int32(vg) != 3 {
		t.Errorf("vgId %d, want 3", int32(vg))
	}

	short := append([]byte(nil), got...)
	binary.BigEndian.PutUint32(short, uint32(len(short)-1))
	if _, err := DecodePollReq(short, false); err == nil {
		t.Error("a contLen that under-reports the message was accepted")
	}
	if _, err := DecodePollReq(got[:6], false); err == nil {
		t.Error("a header cut in half was accepted")
	}
}

// TestDecodePollReqGeneration records what the tail flag does and does not protect. A 3.4 reader handed a 3.3
// request finds no bytes where startTs would be, so it decodes with the field at zero -- the value the C
// initializes it to (clientTmqConf.c:245-256) -- and re-encoding it then adds eight bytes the sender never
// wrote. Only the encoder needs to be told the generation.
func TestDecodePollReqGeneration(t *testing.T) {
	old := mustHex(t, goldTmqPoll336)
	got, err := DecodePollReq(old, true)
	if err != nil {
		t.Fatalf("DecodePollReq(3.3 bytes, tail=true): %v", err)
	}
	if got.StartTs != 0 {
		t.Errorf("startTs %d read out of a message that carries none", got.StartTs)
	}
	back, err := got.Encode(true)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(back) != len(old)+8 {
		t.Errorf("re-encoded as %d bytes from %d, want 8 more", len(back), len(old))
	}
	// The same value read as 3.3 writes back the frame it arrived as.
	again, err := DecodePollReq(old, false)
	if err != nil {
		t.Fatalf("DecodePollReq(3.3 bytes, tail=false): %v", err)
	}
	if back, err := again.Encode(false); err != nil || !reflect.DeepEqual(back, old) {
		t.Errorf("re-encode: %v, %d bytes", err, len(back))
	}
}

func TestEncodePollReqRefused(t *testing.T) {
	long := tmqPollReq()
	long.SubKey = strings.Repeat("g", tmqSubKeyLen)
	if _, err := long.Encode(true); err == nil || !strings.Contains(err.Error(), "subKey") {
		t.Errorf("a %d character subKey: %v", len(long.SubKey), err)
	}
	bad := tmqPollReq()
	bad.ReqOffset = OffsetVal{Type: OffsetType(6)}
	if _, err := bad.Encode(true); err == nil {
		t.Error("an offset with no encoding was written")
	}
}

// splitAnswer cuts a fixture at the SMqRspHead, which every TMQ answer wears in front of its body and none of
// the body decoders see (tqUtil.c:96-106).
func splitAnswer(t *testing.T, fixture string) (MqRspHead, []byte) {
	t.Helper()
	all := mustHex(t, fixture)
	if len(all) < MqRspHeadLen {
		t.Fatalf("%d bytes, the header alone is %d", len(all), MqRspHeadLen)
	}
	head, err := DecodeMqRspHead(all)
	if err != nil {
		t.Fatalf("DecodeMqRspHead: %v", err)
	}
	return head, all[MqRspHeadLen:]
}

// dataRspWithoutRest clears the borrowed tail so a decoded answer can be compared against a literal one; the
// tail's own length is asserted separately.
func dataRspWithoutRest(r *DataRsp) *DataRsp {
	c := *r
	c.rest = nil
	c.RawBody = nil
	return &c
}

func TestDecodeDataRsp(t *testing.T) {
	log99, log101 := LogOffsetAt(99), LogOffsetAt(101)
	blk := func(tb string) DataBlock { return DataBlock{Data: tmqBlock, TableName: tb} }
	schemaBlk := func(tb string) DataBlock {
		return DataBlock{Data: tmqBlock, TableName: tb, Schema: tmqWrapper()}
	}

	for _, tc := range []struct {
		name      string
		fixture   string
		typ       MqMsgType
		code      int32
		restLen   int
		want      DataRsp
		encodable bool
	}{
		{
			// A 3.4 answer with nothing to read: the offsets still advance, and the tail is advice rather
			// than data.
			name: "empty", fixture: goldTmqDataEmpty, typ: MqPollData, restLen: 9, encodable: true,
			want: DataRsp{ReqOffset: log99, RspOffset: log101, SleepTime: 500, HasTimeout: true},
		},
		{
			// 3.3.6.0 stops after the sleep time (tag tmsg.c:12127), so the timeout flag is absent rather
			// than false.
			name: "one block, 3.3", fixture: goldTmqData336, typ: MqPollData, restLen: 8, encodable: true,
			want: DataRsp{ReqOffset: log99, RspOffset: log101, BlockNum: 1, WithTbName: true,
				Blocks: []DataBlock{blk("t1")}, SleepTime: 500},
		},
		{
			// The shape no generation writes and the reader must survive: the body ends with the last block,
			// so both tail fields read as absent (tmsg.c:23835-23845).
			name: "no tail at all", fixture: goldTmqDataShort, typ: MqPollData, restLen: 0,
			want: DataRsp{ReqOffset: log99, RspOffset: log101},
		},
		{
			name: "two blocks", fixture: goldTmqDataBlocks, typ: MqPollData, restLen: 9, encodable: true,
			want: DataRsp{ReqOffset: log99, RspOffset: log101, BlockNum: 2, WithTbName: true,
				Blocks: []DataBlock{blk("t1"), blk("t2")}, SleepTime: 250, Timeout: true, HasTimeout: true},
		},
		{
			// WithSchema is what makes a metadata-carrying answer self-describing; the wrapper travels inside
			// the block entry, after the bytes and before the name.
			name: "schemas", fixture: goldTmqDataSchema, typ: MqPollData, restLen: 8, encodable: true,
			want: DataRsp{ReqOffset: log99, RspOffset: log101, BlockNum: 1, WithTbName: true, WithSchema: true,
				Blocks: []DataBlock{schemaBlk("t1")}},
		},
		{
			// A snapshot read advances by primary key, not by WAL version, on both sides of the answer.
			name: "snapshot offsets", fixture: goldTmqDataSnap, typ: MqPollData, restLen: 9, encodable: true,
			want: DataRsp{
				ReqOffset: OffsetVal{Type: SnapshotData, Ver: TQOffsetEncVer, UID: 7, TS: 1700000000001,
					PKType: types.BigInt, PKInt: 42},
				RspOffset: OffsetVal{Type: SnapshotData, Ver: TQOffsetEncVer, UID: 7, TS: 1700000000002,
					PKType: types.BigInt, PKInt: 43},
				BlockNum: 1, WithSchema: true, Blocks: []DataBlock{{Data: tmqBlock, Schema: tmqWrapper()}},
				Timeout: true, HasTimeout: true},
		},
		{
			// A poll that failed at the vnode arrives as a successful RPC carrying its error in the header.
			name: "vnode error", fixture: goldTmqDataErr, typ: MqPollData, code: 0x0606, restLen: 0,
			want: DataRsp{ReqOffset: log99, RspOffset: log101},
		},
	} {
		head, body := splitAnswer(t, tc.fixture)
		if head.Type != tc.typ {
			t.Errorf("%s: header type %s, want %s", tc.name, head.Type, tc.typ)
		}
		if head.Code != tc.code {
			t.Errorf("%s: header code %#x, want %#x", tc.name, head.Code, tc.code)
		}
		if head.Epoch != 7 || head.ConsumerID != 0x0A0B0C0D0E0F1011 {
			t.Errorf("%s: header %+v", tc.name, head)
		}
		got, err := DecodeDataRsp(body)
		if err != nil {
			t.Errorf("%s: DecodeDataRsp: %v", tc.name, err)
			continue
		}
		if len(got.rest) != tc.restLen {
			t.Errorf("%s: %d tail bytes, want %d", tc.name, len(got.rest), tc.restLen)
		}
		if !reflect.DeepEqual(dataRspWithoutRest(got), &tc.want) {
			t.Errorf("%s: decoded answer mismatch\n got %+v\nwant %+v", tc.name, got, &tc.want)
			continue
		}
		if !tc.encodable {
			continue
		}
		back, err := got.Encode()
		if err != nil {
			t.Errorf("%s: Encode: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(back, body) {
			t.Errorf("%s: re-encoded %d of the %d body bytes it arrived as\ngot  %s\nwant %s",
				tc.name, len(back), len(body), hex.EncodeToString(back), hex.EncodeToString(body))
		}
	}
}

func TestDecodeDataRspRefused(t *testing.T) {

	// A block count the payload cannot hold is refused before it becomes an allocation, which is the check
	// tDecodeMqDataRspCommon added for the same reason (tmsg.c:23736).
	e := wire.NewEncoder()
	LogOffsetAt(1).encode(e)
	LogOffsetAt(2).encode(e)
	e.I32(1 << 20)
	if _, err := DecodeDataRsp(e.Bytes()); err == nil || !strings.Contains(err.Error(), "blocks") {
		t.Errorf("an impossible block count: %v", err)
	}

	// A column count the bytes behind it cannot fill is corruption, not an empty schema.
	e = wire.NewEncoder()
	LogOffsetAt(1).encode(e)
	LogOffsetAt(2).encode(e)
	e.I32(1)
	e.I8(0)
	e.I8(1)
	e.Binary([]byte{1, 2, 3})
	e.I32v(40)
	e.I32v(1)
	if _, err := DecodeDataRsp(e.Bytes()); err == nil || !strings.Contains(err.Error(), "columns") {
		t.Errorf("an impossible column count: %v", err)
	}

	// The flags are read only inside a non-zero count, so a body that stops after the count is a well-formed
	// empty answer rather than a truncated one.
	e = wire.NewEncoder()
	LogOffsetAt(1).encode(e)
	LogOffsetAt(2).encode(e)
	e.I32(0)
	if got, err := DecodeDataRsp(e.Bytes()); err != nil {
		t.Errorf("an empty answer: %v", err)
	} else if got.WithSchema || got.WithTbName || len(got.Blocks) != 0 {
		t.Errorf("got %+v, want an answer with no blocks and no flags", got)
	}
}

func TestEncodeDataRspCountMismatch(t *testing.T) {
	rsp := &DataRsp{ReqOffset: LogOffsetAt(1), RspOffset: LogOffsetAt(2), BlockNum: 2}
	if _, err := rsp.Encode(); err == nil {
		t.Error("a declared block count of 2 over no blocks was written")
	}
	if _, err := rsp.EncodeTaosx(); err == nil {
		t.Error("the same lie written as a data-meta answer")
	}
	// WithSchema promises a wrapper per block, so a block without one is refused rather than encoded as a
	// schema the client would read out of the next block's bytes.
	rsp = &DataRsp{BlockNum: 1, WithSchema: true, Blocks: []DataBlock{{Data: tmqBlock}}}
	if _, err := rsp.Encode(); err == nil {
		t.Error("a schema flag over a block with no schema was written")
	}
}

func TestDecodeTaosxRsp(t *testing.T) {
	log99, log101 := LogOffsetAt(99), LogOffsetAt(101)

	head, body := splitAnswer(t, goldTmqTaosx)
	if head.Type != MqPollDataMeta {
		t.Errorf("header type %s, want %s", head.Type, MqPollDataMeta)
	}
	want := &DataRsp{
		ReqOffset: log99, RspOffset: log101, BlockNum: 1, WithTbName: true, WithSchema: true,
		Blocks:       []DataBlock{{Data: tmqBlock, TableName: "t1", Schema: tmqWrapper()}},
		CreateTables: [][]byte{[]byte("create-table-req")},
		Timeout:      true, HasTimeout: true,
	}
	got, err := DecodeTaosxRsp(body)
	if err != nil {
		t.Fatalf("DecodeTaosxRsp: %v", err)
	}
	if !reflect.DeepEqual(dataRspWithoutRest(got), want) {
		t.Fatalf("decoded answer mismatch\n got %+v\nwant %+v", got, want)
	}
	back, err := got.EncodeTaosx()
	if err != nil {
		t.Fatalf("EncodeTaosx: %v", err)
	}
	if !reflect.DeepEqual(back, body) {
		t.Errorf("re-encoded %d of the %d body bytes it arrived as\ngot  %s\nwant %s",
			len(back), len(body), hex.EncodeToString(back), hex.EncodeToString(body))
	}

	// An answer with no auto-create requests still carries the count and the timeout flag.
	_, body = splitAnswer(t, goldTmqTaosxNoCreate)
	got, err = DecodeTaosxRsp(body)
	if err != nil {
		t.Fatalf("DecodeTaosxRsp(empty): %v", err)
	}
	want = &DataRsp{ReqOffset: log99, RspOffset: log101, HasTimeout: true}
	if !reflect.DeepEqual(dataRspWithoutRest(got), want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if len(got.rest) != 5 {
		t.Errorf("%d tail bytes, want count plus timeout", len(got.rest))
	}
}

func TestDecodeTaosxRspRefused(t *testing.T) {
	// The create-table count is read with the same suspicion as every other count in this file.
	e := wire.NewEncoder()
	LogOffsetAt(1).encode(e)
	LogOffsetAt(2).encode(e)
	e.I32(0)
	e.I32(1 << 20)
	if _, err := DecodeTaosxRsp(e.Bytes()); err == nil || !strings.Contains(err.Error(), "create-table") {
		t.Errorf("an impossible request count: %v", err)
	}
}

func TestDecodeRawDataRsp(t *testing.T) {
	// A raw answer is three fields and then opaque bytes: tDecodeMqRawDataRsp (tmsg.c:23847) stops after the
	// count, and the client hands everything behind the header to the caller untouched
	// (clientTmq.c:1740-1745), which is what RawBody keeps.
	head, body := splitAnswer(t, goldTmqRaw)
	if head.Type != MqPollRawData {
		t.Fatalf("header type %s, want %s", head.Type, MqPollRawData)
	}
	got, err := DecodeRawDataRsp(body)
	if err != nil {
		t.Fatalf("DecodeRawDataRsp: %v", err)
	}
	want := &DataRsp{ReqOffset: LogOffsetAt(99), RspOffset: LogOffsetAt(101), BlockNum: 2}
	if !reflect.DeepEqual(dataRspWithoutRest(got), want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(got.RawBody, body) {
		t.Errorf("RawBody is %d bytes, want the whole %d-byte body", len(got.RawBody), len(body))
	}
	if len(got.Blocks) != 0 {
		t.Errorf("%d blocks walked out of a raw answer", len(got.Blocks))
	}
}
