package proto

import (
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// The TMQ goldens in this file and in tmqsub_test.go, tmqmeta_test.go and tmqpoll_test.go come from
// ./gen/golden_tmq.py, a transcription of the C consumer codecs -- tSerializeSCMSubscribeReq,
// tSerializeSMqAskEpReq, tEncodeSMqAskEpRsp, tSerializeSMqPollReq, tEncodeMqDataRsp and friends (tmsg.h:6274,
// tmsg.c:17202, tmsg.h:7880, tmsg.c:20075, tmsg.c:23708-23930) -- written without reading this package.
// Agreement means two transcriptions of the C agree rather than that one bug matches another. Refresh them
// with `make golden`.

const goldTmqOffsetLog = "116500000000000000" // 9 bytes

const goldTmqOffsetReset = "fdfeff" // 3 bytes

const goldTmqOffsetSnapVar = "1305000000000000000068e5cf8b0100000803616263" // 22 bytes

// encodeOffset writes one STqOffsetVal on its own, which is how the fixtures compare a value to the bytes
// rather than to a message that happens to carry it.
func encodeOffset(o OffsetVal) []byte {
	e := wire.NewEncoder()
	o.encode(e)
	return e.Bytes()
}

func TestOffsetValRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		off  OffsetVal
		want string
	}{
		{"log", LogOffsetAt(101), goldTmqOffsetLog},
		{"snapshot with a varchar key", OffsetVal{Type: SnapshotMeta, Ver: TQOffsetEncVer, UID: 5,
			TS: 1700000000000, PKType: types.VarChar, PK: []byte("abc")}, goldTmqOffsetSnapVar},
	} {
		got := encodeOffset(tc.off)
		want := mustHex(t, tc.want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: got %x, want %x", tc.name, got, want)
			continue
		}
		d := wire.NewDecoder(got)
		back := decodeOffsetVal(d)
		if err := d.Err(); err != nil {
			t.Errorf("%s: decode: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(back, tc.off) {
			t.Errorf("%s: round trip lost a field\n got %+v\nwant %+v", tc.name, back, tc.off)
		}
		if !d.IsEnd() {
			t.Errorf("%s: %d bytes left over", tc.name, d.Remaining())
		}
	}
}

// TestEncodeOffsetValResets pins the packing rule the fixtures cannot show one at a time: a negative type is
// written raw, so three of them back to back are three bytes (tmsg.c:23419).
func TestEncodeOffsetValResets(t *testing.T) {
	var got []byte
	for _, o := range []OffsetVal{{Type: ResetNone}, {Type: ResetEarliest}, {Type: ResetLatest}} {
		got = append(got, encodeOffset(o)...)
	}
	want := mustHex(t, goldTmqOffsetReset)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resets: got %x, want %x", got, want)
	}
	d := wire.NewDecoder(got)
	for _, want := range []OffsetType{ResetNone, ResetEarliest, ResetLatest} {
		o := decodeOffsetVal(d)
		if o.Type != want {
			t.Errorf("decoded %s, want %s", o.Type, want)
		}
		// A reset directive carries no position, and the high nibble stays clear rather than claiming a codec
		// version the value never packed.
		if o.Ver != 0 {
			t.Errorf("%s: version nibble %d, want 0", o.Type, o.Ver)
		}
	}
	if !d.IsEnd() {
		t.Errorf("%d bytes left after three resets", d.Remaining())
	}
}

// TestDecodeOffsetValVersion0 covers the branch the encoder never writes: a snapshot offset stored before
// TQ_OFFSET_VERSION (tmsg.c:23453), which ends after the timestamp. Reading a primary key through it would
// consume the next field as a type byte.
func TestDecodeOffsetValVersion0(t *testing.T) {
	body := []byte{byte(SnapshotData), 7, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8}
	d := wire.NewDecoder(body)
	o := decodeOffsetVal(d)
	if err := d.Err(); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := OffsetVal{Type: SnapshotData, Ver: 0, UID: 7, TS: 0x0807060504030201}
	if !reflect.DeepEqual(o, want) {
		t.Errorf("got %+v, want %+v", o, want)
	}
	if d.Remaining() != 0 {
		t.Errorf("%d bytes left, want the value to stop after the timestamp", d.Remaining())
	}
}

func TestOffsetType(t *testing.T) {
	for _, tc := range []struct {
		typ      OffsetType
		valid    bool
		snapshot bool
		str      string
	}{
		{ResetNone, true, false, "none"},
		{ResetLatest, true, false, "latest"},
		{LogOffset, true, false, "log"},
		{SnapshotData, true, true, "snapshot-data"},
		{SnapshotMeta, true, true, "snapshot-meta"},
		{OffsetType(0), false, false, "offset-type(0)"},
		{OffsetType(4), false, false, "offset-type(4)"},
	} {
		if got := tc.typ.Valid(); got != tc.valid {
			t.Errorf("%d: Valid() = %v, want %v", tc.typ, got, tc.valid)
		}
		if got := tc.typ.Snapshot(); got != tc.snapshot {
			t.Errorf("%d: Snapshot() = %v, want %v", tc.typ, got, tc.snapshot)
		}
		if got := tc.typ.String(); got != tc.str {
			t.Errorf("%d: String() = %q, want %q", tc.typ, got, tc.str)
		}
	}
}

// TestOffsetValCheck pins what the request encoders refuse before committing bytes: a type with no encoding,
// and nothing else. Every offset the C can name, this one can write.
func TestOffsetValCheck(t *testing.T) {
	if err := (OffsetVal{Type: OffsetType(9)}).check(); err == nil {
		t.Error("an unknown offset type encoded without complaint")
	}
	for _, o := range []OffsetVal{LogOffsetAt(1), {Type: ResetLatest}, {Type: SnapshotMeta, Ver: TQOffsetEncVer}} {
		if err := o.check(); err != nil {
			t.Errorf("%s offset refused: %v", o.Type, err)
		}
	}
}

func TestMqRspHeadLayout(t *testing.T) {
	head := MqRspHead{Type: MqPollDataMeta, Code: 0x0606, Epoch: 7, ConsumerID: 0x0A0B0C0D0E0F1011,
		WalStartVer: 40, WalEndVer: 61}
	b := head.Encode()
	if len(b) != MqRspHeadLen {
		t.Fatalf("%d bytes, want %d", len(b), MqRspHeadLen)
	}
	// The offsets are the compiler's, not an encoder's: type at 0, code at 4, epoch at 8, then the int64s
	// aligned at 16, 24 and 32, with the holes left zero (tmsg.h:7745-7752).
	if b[0] != byte(MqPollDataMeta) {
		t.Errorf("type byte is %#02x", b[0])
	}
	for _, tc := range []struct {
		name string
		off  int
		want int64
	}{
		{"code", 1, 0x0606},
		{"epoch", 5, 7},
		{"consumerId", 9, 0x0A0B0C0D0E0F1011},
		{"walStartVer", 17, 40},
		{"walEndVer", 25, 61},
	} {
		got := int64(binary.LittleEndian.Uint32(b[tc.off:]))
		if tc.off >= 9 {
			got = int64(binary.LittleEndian.Uint64(b[tc.off:]))
		}
		if got != tc.want {
			t.Errorf("%s at byte %d: got %d, want %d", tc.name, tc.off, got, tc.want)
		}
	}
	back, err := DecodeMqRspHead(b)
	if err != nil {
		t.Fatalf("DecodeMqRspHead: %v", err)
	}
	if back != head {
		t.Errorf("got %+v, want %+v", back, head)
	}
}

func TestDecodeMqRspHeadTooShort(t *testing.T) {
	if _, err := DecodeMqRspHead(make([]byte, MqRspHeadLen-1)); err == nil {
		t.Error("a header with no body was accepted")
	}
}

func TestMqMsgType(t *testing.T) {
	for _, tc := range []struct {
		typ  MqMsgType
		str  string
		want bool
	}{
		{MqPollData, "data", true},
		{MqPollMeta, "meta", true},
		{MqEpRsp, "ask-ep", true},
		{MqPollDataMeta, "data-meta", true},
		{MqWalInfo, "walinfo", true},
		{MqPollBatchMeta, "batch-meta", true},
		{MqPollRawData, "raw-data", true},
		{MqMsgType(7), "mq-msg-type(7)", false},
		{MqMsgType(-1), "mq-msg-type(-1)", false},
	} {
		if got := tc.typ.Valid(); got != tc.want {
			t.Errorf("%d: Valid() = %v, want %v", tc.typ, got, tc.want)
		}
		if got := tc.typ.String(); got != tc.str {
			t.Errorf("%d: String() = %q, want %q", tc.typ, got, tc.str)
		}
	}
}

func TestSubKey(t *testing.T) {
	key := SubKey("readings", "1.stb_read")
	if key != "readings:1.stb_read" {
		t.Errorf("got %q", key)
	}
	group, topic, ok := SplitSubKey(key)
	if !ok || group != "readings" || topic != "1.stb_read" {
		t.Errorf("split into %q, %q, %v", group, topic, ok)
	}
	// A key with no separator is not a key, and one that starts with the separator names the empty group
	// rather than failing: the split is positional, at the first separator (clientTmq.c:1339).
	if _, _, ok := SplitSubKey("no-separator"); ok {
		t.Error("a key with no separator split")
	}
	if g, tp, ok := SplitSubKey(":1.topic"); !ok || g != "" || tp != "1.topic" {
		t.Errorf("split %q, %q, %v", g, tp, ok)
	}
}
