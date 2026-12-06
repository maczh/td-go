package proto

import (
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

const goldTmqCommit = "0000002e000000031165000000000000001472656164696e67733a312e737462" +
	"5f726561640011100f0e0d0c0b0a" // 46 bytes
const goldTmqCommitSnap = "00000040000000031207000000000000000268e5cf8b01000008087769646765" +
									"742d371472656164696e67733a312e7374625f726561640011100f0e0d0c0b0a" // 64 bytes
const goldTmqHbIdle = "1100000011100f0e0d0c0b0a070000000000000001" // 21 bytes
const goldTmqHbReport = "9600000011100f0e0d0c0b0a07000000020000000b312e7374625f7265616400" +
	"0200000003000000780000000000000011650000000000000082000000000000" +
	"00040000000000000000000000110700000000000000ffffffffffffffff0831" +
	"2e6f746865720001000000050000000900000000000000130700000000000000" +
	"0368e5cf8b010000052a00000000000000000000000000000001" // 154 bytes
const goldTmqHbNoPollFlag = "3d00000011100f0e0d0c0b0a07000000010000000b312e7374625f7265616400" +
	"0100000003000000010000000000000011020000000000000003000000000000" +
							"00" // 65 bytes
const goldTmqHbRspEmpty = "080000000000000000000000" // 12 bytes
const goldTmqHbRspPriv = "1e000000020000000b312e7374625f72656164000007312e676f6e6500015f00" +
										"0000" // 34 bytes
const goldTmqHbRspNoDebug = "11000000010000000b312e7374625f726561640000" // 21 bytes

// commitConsumer is the fixture's consumer id, spelled once because three messages here carry it.
const commitConsumer = int64(0x0A0B0C0D0E0F1011)

func TestEncodeCommitOffset(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		req  CommitOffsetReq
	}{
		{"log", goldTmqCommit, CommitOffsetReq{
			VgID: 3, SubKey: SubKey("readings", "1.stb_read"), ConsumerID: commitConsumer,
			Offset: LogOffsetAt(101),
		}},
		{"snapshot", goldTmqCommitSnap, CommitOffsetReq{
			VgID: 3, SubKey: SubKey("readings", "1.stb_read"), ConsumerID: commitConsumer,
			Offset: OffsetVal{Type: SnapshotData, Ver: TQOffsetEncVer, UID: 7, TS: 1700000000002,
				PKType: types.VarChar, PK: []byte("widget-7")},
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			want := mustHex(t, tc.hex)
			got, err := tc.req.Encode()
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("encoded %d bytes, want %d:\n got %x\nwant %x", len(got), len(want), got, want)
			}
			back, err := DecodeCommitOffsetReq(got)
			if err != nil {
				t.Fatalf("DecodeCommitOffsetReq: %v", err)
			}
			if !reflect.DeepEqual(back, &tc.req) {
				t.Errorf("decoded %+v, want %+v", back, tc.req)
			}
		})
	}
}

func TestCommitOffsetFraming(t *testing.T) {
	// A commit wears the inner SMsgHead like any vnode message, and its contLen is the whole frame -- the
	// length the transport puts there (clientTmqCommit.c:118-121 sends sizeof(SMsgHead)+len as the content).
	body, err := (CommitOffsetReq{VgID: 3, SubKey: SubKey("readings", "1.stb_read"),
		ConsumerID: commitConsumer, Offset: LogOffsetAt(101)}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	if got := int(binary.BigEndian.Uint32(body)); got != len(body) {
		t.Errorf("contLen %d for a %d byte message", got, len(body))
	}
	if got := int32(binary.BigEndian.Uint32(body[4:])); got != 3 {
		t.Errorf("vgId %d, want 3", got)
	}
	// The fields begin at the head's edge with no scope length in front of them, which is what separates this
	// message from a poll: tEncodeMqVgOffset is called on a bare encoder (clientTmqCommit.c:110-113).
	packedOffset := byte(uint8(TQOffsetEncVer)<<4 | uint8(LogOffset))
	if body[msgHeadLen] != packedOffset {
		t.Errorf("first body byte %#x, want the packed offset type %#x", body[msgHeadLen],
			packedOffset)
	}
	if len(body) != msgHeadLen+9+1+len(SubKey("readings", "1.stb_read"))+1+8 {
		t.Errorf("%d bytes: a scope would have added four", len(body))
	}
}

func TestEncodeCommitOffsetRefused(t *testing.T) {
	tests := []struct {
		name string
		req  CommitOffsetReq
	}{
		// tqProcessOffsetCommitReq answers a reset directive with TSDB_CODE_INVALID_MSG (tqInterface.c:69-84),
		// so a driver that sent one would fail every commit of a consumer that has not read yet.
		{"reset", CommitOffsetReq{VgID: 3, SubKey: "g:t", ConsumerID: 1,
			Offset: OffsetVal{Type: ResetLatest}}},
		{"unknown type", CommitOffsetReq{VgID: 3, SubKey: "g:t", ConsumerID: 1,
			Offset: OffsetVal{Type: OffsetType(9)}}},
		{"over-long subKey", CommitOffsetReq{VgID: 3, SubKey: SubKey("readings", string(make([]byte, tmqSubKeyLen))),
			ConsumerID: 1, Offset: LogOffsetAt(1)}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.req.Encode(); err == nil {
				t.Fatal("encoded a message no vnode accepts")
			}
		})
	}
}

func TestDecodeCommitOffsetReqRefused(t *testing.T) {
	good, err := (CommitOffsetReq{VgID: 3, SubKey: SubKey("readings", "1.stb_read"),
		ConsumerID: commitConsumer, Offset: LogOffsetAt(101)}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		body []byte
	}{
		{"shorter than the head", good[:msgHeadLen-1]},
		{"truncated offset", good[:msgHeadLen+4]},
		{"truncated consumer id", good[:len(good)-4]},
		{"reset type", commitWithOffset(t, []byte{0xff})},
		{"unknown type", commitWithOffset(t, []byte{9})},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeCommitOffsetReq(tc.body); err == nil {
				t.Fatal("decoded a frame the vnode would refuse")
			}
		})
	}
}

// commitWithOffset builds a well-framed commit whose offset is the given bytes, so a test can present a type
// no encoder will produce without also producing a malformed message.
func commitWithOffset(t *testing.T, off []byte) []byte {
	t.Helper()
	e := wire.NewEncoder()
	e.Raw(off)
	e.CStr(SubKey("readings", "1.stb_read"))
	e.I64(commitConsumer)
	return msgHeadFrame(e.Bytes(), 3)
}

func TestEncodeDecodeMqHbReq(t *testing.T) {
	report := &MqHbReq{
		ConsumerID: commitConsumer, Epoch: 7, PollFlag: true,
		Topics: []HbTopic{
			{Topic: "1.stb_read", Rows: []HbOffsetRow{
				{VgID: 3, Rows: 120, Offset: LogOffsetAt(101), Ever: 130},
				{VgID: 4, Rows: 0, Offset: LogOffsetAt(7), Ever: -1},
			}},
			{Topic: "1.other", Rows: []HbOffsetRow{{VgID: 5, Rows: 9,
				Offset: OffsetVal{Type: SnapshotMeta, Ver: TQOffsetEncVer, UID: 7, TS: 1700000000003,
					PKType: types.BigInt, PKInt: 42}}}},
		},
	}
	for _, tc := range []struct {
		name string
		hex  string
		req  *MqHbReq
	}{
		{"idle", goldTmqHbIdle, &MqHbReq{ConsumerID: commitConsumer, Epoch: 7, PollFlag: true}},
		{"report", goldTmqHbReport, report},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := mustHex(t, tc.hex)
			got, err := tc.req.Encode()
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("encoded %d bytes, want %d:\n got %x\nwant %x", len(got), len(want), got, want)
			}
			back, err := DecodeMqHbReq(got)
			if err != nil {
				t.Fatalf("DecodeMqHbReq: %v", err)
			}
			if !reflect.DeepEqual(back, tc.req) {
				t.Errorf("decoded %+v, want %+v", back, tc.req)
			}
		})
	}
}

func TestDecodeMqHbReqPollFlagTail(t *testing.T) {
	// No generation omits pollFlag, and tDeserializeSMqHbReq tests for it anyway (tmsg.c:17394). A frame
	// without it reads as "the application never polled", which is the answer a missing flag must give.
	req, err := DecodeMqHbReq(mustHex(t, goldTmqHbNoPollFlag))
	if err != nil {
		t.Fatal(err)
	}
	if req.PollFlag {
		t.Error("pollFlag reported for a frame that carries none")
	}
	if len(req.Topics) != 1 || len(req.Topics[0].Rows) != 1 {
		t.Fatalf("%d topics, want one with a single row", len(req.Topics))
	}
	// Encoding what was read puts the byte back, so the shapes differ by one field rather than failing.
	again, err := req.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != len(mustHex(t, goldTmqHbNoPollFlag))+1 {
		t.Errorf("re-encoded to %d bytes, want one more than the %d received", len(again), len(mustHex(t, goldTmqHbNoPollFlag)))
	}
}

func TestDecodeMqHbReqRefused(t *testing.T) {
	// The counts are promises about the bytes behind them, and the request goes to the mnode unauthenticated
	// only in the sense that it is framed inside a session -- a bogus count must not become an allocation.
	tests := []struct {
		name  string
		build func() []byte
	}{
		{"topic count", func() []byte {
			e := wire.NewEncoder()
			e.Start()
			e.I64(commitConsumer)
			e.I32(7)
			e.I32(1 << 20)
			e.I8(1)
			e.End()
			return e.Bytes()
		}},
		{"row count", func() []byte {
			e := wire.NewEncoder()
			e.Start()
			e.I64(commitConsumer)
			e.I32(7)
			e.I32(1)
			e.CStr("1.stb_read")
			e.I32(1 << 20)
			e.I8(1)
			e.End()
			return e.Bytes()
		}},
		{"unknown offset type", func() []byte {
			e := wire.NewEncoder()
			e.Start()
			e.I64(commitConsumer)
			e.I32(7)
			e.I32(1)
			e.CStr("1.stb_read")
			e.I32(1)
			e.I32(3)
			e.I64(1)
			e.Raw([]byte{9})
			e.I64(0)
			e.I8(1)
			e.End()
			return e.Bytes()
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecodeMqHbReq(tc.build()); err == nil {
				t.Fatal("decoded a request the mnode would reject")
			}
		})
	}
}

func TestDecodeMqHbRsp(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		want *MqHbRsp
		// reencode says whether Encode reproduces the fixture, which it cannot do for a frame that stops
		// before the field Encode always writes.
		reencode bool
		revoked  []string
	}{
		{"nothing", goldTmqHbRspEmpty, &MqHbRsp{HasDebugFlag: true}, true, nil},
		{"revoked", goldTmqHbRspPriv, &MqHbRsp{
			Privileges: []TopicPrivilege{{Topic: "1.stb_read"}, {Topic: "1.gone", NoPrivilege: true}},
			DebugFlag:  0x5f, HasDebugFlag: true}, true, []string{"1.gone"}},
		{"no debug flag", goldTmqHbRspNoDebug, &MqHbRsp{
			Privileges: []TopicPrivilege{{Topic: "1.stb_read"}}}, false, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := mustHex(t, tc.hex)
			got, err := DecodeMqHbRsp(body)
			if err != nil {
				t.Fatalf("DecodeMqHbRsp: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
			if !reflect.DeepEqual(got.Revoked(), tc.revoked) {
				t.Errorf("Revoked() %v, want %v", got.Revoked(), tc.revoked)
			}
			if tc.reencode {
				if back := got.Encode(); !reflect.DeepEqual(back, body) {
					t.Errorf("re-encoded\n got %x\nwant %x", back, body)
				}
			}
		})
	}
}

func TestDecodeMqHbRspRefused(t *testing.T) {
	e := wire.NewEncoder()
	e.Start()
	e.I32(1 << 20)
	e.End()
	if _, err := DecodeMqHbRsp(e.Bytes()); err == nil {
		t.Fatal("a privilege count the body cannot hold was accepted")
	}
	if _, err := DecodeMqHbRsp([]byte{0x04, 0x00, 0x00, 0x00}); err == nil {
		t.Fatal("a truncated scope was accepted")
	}
}
