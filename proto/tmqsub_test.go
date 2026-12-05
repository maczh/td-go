package proto

import (
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/wire"
)

const goldTmqSubscribe = "22201e1c1a1816140872656164696e67730774642d676f2d31020000000a312e" +
	"7374625f72656164010110270000ff0000905f0100c027090004726f6f740863" +
	"6c69656e742d31" // 71 bytes

const goldTmqSubscribeBatch = "22201e1c1a1816140872656164696e67730774642d676f2d310600000003312e" +
	"6103312e6203312e630000d0070000fe0101905f0100c027090004726f6f7408" +
	"636c69656e742d31" // 72 bytes

const goldTmqSubscribeClamp = "22201e1c1a181614c00167676767676767676767676767676767676767676767" +
	"6767676767676767676767676767676767676767676767676767676767676767" +
	"6767676767676767676767676767676767676767676767676767676767676767" +
	"6767676767676767676767676767676767676767676767676767676767676767" +
	"6767676767676767676767676767676767676767676767676767676767676767" +
	"6767676767676767676767676767676767676767676767676767676767676767" +
	"67676767676767676767ff016363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363020000000a312e7374625f72656164010110270000" +
	"ff0000905f0100c0270900177575757575757575757575757575757575757575" +
	"7575757f66666666666666666666666666666666666666666666666666666666" +
	"6666666666666666666666666666666666666666666666666666666666666666" +
	"6666666666666666666666666666666666666666666666666666666666666666" +
	"6666666666666666666666666666666666666666666666666666666666666666" +
	"666666" // 643 bytes

const goldTmqAskEpReq = "1600000011100f0e0d0c0b0a070000000972656164696e677300" // 26 bytes

const goldTmqAskEpRsp344 = "02000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"00020000000a312e7374625f726561640a312e72656164696e67730400000006" +
	"000000ca0000000000000000018e170474642d31000000000000000000000000" +
	"08000000000000000000000000028e170474642d318f170474642d3200000000" +
	"000000000000000000" // 137 bytes

const goldTmqAskEpRsp336 = "02000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"00020000000a312e7374625f726561640a312e72656164696e67730200000006" +
	"000000ca0000000000000000018e170474642d31000000000000000000000000" +
	"0000" // 98 bytes

const goldTmqAskEpErr = "02012300000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"000000000002460000" // 41 bytes

const goldTmqAskEpEmpty = "02000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"000000000000000000" // 41 bytes

// tmqSubscribe is the declaration the fixtures describe: one topic, the consumer's identity repeated in the
// user and FQDN fields, and the auto-commit policy the C carries for its own logs.
func tmqSubscribe() *SubscribeReq {
	return &SubscribeReq{
		ConsumerID: 0x0A0B0C0D0E0F1011,
		GroupID:    "readings",
		ClientID:   "td-go-1",
		Topics:     []string{"1.stb_read"},
		WithTbName: true,
		AutoCommit: true,
		// AutoCommitInterval, sessionTimeoutMs and maxPollIntervalMs are the C's defaults for msg.auto.commit
		// .interval, session.timeout.ms and poll.max.interval.ms.
		AutoCommitInterval: 5000,
		ResetOffset:        ResetLatest,
		SessionTimeoutMs:   45000,
		MaxPollIntervalMs:  300000,
		User:               "root",
		FQDN:               "client-1",
	}
}

func TestEncodeSubscribeReq(t *testing.T) {
	batch := tmqSubscribe()
	batch.Topics = []string{"1.a", "1.b", "1.c"}
	batch.WithTbName = false
	batch.AutoCommit = false
	batch.AutoCommitInterval = 1000
	batch.ResetOffset = ResetEarliest
	batch.EnableReplay = true
	batch.EnableBatchMeta = true

	for _, tc := range []struct {
		name string
		req  *SubscribeReq
		want string
	}{
		{"one topic", tmqSubscribe(), goldTmqSubscribe},
		{"three topics", batch, goldTmqSubscribeBatch},
	} {
		got, err := tc.req.Encode()
		if err != nil {
			t.Errorf("%s: Encode: %v", tc.name, err)
			continue
		}
		want := mustHex(t, tc.want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %d encoded bytes, want %d\ngot  %s\nwant %s",
				tc.name, len(got), len(want), hex.EncodeToString(got), hex.EncodeToString(want))
		}
	}
}

// TestEncodeSubscribeReqClamped is the reason the fixture exists: the C copies the group id, client id, user
// and FQDN into fixed arrays with tstrncpy before it encodes them, so an over-long value is cut to capacity
// minus one rather than rejected (clientTmqConf.c:133, osString.h:82-87). A driver that sent the whole string
// would be refused by a mnode that reads into the same arrays.
func TestEncodeSubscribeReqClamped(t *testing.T) {
	req := tmqSubscribe()
	req.GroupID = strings.Repeat("g", 300)
	req.ClientID = strings.Repeat("c", 400)
	req.User = strings.Repeat("u", 60)
	req.FQDN = strings.Repeat("f", 300)

	got, err := req.Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	want := mustHex(t, goldTmqSubscribeClamp)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %d bytes, want %d\ngot  %s\nwant %s",
			len(got), len(want), hex.EncodeToString(got[:64]), hex.EncodeToString(want[:64]))
	}

	back, err := DecodeSubscribeReq(got)
	if err != nil {
		t.Fatalf("DecodeSubscribeReq: %v", err)
	}
	if len(back.GroupID) != tmqGroupLen-1 || len(back.ClientID) != tmqClientLen-1 ||
		len(back.User) != tmqUserLen-1 || len(back.FQDN) != tmqFqdnLen-1 {
		t.Errorf("decoded lengths group=%d client=%d user=%d fqdn=%d",
			len(back.GroupID), len(back.ClientID), len(back.User), len(back.FQDN))
	}
}

func TestDecodeSubscribeReq(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixture string
		want    *SubscribeReq
	}{
		{"one topic", goldTmqSubscribe, tmqSubscribe()},
	} {
		body := mustHex(t, tc.fixture)
		got, err := DecodeSubscribeReq(body)
		if err != nil {
			t.Errorf("%s: DecodeSubscribeReq: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: decoded request mismatch\n got %+v\nwant %+v", tc.name, got, tc.want)
			continue
		}
		back, err := got.Encode()
		if err != nil {
			t.Errorf("%s: re-encode: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(back, body) {
			t.Errorf("%s: re-encoded %d of the %d bytes it arrived as", tc.name, len(back), len(body))
		}
	}
}

func TestDecodeSubscribeReqRefused(t *testing.T) {
	// Built rather than patched, because what these cases assert is a count that contradicts the bytes behind
	// it -- which the encoder makes easy to write and impossible to infer from a fixture's offsets.
	for _, tc := range []struct {
		name string
		body []byte
	}{
		// The topic count is a promise about the bytes behind it; a subscribe is small enough that a huge one
		// is corruption rather than a wide subscription (tmsg.h:6283).
		{"impossible topic count", func() []byte {
			e := wire.NewEncoder()
			e.LegacyI64(7)
			e.LegacyStr("readings")
			e.LegacyStr("td-go-1")
			e.LegacyI32(1 << 20)
			return e.Bytes()
		}()},
		// A group id longer than TSDB_CGROUP_LEN cannot be stored by the mnode, so it is not a request.
		{"over-long group id", func() []byte {
			e := wire.NewEncoder()
			e.LegacyI64(7)
			e.LegacyStr(strings.Repeat("g", tmqGroupLen))
			e.LegacyStr("c")
			e.LegacyI32(0)
			e.I8(0)
			e.I8(0)
			e.LegacyI32(0)
			e.I8(int8(ResetLatest))
			e.I8(0)
			e.I8(0)
			e.LegacyI32(0)
			e.LegacyI32(0)
			e.LegacyStr("root")
			e.LegacyStr("fqdn")
			return e.Bytes()
		}()},
		{"truncated", func() []byte {
			b := mustHex(t, goldTmqSubscribe)
			return b[:len(b)-3]
		}()},
	} {
		if _, err := DecodeSubscribeReq(tc.body); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
}

func TestEncodeSubscribeReqRefused(t *testing.T) {
	long := tmqSubscribe()
	long.Topics = []string{"1." + strings.Repeat("t", tmqTopicLen)}
	if _, err := long.Encode(); !errors.Is(err, ErrBadTMQReq) {
		t.Errorf("a %d character topic: %v", len(long.Topics[0]), err)
	}
	// auto.offset.reset accepts a reset directive, not a position: a snapshot offset is something a server
	// reports, never something a consumer asks to start from.
	snap := tmqSubscribe()
	snap.ResetOffset = SnapshotData
	if _, err := snap.Encode(); !errors.Is(err, ErrBadTMQReq) {
		t.Errorf("a snapshot reset: %v", err)
	}
	unknown := tmqSubscribe()
	unknown.ResetOffset = OffsetType(7)
	if _, err := unknown.Encode(); !errors.Is(err, ErrBadTMQReq) {
		t.Errorf("an unknown reset directive: %v", err)
	}
}

func TestEncodeAskEpReq(t *testing.T) {
	req := &AskEpReq{ConsumerID: 0x0A0B0C0D0E0F1011, Epoch: 7, GroupID: "readings"}
	got := req.Encode()
	want := mustHex(t, goldTmqAskEpReq)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %s, want %s", hex.EncodeToString(got), hex.EncodeToString(want))
	}
	back, err := DecodeAskEpReq(got)
	if err != nil {
		t.Fatalf("DecodeAskEpReq: %v", err)
	}
	if !reflect.DeepEqual(back, req) {
		t.Errorf("got %+v, want %+v", back, req)
	}
	// A group id longer than TSDB_CGROUP_LEN is cut, as the subscribe's is: both go into the same field of
	// the mnode's consumer object (tdef.h:305).
	long := &AskEpReq{GroupID: strings.Repeat("g", 300)}
	back, err = DecodeAskEpReq(long.Encode())
	if err != nil {
		t.Fatalf("DecodeAskEpReq(clamped): %v", err)
	}
	if len(back.GroupID) != tmqGroupLen-1 {
		t.Errorf("%d characters survived, want %d", len(back.GroupID), tmqGroupLen-1)
	}
}

// askEpEPS is the two-replica vgroup the fixtures describe. The legacy endpoint set writes all five slots, so
// only the first numOfEps of them come back.
func askEpEPS() []transport.Ep {
	return []transport.Ep{{FQDN: "td-1", Port: 6030}, {FQDN: "td-2", Port: 6031}}
}

func TestDecodeAskEpRsp(t *testing.T) {
	one := []SubVgEp{{VgID: 3, Offset: 101, EpSet: transport.EpSet{Eps: askEpEPS()[:1]}}}
	two := append(append([]SubVgEp{}, one...),
		SubVgEp{VgID: 4, Offset: 0, EpSet: transport.EpSet{Eps: askEpEPS()}})
	head := MqRspHead{Type: MqEpRsp, Epoch: 7, ConsumerID: 0x0A0B0C0D0E0F1011}

	for _, tc := range []struct {
		name    string
		fixture string
		tail    bool
		want    AskEpRsp
	}{
		{"3.4, two vgroups", goldTmqAskEpRsp344, true, AskEpRsp{Head: head,
			Topics: []SubTopicEp{{Topic: "1.stb_read", DB: "1.readings", Vgs: two}}, Code: 0, HasCode: true}},
		{"3.3, one vgroup", goldTmqAskEpRsp336, false, AskEpRsp{Head: head,
			Topics: []SubTopicEp{{Topic: "1.stb_read", DB: "1.readings", Vgs: one}}}},
		{"error", goldTmqAskEpErr, true, AskEpRsp{
			Head: MqRspHead{Type: MqEpRsp, Code: 0x2301, Epoch: 7, ConsumerID: 0x0A0B0C0D0E0F1011},
			Code: 0x2301, HasCode: true}},
		{"no topics", goldTmqAskEpEmpty, true, AskEpRsp{Head: head, Code: 0, HasCode: true}},
	} {
		body := mustHex(t, tc.fixture)
		got, err := DecodeAskEpRsp(body, tc.tail)
		if err != nil {
			t.Errorf("%s: DecodeAskEpRsp: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(got, &tc.want) {
			t.Errorf("%s: decoded answer mismatch\n got %+v\nwant %+v", tc.name, got, &tc.want)
			for i := range got.Topics {
				t.Errorf("  topic %d: %+v", i, got.Topics[i])
			}
			continue
		}
		back, err := EncodeAskEpRsp(got, tc.tail)
		if err != nil {
			t.Errorf("%s: EncodeAskEpRsp: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(back, body) {
			t.Errorf("%s: re-encoded %d of the %d bytes it arrived as\ngot  %s\nwant %s",
				tc.name, len(back), len(body), hex.EncodeToString(back), hex.EncodeToString(body))
		}
	}
}

// TestDecodeAskEpRspGeneration pins the one place a TMQ response decoder has to be told which server it is
// reading. A 3.4 mnode's answer ends with an int32 code and this tree's reader requires it (tmsg.c:24770), so
// the shorter 3.3.6.0 shape is only legitimate when the caller says it is (tag tmsg.h:4550-4560).
func TestDecodeAskEpRspGeneration(t *testing.T) {
	old := mustHex(t, goldTmqAskEpRsp336)
	if _, err := DecodeAskEpRsp(old, true); !errors.Is(err, ErrBadTMQRsp) {
		t.Errorf("a 3.3.6.0 answer read as 3.4: %v", err)
	}
	// Read the other way round there is nothing to refuse: the field is simply absent, which is what the
	// struct says a 3.3.6.0 answer means.
	got, err := DecodeAskEpRsp(old, false)
	if err != nil {
		t.Fatalf("DecodeAskEpRsp(3.3, tail=false): %v", err)
	}
	if got.HasCode {
		t.Errorf("a code was read from a message that carries none: %d", got.Code)
	}
}

// TestDecodeAskEpRspInUse covers what the mnode's endpoint answer can claim about its own replicas
// (tmsg.c:24664-24691). An inUse equal to the endpoint count means nothing -- slots are numbered from zero --
// so the C resets it to the first entry rather than refusing the answer, because a mnode that has just moved
// a vgroup may name a replica it is about to drop. An inUse past the count is a different thing, and is
// refused.
func TestDecodeAskEpRspInUse(t *testing.T) {
	// The inUse byte sits after the topic count, the two names, the vgroup count, the vgroup id and the
	// committed offset (tmsg.h:7783 with tmsg.c:286), which is where this fixture's single vgroup starts.
	const inUseAt = MqRspHeadLen + 4 + 1 + 3 + 1 + 3 + 4 + 4 + 8

	rsp := &AskEpRsp{Head: MqRspHead{Type: MqEpRsp}, Topics: []SubTopicEp{{
		Topic: "1.t", DB: "1.d",
		Vgs: []SubVgEp{{VgID: 1, EpSet: transport.EpSet{InUse: 1, Eps: askEpEPS()[:1]}}}}}}
	body, err := EncodeAskEpRsp(rsp, true)
	if err != nil {
		t.Fatalf("EncodeAskEpRsp: %v", err)
	}
	if body[inUseAt] != 1 {
		t.Fatalf("the fixture's inUse byte is %d, so this test is measuring the wrong offset", body[inUseAt])
	}

	got, err := DecodeAskEpRsp(body, true)
	if err != nil {
		t.Fatalf("DecodeAskEpRsp: %v", err)
	}
	if in := got.Topics[0].Vgs[0].EpSet.InUse; in != 0 {
		t.Errorf("inUse %d survived, want the normalization to 0", in)
	}
	if ep, ok := got.Topics[0].Vgs[0].EpSet.Current(); !ok || ep.FQDN != "td-1" {
		t.Errorf("Current() = %+v, %v", ep, ok)
	}

	past := append([]byte(nil), body...)
	past[inUseAt] = 4 // one past the single endpoint the answer carries
	if _, err := DecodeAskEpRsp(past, true); err == nil {
		t.Error("an inUse past the endpoint count was accepted")
	} else if !errors.Is(err, transport.ErrBadEpSet) {
		t.Errorf("%v, want the endpoint set's own refusal", err)
	}
}

func TestEncodeAskEpRspEmpty(t *testing.T) {
	rsp := &AskEpRsp{Head: MqRspHead{Type: MqEpRsp, Code: 0x2301}, Code: 0x2301}
	got, err := EncodeAskEpRsp(rsp, true)
	if err != nil {
		t.Fatalf("EncodeAskEpRsp: %v", err)
	}
	back, err := DecodeAskEpRsp(got, true)
	if err != nil {
		t.Fatalf("DecodeAskEpRsp: %v", err)
	}
	if len(back.Topics) != 0 || !back.HasCode || back.Code != 0x2301 {
		t.Errorf("got %+v", back)
	}
}
