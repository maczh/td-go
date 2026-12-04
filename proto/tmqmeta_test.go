package proto

import (
	"reflect"
	"testing"

	"github.com/maczh/td-go/wire"
)

const goldTmqMeta = "01000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"0011650000000000000003080400010203" // 49 bytes

const goldTmqBatchMeta = "05000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"00116500000000000000020000002f0000000000000000000000000000000000" +
	"0000000000000000000000000000000011650000000000000003080211222d00" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"116500000000000000740100" // 140 bytes

const goldTmqBatchMetaEmpty = "05000000000700000011100f0e0d0c0b0a000000000000000000000000000000" +
	"0011650000000000000000000000" // 46 bytes

func TestDecodeMetaRsp(t *testing.T) {
	head, body := splitAnswer(t, goldTmqMeta)
	if head.Type != MqPollMeta {
		t.Fatalf("header type %s, want %s", head.Type, MqPollMeta)
	}
	want := &MetaRsp{RspOffset: LogOffsetAt(101), ResMsgType: 0x0803,
		Meta: []byte{0x00, 0x01, 0x02, 0x03}}
	got, err := DecodeMetaRsp(body)
	if err != nil {
		t.Fatalf("DecodeMetaRsp: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if back := got.Encode(); !reflect.DeepEqual(back, body) {
		t.Errorf("re-encoded %d of the %d body bytes it arrived as", len(back), len(body))
	}
	// The message type is what tells a consumer how to read the body, so a value that names no TDMT_* is
	// worth keeping verbatim rather than discarding: the caller reports it.
	if want.ResMsgType == 0 {
		t.Error("the fixture's resMsgType is unset, so this test proves nothing")
	}
}

func TestDecodeMetaRspEmptyBody(t *testing.T) {
	// A metadata message with no body is not the same as a malformed one: an empty create-table batch is a
	// legal zero-length binary (tEncodeBinary with len 0), so the decoder must accept it.
	e := wire.NewEncoder()
	LogOffsetAt(7).encode(e)
	e.I16(0x0330)
	e.Binary(nil)
	got, err := DecodeMetaRsp(e.Bytes())
	if err != nil {
		t.Fatalf("DecodeMetaRsp: %v", err)
	}
	if len(got.Meta) != 0 || got.ResMsgType != 0x0330 || got.RspOffset.Version != 7 {
		t.Errorf("got %+v", got)
	}
	// Truncated before the body's length, though, is refused.
	if _, err := DecodeMetaRsp(e.Bytes()[:3]); err == nil {
		t.Error("a meta body cut inside the offset was accepted")
	}
}

func TestDecodeBatchMetaRsp(t *testing.T) {
	log101 := LogOffsetAt(101)
	head, body := splitAnswer(t, goldTmqBatchMeta)
	if head.Type != MqPollBatchMeta {
		t.Fatalf("header type %s, want %s", head.Type, MqPollBatchMeta)
	}
	want := &BatchMetaRsp{RspOffset: log101, Metas: []MetaRsp{
		{RspOffset: log101, ResMsgType: 0x0803, Meta: []byte{0x11, 0x22}},
		{RspOffset: log101, ResMsgType: 0x0174, Meta: []byte{}},
	}}
	got, err := DecodeBatchMetaRsp(body)
	if err != nil {
		t.Fatalf("DecodeBatchMetaRsp: %v", err)
	}
	if !reflect.DeepEqual(got.Metas, want.Metas) || !reflect.DeepEqual(got.RspOffset, want.RspOffset) {
		t.Errorf("decoded batch mismatch\n got %+v\nwant %+v", got, want)
		for i := range got.Metas {
			t.Errorf("  meta %d: %+v", i, got.Metas[i])
		}
	}
	// Raw starts at the count, which is where the elements are: the C's own semi-decoder copies exactly that
	// range aside for a caller that wants the frames verbatim (tmsg.c:25782-25799).
	if len(got.Raw) != len(body)-9 {
		t.Errorf("Raw is %d bytes of a %d byte body", len(got.Raw), len(body))
	}
	if back := got.Encode(); !reflect.DeepEqual(back, body) {
		t.Errorf("re-encoded batch differs from the body it arrived as\ngot  %x\nwant %x", back, body)
	}

	_, body = splitAnswer(t, goldTmqBatchMetaEmpty)
	got, err = DecodeBatchMetaRsp(body)
	if err != nil {
		t.Fatalf("DecodeBatchMetaRsp(empty): %v", err)
	}
	if len(got.Metas) != 0 || got.RspOffset.Version != 101 {
		t.Errorf("got %+v", got)
	}
	if back := got.Encode(); !reflect.DeepEqual(back, body) {
		t.Errorf("re-encoded %x, want %x", back, body)
	}
}

func TestDecodeBatchMetaRspRefused(t *testing.T) {
	// An element shorter than the SMqRspHead it is required to carry cannot be walked, and the walk of every
	// later element depends on its length (clientRawBlockJson.c:1112-1121).
	e := wire.NewEncoder()
	LogOffsetAt(1).encode(e)
	e.I32(1)
	e.Binary(make([]byte, MqRspHeadLen-1))
	if _, err := DecodeBatchMetaRsp(e.Bytes()); err == nil {
		t.Errorf("a short element: %v", err)
	}

	// A count the payload cannot hold is refused before it becomes an allocation.
	e = wire.NewEncoder()
	LogOffsetAt(1).encode(e)
	e.I32(1 << 20)
	if _, err := DecodeBatchMetaRsp(e.Bytes()); err == nil {
		t.Error("an impossible element count was accepted")
	}
}

// TestBatchMetaElementHeadIsZeroed records what the server actually sends inside a batch: tqBuildBatchMeta
// callocs each element's SMqRspHead and never fills it in (tqScan.c:2778-2784), so nothing may be read from
// an element's header -- the batch's own header is the only one that means anything.
func TestBatchMetaElementHeadIsZeroed(t *testing.T) {
	_, body := splitAnswer(t, goldTmqBatchMeta)
	got, err := DecodeBatchMetaRsp(body)
	if err != nil {
		t.Fatalf("DecodeBatchMetaRsp: %v", err)
	}
	d := wire.NewDecoder(body)
	decodeOffsetVal(d)
	d.I32()
	for i := 0; i < len(got.Metas); i++ {
		elem := d.Binary()
		if err := d.Err(); err != nil {
			t.Fatalf("element %d: %v", i, err)
		}
		h, err := DecodeMqRspHead(elem)
		if err != nil {
			t.Fatalf("element %d head: %v", i, err)
		}
		if h != (MqRspHead{}) {
			t.Errorf("element %d carries %+v, want the zeroed head the server callocs", i, h)
		}
	}
}
