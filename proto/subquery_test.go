package proto

import (
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/maczh/td-go/v2/wire"
)

func TestSubQueryReqEncode(t *testing.T) {
	r := SubQueryReq{
		VGroupID: 7, SID: 1, QueryID: 2, TaskID: 3, RefID: -4, ExecID: 5,
		MsgMask: 6, SubQType: 7, TaskType: 1, Explain: true, NeedFetch: true,
		Compress: true, SQL: "select v from t", Plan: []byte{0xaa, 0xbb},
		ClientID: 8, FirstDayOfWeek: 1, TxnID: 9,
	}
	got, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if n := binary.BigEndian.Uint32(got); int(n) != len(got) {
		t.Fatalf("SMsgHead contLen = %d, body size %d", n, len(got))
	}
	if vg := int32(binary.BigEndian.Uint32(got[4:8])); vg != r.VGroupID {
		t.Fatalf("SMsgHead vgId = %d, want %d", vg, r.VGroupID)
	}
	// Recreate the tencode payload independently from the production encoder. Its first int32
	// bounds the message body, followed by SSubQueryMsg's stable field order from tmsg.c.
	e := wire.NewEncoder()
	e.Start()
	e.U64(1)
	e.U64(2)
	e.U64(3)
	e.I64(-4)
	e.I32(5)
	e.I32(6)
	e.I32(7)
	e.I8(1)
	e.I8(1)
	e.I8(1)
	e.I8(1)
	e.U32(15)
	e.Binary(append([]byte("select v from t"), 0))
	e.U32(2)
	e.Binary([]byte{0xaa, 0xbb})
	e.U64(8)
	e.I32(0)
	e.I8(1)
	e.I64(9)
	e.End()
	want := make([]byte, subQueryHeadLen, subQueryHeadLen+len(e.Bytes()))
	binary.BigEndian.PutUint32(want, uint32(subQueryHeadLen+len(e.Bytes())))
	binary.BigEndian.PutUint32(want[4:], 7)
	want = append(want, e.Bytes()...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("SSubQueryMsg bytes differ\n got %x\nwant %x", got, want)
	}
}

func TestSubQueryReqRejectsMissingPlan(t *testing.T) {
	if _, err := (SubQueryReq{VGroupID: 1}).Encode(); err == nil {
		t.Fatal("Encode accepted a request without a serialized plan")
	}
}

func TestSubQueryReqLegacy336Omits34Tail(t *testing.T) {
	r := SubQueryReq{VGroupID: 1, SID: 2, QueryID: 3, TaskID: 4, RefID: 5, ExecID: -1,
		MsgMask: 8, TaskType: 2, NeedFetch: true, SQL: "select ts from d.t", Plan: []byte{0xaa},
		ClientID: 6, Legacy: true}
	got, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	e := wire.NewEncoder()
	e.Start()
	e.U64(2)
	e.U64(3)
	e.U64(4)
	e.I64(5)
	e.I32(-1)
	e.I32(8)
	e.I8(2)
	e.Bool(false)
	e.Bool(true)
	e.Bool(false)
	e.U32(uint32(len(r.SQL)))
	e.CStrWithLen(r.SQL, len(r.SQL))
	e.U32(1)
	e.Binary([]byte{0xaa})
	e.U64(6)
	e.End()
	want := make([]byte, subQueryHeadLen, subQueryHeadLen+len(e.Bytes()))
	binary.BigEndian.PutUint32(want, uint32(subQueryHeadLen+len(e.Bytes())))
	binary.BigEndian.PutUint32(want[4:], 1)
	want = append(want, e.Bytes()...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("legacy 3.3 frame differs\n got %x\nwant %x", got, want)
	}
}
