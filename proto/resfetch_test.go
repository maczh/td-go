package proto

import (
	"encoding/binary"
	"testing"

	"github.com/maczh/td-go/v3/wire"
)

func TestResFetchReqEncode(t *testing.T) {
	req := ResFetchReq{VGroupID: 7, SID: 1, QueryID: 2, TaskID: 3,
		SrcTaskID: 4, BlockIdx: 5, ExecID: 6, ClientID: 8,
		Reset: true, ForceFetchCompleted: true}
	got, err := req.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if n := binary.BigEndian.Uint32(got[:4]); int(n) != len(got) {
		t.Fatalf("content length %d, body length %d", n, len(got))
	}
	if vg := int32(binary.BigEndian.Uint32(got[4:8])); vg != req.VGroupID {
		t.Fatalf("vgroup %d, want %d", vg, req.VGroupID)
	}
	d := wire.NewDecoder(got[8:])
	d.Start()
	if values := []uint64{d.U64(), d.U64(), d.U64(), d.U64(), d.U64()}; values[0] != req.SID || values[1] != req.QueryID || values[2] != req.TaskID || values[3] != req.SrcTaskID || values[4] != req.BlockIdx {
		t.Fatalf("identity tuple %v", values)
	}
	if d.I32() != req.ExecID || d.I32() != 0 || d.U64() != req.ClientID || d.I32() != 0 {
		t.Fatal("fetch base fields differ")
	}
	if !d.Bool() || d.Bool() || !d.Bool() {
		t.Fatal("fetch flags differ")
	}
	d.End()
	if err := d.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestResFetchReqRejectsMissingIdentity(t *testing.T) {
	if _, err := (ResFetchReq{VGroupID: 1}).Encode(); err == nil {
		t.Fatal("expected missing query identity error")
	}
}
