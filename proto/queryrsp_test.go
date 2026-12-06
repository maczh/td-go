package proto

import (
	"testing"

	"github.com/maczh/td-go/v3/wire"
)

func TestDecodeQueryTableRsp(t *testing.T) {
	e := wire.NewEncoder()
	e.Start()
	e.I32(0)
	e.I64(12)
	e.I32(1)
	e.CStr("db.t")
	e.I32(4)
	e.I32(2)
	e.I32(3) // ref schema version
	e.I8(1)
	e.CStr("diagnostic")
	e.I8(0) // no structured pushdown diagnostic
	e.End()

	rsp, err := DecodeQueryTableRsp(e.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if rsp.Code != 0 || rsp.AffectedRows != 12 || len(rsp.Tables) != 1 ||
		rsp.Tables[0] != (TableVersion{Name: "db.t", SchemaVersion: 4, TagVersion: 2, RefSchemaVersion: 3}) ||
		rsp.ExtendedError != "diagnostic" {
		t.Fatalf("decoded response: %+v", rsp)
	}
}

func TestDecodeQueryTableRspOldTail(t *testing.T) {
	e := wire.NewEncoder()
	e.Start()
	e.I32(0)
	e.I64(0)
	e.I32(1)
	e.CStr("db.t")
	e.I32(1)
	e.I32(1)
	e.End()

	rsp, err := DecodeQueryTableRsp(e.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if got := rsp.Tables[0]; got.RefSchemaVersion != 1 || got.Name != "db.t" {
		t.Fatalf("old response tail decoded as %+v", got)
	}
}

func TestDecodeQueryTableRspRejectsBadTableCount(t *testing.T) {
	e := wire.NewEncoder()
	e.Start()
	e.I32(0)
	e.I64(0)
	e.I32(2)
	e.End()
	if _, err := DecodeQueryTableRsp(e.Bytes()); err == nil {
		t.Fatal("expected table count error")
	}
}
