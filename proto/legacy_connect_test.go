package proto

import (
	"encoding/binary"
	"testing"
)

func TestLegacyConnectReqWireLayout(t *testing.T) {
	r := LegacyConnectReq{Extend: 1, ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", DB: "db", AppName: "app", PID: 1234}
	b := EncodeLegacyConnectReq(r)
	if len(b) != 290 {
		t.Fatalf("connect request length=%d, want 290", len(b))
	}
	got, err := DecodeLegacyConnectReq(b)
	if err != nil {
		t.Fatal(err)
	}
	if got != r {
		t.Fatalf("round trip=%+v, want %+v", got, r)
	}
}

func TestLegacyConnectReqRoundTrip(t *testing.T) {
	want := LegacyConnectReq{Extend: 1, ClientVersion: "2.6.0.0", MsgVersion: "msg", DB: "demo", AppName: "td-go", PID: 1234}
	got, err := DecodeLegacyConnectReq(EncodeLegacyConnectReq(want))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
}

func TestLegacyConnectReqShort(t *testing.T) {
	if _, err := DecodeLegacyConnectReq(make([]byte, LegacyConnectReqLen-1)); err == nil {
		t.Fatal("short legacy connect request accepted")
	}
}

func TestLegacyConnectRspDecode(t *testing.T) {
	b := make([]byte, LegacyConnectRspLen)
	// SConnectRsp at ver-2.6.0.12 has no tags field: writeAuth is at 64 and the
	// epSet begins at 72.
	b[0], b[1], b[12], b[24] = 1, 'a', '2', 'c'
	b[64], b[65] = 1, 1
	b[72] = 1
	binary.BigEndian.PutUint32(b[68:], 42)
	binary.BigEndian.PutUint16(b[74:], 6030)
	copy(b[84:], "td260")
	if LegacyConnectRspLen != 724 {
		t.Fatalf("connect response length=%d, want 724", LegacyConnectRspLen)
	}
	got, err := DecodeLegacyConnectRsp(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.AccountID != "a" || got.ServerVersion != "2" || got.ClusterID != "c" || got.Endpoints.InUse != 1 || got.ConnID != 42 || got.Endpoints.Ports[0] != 6030 || got.Endpoints.FQDN[0] != "td260" {
		t.Fatalf("decoded response = %+v", got)
	}
}
