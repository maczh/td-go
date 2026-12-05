package proto

import "testing"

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
	b[0], b[1], b[12], b[24], b[64] = 1, 'a', '2', 'c', 't'
	b[320], b[321] = 1, 1
	b[328] = 1
	got, err := DecodeLegacyConnectRsp(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.AccountID != "a" || got.ServerVersion != "2" || got.ClusterID != "c" || got.Tags != "t" || got.Endpoints.InUse != 1 {
		t.Fatalf("decoded response = %+v", got)
	}
}
