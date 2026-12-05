package proto

import "testing"

func TestLegacyRetrieveReqRoundTrip(t *testing.T) {
	want := LegacyRetrieveReq{ContLen: 19, VGroup: 3, Extend: 1, QHandle: 0x0102030405060708, Free: 1}
	got, err := DecodeLegacyRetrieveReq(EncodeLegacyRetrieveReq(want))
	if err != nil || got != want {
		t.Fatalf("got=%+v err=%v want=%+v", got, err, want)
	}
}

func TestLegacyRetrieveRspDecode(t *testing.T) {
	b := make([]byte, LegacyRetrieveRspLen+3)
	b[0], b[5], b[24] = 1, 1, 0
	b[LegacyRetrieveRspLen] = 1
	got, err := DecodeLegacyRetrieveRsp(b)
	if err != nil || got.Rows != 0 || len(got.Data) != 3 || got.Data[0] != 1 {
		t.Fatalf("got=%+v err=%v", got, err)
	}
}

func TestLegacyRetrieveRspRejectsBadCompLen(t *testing.T) {
	b := make([]byte, LegacyRetrieveRspLen)
	b[25] = 1
	if _, err := DecodeLegacyRetrieveRsp(b); err == nil {
		t.Fatal("invalid compressed length accepted")
	}
}
