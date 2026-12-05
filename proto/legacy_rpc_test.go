package proto

import "testing"

func TestLegacyRPCHeaderRoundTrip(t *testing.T) {
	want := LegacyRPCHeader{
		Version: 1, Comp: 1, ResFlag: 2, SPI: 5, Encrypt: 3,
		TranID: 0x1234, LinkUID: 0x10203040, AHandle: 0x0102030405060708,
		SourceID: 11, DestID: 22, DestIP: 0xc0a80102, Port: 6030,
		MsgType: 0x15, MsgLen: LegacyRPCHeaderLen + 7, MsgVer: 9, Code: -7,
	}
	copy(want.User[:], "root")
	got, err := DecodeLegacyRPCHeader(EncodeLegacyRPCHeader(want))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
}

func TestDecodeLegacyRPCHeaderShort(t *testing.T) {
	if _, err := DecodeLegacyRPCHeader(make([]byte, LegacyRPCHeaderLen-1)); err == nil {
		t.Fatal("short legacy header accepted")
	}
}
