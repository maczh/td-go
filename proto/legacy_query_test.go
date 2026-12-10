package proto

import (
	"encoding/binary"
	"testing"
)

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

func TestLegacyRetrieveRspCompressedLenExcludesSizeTable(t *testing.T) {
	// The data section is [compressed column body][numCols*4 size table]
	// [STableIdInfo count/tail]. compLen covers only the first section.
	body := make([]byte, LegacyRetrieveRspLen+3+4+4)
	body[LegacyRetrieveRspLen-1] = 1 // compressed
	binary.BigEndian.PutUint32(body[LegacyRetrieveRspLen-4:], 3)
	copy(body[LegacyRetrieveRspLen:], []byte{0, 1, 2})
	binary.BigEndian.PutUint32(body[LegacyRetrieveRspLen+3:], 3)
	got, err := DecodeLegacyRetrieveRsp(body)
	if err != nil {
		t.Fatal(err)
	}
	if got.CompLen != 3 || len(got.Data) != 11 {
		t.Fatalf("compressed response len=%d body=%d", got.CompLen, len(got.Data))
	}
}
