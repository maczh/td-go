package proto

import (
	"encoding/binary"
	"testing"
)

func TestLegacyQueryRspDecode(t *testing.T) {
	b := make([]byte, LegacyQueryRspLen)
	b[0] = 1
	binary.BigEndian.PutUint32(b[1:], 7)
	binary.BigEndian.PutUint64(b[5:], 9)
	r, err := DecodeLegacyQueryRsp(b)
	if err != nil || r.Code != 7 || r.QHandle != 9 {
		t.Fatalf("response=%+v err=%v", r, err)
	}
}
