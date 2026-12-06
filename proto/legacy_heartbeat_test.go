package proto

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// TestEncodeLegacyHeartbeatMsg pins the idle-connection SHeartBeatMsg wire
// form: 53 zero-padded pack(1) bytes with only connId, pid and appName set
// (tscBuildHeartBeatMsg leaves extend/clientVer/numOfQueries/numOfStreams at 0).
func TestEncodeLegacyHeartbeatMsg(t *testing.T) {
	b := EncodeLegacyHeartbeatMsg(LegacyHeartbeatMsg{ConnID: 7, PID: 4242, AppName: "td-go"})
	if len(b) != 53 {
		t.Fatalf("len = %d, want 53", len(b))
	}
	if got := binary.BigEndian.Uint32(b[13:]); got != 7 {
		t.Fatalf("connId = %d", got)
	}
	if got := int32(binary.BigEndian.Uint32(b[17:])); got != 4242 {
		t.Fatalf("pid = %d", got)
	}
	if got := int32(binary.BigEndian.Uint32(b[21:])); got != 0 {
		t.Fatalf("numOfQueries = %d", got)
	}
	if got := int32(binary.BigEndian.Uint32(b[25:])); got != 0 {
		t.Fatalf("numOfStreams = %d", got)
	}
	if !bytes.HasPrefix(b[29:], []byte("td-go\x00")) {
		t.Fatalf("appName area = %q", b[29:])
	}
}

func TestDecodeLegacyHeartbeatRsp(t *testing.T) {
	b := make([]byte, legacyHeartbeatRspLen)
	b[1] = 0x0A  // queryId
	b[20] = 3    // connId (BE u32 @17..20)
	b[23] = 1    // epSet numOfEps
	b[12] = 1    // totalDnodes (BE u32 @9..12)
	b[16] = 1    // onlineDnodes (BE u32 @13..16)
	b[24] = 0x17 // port 6030 BE (0x178E)
	b[25] = 0x8E
	copy(b[34:], "td260")

	rsp, err := DecodeLegacyHeartbeatRsp(b)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if rsp.QueryID != 0x0A000000 {
		t.Fatalf("queryId = %#x", rsp.QueryID)
	}
	if rsp.TotalDnodes != 1 || rsp.OnlineDnodes != 1 || rsp.ConnID != 3 {
		t.Fatalf("dnodes %d/%d connId %d", rsp.OnlineDnodes, rsp.TotalDnodes, rsp.ConnID)
	}
	if len(rsp.EpSet) != 1 || rsp.EpSet[0].FQDN != "td260" || rsp.EpSet[0].Port != 6030 {
		t.Fatalf("epSet = %+v", rsp.EpSet)
	}
}
