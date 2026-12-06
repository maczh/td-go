package proto

import "testing"

func TestLegacyMessageTypes(t *testing.T) {
	if LegacyMsgConnect != 43 || LegacyMsgConnectRsp != LegacyMsgConnect+1 || LegacyMsgFetchRsp != LegacyMsgFetch+1 {
		t.Fatalf("unexpected legacy message ids: connect=%d fetchRsp=%d", LegacyMsgConnect, LegacyMsgFetchRsp)
	}
}
