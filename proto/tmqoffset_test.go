package proto

import (
	"bytes"
	"testing"
)

const goldTmqCommit = "0000002e000000031165000000000000001472656164696e67733a312e737462" +
	"5f726561640011100f0e0d0c0b0a" // 46 bytes
const goldTmqCommitSnap = "00000040000000031207000000000000000268e5cf8b01000008087769646765" +
									"742d371472656164696e67733a312e7374625f726561640011100f0e0d0c0b0a" // 64 bytes
const goldTmqHbIdle = "1100000011100f0e0d0c0b0a070000000000000001" // 21 bytes
const goldTmqHbReport = "9600000011100f0e0d0c0b0a07000000020000000b312e7374625f7265616400" +
	"0200000003000000780000000000000011650000000000000082000000000000" +
	"00040000000000000000000000110700000000000000ffffffffffffffff0831" +
	"2e6f746865720001000000050000000900000000000000130700000000000000" +
	"0368e5cf8b010000052a00000000000000000000000000000001" // 154 bytes
const goldTmqHbNoPollFlag = "3d00000011100f0e0d0c0b0a07000000010000000b312e7374625f7265616400" +
	"0100000003000000010000000000000011020000000000000003000000000000" +
							"00" // 65 bytes
const goldTmqHbRspEmpty = "080000000000000000000000" // 12 bytes
const goldTmqHbRspPriv = "1e000000020000000b312e7374625f72656164000007312e676f6e6500015f00" +
										"0000" // 34 bytes
const goldTmqHbRspNoDebug = "11000000010000000b312e7374625f726561640000" // 21 bytes

func TestTMQCommitGoldens(t *testing.T) {
	for _, fixture := range []string{goldTmqCommit, goldTmqCommitSnap} {
		b := mustHex(t, fixture)
		req, err := DecodeCommitOffsetReq(b)
		if err != nil {
			t.Fatal(err)
		}
		if req.VgID != 3 || req.SubKey != "readings:1.stb_read" || req.ConsumerID != 0x0A0B0C0D0E0F1011 {
			t.Fatalf("unexpected commit %+v", req)
		}
		back, err := req.Encode()
		if err != nil || !bytes.Equal(back, b) {
			t.Fatal("commit bytes", err)
		}
		if _, err := DecodeCommitOffsetReq(b[:7]); err == nil {
			t.Fatal("accepted short header")
		}
	}
	if _, err := (CommitOffsetReq{Offset: OffsetVal{Type: ResetLatest}}).Encode(); err == nil {
		t.Fatal("committed reset directive")
	}
}
func TestTMQHeartbeatGoldens(t *testing.T) {
	for _, tc := range []struct {
		name, fixture string
		topics        int
		polled        bool
	}{
		{"idle", goldTmqHbIdle, 0, true}, {"report", goldTmqHbReport, 2, true}, {"old tail", goldTmqHbNoPollFlag, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := mustHex(t, tc.fixture)
			req, err := DecodeMqHbReq(b)
			if err != nil {
				t.Fatal(err)
			}
			if len(req.Topics) != tc.topics || req.PollFlag != tc.polled || req.Epoch != 7 {
				t.Fatal(req)
			}
			if tc.polled {
				back, err := req.Encode()
				if err != nil || !bytes.Equal(back, b) {
					t.Fatal("heartbeat bytes", err)
				}
			}
			if len(req.Topics) == 2 && (req.Topics[0].Rows[0].Rows != 120 || req.Topics[1].Rows[0].Offset.PKInt != 42) {
				t.Fatal("lost heartbeat positions")
			}
			if _, err := DecodeMqHbReq(b[:3]); err == nil {
				t.Fatal("accepted truncated heartbeat")
			}
		})
	}
}
func TestTMQHeartbeatPrivilegeGoldens(t *testing.T) {
	for _, tc := range []struct {
		fixture string
		privs   int
		debug   bool
	}{
		{goldTmqHbRspEmpty, 0, true}, {goldTmqHbRspPriv, 2, true}, {goldTmqHbRspNoDebug, 1, false},
	} {
		b := mustHex(t, tc.fixture)
		rsp, err := DecodeMqHbRsp(b)
		if err != nil {
			t.Fatal(err)
		}
		if len(rsp.Privileges) != tc.privs || rsp.HasDebugFlag != tc.debug {
			t.Fatal(rsp)
		}
		if !bytes.Equal(rsp.Encode(), b) {
			t.Fatal("privilege response bytes")
		}
		if tc.privs == 2 {
			revoked := rsp.Revoked()
			if len(revoked) != 1 || revoked[0] != "1.gone" || rsp.DebugFlag != 0x5f {
				t.Fatal(rsp)
			}
		}
	}
}
