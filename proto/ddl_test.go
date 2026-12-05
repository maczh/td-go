// SPDX-License-Identifier: AGPL-3.0-or-later
// The tail of the drop request, which is what a 3.3 server reads back out of its own WAL.

package proto

import (
	"encoding/binary"
	"testing"
)

// TestEncodeDropTableTail pins the optional fields a single-table drop writes.
//
// 3.3.6.0's vnodePreProcessDropTbMsg decodes the request, refills the uid from local meta, and re-encodes
// the batch over the body it was handed without updating contLen (vnodeSvr.c:548-552). A client that stops
// before isVirtual therefore leaves the WAL record -- and the TMQ metadata record built from it -- short of
// the scope its own header declares, which the consumer then reads as a malformed message. 3.4.4.2 sizes
// the buffer properly (vnodeRefillMsgBody), so only the transaction id is at the end there.
func TestEncodeDropTableTail(t *testing.T) {
	const (
		vg   = int32(4)
		name = "d0"
		uid  = int64(-1000)
		suid = int64(2000)
	)
	for _, tc := range []struct {
		name    string
		withTxn bool
	}{
		{name: "3.3", withTxn: false},
		{name: "3.4", withTxn: true},
	} {
		b := EncodeDropTable(vg, name, uid, suid, true, tc.withTxn)
		t.Run(tc.name, func(t *testing.T) {
			// The head's length word is what the server trusts, so it has to describe every byte written.
			if declared := int(binary.BigEndian.Uint32(b)); declared != len(b) {
				t.Errorf("head declares %d bytes, the frame is %d", declared, len(b))
			}
			req, err := DecodeDropTbBatchReq(b[msgHeadLen:])
			if err != nil {
				t.Fatalf("decode the record a consumer would read: %v", err)
			}
			if len(req.Names) != 1 || req.Names[0] != name {
				t.Errorf("names = %v, want [%s]", req.Names, name)
			}
		})
	}

	// The 3.4 tail is eight bytes longer, and dropping either tail leaves a record that no longer decodes.
	short := EncodeDropTable(vg, name, uid, suid, true, true)
	if n33, n34 := len(EncodeDropTable(vg, name, uid, suid, true, false)), len(short); n34-n33 != 8 {
		t.Errorf("txnId costs %d bytes, want 8", n34-n33)
	}
	if _, err := DecodeDropTbBatchReq(short[msgHeadLen : len(short)-1]); err == nil {
		t.Error("a frame missing a byte of its tail decoded anyway")
	}
}
