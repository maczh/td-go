package proto

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/wire"
)

// The USE DB goldens below come from ./gen/golden_usedb.py, a Python transcription of
// tSerializeSUseDbReq and tSerializeSUseDbRspImp (tmsg.c:8344, :11024) written without reading this
// package, so agreement means two transcriptions of the C agree rather than that one bug matches
// another. Refresh them with `make golden`.

const goldUseDbReq = "1d00000004312e64006400000000000000ffffffff0000000000000000000000" +
	"00" // 33 bytes

const goldUseDbReqStale = "1d00000004312e6400640000000000000007000000030000000068e5cf8b0100" +
	"00" // 33 bytes

const goldUseDbRsp336 = "2708000004312e64006400000000000000070000000300000000000000000300" +
	"0000000000005555555500018e178101646e6f64653100000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000081010000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000008101000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000810100" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000810100000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000010000000400000056555555abaaaaaa01028e178101646e6f6465" +
	"3200000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000000000000000000000000000000000000000000000008e178101" +
	"646e6f6465330000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000008101000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000810100000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000081010000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000000000000000000000000200000005000000acaaaaaaffffffff" +
	"04058e1781016430000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000008e178101643100000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000008e17810164320000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"00000000000000000000000000000000008e1781016433000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000000000000000000000000000000000008e178101643400000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000068e5cf8b010000" // 2091 bytes

const goldUseDbRsp344 = "2908000004312e64006400000000000000070000000300000000000000000300" +
	"0000000000005555555500018e178101646e6f64653100000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000081010000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000008101000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000810100" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000810100000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000010000000400000056555555abaaaaaa01028e178101646e6f6465" +
	"3200000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000000000000000000000000000000000000000000000008e178101" +
	"646e6f6465330000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000008101000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000810100000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000081010000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000000000000000000000000200000005000000acaaaaaaffffffff" +
	"04058e1781016430000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000008e178101643100000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000008e17810164320000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"00000000000000000000000000000000008e1781016433000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000000000000000000000000000000000008e178101643400000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000068e5cf8b0100000101" // 2093 bytes

const goldUseDbRspCurrent = "2800000004312e64006400000000000000070000000000000000000000000000" +
	"00000068e5cf8b0100000000" // 44 bytes

// The three vgroups the generator laid out, which tile the whole hash space the way mndCreateDb's
// intervals do (mndVgroup.c:1173-1177).
func wantVgroups() []VgroupInfo {
	return []VgroupInfo{
		{
			VGID: 3, HashBegin: 0, HashEnd: 1431655765, NumOfTable: 1,
			EpSet: transport.EpSet{InUse: 0, Eps: []transport.Ep{{FQDN: "dnode1", Port: 6030}}},
		},
		{
			VGID: 4, HashBegin: 1431655766, HashEnd: 2863311531, NumOfTable: 2,
			EpSet: transport.EpSet{InUse: 1, Eps: []transport.Ep{
				{FQDN: "dnode2", Port: 6030}, {FQDN: "dnode3", Port: 6030},
			}},
		},
		{
			VGID: 5, HashBegin: 2863311532, HashEnd: 4294967295, NumOfTable: 0,
			EpSet: transport.EpSet{InUse: 4, Eps: []transport.Ep{
				{FQDN: "d0", Port: 6030}, {FQDN: "d1", Port: 6030}, {FQDN: "d2", Port: 6030},
				{FQDN: "d3", Port: 6030}, {FQDN: "d4", Port: 6030},
			}},
		},
	}
}

func TestUseDbReqGolden(t *testing.T) {
	tests := []struct {
		name string
		req  UseDbReq
		hex  string
	}{
		{
			// A cold client: the qualified name, no uid, and the version that forces the mnode to
			// answer with the whole layout instead of nothing (mndDb.c:2490-2492).
			name: "first use",
			req:  UseDbReq{DBFName: "1.d", DBID: 100, VGVersion: InvalidVGVersion},
			hex:  goldUseDbReq,
		},
		{
			name: "cached stamps",
			req: UseDbReq{
				DBFName: "1.d", DBID: 100, VGVersion: 7, NumOfTable: 3,
				StateTs: 1700000000000,
			},
			hex: goldUseDbReqStale,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.req.Encode()
			want := mustHex(t, tt.hex)
			if string(got) != string(want) {
				t.Errorf("Encode() = %s, want %s", hex.EncodeToString(got), tt.hex)
			}
			// The request is a scope with no SMsgHead in front of it, so its own length prefix has to
			// account for exactly its own bytes.
			if n := binary.LittleEndian.Uint32(got); int(n) != len(got)-4 {
				t.Errorf("scope length %d, body is %d bytes after the prefix", n, len(got)-4)
			}
		})
	}
}

// TestUseDbReqRoundTrip feeds the golden back through the request decoder's field order, which is the
// same list (tmsg.c:8369). A request td-go writes has to be one the mnode can read.
func TestUseDbReqRoundTrip(t *testing.T) {
	req := &UseDbReq{DBFName: "1.d", DBID: 100, VGVersion: InvalidVGVersion}
	body := req.Encode()

	d := wire.NewDecoder(body)
	d.Start()
	if got := d.CStr(); got != "1.d" {
		t.Errorf("db = %q, want %q", got, "1.d")
	}
	if got := d.I64(); got != 100 {
		t.Errorf("dbId = %d, want 100", got)
	}
	if got := d.I32(); got != -1 {
		t.Errorf("vgVersion = %d, want -1", got)
	}
	if got := d.I32(); got != 0 {
		t.Errorf("numOfTable = %d, want 0", got)
	}
	if got := d.I64(); got != 0 {
		t.Errorf("stateTs = %d, want 0", got)
	}
	if !d.IsEnd() {
		t.Errorf("%d bytes left after the last field", d.Remaining())
	}
	if err := d.Err(); err != nil {
		t.Fatalf("decode: %v", err)
	}
}

// TestUseDbRspBothGenerations is the load-bearing test of this file: two servers, one decoder.
func TestUseDbRspBothGenerations(t *testing.T) {
	for _, tt := range []struct {
		name      string
		hex       string
		wantTail  bool
		wantFlags uint8
		wantPrec  int8
	}{
		// 3.3.6.0 stops after stateTs (tag tmsg.c:5127-5128); 3.4 appends the two tail fields behind
		// tDecodeIsEnd guards (tmsg.c:11044-11045).
		{name: "3.3.6.0", hex: goldUseDbRsp336, wantTail: false, wantFlags: 0, wantPrec: 0},
		{name: "3.4.4", hex: goldUseDbRsp344, wantTail: true, wantFlags: 1, wantPrec: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rsp, err := DecodeUseDbRsp(mustHex(t, tt.hex))
			if err != nil {
				t.Fatalf("DecodeUseDbRsp: %v", err)
			}
			if rsp.DBFName != "1.d" {
				t.Errorf("DBFName = %q, want %q", rsp.DBFName, "1.d")
			}
			if rsp.DBID != 100 || rsp.VGVersion != 7 {
				t.Errorf("DBID/VGVersion = %d/%d, want 100/7", rsp.DBID, rsp.VGVersion)
			}
			if rsp.HashPrefix != 0 || rsp.HashSuffix != 0 || rsp.HashMethod != 0 {
				t.Errorf("hash settings = %d/%d/%d, want 0/0/0",
					rsp.HashPrefix, rsp.HashSuffix, rsp.HashMethod)
			}
			if rsp.ErrCode != 0 {
				t.Errorf("ErrCode = %#08x, want 0", uint32(rsp.ErrCode))
			}
			if rsp.StateTs != 1700000000000 {
				t.Errorf("StateTs = %d, want 1700000000000", rsp.StateTs)
			}
			if rsp.HasTail != tt.wantTail {
				t.Errorf("HasTail = %v, want %v", rsp.HasTail, tt.wantTail)
			}
			if rsp.Flags != tt.wantFlags || rsp.Precision != tt.wantPrec {
				t.Errorf("Flags/Precision = %d/%d, want %d/%d",
					rsp.Flags, rsp.Precision, tt.wantFlags, tt.wantPrec)
			}
			if got := rsp.Mounted(); (tt.wantFlags&1 != 0) != got {
				t.Errorf("Mounted() = %v, want %v", got, tt.wantFlags&1 != 0)
			}
			checkVgroups(t, rsp.Vgroups, wantVgroups())
		})
	}

	// The one property that makes a single decoder correct rather than permissive: the two replies carry
	// the same fields at the same offsets, and 3.4 only appends. The scope length in front of them moves
	// by the size of the tail, which is the whole difference between the fixtures.
	a, b := mustHex(t, goldUseDbRsp336), mustHex(t, goldUseDbRsp344)
	if len(b)-len(a) != 2 {
		t.Fatalf("the tail is %d bytes, want 2 (u8 flags + i8 precision)", len(b)-len(a))
	}
	if string(a[4:]) != string(b[4:len(b)-2]) {
		t.Errorf("the two replies disagree before the tail")
	}
	if n336, n344 := le32(a), le32(b); int(n344)-int(n336) != 2 {
		t.Errorf("scope lengths %d and %d do not differ by the tail", n336, n344)
	}
}

func le32(b []byte) uint32 { return binary.LittleEndian.Uint32(b) }

func checkVgroups(t *testing.T, got, want []VgroupInfo) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d vgroups, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].VGID != want[i].VGID || got[i].HashBegin != want[i].HashBegin ||
			got[i].HashEnd != want[i].HashEnd || got[i].NumOfTable != want[i].NumOfTable {
			t.Errorf("vgroup %d = %+v, want %+v", i, got[i], want[i])
		}
		if got[i].EpSet.InUse != want[i].EpSet.InUse {
			t.Errorf("vgroup %d inUse = %d, want %d", i, got[i].EpSet.InUse, want[i].EpSet.InUse)
		}
		if len(got[i].EpSet.Eps) != len(want[i].EpSet.Eps) {
			t.Errorf("vgroup %d has %d endpoints, want %d",
				i, len(got[i].EpSet.Eps), len(want[i].EpSet.Eps))
			continue
		}
		for j := range want[i].EpSet.Eps {
			if got[i].EpSet.Eps[j] != want[i].EpSet.Eps[j] {
				t.Errorf("vgroup %d ep %d = %v, want %v",
					i, j, got[i].EpSet.Eps[j], want[i].EpSet.Eps[j])
			}
		}
	}
	// Every vgroup's endpoint set occupies EpSetLen bytes whether its slots are filled or not
	// (tmsg.c:238), which is what lets a caller step over a set it has no use for.
	if n := len(want[0].EpSet.Eps); n != 1 {
		t.Errorf("first vgroup has %d endpoints, want 1", n)
	}
}

// TestUseDbRspRoundTrip decodes a golden and writes it back, which must reproduce the bytes. It covers
// the encoder internal/faked will use to answer a native client, and it catches a field the decoder
// reads in the wrong place even when the decode itself looked plausible.
func TestUseDbRspRoundTrip(t *testing.T) {
	for _, tt := range []struct {
		name string
		hex  string
	}{
		{"3.3.6.0", goldUseDbRsp336},
		{"3.4.4", goldUseDbRsp344},
		{"cache current", goldUseDbRspCurrent},
	} {
		t.Run(tt.name, func(t *testing.T) {
			raw := mustHex(t, tt.hex)
			rsp, err := DecodeUseDbRsp(raw)
			if err != nil {
				t.Fatalf("DecodeUseDbRsp: %v", err)
			}
			if got := EncodeUseDbRsp(rsp); string(got) != string(raw) {
				t.Errorf("re-encoded to %s, want %s", hex.EncodeToString(got), tt.hex)
			}
		})
	}
}

// TestUseDbRspCacheCurrent pins the meaning of an empty vgroup list, because reading it as "this
// database has no vgroups" would make every write fail against a healthy cache.
func TestUseDbRspCacheCurrent(t *testing.T) {
	rsp, err := DecodeUseDbRsp(mustHex(t, goldUseDbRspCurrent))
	if err != nil {
		t.Fatalf("DecodeUseDbRsp: %v", err)
	}
	if len(rsp.Vgroups) != 0 {
		t.Errorf("%d vgroups, want none", len(rsp.Vgroups))
	}
	if rsp.VGVersion != 7 || rsp.DBID != 100 {
		t.Errorf("stamps DBID/VGVersion = %d/%d, want 100/7", rsp.DBID, rsp.VGVersion)
	}
	if !rsp.HasTail || rsp.Flags != 0 || rsp.Precision != 0 {
		t.Errorf("tail = %v/%d/%d, want true/0/0", rsp.HasTail, rsp.Flags, rsp.Precision)
	}
}

// TestUseDbRspTruncated walks every cut of the fixtures. The decoder must report the truncation, and
// must not panic or allocate on a count it never got the bytes for.
func TestUseDbRspTruncated(t *testing.T) {
	for _, tt := range []struct{ name, hex string }{
		{"3.3.6.0", goldUseDbRsp336},
		{"3.4.4", goldUseDbRsp344},
	} {
		raw := mustHex(t, tt.hex)
		for cut := 1; cut < len(raw); cut++ {
			_, err := DecodeUseDbRsp(raw[:cut])
			if err == nil {
				t.Fatalf("%s truncated to %d bytes decoded cleanly", tt.name, cut)
			}
			if !errors.Is(err, ErrBadUseDbRsp) {
				t.Fatalf("%s truncated to %d bytes: err = %v, want ErrBadUseDbRsp", tt.name, cut, err)
			}
		}
	}
}

// forgeRsp writes a USE DB reply body with the head fields of a real one and a caller-supplied tail,
// which is how the bound checks get tested with bytes no honest server would send.
func forgeRsp(vgNum int32, dbFName string, vgroups []VgroupInfo, tail func(*wire.Encoder)) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(dbFName)
	e.I64(100)
	e.I32(7)
	e.I32(vgNum)
	e.I16(0)
	e.I16(0)
	e.I8(0)
	for _, vg := range vgroups {
		e.I32(vg.VGID)
		e.U32(vg.HashBegin)
		e.U32(vg.HashEnd)
		transport.EncodeSEpSet(e, vg.EpSet)
		e.I32(vg.NumOfTable)
	}
	e.I32(0)
	e.I64(1700000000000)
	if tail != nil {
		tail(e)
	}
	e.End()
	return e.Bytes()
}

func TestUseDbRspHostileVgNum(t *testing.T) {
	// The C allocates vgNum entries before it reads a single one (tmsg.c:11133-11134). A count that the
	// bytes cannot back has to be refused here, or one reply becomes an arbitrary allocation.
	for _, n := range []int32{-1, 0x7fffffff, 1 << 20} {
		_, err := DecodeUseDbRsp(forgeRsp(n, "1.d", nil, nil))
		if !errors.Is(err, ErrBadUseDbRsp) {
			t.Errorf("vgNum %d: err = %v, want ErrBadUseDbRsp", n, err)
		}
	}

	// A count the scope could carry, but whose entries stop halfway, is still a malformed reply.
	vg := wantVgroups()[0]
	body := forgeRsp(2, "1.d", []VgroupInfo{vg}, nil)
	if _, err := DecodeUseDbRsp(body); !errors.Is(err, ErrBadUseDbRsp) {
		t.Errorf("two claimed vgroups in one vgroup's bytes: err = %v, want ErrBadUseDbRsp", err)
	}
}

func TestUseDbRspDBNameTooLong(t *testing.T) {
	// TSDB_DB_FNAME_LEN is a fixed array of 77 bytes, so a name of 77 characters cannot have come from
	// taosd; the decoder cuts its own loss off rather than trusting the field (tdef.h:316).
	long := "1." + strings.Repeat("d", dbFNameMaxLen)
	if _, err := DecodeUseDbRsp(forgeRsp(0, long, nil, nil)); !errors.Is(err, ErrBadUseDbRsp) {
		t.Errorf("%d-character db name: err = %v, want ErrBadUseDbRsp", len(long), err)
	}

	// The longest legal name decodes, and a name that is long but valid is not an error.
	ok := "1." + strings.Repeat("d", dbFNameMaxLen-3)
	rsp, err := DecodeUseDbRsp(forgeRsp(0, ok, nil, nil))
	if err != nil {
		t.Fatalf("%d-character db name: %v", len(ok), err)
	}
	if rsp.DBFName != ok {
		t.Errorf("DBFName = %q, want %q", rsp.DBFName, ok)
	}
}

// TestUseDbRspTailAbsentAndPartial covers the case a 3.4 server cannot produce but a truncated one can:
// the flags byte with no precision behind it. HasTail is set by the first gate, so the second read has
// to leave Precision alone rather than fail.
func TestUseDbRspTailAbsentAndPartial(t *testing.T) {
	vgs := wantVgroups()

	rsp, err := DecodeUseDbRsp(forgeRsp(int32(len(vgs)), "1.d", vgs, nil))
	if err != nil {
		t.Fatalf("no tail: %v", err)
	}
	if rsp.HasTail {
		t.Errorf("HasTail = true for a reply that ends at stateTs")
	}

	rsp, err = DecodeUseDbRsp(forgeRsp(int32(len(vgs)), "1.d", vgs, func(e *wire.Encoder) {
		e.U8(1)
	}))
	if err != nil {
		t.Fatalf("flags only: %v", err)
	}
	if !rsp.HasTail || rsp.Flags != 1 || rsp.Precision != 0 {
		t.Errorf("flags-only tail decoded as %+v", rsp)
	}
}

// TestDecodeUseDbReq reads back what a driver writes, which is how the fake knows which database a
// connection is asking about and whether its cache is already current (mndDb.c:2490).
func TestDecodeUseDbReq(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		want UseDbReq
	}{
		{
			// The inserter's first look at a database whose uid it learned from CONNECT: the name and
			// the uid, and the version that forces the mnode to send the whole layout (mndDb.c:2490-2492).
			name: "first use",
			hex:  goldUseDbReq,
			want: UseDbReq{DBFName: "1.d", DBID: 100, VGVersion: InvalidVGVersion},
		},
		{
			// A driver that has the database cached sends the four stamps back, and an unchanged
			// database is answered with no vgroup list at all.
			name: "warm",
			hex:  goldUseDbReqStale,
			want: UseDbReq{DBFName: "1.d", DBID: 100, VGVersion: 7, NumOfTable: 3, StateTs: 1700000000000},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			full := mustHex(t, tt.hex)
			got, err := DecodeUseDbReq(full)
			if err != nil {
				t.Fatalf("DecodeUseDbReq: %v", err)
			}
			if !reflect.DeepEqual(got, &tt.want) {
				t.Errorf("DecodeUseDbReq() = %+v, want %+v", got, tt.want)
			}
			if again := got.Encode(); !bytes.Equal(again, full) {
				t.Errorf("re-encoding the request changed it\n got %x\nwant %x", again, full)
			}
		})
	}
}

func TestDecodeUseDbReqRejects(t *testing.T) {
	full := mustHex(t, goldUseDbReqStale)

	// The scope lies about its length, so a reader following it runs past the message.
	over := append([]byte(nil), full...)
	binary.LittleEndian.PutUint32(over, uint32(len(over)+8))
	if _, err := DecodeUseDbReq(over); !errors.Is(err, ErrBadUseDbReq) {
		t.Errorf("an oversized scope: error = %v, want it to wrap %v", err, ErrBadUseDbReq)
	}

	// A name longer than TSDB_DB_FNAME_LEN cannot have come from taosd, whose fixed array refuses it
	// (tencode.h:508-528).
	e := wire.NewEncoder()
	e.Start()
	e.CStr(strings.Repeat("d", dbFNameMaxLen+1))
	e.I64(0)
	e.I32(-1)
	e.I32(0)
	e.I64(0)
	e.End()
	if _, err := DecodeUseDbReq(e.Bytes()); !errors.Is(err, ErrBadUseDbReq) {
		t.Errorf("a %d character database name: error = %v, want it to wrap %v",
			dbFNameMaxLen+1, err, ErrBadUseDbReq)
	}

	// Cut before each field so the decoder cannot have read the whole list.
	for _, cut := range []int{0, 1, 4, 5, 13, 17, 21, len(full) - 1} {
		if cut >= len(full) {
			continue
		}
		if _, err := DecodeUseDbReq(full[:cut]); !errors.Is(err, ErrBadUseDbReq) {
			t.Errorf("truncating to %d bytes: error = %v, want it to wrap %v", cut, err, ErrBadUseDbReq)
		}
	}
}
