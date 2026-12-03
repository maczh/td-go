package msgtype

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// pinned lists every type the driver sends, with the value the C compiler itself
// assigned in each target release.
//
// The numbers came from the oracle described in TestAgainstCOracle, run against
// the ver-3.3.6.0 and ver-3.4.4.2-21 copies of include/common/tmsgdef.h. Both
// tags agree on all of them, which is what lets one table serve both protocol
// generations.
var pinned = map[string]Type{
	"TDMT_MND_CONNECT":           0x0101,
	"TDMT_MND_CREATE_DB":         0x0133,
	"TDMT_MND_DROP_DB":           0x0135,
	"TDMT_MND_USE_DB":            0x0137,
	"TDMT_MND_ALTER_DB":          0x0139,
	"TDMT_MND_TABLE_META":        0x0151,
	"TDMT_MND_TMQ_SUBSCRIBE":     0x0171,
	"TDMT_MND_TMQ_ASK_EP":        0x0173,
	"TDMT_MND_TMQ_HB":            0x0177,
	"TDMT_MND_HEARTBEAT":         0x0191,
	"TDMT_MND_SYSTABLE_RETRIEVE": 0x0197,
	"TDMT_MND_SERVER_VERSION":    0x01A9,
	"TDMT_VND_SUBMIT":            0x0201,
	"TDMT_VND_CREATE_TABLE":      0x0203,
	"TDMT_VND_DROP_TABLE":        0x0207,
	"TDMT_VND_TABLE_META":        0x020B,
	"TDMT_VND_CREATE_STB":        0x0213,
	"TDMT_VND_ALTER_STB":         0x0215,
	"TDMT_VND_DELETE":            0x0243,
	"TDMT_VND_TMQ_DELETE_SUB":    0x0803,
	"TDMT_VND_TMQ_COMMIT_OFFSET": 0x0805,
	"TDMT_VND_TMQ_SEEK":          0x0807,
	"TDMT_VND_TMQ_CONSUME":       0x080D,
}

func TestGeneratedMatchesPinned(t *testing.T) {
	tests := []struct {
		got  Type
		name string
	}{
		{MndConnect, "TDMT_MND_CONNECT"},
		{MndCreateDb, "TDMT_MND_CREATE_DB"},
		{MndDropDb, "TDMT_MND_DROP_DB"},
		{MndUseDb, "TDMT_MND_USE_DB"},
		{MndAlterDb, "TDMT_MND_ALTER_DB"},
		{MndTableMeta, "TDMT_MND_TABLE_META"},
		{MndTmqSubscribe, "TDMT_MND_TMQ_SUBSCRIBE"},
		{MndTmqAskEp, "TDMT_MND_TMQ_ASK_EP"},
		{MndTmqHb, "TDMT_MND_TMQ_HB"},
		{MndHeartbeat, "TDMT_MND_HEARTBEAT"},
		{MndSystableRetrieve, "TDMT_MND_SYSTABLE_RETRIEVE"},
		{MndServerVersion, "TDMT_MND_SERVER_VERSION"},
		{VndSubmit, "TDMT_VND_SUBMIT"},
		{VndCreateTable, "TDMT_VND_CREATE_TABLE"},
		{VndDropTable, "TDMT_VND_DROP_TABLE"},
		{VndTableMeta, "TDMT_VND_TABLE_META"},
		{VndCreateStb, "TDMT_VND_CREATE_STB"},
		{VndAlterStb, "TDMT_VND_ALTER_STB"},
		{VndDelete, "TDMT_VND_DELETE"},
		{VndTmqDeleteSub, "TDMT_VND_TMQ_DELETE_SUB"},
		{VndTmqCommitOffset, "TDMT_VND_TMQ_COMMIT_OFFSET"},
		{VndTmqSeek, "TDMT_VND_TMQ_SEEK"},
		{VndTmqConsume, "TDMT_VND_TMQ_CONSUME"},
	}
	for _, tt := range tests {
		want, ok := pinned[tt.name]
		if !ok {
			t.Errorf("%s is not in the pinned table", tt.name)
			continue
		}
		if tt.got != want {
			t.Errorf("%s = %#06x, want %#06x", tt.name, uint32(tt.got), uint32(want))
		}
	}
}

// TestResponseConstantsFollowRequests pins the rule transport pairs replies with:
// a response type is its request type plus one. The names are spelled out so a
// generator that miscounts a pair shows up as a wrong constant rather than an
// identity that holds by construction.
func TestResponseConstantsFollowRequests(t *testing.T) {
	tests := []struct {
		req, rsp Type
		name     string
	}{
		{MndConnect, MndConnectRsp, "connect"},
		{MndUseDb, MndUseDbRsp, "use-db"},
		{MndHeartbeat, MndHeartbeatRsp, "heartbeat"},
		{MndServerVersion, MndServerVersionRsp, "server-version"},
		{VndSubmit, VndSubmitRsp, "submit"},
		{VndTmqConsume, VndTmqConsumeRsp, "tmq-consume"},
		{VndTmqCommitOffset, VndTmqCommitOffsetRsp, "tmq-commit-offset"},
		{VndTmqSeek, VndTmqSeekRsp, "tmq-seek"},
		{VndTmqDeleteSub, VndTmqDeleteSubRsp, "tmq-delete-sub"},
		{MndTmqAskEp, MndTmqAskEpRsp, "tmq-ask-ep"},
	}
	for _, tt := range tests {
		if tt.rsp != tt.req+1 {
			t.Errorf("%s: rsp %#06x != req %#06x + 1", tt.name, uint32(tt.rsp), uint32(tt.req))
		}
		if got := tt.req.Rsp(); got != tt.rsp {
			t.Errorf("%s: Rsp() = %#06x, want %#06x", tt.name, uint32(got), uint32(tt.rsp))
		}
	}
}

// TestPinnedResponsesAreNamed checks the table covers the response half of every
// pair, so an unexpected reply is reported by name instead of as a bare number.
func TestPinnedResponsesAreNamed(t *testing.T) {
	for name, req := range pinned {
		if apiNames[req+1] == "" {
			t.Errorf("%s (%#06x) has no response entry at %#06x", name, uint32(req), uint32(req+1))
		}
	}
}

func TestString(t *testing.T) {
	if got := MndConnect.String(); got != "connect" {
		t.Errorf("MndConnect.String() = %q, want %q", got, "connect")
	}
	if got := VndSubmit.String(); got != "submit" {
		t.Errorf("VndSubmit.String() = %q, want %q", got, "submit")
	}
	// A type from a newer server must still be describable.
	const unknown = Type(0x0FFF)
	if got := unknown.String(); got != "msgtype(0x000fff)" {
		t.Errorf("unknown.String() = %q", got)
	}
}

// TestSegmentsStartBelowFirstMessage checks the generator replays
// TD_NEW_MSG_SEG correctly: the segment marker occupies (seg << 8), so the first
// message of a segment sits one above it.
func TestSegmentsStartBelowFirstMessage(t *testing.T) {
	if uint32(DndCreateMnode) != 0x0001 {
		t.Errorf("first dnode message = %#06x, want 0x0001", uint32(DndCreateMnode))
	}
	if uint32(MndConnect) != 0x0101 {
		t.Errorf("first mnode message = %#06x, want 0x0101", uint32(MndConnect))
	}
	if uint32(VndSubmit)&0xFF != 0x01 {
		t.Errorf("VndSubmit = %#06x, want offset 1 inside its segment", uint32(VndSubmit))
	}
}

// TestNoValueCollisions guards the name table: two types sharing a value would
// silently drop a name from apiNames, and a request whose response collided with
// an unrelated type would break transport's pairing rule.
func TestNoValueCollisions(t *testing.T) {
	seen := map[Type]string{}
	for typ, name := range apiNames {
		if prev, ok := seen[typ]; ok {
			t.Errorf("value %#06x is both %s and %s", uint32(typ), prev, name)
		}
		seen[typ] = name
	}
	if len(seen) != len(apiNames) {
		t.Errorf("apiNames has %d entries but %d distinct values", len(apiNames), len(seen))
	}
}

// TestAgainstCOracle recompiles the message list and compares the compiler's own
// values with the pinned table. It catches the ways a positional enumeration is
// replayed wrongly: a commented-out definition counted as live, a new segment, a
// definition the token scan misses.
//
// Needs a TDengine checkout and a C compiler, so it is opt-in:
//
//	TDENGINE_SRC=~/Work/go/src/github.com/taosdata/TDengine go test ./msgtype/
func TestAgainstCOracle(t *testing.T) {
	src := os.Getenv("TDENGINE_SRC")
	if src == "" {
		t.Skip("set TDENGINE_SRC to a TDengine checkout to run the C oracle")
	}
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skipf("no C compiler: %v", err)
	}
	header := filepath.Join(src, "include", "common", "tmsgdef.h")
	if _, err := os.Stat(header); err != nil {
		t.Skipf("no %s: %v", header, err)
	}
	gen, err := filepath.Abs(filepath.Join("..", "gen", "gen_msgtype.py"))
	if err != nil {
		t.Fatalf("locate the generator: %v", err)
	}
	if _, err := os.Stat(gen); err != nil {
		t.Skipf("run this test from the repository: %v", err)
	}

	dir := t.TempDir()
	csrc := filepath.Join(dir, "oracle.c")
	if out, err := exec.Command("python3", gen, "--header", header, "--oracle-c", csrc).CombinedOutput(); err != nil {
		t.Fatalf("gen_msgtype.py --oracle-c: %v\n%s", err, out)
	}
	bin := filepath.Join(dir, "oracle")
	if out, err := exec.Command(cc, "-I", filepath.Dir(header), "-o", bin, csrc).CombinedOutput(); err != nil {
		t.Fatalf("compile oracle: %v\n%s", err, out)
	}
	out, err := exec.Command(bin).Output()
	if err != nil {
		t.Fatalf("run oracle: %v", err)
	}

	cvals := map[string]uint64{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		var v uint64
		if _, err := fmt.Sscanf(fields[1], "%x", &v); err != nil {
			t.Fatalf("oracle line %q: %v", line, err)
		}
		cvals[fields[0]] = v
	}
	if len(cvals) == 0 {
		t.Fatal("oracle printed nothing")
	}

	var mismatch []string
	for name, want := range pinned {
		got, ok := cvals[name]
		if !ok {
			// The pinned response halves exist in the enum; a missing name means the
			// header no longer declares it, which is a protocol change worth seeing.
			mismatch = append(mismatch, name+" is absent from the compiled enum")
			continue
		}
		if got != uint64(want) {
			mismatch = append(mismatch, fmt.Sprintf("%s: C %#06x != table %#06x",
				name, got, uint32(want)))
		}
	}
	sort.Strings(mismatch)
	if len(mismatch) > 0 {
		t.Errorf("C oracle disagrees with the pinned table:\n  %s",
			strings.Join(mismatch, "\n  "))
	}
	t.Logf("oracle checked %d compiled constants against %d pinned", len(cvals), len(pinned))
}
