package errs

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// pinned are the codes the driver branches on, written out as the server declares
// them. The module byte and the number are assembled from macros in taoserror.h,
// so a generated table that resolves a module wrongly is caught here rather than
// in production when a retry decision goes the wrong way.
//
// Values were taken from the compiled header (TestAgainstCOracle) and agree at the
// ver-3.3.6.0 and ver-3.4.4.2-21 tags.
// code spells a pinned value the way the server does, on the wire: the header
// field is uint32 and Code is int32, so the bit pattern is written and converted
// rather than a decimal that would not fit as a literal.
func code(raw uint32) Code { return Code(int32(raw)) }

var pinned = map[string]Code{
	"TSDB_CODE_RPC_NETWORK_UNAVAIL":    code(0x8000000B),
	"TSDB_CODE_RPC_FQDN_ERROR":         code(0x80000015),
	"TSDB_CODE_RPC_BROKEN_LINK":        code(0x80000018),
	"TSDB_CODE_RPC_TIMEOUT":            code(0x80000019),
	"TSDB_CODE_RPC_MSG_EXCCED_LIMIT":   code(0x8000002B),
	"TSDB_CODE_VERSION_NOT_COMPATIBLE": code(0x8000011E),
	"TSDB_CODE_INVALID_SIGNATURE":      code(0x80000141),
	"TSDB_CODE_SDB_OBJ_NOT_THERE":      code(0x80000323),
	"TSDB_CODE_MND_DNODE_NOT_EXIST":    code(0x80000331),
	"TSDB_CODE_MND_AUTH_FAILURE":       code(0x80000357),
	"TSDB_CODE_VND_STOPPED":            code(0x80000529),
	"TSDB_CODE_QRY_NOT_READY":          code(0x80000707),
	"TSDB_CODE_SYN_RESTORING":          code(0x80000914),
}

func TestGeneratedMatchesPinned(t *testing.T) {
	tests := []struct {
		got  Code
		name string
	}{
		{RpcNetworkUnavail, "TSDB_CODE_RPC_NETWORK_UNAVAIL"},
		{RpcFqdnError, "TSDB_CODE_RPC_FQDN_ERROR"},
		{RpcBrokenLink, "TSDB_CODE_RPC_BROKEN_LINK"},
		{RpcTimeout, "TSDB_CODE_RPC_TIMEOUT"},
		{RpcMsgExccedLimit, "TSDB_CODE_RPC_MSG_EXCCED_LIMIT"},
		{VersionNotCompatible, "TSDB_CODE_VERSION_NOT_COMPATIBLE"},
		{InvalidSignature, "TSDB_CODE_INVALID_SIGNATURE"},
		{SdbObjNotThere, "TSDB_CODE_SDB_OBJ_NOT_THERE"},
		{MndDnodeNotExist, "TSDB_CODE_MND_DNODE_NOT_EXIST"},
		{MndAuthFailure, "TSDB_CODE_MND_AUTH_FAILURE"},
		{VndStopped, "TSDB_CODE_VND_STOPPED"},
		{QryNotReady, "TSDB_CODE_QRY_NOT_READY"},
		{SynRestoring, "TSDB_CODE_SYN_RESTORING"},
	}
	for _, tt := range tests {
		want, ok := pinned[tt.name]
		if !ok {
			t.Errorf("%s missing from the pinned table", tt.name)
			continue
		}
		if tt.got != want {
			t.Errorf("%s = %#010x, want %#010x", tt.name, uint32(tt.got), uint32(want))
		}
	}
}

// TestEveryGeneratedCodeHasBit31 checks the shape the whole scheme rests on:
// TAOS_DEF_ERROR_CODE ORs 0x80000000 in, so a positive code means the resolver
// misread a module.
func TestEveryGeneratedCodeHasBit31(t *testing.T) {
	for c, name := range namesByCode {
		if c >= 0 {
			t.Errorf("%s = %d, want a negative code", name, int32(c))
		}
	}
}

// TestCodeSpaceIsFlat pins the fact that the subsystem lives in the macro name,
// not the value: every code in taoserror.h is declared with TAOS_DEF_ERROR_CODE(0,
// n), so bits 16..23 are clear and the number alone identifies the error. A
// release that starts using the module argument would need errs.FromWire, the
// retry classification, and this test to change together.
func TestCodeSpaceIsFlat(t *testing.T) {
	tests := []struct {
		c    Code
		want uint32
	}{
		{RpcNetworkUnavail, 0x8000000B},
		{MndAuthFailure, 0x80000357},
		{VndStopped, 0x80000529},
		{SynRestoring, 0x80000914},
	}
	for _, tt := range tests {
		if uint32(tt.c)&0x00FF0000 != 0 {
			t.Errorf("%s = %#08x, want bits 16..23 clear", tt.c.Name(), uint32(tt.c))
		}
		if uint32(tt.c) != tt.want {
			t.Errorf("%s = %#08x, want %#08x", tt.c.Name(), uint32(tt.c), tt.want)
		}
	}
}

func TestFromWire(t *testing.T) {
	// The C client compares the header's uint32 against negative int32 constants;
	// the bit pattern is the contract.
	if got := FromWire(0x8000000B); got != RpcNetworkUnavail {
		t.Errorf("FromWire(0x8000000b) = %v, want RpcNetworkUnavail", got)
	}
	if got := FromWire(0); got != Success {
		t.Errorf("FromWire(0) = %v, want Success", got)
	}
	if err := FromWire(0).Err(); err != nil {
		t.Errorf("Success.Err() = %v, want nil", err)
	}
}

func TestErrRoundTripsThroughErrorsIs(t *testing.T) {
	wrapped := fmt.Errorf("connect: %w", MndAuthFailure)
	if !errors.Is(wrapped, MndAuthFailure) {
		t.Errorf("errors.Is failed for %v", wrapped)
	}
	if errors.Is(wrapped, RpcTimeout) {
		t.Error("errors.Is matched the wrong code")
	}
	if err := Success.Err(); err != nil {
		t.Errorf("Success.Err() = %v, want nil", err)
	}
	if err := Failed.Err(); err == nil {
		t.Error("Failed.Err() = nil, want an error")
	}
}

func TestMessage(t *testing.T) {
	if got := RpcNetworkUnavail.Message(); got != "Unable to establish connection" {
		t.Errorf("RpcNetworkUnavail.Message() = %q", got)
	}
	if got := MndAuthFailure.Message(); got != "Authentication failure" {
		t.Errorf("MndAuthFailure.Message() = %q", got)
	}
	// tstrerror returns "" for a code terror.c does not list, and this one exists
	// only as an alias.
	const unknown = Code(-2147483647)
	if got := unknown.Message(); got != "" {
		t.Errorf("unknown.Message() = %q, want empty", got)
	}
}

func TestName(t *testing.T) {
	if got := RpcBrokenLink.Name(); got != "TSDB_CODE_RPC_BROKEN_LINK" {
		t.Errorf("RpcBrokenLink.Name() = %q", got)
	}
	const unknown = Code(-2147483647)
	if got := unknown.Name(); got != "0x80000001" {
		t.Errorf("unknown.Name() = %q, want 0x80000001", got)
	}
}

func TestErrorText(t *testing.T) {
	got := RpcTimeout.Error()
	for _, want := range []string{"Conn read timeout", "TSDB_CODE_RPC_TIMEOUT", "0x80000019"} {
		if !strings.Contains(got, want) {
			t.Errorf("Error() = %q, missing %q", got, want)
		}
	}
	// A code with no upstream message still has to say what it is.
	const unknown = Code(-2147483647)
	if !strings.Contains(unknown.Error(), "0x80000001") {
		t.Errorf("unknown.Error() = %q", unknown.Error())
	}
}

func TestSystemErrno(t *testing.T) {
	// TAOS_SYSTEM_ERROR(ECONNREFUSED) is what the C client reports for a socket
	// failure, and tstrerror routes it to strerror rather than the table.
	sysErr := code(0x80FF0000 | uint32(syscall.ECONNREFUSED))
	if !sysErr.IsSystemErrno() {
		t.Fatalf("%#010x not recognised as a system errno", uint32(sysErr))
	}
	eno, ok := sysErr.Eno()
	if !ok || eno != syscall.ECONNREFUSED {
		t.Errorf("Eno() = %v, %v; want ECONNREFUSED, true", eno, ok)
	}
	if got := sysErr.Message(); got != syscall.ECONNREFUSED.Error() {
		t.Errorf("Message() = %q, want %q", got, syscall.ECONNREFUSED.Error())
	}
	if MndAuthFailure.IsSystemErrno() {
		t.Error("MndAuthFailure misclassified as a system errno")
	}
	if _, ok := RpcTimeout.Eno(); ok {
		t.Error("RpcTimeout reported an errno")
	}
}

func TestLookup(t *testing.T) {
	if got := Lookup(0); got != "success" {
		t.Errorf("Lookup(0) = %q, want success", got)
	}
	got := Lookup(0x80000357)
	if !strings.Contains(got, "TSDB_CODE_MND_AUTH_FAILURE") ||
		!strings.Contains(got, "Authentication failure") {
		t.Errorf("Lookup(0x80000357) = %q", got)
	}
}

// TestTableIsLargeEnough guards against a generator that silently stops early:
// TDengine declares well over a thousand codes, and a truncated table would make
// real server errors look unknown.
func TestTableIsLargeEnough(t *testing.T) {
	if len(namesByCode) < 1100 {
		t.Errorf("namesByCode has %d entries, expected the full taoserror.h table", len(namesByCode))
	}
	if len(messagesByCode) < 1100 {
		t.Errorf("messagesByCode has %d entries, expected a message for nearly every code",
			len(messagesByCode))
	}
}

// TestAgainstCOracle recompiles taoserror.h and compares the compiler's values
// with the generated table.
//
// TDENGINE_SRC=~/Work/go/src/github.com/taosdata/TDengine go test ./errs/
func TestAgainstCOracle(t *testing.T) {
	src := os.Getenv("TDENGINE_SRC")
	if src == "" {
		t.Skip("set TDENGINE_SRC to a TDengine checkout to run the C oracle")
	}
	cc, err := exec.LookPath("cc")
	if err != nil {
		t.Skipf("no C compiler: %v", err)
	}
	header := filepath.Join(src, "include", "util", "taoserror.h")
	if _, err := os.Stat(header); err != nil {
		t.Skipf("no %s: %v", header, err)
	}
	gen, err := filepath.Abs(filepath.Join("..", "gen", "gen_errs.py"))
	if err != nil {
		t.Fatalf("locate the generator: %v", err)
	}
	if _, err := os.Stat(gen); err != nil {
		t.Skipf("run this test from the repository: %v", err)
	}

	dir := t.TempDir()
	csrc := filepath.Join(dir, "oracle.c")
	if out, err := exec.Command("python3", gen, "--src", src, "--oracle-c", csrc).CombinedOutput(); err != nil {
		t.Fatalf("gen_errs.py --oracle-c: %v\n%s", err, out)
	}
	bin := filepath.Join(dir, "oracle")
	if out, err := exec.Command(cc, "-I", filepath.Dir(header), "-o", bin, csrc).CombinedOutput(); err != nil {
		t.Fatalf("compile oracle: %v\n%s", err, out)
	}
	out, err := exec.Command(bin).Output()
	if err != nil {
		t.Fatalf("run oracle: %v", err)
	}

	cvals := map[string]int32{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		var v int64
		if _, err := fmt.Sscanf(f[1], "%d", &v); err != nil {
			t.Fatalf("oracle line %q: %v", line, err)
		}
		cvals[f[0]] = int32(v)
	}
	if len(cvals) < 1000 {
		t.Fatalf("oracle produced %d values, expected the full table", len(cvals))
	}

	var mismatch []string
	for name, want := range pinned {
		got, ok := cvals[name]
		if !ok {
			mismatch = append(mismatch, name+" absent from the compiled header")
			continue
		}
		if got != int32(want) {
			mismatch = append(mismatch, fmt.Sprintf("%s: C %#010x != table %#010x",
				name, uint32(got), uint32(want)))
		}
	}
	if len(mismatch) > 0 {
		t.Errorf("C oracle disagrees with the pinned table:\n  %s", strings.Join(mismatch, "\n  "))
	}
	t.Logf("oracle checked %d compiled codes against %d pinned", len(cvals), len(pinned))
}
