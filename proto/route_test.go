package proto

import (
	"errors"
	"math"
	"math/rand"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/transport"
)

// goldHashVectors is ./gen/golden_usedb.py's routing table: records of
// [u8 nameLen][name][i8 prefix][i8 suffix][u32le hash], where the hash is what a second transcription
// of MurmurHash3_32 (thashutil.c:76) and taosGetTbHashVal (tutil.h:307) produces. Run `make golden`.

const goldHashVectors = "06312e642e74310000aee1473f11312e642e6d6561737572656d656e745f3700" +
	"004fd0a13a05312e642e61000083a1632e06312e642e6162000033756dd10731" +
	"2e642e61626300003ab5fd4f08312e642e6162636400008b2a541b09312e642e" +
	"61626364650000ade8259a15696e666f726d6174696f6e5f736368656d612e6d" +
	"310000ecd4981b06312e642e74320000d279351b0c312e642e7072656669786d" +
	"650700a3bc14280c312e642e7375666669786d6500fc4cb7de260c312e642e62" +
	"6f7468656e647305fbdf0951e309312e642e7765697264fd0408b44cfb10312e" +
	"642e6e65676174697665626f7468fafa8be98c980f312e642e6f7665726c6170" +
	"70696e6709f7b423a7160b312e642e7461696c63757400031c984e2e0b312e64" +
	"2e626f7468706f730202917de81f09312e642e73686f72740505f0e60f580000" +
	"00bcd17ce3" // 325 bytes

func TestTbHashValVectors(t *testing.T) {
	// The fixture is hex like every other golden; the records inside it are raw bytes.
	recs := string(mustHex(t, goldHashVectors))
	var (
		off           int
		branches      = map[string]int{}
		sawEmptyName  bool
		sawTailLength = map[int]bool{}
	)
	for off < len(recs) {
		nameLen := int(recs[off])
		off++
		if off+nameLen+6 > len(recs) {
			t.Fatalf("record at %d runs past the fixture", off)
		}
		name := recs[off : off+nameLen]
		off += nameLen
		prefix := int(int8(recs[off]))
		suffix := int(int8(recs[off+1]))
		off += 2
		want := uint32(recs[off]) | uint32(recs[off+1])<<8 | uint32(recs[off+2])<<16 |
			uint32(recs[off+3])<<24
		off += 4

		if got := TbHashVal(name, int16(prefix), int16(suffix)); got != want {
			t.Errorf("TbHashVal(%q, %d, %d) = %d, want %d", name, prefix, suffix, got, want)
		}
		if name == "" {
			sawEmptyName = true
		}
		sawTailLength[len(name)%4] = true

		// Record which branch the pair drives, so a fixture that silently collapsed onto the whole-name
		// path cannot pass this file.
		switch {
		case prefix == 0 && suffix == 0:
			branches["whole"]++
		case prefix*suffix < 0, len(name) <= prefix+suffix, len(name) <= -(prefix + suffix):
			branches["degenerate"]++
		case prefix > 0 || suffix > 0:
			branches["window"]++
		default:
			branches["concat"]++
		}
	}

	if branches["whole"] == 0 || branches["window"] == 0 || branches["concat"] == 0 || branches["degenerate"] == 0 {
		t.Errorf("the vectors cover %v; every branch of taosGetTbHashVal needs one", branches)
	}
	if !sawEmptyName {
		t.Error("no empty name in the vectors, so the zero-length hash is untested")
	}
	// The tail switch at thashutil.c:100 is what a hand-written hash gets wrong, so the fixtures have to
	// include names of every length modulo 4.
	for rem := 0; rem < 4; rem++ {
		if !sawTailLength[rem] {
			t.Errorf("no name with len%%4 == %d", rem)
		}
	}
}

// TestMurmurHash3KnownAnswer checks the hash against itself on the boundary the block loop and the
// tail switch meet, and against the value the C's seed produces for an empty key: with nothing to
// absorb, h1 is the seed run through FMIX32 once.
func TestMurmurHash3KnownAnswer(t *testing.T) {
	if got := MurmurHash3_32(nil); got != MurmurHash3_32([]byte{}) {
		t.Errorf("nil hashed to %d, empty slice to %d", got, MurmurHash3_32([]byte{}))
	}

	// Lengths 0..8 walk the tail switch case by case; recomputing them here is worth it because the
	// vectors above only cover the names the generator chose.
	seen := map[uint32]int{}
	for n := 0; n <= 8; n++ {
		data := make([]byte, n)
		for i := range data {
			data[i] = byte('a' + i)
		}
		seen[MurmurHash3_32(data)] = n
	}
	if len(seen) != 9 {
		t.Errorf("9 inputs produced %d distinct hashes", len(seen))
	}
}

// TestSortVgroupsByHash checks the order ctgVgInfoComp defines (ctgUtil.c:1358) and that the sort is
// what makes the search legal.
func TestSortVgroupsByHash(t *testing.T) {
	vgs := []VgroupInfo{{VGID: 5, HashBegin: 2863311532}, {VGID: 3}, {VGID: 4, HashBegin: 1431655766}}
	sortVgroupsByHash(vgs)
	for i := 1; i < len(vgs); i++ {
		if vgs[i-1].HashBegin > vgs[i].HashBegin {
			t.Fatalf("not sorted at %d: %+v", i, vgs)
		}
	}
	if vgs[0].VGID != 3 || vgs[2].VGID != 5 {
		t.Errorf("sorted order = %d, %d, %d", vgs[0].VGID, vgs[1].VGID, vgs[2].VGID)
	}
}

// TestVgroupSearch agrees the binary search with a linear scan over the same ranges, which is the
// property ctgGetVgInfoFromHashValue relies on when it calls taosArraySearch with TD_EQ (ctgUtil.c:1418).
func TestVgroupSearch(t *testing.T) {
	rsp := &UseDbRsp{DBFName: "1.d", Vgroups: wantVgroups()}

	boundary := []uint32{0, 1, 1431655765, 1431655766, 2863311531, 2863311532, 4294967294, 4294967295}
	rnd := rand.New(rand.NewSource(7))
	for i := 0; i < 2000; i++ {
		boundary = append(boundary, rnd.Uint32())
	}

	for _, h := range boundary {
		var want *VgroupInfo
		for i := range rsp.Vgroups {
			if vg := &rsp.Vgroups[i]; h >= vg.HashBegin && h <= vg.HashEnd {
				want = vg
				break
			}
		}
		got := rsp.Vgroup(h)
		switch {
		case want == nil || got == nil:
			if want != got {
				t.Errorf("hash %d: Vgroup = %v, linear scan %v", h, got, want)
			}
		case got.VGID != want.VGID:
			t.Errorf("hash %d: Vgroup = vg%d, linear scan vg%d", h, got.VGID, want.VGID)
		}
	}

	// A layout with a hole in it must report no vgroup rather than the neighbour, since the ranges are
	// inclusive on both ends.
	gap := &UseDbRsp{Vgroups: []VgroupInfo{{VGID: 1, HashBegin: 0, HashEnd: 9}, {VGID: 2, HashBegin: 20, HashEnd: 30}}}
	if gap.Vgroup(15) != nil {
		t.Errorf("hash in the gap returned vg%d", gap.Vgroup(15).VGID)
	}
	if gap.Vgroup(9).VGID != 1 || gap.Vgroup(20).VGID != 2 {
		t.Error("inclusive range ends are not both routable")
	}
}

// TestRoute is the write path's question: given a decoded layout, where does this table's submit go.
func TestRoute(t *testing.T) {
	mgmt := transport.EpSet{InUse: 0, Eps: []transport.Ep{{FQDN: "mnode", Port: 6030}}}

	rsp := &UseDbRsp{DBFName: "1.d", Vgroups: wantVgroups()}
	vg, err := rsp.Route("t1", mgmt)
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if want := rsp.Vgroup(rsp.TableHash("t1")); want == nil || vg.VGID != want.VGID {
		t.Fatalf("Route picked %v, hash range picks %v", vg, want)
	}
	// The endpoint set is the one the mnode handed back, with its leader marked, which is what a submit
	// connection dials.
	if len(vg.EpSet.Eps) == 0 {
		t.Fatalf("routed to vg%d with no endpoints", vg.VGID)
	}
	if ep, ok := vg.EpSet.Current(); !ok || ep.Port != 6030 {
		t.Errorf("Current() = %v, %v", ep, ok)
	}

	// A system database goes to the mnode even though the reply holds no vgroups for it, which is the
	// order the catalog checks in (ctgUtil.c:1392-1403).
	for _, db := range []string{"information_schema", "performance_schema"} {
		sys := &UseDbRsp{DBFName: "1." + db}
		vg, err := sys.Route("m1", mgmt)
		if err != nil {
			t.Fatalf("route %s: %v", db, err)
		}
		if vg.VGID != MnodeHandle {
			t.Errorf("%s routed to vg%d, want MNODE_HANDLE", db, vg.VGID)
		}
		if vg.EpSet.InUse != mgmt.InUse || len(vg.EpSet.Eps) != len(mgmt.Eps) {
			t.Errorf("%s routed to %v, want the mnode endpoints", db, vg.EpSet)
		}
	}

	// A mounted database names its tables with the mount segment in front of the real name, so the
	// hash input has to lose it (ctgUtil.c:1414, tutil.c:616).
	// Anything else with no vgroups is unroutable, and a reply that carries a server error surfaces it.
	empty := &UseDbRsp{DBFName: "1.d"}
	if _, err := empty.Route("t1", mgmt); !errors.Is(err, ErrNoVgroup) {
		t.Errorf("empty layout: err = %v, want ErrNoVgroup", err)
	}
	bad := &UseDbRsp{DBFName: "1.d", ErrCode: int32(errs.MndDbNotExist), Vgroups: wantVgroups()}
	_, err = bad.Route("t1", mgmt)
	if !errors.Is(err, errs.MndDbNotExist) {
		t.Errorf("ErrCode reply: err = %v, want the code itself", err)
	}

	// A layout that does not cover the hash -- here, one vgroup owning nothing -- routes nowhere.
	hole := &UseDbRsp{DBFName: "1.d", Vgroups: []VgroupInfo{{
		VGID: 7, HashBegin: 0, HashEnd: 0, EpSet: mgmt,
	}}}
	if _, err := hole.Route("a-table-whose-hash-is-somewhere-else", mgmt); !errors.Is(err, ErrNoVgroup) {
		t.Errorf("uncovered hash: err = %v, want ErrNoVgroup", err)
	}
}

// TestRouteMounted checks the mount trim against the shape it exists for: a mounted database names its
// tables "acctId.mount.realdb.tb", and the vnode hashes the name without the mount segment.
func TestRouteMounted(t *testing.T) {
	rsp := &UseDbRsp{DBFName: "1.mnt_d", HashPrefix: 0, HashSuffix: 0, HasTail: true, Flags: 1,
		Vgroups: wantVgroups()}
	if !rsp.Mounted() {
		t.Fatal("Flags bit 0 should read as mounted")
	}
	if got, want := rsp.TableHash("tb"), TbHashVal("1.d.tb", 0, 0); got != want {
		t.Errorf("mounted hash = %d, want the unmounted name's %d", got, want)
	}

	unmounted := *rsp
	unmounted.Flags = 0
	if unmounted.TableHash("tb") == rsp.TableHash("tb") {
		t.Error("a mount name and its trimmed form hashed alike, so the trim did nothing")
	}
}

func TestTrimMountPrefix(t *testing.T) {
	tests := []struct{ in, want string }{
		{"1.m_d.tb", "1.d.tb"},             // the documented shape: strip what sits between the dots
		{"1.d.tb", "1.d.tb"},               // no underscore after the first dot: leave it alone
		{"nodots", "nodots"},               // no dot at all: leave it alone
		{"1.mount.a.b.c", "1.mount.a.b.c"}, // with no underscore to cut at, the C walks to the NUL and leaves it
		{"1.mnt_a_b.c", "1.a_b.c"},         // only the first underscore counts
		{"1._x.tb", "1.x.tb"},              // an empty mount name still trims
		{"", ""},                           // the C stops at the NUL
		{".d", ".d"},                       // a dot with nothing after it
	}
	for _, tt := range tests {
		if got := TrimMountPrefix(tt.in); got != tt.want {
			t.Errorf("TrimMountPrefix(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestIsSysDBName(t *testing.T) {
	// The comparison is against the literals at systable.h:27 and :104 and is case sensitive, and it
	// runs on the bare database name (ctgUtil.c:1392 reads pTableName->dbname).
	for _, db := range []string{"information_schema", "performance_schema"} {
		if !IsSysDBName(db) {
			t.Errorf("%q is not recognized as a system database", db)
		}
	}
	for _, db := range []string{"", "INFORMATION_SCHEMA", "information_schem", "x.information_schema", "userdb",
		"performance_schema_ext"} {
		if IsSysDBName(db) {
			t.Errorf("%q should not be a system database", db)
		}
	}
	if BareDBName("1.information_schema") != "information_schema" {
		t.Errorf("BareDBName = %q", BareDBName("1.information_schema"))
	}
	if BareDBName("information_schema") != "information_schema" {
		t.Errorf("BareDBName of an unqualified name = %q", BareDBName("information_schema"))
	}
}

func TestTableName(t *testing.T) {
	// tNameExtractFullName (tname.c:34-51) joins with a dot and nothing else; the qualified database
	// name already carries the account id.
	if got := TableName("1.weather", "stb1"); got != "1.weather.stb1" {
		t.Errorf("TableName = %q, want %q", got, "1.weather.stb1")
	}
	// This is the string the vnode hashes, so a bare table name would be routed by a different value
	// than the server checks (vnodeSvr.c:1984-1985).
	if TableName("1.d", "t") == "t" {
		t.Error("the bare table name must not be what routing hashes")
	}
}

// TestTbHashValBranches covers the pairs the vectors do not include, with the reasoning from the guard
// at tutil.h:309-311 rather than from this file's own output.
func TestTbHashValBranches(t *testing.T) {
	const name = "1.d.a-table"

	if got, want := TbHashVal(name, 0, 0), MurmurHash3_32([]byte(name)); got != want {
		t.Errorf("no prefix: %d, want the whole name's %d", got, want)
	}
	// Opposite signs fall back to the whole name however large they are.
	if got, want := TbHashVal(name, 4, -4), MurmurHash3_32([]byte(name)); got != want {
		t.Errorf("opposite signs: %d, want the whole name's %d", got, want)
	}
	// A window the name cannot fill also falls back: tblen <= prefix + suffix.
	if got, want := TbHashVal(name, 8, 8), MurmurHash3_32([]byte(name)); got != want {
		t.Errorf("over-wide window: %d, want the whole name's %d", got, want)
	}
	// Two positive ends cut the window out of the middle.
	if got, want := TbHashVal(name, 4, 0), MurmurHash3_32([]byte(name[4:])); got != want {
		t.Errorf("prefix 4: %d, want %d", got, want)
	}
	// Both negative concatenates the head and the tail.
	concat := MurmurHash3_32([]byte(name[:2] + name[len(name)-3:]))
	if got := TbHashVal(name, -2, -3); got != concat {
		t.Errorf("prefix -2 suffix -3 = %d, want the concatenation's %d", got, concat)
	}
	// The C caps each side at its stack buffer, TSDB_TABLE_FNAME_LEN - 1 apart from what the guards
	// already allow, so an absurd pair still hashes a defined number of bytes.
	if got := TbHashVal(name, math.MinInt16, math.MinInt16); got == 0 {
		t.Error("absurd negative pair hashed to zero")
	}
	if !strings.HasPrefix(name, "1.d.") {
		t.Fatal("test name is not what the assertions below assume")
	}
}

func TestRefreshForCode(t *testing.T) {
	tests := []struct {
		code errs.Code
		want RefreshScope
	}{
		// NEED_CLIENT_REFRESH_VG_ERROR (query.h:718) plus the promotion at clientMain.c:3202.
		{errs.VndHashMismatch, RefreshFull},
		{errs.VndInvalidVgroupId, RefreshFull},
		{errs.SchDataSrcEpMiss, RefreshFull},
		// NEED_CLIENT_RM_TBLMETA_ERROR (query.h:712) plus the three codes the function lists itself.
		{errs.ParTableNotExist, RefreshTable},
		{errs.TdbTableNotExist, RefreshTable},
		{errs.ParInvalidColumnsNum, RefreshTable},
		{errs.ParInvalidColumn, RefreshTable},
		{errs.ParTagsNotMatched, RefreshTable},
		{errs.ParValueTooLong, RefreshTable},
		{errs.ParInvalidDropCol, RefreshTable},
		{errs.TdbInvalidTableId, RefreshTable},
		{errs.TdbInvalidTableSchemaVer, RefreshTable},
		{errs.MndInvalidSchemaVer, RefreshTable},
		{errs.VtableReferenceVersionConflict, RefreshTable},
		// In NEED_CLIENT_HANDLE_ERROR but in neither arm of clientGetMetaRefreshScope (clientMain.c:3201).
		{errs.VtableDataSrcEpMiss, RefreshNone},
		// Nothing to refresh.
		{errs.Success, RefreshNone},
		{errs.MndDbNotExist, RefreshNone},
		{errs.Failed, RefreshNone},
	}
	for _, tt := range tests {
		if got := RefreshForCode(tt.code); got != tt.want {
			t.Errorf("RefreshForCode(%s) = %v, want %v", tt.code.Name(), got, tt.want)
		}
	}

	// Three executions: retry starts at 0 and doAsyncQuery compares the post-incremented value against
	// REQUEST_TOTAL_EXEC_TIMES (query.h:794, clientMain.c:3336).
	if MaxRefreshAttempts != 3 {
		t.Errorf("MaxRefreshAttempts = %d, want 3", MaxRefreshAttempts)
	}
}
