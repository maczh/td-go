package faked_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/faked"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/types"
)

// The write path: USE DB for the vgroup layout, TABLE META for a table's identity, then a create or a
// submit on the vgroup connection. What these tests hold still is the *shape* of a database -- how the
// hash space is tiled and which table lands in which vgroup -- and the codes a vnode answers a bad frame
// with, because those are what a driver has to react to. Every case runs against both protocol
// generations: a rule the two agree on protects the driver once, and a rule they disagree on is exactly
// where a driver that only worked against one release breaks on the other.

// releases are the generations td-go supports, with the flag that decides the tail fields: 3.4's replies
// carry the ones 3.3.6.0's stop before.
var releases = []struct {
	name string
	cfg  faked.Config
	tail bool
}{
	{"3.3.6.0", faked.Config{Version: "3.3.6.0.community"}, false},
	{"3.4.4.2", faked.Config{Version: faked.DefaultVersion}, true},
}

func TestWriteReleasesCoverBothGenerations(t *testing.T) {
	if len(releases) != 2 || releases[0].tail || !releases[1].tail {
		t.Fatalf("releases = %+v, want 3.3.6.0 without a tail and 3.4 with one", releases)
	}
}

// writer is a fake with a database, a stable and one child table in it, plus a connection that has
// selected that database.
type writer struct {
	t    *testing.T
	s    *faked.Server
	db   *faked.Database
	stb  *proto.TableMeta
	ctb  *proto.TableMeta
	conn *transport.Conn
	ctx  context.Context
	tail bool
}

func newWriter(t *testing.T, cfg faked.Config) *writer {
	t.Helper()
	s := start(t, cfg)
	db := s.AddDB("wr", 0)
	stb := db.AddStable("meters",
		[]proto.Schema{{Type: types.Timestamp, Bytes: 8, Name: "ts"},
			{Type: types.Float, Bytes: 4, Name: "current"},
			{Type: types.VarChar, Bytes: 64, Name: "phase"}},
		[]proto.Schema{{Type: types.VarChar, Bytes: 64, Name: "location"},
			{Type: types.Int, Bytes: 4, Name: "group_id"}})
	if stb == nil {
		t.Fatal("AddStable returned nil")
	}
	ctb := db.AddChild("meters", "d1")
	if ctb == nil {
		t.Fatal("AddChild returned nil: the stable was not in the catalog")
	}

	conn, _ := connect(t, s, proto.ConnectReq{DB: db.Name()})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return &writer{t: t, s: s, db: db, stb: stb, ctb: ctb, conn: conn, ctx: ctx,
		tail: s.Version().AtLeast34()}
}

// do sends one message and returns the reply, checking the protocol's req+1 rule on the way.
func (w *writer) do(typ msgtype.Type, body []byte) *transport.Response {
	w.t.Helper()
	rsp, err := w.conn.Do(w.ctx, &transport.Request{Type: uint32(typ), Body: body})
	if err != nil {
		w.t.Fatalf("%s: %v", typ, err)
	}
	if want := uint32(typ.Rsp()); rsp.Type != want {
		w.t.Fatalf("%s: reply type %#x, want %#x", typ, rsp.Type, want)
	}
	return rsp
}

// code is the reply's TDengine error, and the point of most of these tests.
func (w *writer) code(typ msgtype.Type, body []byte) errs.Code {
	w.t.Helper()
	return errs.FromWire(w.do(typ, body).Code)
}

func (w *writer) wantOK(typ msgtype.Type, body []byte) []byte {
	w.t.Helper()
	rsp := w.do(typ, body)
	if code := errs.FromWire(rsp.Code); code != errs.Success {
		w.t.Fatalf("%s: code %s, want success", typ, code.Name())
	}
	return rsp.Body
}

func (w *writer) wantCode(typ msgtype.Type, body []byte, want errs.Code) {
	w.t.Helper()
	if got := w.code(typ, body); got != want {
		w.t.Fatalf("%s: code %s, want %s", typ, got.Name(), want.Name())
	}
}

// msgHead is the SMsgHead a vgroup message carries in front of its own body: an int32 length counting
// these bytes and an int32 vgroup id, both in network order.
func msgHead(vgID int32, payload []byte) []byte {
	out := make([]byte, 0, 8+len(payload))
	total := uint32(8 + len(payload))
	out = binary.BigEndian.AppendUint32(out, total)
	out = binary.BigEndian.AppendUint32(out, uint32(vgID))
	return append(out, payload...)
}

func le32(v int32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, uint32(v))
	return b
}

func le64(v int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(v))
	return b
}

// tsColumn is the lead column of a submit, which a vnode insists is numbered 1 and typed TIMESTAMP.
func tsColumn(rows ...int64) proto.Column {
	cells := make([]proto.Cell, len(rows))
	for i, ts := range rows {
		cells[i] = proto.Cell{Kind: proto.CellValue, Val: le64(ts)}
	}
	return proto.Column{CID: 1, Type: types.Timestamp, Cells: cells}
}

// floatColumn is a fixed-width value column; a NULL row still costs a slot, which is the point of the
// width argument.
func floatColumn(vals ...float64) proto.Column {
	cells := make([]proto.Cell, len(vals))
	for i, v := range vals {
		b := make([]byte, 4)
		binary.LittleEndian.PutUint32(b, math.Float32bits(float32(v)))
		cells[i] = proto.Cell{Kind: proto.CellValue, Val: b}
	}
	return proto.Column{CID: 2, Type: types.Float, Cells: cells}
}

// varColumn is a variable-width column, whose rows are located by an offset array rather than a stride.
func varColumn(vals ...string) proto.Column {
	cells := make([]proto.Cell, len(vals))
	for i, v := range vals {
		cells[i] = proto.Cell{Kind: proto.CellValue, Val: []byte(v)}
	}
	return proto.Column{CID: 3, Type: types.VarChar, Cells: cells}
}

// tagBlob builds the STag a child-table create carries, from the stable's tag columns.
func (w *writer) tagBlob(location string, group int32) []byte {
	w.t.Helper()
	tags, _, ok := w.stb.TagByName("location")
	if !ok {
		w.t.Fatal("meters has no location tag")
	}
	groupTag, _, ok := w.stb.TagByName("group_id")
	if !ok {
		w.t.Fatal("meters has no group_id tag")
	}
	blob, err := proto.EncodeTags([]proto.TagVal{
		{CID: tags.CID, Type: tags.Type, Val: []byte(location)},
		{CID: groupTag.CID, Type: groupTag.Type, Val: le32(group)},
	})
	if err != nil {
		w.t.Fatalf("encode tags: %v", err)
	}
	return blob
}

// childCreate is the auto-create request a write carries for a table the driver believes does not exist.
func (w *writer) childCreate(name string) *proto.CreateTbReq {
	w.t.Helper()
	// A create names the stable by its own uid: the field is the *parent's* uid, which is zero in the
	// stable's metadata reply (proto.TableMeta.SUID describes the table it belongs to).
	return &proto.CreateTbReq{
		Name: name, STBName: "meters", SUID: w.stb.TUID,
		Tags: w.tagBlob("Beijing", 2), TagNum: uint8(len(w.stb.Tags)),
		TagNames: []string{"location", "group_id"},
	}
}

// submit encodes one table's rows into the vgroup the driver addressed.
func (w *writer) submit(vgID int32, tb proto.TableData) []byte {
	w.t.Helper()
	body, err := (&proto.SubmitReq{Tables: []proto.TableData{tb}}).Encode(vgID)
	if err != nil {
		w.t.Fatalf("encode submit: %v", err)
	}
	return body
}

func (w *writer) useDBReq(vgVersion int32, dbID int64, numOfTable int32, stateTs int64) []byte {
	w.t.Helper()
	return (&proto.UseDbReq{
		DBFName: w.db.FName(), DBID: dbID, VGVersion: vgVersion,
		NumOfTable: numOfTable, StateTs: stateTs,
	}).Encode()
}

// TestVgroupTiling pins the layout a fresh USE DB hands a driver: the whole uint32 hash space covered,
// once each, in order, over the vgroup ids the mnode assigned. A hole or an overlap here is a write that
// a vnode refuses for routing, so it is worth asserting on every release.
func TestVgroupTiling(t *testing.T) {
	for _, tc := range []struct{ vgroups, want int }{
		{0, 2}, {1, 1}, {2, 2}, {3, 3}, {8, 8}, {16, 16}, // zero means TSDB_DEFAULT_VN_PER_DB, which is 2
	} {
		for _, rel := range releases {
			t.Run(fmt.Sprintf("%s/%d", rel.name, tc.vgroups), func(t *testing.T) {
				s := start(t, rel.cfg)
				db := s.AddDB("tile", tc.vgroups)
				vgs := db.Vgroups()
				if len(vgs) != tc.want {
					t.Fatalf("%d vgroups, want %d", len(vgs), tc.want)
				}
				if vgs[0].HashBegin != 0 {
					t.Errorf("first HashBegin = %d, want 0", vgs[0].HashBegin)
				}
				if last := vgs[len(vgs)-1]; last.HashEnd != math.MaxUint32 {
					t.Errorf("last HashEnd = %d, want %d", last.HashEnd, uint32(math.MaxUint32))
				}
				for i := range vgs {
					if vgs[i].HashBegin > vgs[i].HashEnd {
						t.Errorf("vgroup %d owns an empty range [%d,%d]", i, vgs[i].HashBegin, vgs[i].HashEnd)
					}
					if i > 0 && vgs[i].HashBegin != vgs[i-1].HashEnd+1 {
						t.Errorf("vgroup %d begins at %d, previous ends at %d: the space is not tiled",
							i, vgs[i].HashBegin, vgs[i-1].HashEnd)
					}
					if vgs[i].VGID <= 1 {
						t.Errorf("vgId %d is not an assignable vgroup id", vgs[i].VGID)
					}
					// Every vgroup points at the fake, which is what lets one listener answer mnode and
					// vnode roles without a test noticing the difference.
					if ep, ok := vgs[i].EpSet.Current(); !ok || ep.FQDN == "" {
						t.Errorf("vgroup %d has no usable endpoint: %s", i, vgs[i].EpSet)
					}
				}

				// A name routes to exactly one vgroup, and the reply's own Route agrees with the catalog.
				rsp := &proto.UseDbRsp{DBFName: db.FName(), DBID: db.DBID(), Vgroups: vgs,
					HasTail: rel.tail}
				for _, name := range []string{"a", "b", "meters", "d1", "weather-127", "中文表"} {
					h := rsp.TableHash(name)
					if got := rsp.Vgroup(h); got == nil {
						t.Fatalf("%s: hash %d matches no vgroup", name, h)
					}
				}
			})
		}
	}
}

func TestVgroupIDsContinueAcrossDatabases(t *testing.T) {
	for _, rel := range releases {
		t.Run(rel.name, func(t *testing.T) {
			s := start(t, rel.cfg)
			first := s.AddDB("one", 3)
			second := s.AddDB("two", 2)
			seen := map[int32]bool{}
			for _, db := range []*faked.Database{first, second} {
				for _, vg := range db.Vgroups() {
					if seen[vg.VGID] {
						t.Fatalf("vgroup id %d is used by two databases", vg.VGID)
					}
					seen[vg.VGID] = true
				}
			}
			if len(seen) != 5 {
				t.Errorf("%d distinct vgroup ids, want 5", len(seen))
			}
			// AddDB is idempotent, so a helper that asks twice gets the same layout back.
			again := s.AddDB("one", 3)
			if again.DBID() != first.DBID() {
				t.Errorf("AddDB handed out a second database: dbId %d vs %d", again.DBID(), first.DBID())
			}
		})
	}
}

// ownerOf answers which vgroup the fake would route a name to, reading the layout off a cold USE DB the
// way a driver does. Tests use it instead of db.Vgroups() because the point is that the two agree: the
// catalog puts a table in a vgroup by its own hash, and a write reaches that vgroup through this one.
func (w *writer) ownerOf(name string) int32 {
	w.t.Helper()
	rsp, err := proto.DecodeUseDbRsp(w.wantOK(msgtype.MndUseDb, w.useDBReq(proto.InvalidVGVersion, 0, 0, 0)))
	if err != nil {
		w.t.Fatalf("decode use-db: %v", err)
	}
	vg := rsp.Vgroup(rsp.TableHash(name))
	if vg == nil {
		w.t.Fatalf("%s hashes outside every vgroup of %s", name, rsp.DBFName)
	}
	return vg.VGID
}

// otherVgroup picks a name the fixture's table does not share a vgroup with, which is how a test gets at
// the routing refusals a real cluster answers when a driver caches a layout and then writes to whichever
// connection came to hand.
func (w *writer) otherVgroup(than int32) string {
	w.t.Helper()
	for i := 0; i < 256; i++ {
		name := fmt.Sprintf("x%d", i)
		if vg := w.ownerOf(name); vg != than {
			return name
		}
	}
	w.t.Fatalf("no candidate name routes away from vgroup %d", than)
	return ""
}

// rows builds a well-formed submit for the fixture's child table: the stable's uid, the table's own uid,
// the schema version the metadata carried, and n rows with ascending timestamps. Every case that tests
// something else starts from this and breaks one part of it, so the failures stay attributable.
// The submit's SUID is the stable's own uid -- the same value the child's metadata reports as its SUID,
// which is why the fixture reads it from the child rather than the stable's (zero) SUID field.
func (w *writer) rows(n int) proto.TableData {
	w.t.Helper()
	base := time.Now().Add(-time.Hour).UnixMilli()
	keys := make([]int64, n)
	vals := make([]float64, n)
	phases := make([]string, n)
	for i := 0; i < n; i++ {
		keys[i] = base + int64(i)
		vals[i] = float64(i)
		phases[i] = fmt.Sprintf("p%d", i)
	}
	return proto.TableData{
		SUID: w.ctb.SUID, UID: w.ctb.TUID, SVer: w.ctb.SVer, CTime: base,
		Columns: []proto.Column{tsColumn(keys...), floatColumn(vals...), varColumn(phases...)},
	}
}

// TestUseDbLayoutDependsOnStamps covers the part of mndProcessUseDbReq a client feels: the layout comes
// back only when the request's stamps are behind, and a database the mnode cannot find is answered with a
// code and no body. Both matter to a driver's cache -- an empty list means "keep what you have", so a
// driver that read it as "this database has no vgroups" reports a failure where there is none.
func TestUseDbLayoutDependsOnStamps(t *testing.T) {
	for _, rel := range releases {
		t.Run(rel.name, func(t *testing.T) {
			w := newWriter(t, rel.cfg)
			w.db.SetPrecision(types.Micro)

			cold, err := proto.DecodeUseDbRsp(w.wantOK(msgtype.MndUseDb,
				w.useDBReq(proto.InvalidVGVersion, 0, 0, 0)))
			if err != nil {
				t.Fatalf("decode cold use-db: %v", err)
			}
			if cold.DBFName != w.db.FName() || cold.DBID != w.db.DBID() {
				t.Errorf("reply identifies %s/%d, want %s/%d",
					cold.DBFName, cold.DBID, w.db.FName(), w.db.DBID())
			}
			if cold.VGVersion != w.db.VGVersion() {
				t.Errorf("VGVersion = %d, want %d", cold.VGVersion, w.db.VGVersion())
			}
			if len(cold.Vgroups) != len(w.db.Vgroups()) {
				t.Errorf("%d vgroups, want %d", len(cold.Vgroups), len(w.db.Vgroups()))
			}
			if cold.HasTail != rel.tail {
				t.Errorf("HasTail = %v, want %v", cold.HasTail, rel.tail)
			}
			// Precision rides in the 3.4 tail only. A zero from a 3.3.6.0 server means "not reported",
			// which is indistinguishable from milliseconds unless the caller looks at HasTail first.
			if want := int8(types.Micro); cold.HasTail && cold.Precision != want {
				t.Errorf("Precision = %d, want %d", cold.Precision, want)
			}
			if !cold.HasTail && cold.Precision != 0 {
				t.Errorf("a 3.3.6.0 reply carried Precision %d", cold.Precision)
			}

			// The stamps just handed back ask for nothing: an empty list is the mnode saying the
			// caller's cache is current (mndDb.c:2490-2493), not that the database lost its vgroups.
			warm, err := proto.DecodeUseDbRsp(w.wantOK(msgtype.MndUseDb,
				w.useDBReq(cold.VGVersion, cold.DBID, 0, cold.StateTs)))
			if err != nil {
				t.Fatalf("decode warm use-db: %v", err)
			}
			if len(warm.Vgroups) != 0 {
				t.Errorf("a current cache got %d vgroups, want 0", len(warm.Vgroups))
			}
			if warm.DBFName != cold.DBFName || warm.DBID != cold.DBID {
				t.Errorf("the identity vanished from the short reply: %s/%d", warm.DBFName, warm.DBID)
			}

			// One bumped stamp and the whole layout is sent again.
			w.db.Bump()
			bumped, err := proto.DecodeUseDbRsp(w.wantOK(msgtype.MndUseDb,
				w.useDBReq(cold.VGVersion, cold.DBID, 0, cold.StateTs)))
			if err != nil {
				t.Fatalf("decode bumped use-db: %v", err)
			}
			if len(bumped.Vgroups) == 0 {
				t.Error("a bumped database answered with no vgroups")
			}
			if bumped.VGVersion <= cold.VGVersion {
				t.Errorf("VGVersion went %d to %d, want it to move forward", cold.VGVersion, bumped.VGVersion)
			}

			// The mnode keys its SDB by the qualified name, so a bare one -- what a user types -- finds
			// nothing. A fake that accepted it would hide the driver bug of forwarding the name from the
			// DSN instead of the one the connection qualified.
			for _, name := range []string{"wr", "1.nothere", ""} {
				req := (&proto.UseDbReq{DBFName: name, DBID: cold.DBID, VGVersion: proto.InvalidVGVersion}).Encode()
				w.wantCode(msgtype.MndUseDb, req, errs.MndDbNotExist)
			}

			// GET_DB_INFO is the same exchange: a client that wants the layout without selecting the
			// database sends the same five fields and reads the same reply.
			info, err := proto.DecodeUseDbRsp(w.wantOK(msgtype.MndGetDbInfo,
				w.useDBReq(proto.InvalidVGVersion, 0, 0, 0)))
			if err != nil {
				t.Fatalf("decode get-db-info: %v", err)
			}
			if len(info.Vgroups) != len(cold.Vgroups) || info.DBFName != cold.DBFName {
				t.Errorf("GET_DB_INFO gave %s with %d vgroups, USE DB gave %s with %d",
					info.DBFName, len(info.Vgroups), cold.DBFName, len(cold.Vgroups))
			}
			w.wantCode(msgtype.MndGetDbInfo,
				(&proto.UseDbReq{DBFName: "wr", VGVersion: proto.InvalidVGVersion}).Encode(), errs.MndDbNotExist)

			// A mounted database is only visible as one in a 3.4 reply: 3.3.6.0 sends no flags, so
			// there is nothing telling a driver to trim the mount prefix out of the hash.
			w.db.SetMounted()
			mounted, err := proto.DecodeUseDbRsp(w.wantOK(msgtype.MndUseDb,
				w.useDBReq(proto.InvalidVGVersion, 0, 0, 0)))
			if err != nil {
				t.Fatalf("decode mounted use-db: %v", err)
			}
			if mounted.Mounted() != rel.tail {
				t.Errorf("Mounted() = %v, want %v", mounted.Mounted(), rel.tail)
			}

			// A body that is not a SUseDbReq at all is a malformed message, the same code a real mnode
			// answers a truncated request with.
			w.wantCode(msgtype.MndUseDb, []byte{0x01, 0x02}, errs.InvalidMsg)
		})
	}
}

// TestUseDbHashAgreesWithVnodeRouting is the seam between two independent implementations of one rule:
// the catalog places a table by proto.TbHashVal over the qualified name, and a vnode refuses a write whose
// hash falls outside the range it was given. If those two ever disagreed, every write would come back
// HASH_MISMATCH on a real server while the fake answered happily -- so the fake's routing check is pinned
// against the reply's own TableHash here, hash adjustments and mount prefix included.
func TestUseDbHashAgreesWithVnodeRouting(t *testing.T) {
	for _, rel := range releases {
		t.Run(rel.name, func(t *testing.T) {
			s := start(t, rel.cfg)
			// The adjustments have to be set before the tables exist: a table keeps the vgroup it was
			// hashed into when it was added, which is what taosd does too.
			db := s.AddDB("hs", 4).SetHash(7, 3)
			if rel.tail {
				db.SetMounted()
			}
			db.AddStable("meters",
				[]proto.Schema{{Type: types.Timestamp, Bytes: 8, Name: "ts"},
					{Type: types.Float, Bytes: 4, Name: "current"}},
				[]proto.Schema{{Type: types.VarChar, Bytes: 64, Name: "location"}})
			names := []string{"c0", "c1", "c2", "c3", "c4", "c5", "weather-127", "中文表", "a-b_c.d"}
			for _, name := range names {
				if db.AddChild("meters", name) == nil {
					t.Fatalf("AddChild(%s) failed", name)
				}
			}
			db.AddNormal("plain", []proto.Schema{{Type: types.Timestamp, Bytes: 8, Name: "ts"}})
			names = append(names, "plain", "meters")

			conn, _ := connect(t, s, proto.ConnectReq{DB: db.Name()})
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			rsp, err := proto.DecodeUseDbRsp(mustDo(t, ctx, conn, msgtype.MndUseDb,
				(&proto.UseDbReq{DBFName: db.FName(), VGVersion: proto.InvalidVGVersion}).Encode()))
			if err != nil {
				t.Fatalf("decode use-db: %v", err)
			}
			if rsp.HashPrefix != 7 || rsp.HashSuffix != 3 {
				t.Errorf("hash adjustments came back %d/%d, want 7/3", rsp.HashPrefix, rsp.HashSuffix)
			}
			for _, name := range names {
				want := db.Meta(name).VgID
				vg := rsp.Vgroup(rsp.TableHash(name))
				if vg == nil {
					t.Errorf("%s hashes outside every vgroup", name)
					continue
				}
				if vg.VGID != want {
					t.Errorf("%s: the reply routes it to vgroup %d, the catalog has it in %d", name, vg.VGID, want)
				}
			}
		})
	}
}

func mustDo(t *testing.T, ctx context.Context, conn *transport.Conn,
	typ msgtype.Type, body []byte) []byte {
	t.Helper()
	rsp, err := conn.Do(ctx, &transport.Request{Type: uint32(typ), Body: body})
	if err != nil {
		t.Fatalf("%s: %v", typ, err)
	}
	if code := errs.FromWire(rsp.Code); code != errs.Success {
		t.Fatalf("%s: code %s", typ, code.Name())
	}
	return rsp.Body
}

// TestTableMetaPaths covers the one request that plays two roles: TDMT_MND_TABLE_META on the mnode
// connection and TDMT_VND_TABLE_META on a vgroup connection (mndProcessTableMetaReq, mndStb.c:6663, and
// vnodeGetTableMeta, vnodeQuery.c:160). The difference a driver has to respect is that only the vnode
// checks routing, so the same request sent to the wrong place answers a different code -- and getting
// that wrong is a write that never finds its vgroup.
func TestTableMetaPaths(t *testing.T) {
	for _, rel := range releases {
		t.Run(rel.name, func(t *testing.T) {
			w := newWriter(t, rel.cfg)
			w.db.SetPrecision(types.Micro)

			// The reply is the catalog's metadata re-encoded, so a test compares bytes rather than
			// reconstructing a schema by hand.
			want := func(name string) []byte {
				w.t.Helper()
				body, err := proto.EncodeTableMeta(w.db.Meta(name), rel.tail)
				if err != nil {
					w.t.Fatalf("encode %s metadata: %v", name, err)
				}
				return body
			}
			req := func(tb string, vgID int32, opt uint8) []byte {
				return (&proto.TableInfoReq{DBFName: w.db.FName(), TBName: tb, VgID: vgID, Option: opt}).Encode()
			}

			stable := w.wantOK(msgtype.MndTableMeta, req("meters", 0, proto.ReqOptTableName))
			if !bytes.Equal(stable, want("meters")) {
				t.Error("the stable reply is not the metadata the catalog holds")
			}
			m, err := proto.DecodeTableMeta(stable)
			if err != nil {
				t.Fatalf("decode stable metadata: %v", err)
			}
			if m.TableName != "meters" || m.STBName != "" || m.TableType != types.Super {
				t.Errorf("decoded a %d %s (stable %s), want the super table meters", m.TableType, m.TableName, m.STBName)
			}
			if len(m.Columns) != 3 || len(m.Tags) != 2 {
				t.Errorf("%d columns and %d tags, want 3 and 2", len(m.Columns), len(m.Tags))
			}
			if m.TUID != w.stb.TUID || m.DBID != w.db.DBID() || m.DBFName != w.db.FName() {
				t.Errorf("identity %s/%d uid %d, want %s/%d uid %d",
					m.DBFName, m.DBID, m.TUID, w.db.FName(), w.db.DBID(), w.stb.TUID)
			}
			// Precision is in every table metadata reply, either generation, which is why a driver can
			// scale timestamps off this rather than asking for the database options.
			if m.Precision != types.Micro {
				t.Errorf("precision %s, want %s", m.Precision, types.Micro)
			}

			child := w.wantOK(msgtype.VndTableMeta, req("d1", w.ctb.VgID, proto.ReqOptTableName))
			if !bytes.Equal(child, want("d1")) {
				t.Error("the vnode's reply is not the metadata the catalog holds")
			}
			cm, err := proto.DecodeTableMeta(child)
			if err != nil {
				t.Fatalf("decode child metadata: %v", err)
			}
			if cm.SUID != w.stb.TUID || cm.TableName != "d1" || cm.STBName != "meters" {
				t.Errorf("child %s of %s (suid %d), want d1 of meters (suid %d)",
					cm.TableName, cm.STBName, cm.SUID, w.stb.TUID)
			}
			if cm.VgID != w.ctb.VgID {
				t.Errorf("the reply names vgroup %d, the catalog has it in %d", cm.VgID, w.ctb.VgID)
			}
			// The same table by uid, which is what a driver holding only an identity does. The name field
			// carries a decimal uid, and no hash is checked because there is no name to hash.
			uid := strconv.FormatInt(w.ctb.TUID, 10)
			if got := w.wantOK(msgtype.VndTableMeta, req(uid, w.ctb.VgID, proto.ReqOptTableUID)); !bytes.Equal(got, want("d1")) {
				t.Error("the uid lookup found a different table than the name lookup")
			}
			if got := w.wantOK(msgtype.MndTableMeta, req(uid, 0, proto.ReqOptTableUID)); !bytes.Equal(got, want("d1")) {
				t.Error("the mnode's uid lookup disagrees with its name lookup")
			}

			// A sibling's vgroup refuses on routing, before it consults the name at all.
			other := int32(0)
			for _, vg := range w.db.Vgroups() {
				if vg.VGID != w.ctb.VgID {
					other = vg.VGID
					break
				}
			}
			if other == 0 {
				t.Fatal("the fixture's database has a single vgroup, so routing cannot be tested")
			}
			w.wantCode(msgtype.VndTableMeta, req("d1", other, proto.ReqOptTableName), errs.VndHashMismatch)
			// A name whose hash points at a sibling is a routing error whether or not the table exists --
			// the range is checked before the catalog is read. A driver that treats this as a missing
			// table would refresh its metadata and be handed the same refusal back.
			abroad := w.namesIn(w.ctb.VgID, 1)[0]
			w.wantCode(msgtype.VndTableMeta, req(abroad, other, proto.ReqOptTableName), errs.VndHashMismatch)
			// The same name on the vnode that owns it is the code a driver recovers from.
			w.wantCode(msgtype.VndTableMeta, req(abroad, w.ctb.VgID, proto.ReqOptTableName), errs.TdbTableNotExist)
			w.wantCode(msgtype.MndTableMeta, req("nosuch", 0, proto.ReqOptTableName), errs.TdbTableNotExist)
			for _, bad := range []string{"0", "-3", "abc", "12x", "99999999999"} {
				w.wantCode(msgtype.MndTableMeta, req(bad, 0, proto.ReqOptTableUID), errs.TdbTableNotExist)
			}
			// The uid form still has to arrive on a vgroup the database has.
			w.wantCode(msgtype.VndTableMeta, req(uid, 999999, proto.ReqOptTableUID), errs.VndInvalidVgroupId)
			wantOther := w.s.AddDB("other", 1)
			w.wantCode(msgtype.VndTableMeta, req("d1", wantOther.Vgroups()[0].VGID, proto.ReqOptTableName), errs.VndInvalidVgroupId)

			w.wantCode(msgtype.MndTableMeta,
				(&proto.TableInfoReq{DBFName: "1.nothere", TBName: "d1"}).Encode(), errs.MndDbNotExist)
			// The system databases have no catalog tables here, so their schemas -- which a real mnode
			// builds from its own objects -- are not available.
			sys := w.s.AddDB("information_schema", 1)
			w.wantCode(msgtype.MndTableMeta,
				(&proto.TableInfoReq{DBFName: sys.FName(), TBName: "ins_meters"}).Encode(), errs.ParTableNotExist)
			w.wantCode(msgtype.MndTableMeta, []byte{0x01}, errs.InvalidMsg)
		})
	}
}

// createBatch frames a TDMT_VND_CREATE_TABLE the way a vgroup connection expects it: an SMsgHead with the
// destination's id in front of the SVCreateTbBatchReq.
func (w *writer) createBatch(vgID int32, reqs ...proto.CreateTbReq) []byte {
	w.t.Helper()
	body, err := (&proto.CreateTbBatchReq{Reqs: reqs}).Encode()
	if err != nil {
		w.t.Fatalf("encode create batch: %v", err)
	}
	return msgHead(vgID, body)
}

func (w *writer) wantCreate(vgID int32, reqs ...proto.CreateTbReq) []proto.CreateTableRsp {
	w.t.Helper()
	rsps, err := proto.DecodeCreateTbBatchRsp(w.wantOK(msgtype.VndCreateTable, w.createBatch(vgID, reqs...)), w.tail)
	if err != nil {
		w.t.Fatalf("decode create batch reply: %v", err)
	}
	return rsps
}

// namesIn finds n table names the layout routes to one vgroup, which is what a batch has to be: a create
// the addressed vnode does not own is refused with a routing code before its schema is read
// (vnodeSvr.c:1983-1986).
func (w *writer) namesIn(vgID int32, n int) []string {
	w.t.Helper()
	out := make([]string, 0, n)
	for i := 0; len(out) < n && i < 4096; i++ {
		name := fmt.Sprintf("b%d", i)
		if w.ownerOf(name) == vgID {
			out = append(out, name)
		}
	}
	if len(out) < n {
		w.t.Fatalf("only %d of 4096 candidate names route to vgroup %d", len(out), vgID)
	}
	return out
}

// sibling returns a vgroup of the fixture's database other than the one a table lives in, which is how a
// test reaches the answers a write gets when it is sent to the wrong connection.
func (w *writer) sibling(than int32) int32 {
	w.t.Helper()
	for _, vg := range w.db.Vgroups() {
		if vg.VGID != than {
			return vg.VGID
		}
	}
	w.t.Fatalf("vgroup %d is the only one the database has", than)
	return 0
}

// TestSubmitWrite is the contract a TDMT_VND_SUBMIT has to satisfy, taken from the two catalog-free reads
// a vnode runs before it applies anything (vnodePreProcessSubmitMsg and, on 3.4, vnodeScanSubmitReq) and
// from the identity screens in the write pass itself. The cases split by whether both generations agree:
// a rule they share is one a driver can rely on, and a rule only one has is where a driver written against
// the other breaks.
func TestSubmitWrite(t *testing.T) {
	for _, rel := range releases {
		t.Run("accepted/"+rel.name, func(t *testing.T) {
			w := newWriter(t, rel.cfg)
			rsp, err := proto.DecodeSubmitRsp(w.wantOK(msgtype.VndSubmit, w.submit(w.ctb.VgID, w.rows(3))), w.tail)
			if err != nil {
				t.Fatalf("decode submit reply: %v", err)
			}
			if rsp.AffectedRows != 3 {
				t.Errorf("AffectedRows = %d, want 3", rsp.AffectedRows)
			}
			if len(rsp.CreatedTables) != 0 {
				t.Errorf("a write to an existing table reported %d creates", len(rsp.CreatedTables))
			}
			if got := w.db.Rows("d1"); got != 3 {
				t.Errorf("the catalog counted %d rows, want 3", got)
			}

			// The reply counts the frame, the catalog keeps the running total.
			rsp, err = proto.DecodeSubmitRsp(w.wantOK(msgtype.VndSubmit, w.submit(w.ctb.VgID, w.rows(2))), w.tail)
			if err != nil {
				t.Fatalf("decode the second reply: %v", err)
			}
			if rsp.AffectedRows != 2 || w.db.Rows("d1") != 5 {
				t.Errorf("AffectedRows %d with %d stored, want 2 and 5", rsp.AffectedRows, w.db.Rows("d1"))
			}

			// A vnode knows only its own tables, so a sibling's table is not misrouted -- it is simply
			// not there (vnodeSvr.c:3607-3613). That is the code a driver answers by refreshing its
			// layout, and the same code it gets for a uid no table has.
			w.wantCode(msgtype.VndSubmit, w.submit(w.sibling(w.ctb.VgID), w.rows(1)), errs.TdbTableNotExist)
			ghost := w.rows(1)
			ghost.UID = w.ctb.TUID + 777
			w.wantCode(msgtype.VndSubmit, w.submit(w.ctb.VgID, ghost), errs.TdbTableNotExist)
			w.wantCode(msgtype.VndSubmit, w.submit(999999, w.rows(1)), errs.VndInvalidVgroupId)
		})

		t.Run("identity/"+rel.name, func(t *testing.T) {
			w := newWriter(t, rel.cfg)
			// The stable the rows claim has to be the one the table belongs to, on either generation:
			// without an auto-create in the frame, the identity screens are not skipped (vnodeSvr.c:3641,
			// tag vnodeSvr.c:2032).
			bad := w.rows(2)
			bad.SUID = w.stb.TUID + 1
			w.wantCode(msgtype.VndSubmit, w.submit(w.ctb.VgID, bad), errs.InvalidMsg)

			// A moved schema version is where the two generations part. 3.4 reaches the comparison only
			// for a row-format frame, because the columnar branch continues past it (vnodeSvr.c:3652-3654);
			// 3.3.6.0 has no such bypass and refuses the write (tag vnodeSvr.c:2043-2045).
			w.db.SetSVer("meters", w.stb.SVer+1)
			stale := w.submit(w.ctb.VgID, w.rows(2))
			if rel.tail {
				rsp, err := proto.DecodeSubmitRsp(w.wantOK(msgtype.VndSubmit, stale), w.tail)
				if err != nil {
					t.Fatalf("decode submit reply: %v", err)
				}
				if rsp.AffectedRows != 2 {
					t.Errorf("a 3.4 vnode wrote %d rows of a stale-version frame, want 2", rsp.AffectedRows)
				}
			} else {
				w.wantCode(msgtype.VndSubmit, stale, errs.TdbInvalidTableSchemaVer)
				if got := w.db.Rows("d1"); got != 0 {
					t.Errorf("%d rows stored behind a refused frame", got)
				}
			}
			// Either way, the version the catalog now reports is accepted -- which is what a driver that
			// refreshes its metadata on the code above will send.
			fresh := w.rows(2)
			fresh.SVer = w.db.Meta("meters").SVer
			w.wantOK(msgtype.VndSubmit, w.submit(w.ctb.VgID, fresh))
		})

		t.Run("autoCreate/"+rel.name, func(t *testing.T) {
			w := newWriter(t, rel.cfg)
			tb := w.rows(2)
			tb.AutoCreate = w.childCreate("d5")
			// A driver that believes the table is missing has no uid to send, and proto writes zero
			// (createtb.go:108): the vnode assigns one and hands it back in the metadata.
			tb.UID = 0
			home := w.ownerOf("d5")
			rsp, err := proto.DecodeSubmitRsp(w.wantOK(msgtype.VndSubmit, w.submit(home, tb)), w.tail)
			if err != nil {
				t.Fatalf("decode submit reply: %v", err)
			}
			if len(rsp.CreatedTables) != 1 {
				t.Fatalf("%d created-table answers, want 1", len(rsp.CreatedTables))
			}
			created := rsp.CreatedTables[0]
			if errs.Code(created.Code) != errs.Success || created.Meta == nil {
				t.Fatalf("auto-create answered code %s with metadata %v", errs.Code(created.Code).Name(), created.Meta)
			}
			if created.Meta.TableName != "d5" || created.Meta.VgID != home || created.Meta.TUID == 0 {
				t.Errorf("created %s in vgroup %d with uid %d",
					created.Meta.TableName, created.Meta.VgID, created.Meta.TUID)
			}
			if rsp.AffectedRows != 2 || w.db.Rows("d5") != 2 {
				t.Errorf("%d rows reported, %d stored, want 2 and 2", rsp.AffectedRows, w.db.Rows("d5"))
			}

			// The identity from that reply is what the next write to the same table uses, with no create
			// attached -- the round trip that ends the driver's need to ask again.
			next := w.rows(3)
			next.UID = created.Meta.TUID
			next.SUID = created.Meta.SUID
			next.SVer = created.Meta.SVer
			rsp, err = proto.DecodeSubmitRsp(w.wantOK(msgtype.VndSubmit, w.submit(home, next)), w.tail)
			if err != nil {
				t.Fatalf("decode the follow-up reply: %v", err)
			}
			if rsp.AffectedRows != 3 || w.db.Rows("d5") != 5 || len(rsp.CreatedTables) != 0 {
				t.Errorf("follow-up: %d rows reported, %d stored, %d creates",
					rsp.AffectedRows, w.db.Rows("d5"), len(rsp.CreatedTables))
			}

			// A name the frame just forgave: the rows go to the table that is already there and the
			// answer carries no metadata (vnodeSvr.c:3510-3513), so a driver must not expect an identity
			// back from a create that did nothing.
			known := w.rows(4)
			known.AutoCreate = w.childCreate("d1")
			known.UID = 0
			rsp, err = proto.DecodeSubmitRsp(w.wantOK(msgtype.VndSubmit, w.submit(w.ctb.VgID, known)), w.tail)
			if err != nil {
				t.Fatalf("decode the reused-name reply: %v", err)
			}
			if len(rsp.CreatedTables) != 1 || rsp.CreatedTables[0].Meta != nil {
				t.Errorf("%d answers, first with metadata %v, want one with none",
					len(rsp.CreatedTables), rsp.CreatedTables[0].Meta)
			}
			if errs.Code(rsp.CreatedTables[0].Code) != errs.Success {
				t.Errorf("a reused name answered %s, want success", errs.Code(rsp.CreatedTables[0].Code).Name())
			}
			if rsp.AffectedRows != 4 || w.db.Rows("d1") != 4 {
				t.Errorf("%d rows reported, %d stored, want 4 and 4", rsp.AffectedRows, w.db.Rows("d1"))
			}

			// A create the vnode refuses inside a submit surfaces as the submit's own code, which is how a
			// driver learns the name belongs to another stable rather than to this one.
			w.db.AddNormal("plain", []proto.Schema{{Type: types.Timestamp, Bytes: 8, Name: "ts"}})
			clash := w.rows(1)
			clash.AutoCreate = w.childCreate("plain")
			clash.UID = 0
			w.wantCode(msgtype.VndSubmit, w.submit(w.ownerOf("plain"), clash), errs.TdbTableInOtherStable)

			orphan := w.rows(1)
			orphan.AutoCreate = &proto.CreateTbReq{
				Name: "orph", STBName: "nosuch", SUID: 424242,
				Tags: w.tagBlob("Nowhere", 9), TagNum: uint8(len(w.stb.Tags)),
				TagNames: []string{"location", "group_id"}}
			orphan.UID = 0
			w.wantCode(msgtype.VndSubmit, w.submit(w.ownerOf("orph"), orphan), errs.ParTableNotExist)
			if w.db.Meta("orph") != nil {
				t.Error("a create refused inside a submit still added its table")
			}
		})

		// The shape screens, which both generations run and which fire before a table is looked up. Each
		// case breaks one part of a frame; the rest is the fixture's, so a refusal is attributable.
		t.Run("shape/"+rel.name, func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				mutate func(tb *proto.TableData)
			}{
				{"no columns", func(tb *proto.TableData) { tb.Columns = nil }},
				{"timestamp not first", func(tb *proto.TableData) {
					tb.Columns = []proto.Column{tb.Columns[1], tb.Columns[0], tb.Columns[2]}
				}},
				{"lead column cid 3", func(tb *proto.TableData) { tb.Columns[0].CID = 3 }},
				{"lead column not a timestamp", func(tb *proto.TableData) {
					// BIGINT is the same width, so this is a type disagreement rather than a size one.
					tb.Columns[0].Type = types.BigInt
				}},
				{"null timestamp row", func(tb *proto.TableData) {
					tb.Columns[0].Cells[1] = proto.Cell{Kind: proto.CellNull}
				}},
				{"column with fewer rows", func(tb *proto.TableData) { tb.Columns[1].Cells = tb.Columns[1].Cells[:1] }},
				{"column with more rows", func(tb *proto.TableData) {
					tb.Columns[2].Cells = append(tb.Columns[2].Cells, proto.Cell{Kind: proto.CellValue, Val: []byte("extra")})
				}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					w := newWriter(t, rel.cfg)
					tb := w.rows(3)
					tc.mutate(&tb)
					body, err := (&proto.SubmitReq{Tables: []proto.TableData{tb}}).Encode(w.ctb.VgID)
					if err != nil {
						// proto refusing on its own is the other half of the same guard: a driver built on
						// this package cannot produce a frame the server would reject for its shape.
						t.Logf("proto refuses to encode this frame: %v", err)
						return
					}
					w.wantCode(msgtype.VndSubmit, body, errs.InvalidMsg)
					if got := w.db.Rows("d1"); got != 0 {
						t.Errorf("%d rows stored behind a refused frame", got)
					}
				})
			}
		})

		// Row order is the one rule 3.4 added: the scan compares each key with its predecessor and wants
		// it strictly greater (vnodeSvr.c:3783-3795). 3.3.6.0 has no scan pass, so it takes the same
		// frame -- which is why sorting is the only answer that works on both, and why a driver that
		// worked against an older server can fail on a newer one without changing a line.
		t.Run("ordering/"+rel.name, func(t *testing.T) {
			for _, tc := range []struct {
				name  string
				stamp func(base int64) []int64
			}{
				{"descending", func(b int64) []int64 { return []int64{b + 2, b + 1, b} }},
				{"repeated", func(b int64) []int64 { return []int64{b, b, b + 1} }},
				{"first row late", func(b int64) []int64 { return []int64{b + 5, b + 6, b + 1} }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					w := newWriter(t, rel.cfg)
					base := w.rows(3).Columns[0].Cells[0]
					ts, err := decodeKey(base)
					if err != nil {
						t.Fatalf("the fixture's first row is not a timestamp: %v", err)
					}
					tb := w.rows(3)
					tb.Columns[0] = tsColumn(tc.stamp(ts)...)
					body := w.submit(w.ctb.VgID, tb)
					if rel.tail {
						w.wantCode(msgtype.VndSubmit, body, errs.InvalidMsg)
						// The screen runs before any lookup, so the refusal is about the frame even when
						// the uid in it is one nobody has.
						ghost := tb
						ghost.UID = w.ctb.TUID + 777
						w.wantCode(msgtype.VndSubmit, w.submit(w.ctb.VgID, ghost), errs.InvalidMsg)
					} else {
						rsp, err := proto.DecodeSubmitRsp(w.wantOK(msgtype.VndSubmit, body), w.tail)
						if err != nil {
							t.Fatalf("decode submit reply: %v", err)
						}
						if rsp.AffectedRows != 3 {
							t.Errorf("a 3.3.6.0 vnode wrote %d rows of an unsorted frame, want 3", rsp.AffectedRows)
						}
					}
					if rel.tail && w.db.Rows("d1") != 0 {
						t.Errorf("%d rows stored behind an unsorted frame", w.db.Rows("d1"))
					}
				})
			}
		})
	}
}

func decodeKey(c proto.Cell) (int64, error) {
	if len(c.Val) != 8 {
		return 0, fmt.Errorf("%d bytes", len(c.Val))
	}
	return int64(binary.LittleEndian.Uint64(c.Val)), nil
}

// TestWriteHandlersYieldToTheTest pins the fake's own extension point, which is what lets a test stand in
// for a server state the catalog cannot express -- a vnode that is not a leader, an out-of-memory dnode, a
// reply body the C would not send. Catalog-backed handlers are installed only for the message types nobody
// claimed, and SetHandler afterwards still overrides.
func TestWriteHandlersYieldToTheTest(t *testing.T) {
	for _, rel := range releases {
		t.Run(rel.name, func(t *testing.T) {
			cfg := rel.cfg
			cfg.Handlers = map[msgtype.Type]faked.Handler{
				msgtype.VndSubmit: func(*faked.Request) faked.Response { return faked.OK([]byte("mine")) },
			}
			w := newWriter(t, cfg)

			if got := w.wantOK(msgtype.VndSubmit, w.submit(w.ctb.VgID, w.rows(3))); !bytes.Equal(got, []byte("mine")) {
				t.Errorf("the catalog-backed handler answered a submit the test claimed: %q", got)
			}
			if n := len(w.s.RequestsOfType(msgtype.VndSubmit)); n != 1 {
				t.Errorf("%d submits recorded, want 1: a claimed handler still has to show up in Requests", n)
			}
			// The catalog did not see the frame, so nothing was counted.
			if got := w.db.Rows("d1"); got != 0 {
				t.Errorf("%d rows stored by a handler that stores nothing", got)
			}

			// Overriding after AddDB wins too, which is what lets a test set up a database first and then
			// break one message in it.
			w.s.SetHandler(msgtype.VndTableMeta, func(*faked.Request) faked.Response {
				return faked.Fail(errs.CtgNotReady)
			})
			w.wantCode(msgtype.VndTableMeta,
				(&proto.TableInfoReq{DBFName: w.db.FName(), TBName: "d1", VgID: w.ctb.VgID}).Encode(), errs.CtgNotReady)
			// The other write-path handlers are still the catalog's.
			w.wantOK(msgtype.MndUseDb, w.useDBReq(proto.InvalidVGVersion, 0, 0, 0))
		})
	}
}

// TestCreateTableBatch covers the explicit create path -- the one a driver uses before a write, or when a
// write's auto-create is not enough. What matters here is the per-request answer: a batch keeps going after
// a failure, a taken name comes back with its code and no metadata, and a created table comes back with the
// identity the driver did not have.
func TestCreateTableBatch(t *testing.T) {
	for _, rel := range releases {
		t.Run(rel.name, func(t *testing.T) {
			w := newWriter(t, rel.cfg)
			home := w.ctb.VgID

			fresh := w.ownerOf("d2")
			rsps := w.wantCreate(fresh, *w.childCreate("d2"))
			if len(rsps) != 1 {
				t.Fatalf("%d answers for 1 request", len(rsps))
			}
			r := rsps[0]
			if r.Index != 0 || errs.Code(r.Code) != errs.Success {
				t.Fatalf("answer %d: code %s, want index 0 and success", r.Index, errs.Code(r.Code).Name())
			}
			if r.Meta == nil {
				t.Fatal("a table this batch created came back without metadata")
			}
			if r.Meta.TableName != "d2" || r.Meta.SUID != w.stb.TUID || r.Meta.VgID != fresh {
				t.Errorf("created %s of suid %d in vgroup %d, want d2 of suid %d in %d",
					r.Meta.TableName, r.Meta.SUID, r.Meta.VgID, w.stb.TUID, fresh)
			}
			if r.Meta.TUID == 0 {
				t.Error("the created table has no uid, so a write to it cannot name one")
			}
			// The catalog took it in, and a metadata request afterwards agrees with what the create said.
			if w.db.Meta("d2") == nil {
				t.Fatal("d2 is not in the catalog after the create")
			}
			again, err := proto.EncodeTableMeta(w.db.Meta("d2"), rel.tail)
			if err != nil {
				t.Fatalf("encode d2 metadata: %v", err)
			}
			fromCreate, err := proto.EncodeTableMeta(r.Meta, rel.tail)
			if err != nil {
				t.Fatalf("encode the create's metadata: %v", err)
			}
			if !bytes.Equal(again, fromCreate) {
				t.Error("the create's metadata and a later TABLE META reply describe different tables")
			}
			if got := w.wantOK(msgtype.VndTableMeta,
				(&proto.TableInfoReq{DBFName: w.db.FName(), TBName: "d2", VgID: fresh}).Encode()); !bytes.Equal(got, again) {
				t.Error("the vnode does not answer for a table it just created")
			}

			// A batch mixes outcomes and keeps going: the duplicate is reported in place, with no
			// metadata, and the requests after it still run.
			shared := w.namesIn(home, 2)
			rsps = w.wantCreate(home, *w.childCreate("d1"), *w.childCreate(shared[0]), *w.childCreate(shared[1]))
			if len(rsps) != 3 {
				t.Fatalf("%d answers for 3 requests, want one per request in order", len(rsps))
			}
			codes := make([]errs.Code, len(rsps))
			for i, r := range rsps {
				// Position is the link and the index says nothing: a create of the vnode's own never
				// names its slot (vnodeSvr.c:1966 memsets it, and only the submit loop at :3490 assigns
				// the field), so an answer decoded from this route reads zero in either generation.
				if r.Index != 0 {
					t.Errorf("answer %d carries index %d, want the field left unset", i, r.Index)
				}
				codes[i] = errs.Code(r.Code)
				if i > 0 && r.Meta == nil {
					t.Errorf("%s was created without metadata", shared[i-1])
				}
			}
			if codes[0] != errs.TdbTableAlreadyExist {
				t.Errorf("an existing name answered %s, want %s", codes[0].Name(), errs.TdbTableAlreadyExist.Name())
			}
			if codes[1] != errs.Success || codes[2] != errs.Success {
				t.Errorf("the batch stopped at the duplicate: codes %v", codes)
			}
			if rsps[0].Meta != nil {
				t.Error("a name that was already taken came back with metadata")
			}

			// A name another kind of table holds belongs to something else, and that is the answer whether
			// the holder is a normal table or the stable itself.
			w.db.AddNormal("plain", []proto.Schema{{Type: types.Timestamp, Bytes: 8, Name: "ts"}})
			rsps = w.wantCreate(w.ownerOf("plain"), *w.childCreate("plain"))
			if got := errs.Code(rsps[0].Code); got != errs.TdbTableInOtherStable {
				t.Errorf("a child over a normal table answered %s, want %s", got.Name(), errs.TdbTableInOtherStable.Name())
			}
			rsps = w.wantCreate(w.ownerOf("meters"), *w.childCreate("meters"))
			if got := errs.Code(rsps[0].Code); got != errs.TdbTableInOtherStable {
				t.Errorf("a child named after the stable answered %s, want %s", got.Name(), errs.TdbTableInOtherStable.Name())
			}

			// A suid the database has no stable behind is the missing dependency rather than a bad
			// message, and it must not leave a table behind. Asked of the vnode that would own the name,
			// since routing is checked before the parent is resolved.
			rsps = w.wantCreate(w.ownerOf("orphan"), proto.CreateTbReq{
				Name: "orphan", STBName: "nosuch", SUID: 424242,
				Tags: w.tagBlob("Nowhere", 9), TagNum: uint8(len(w.stb.Tags)),
				TagNames: []string{"location", "group_id"}})
			if got := errs.Code(rsps[0].Code); got != errs.ParTableNotExist {
				t.Errorf("an unknown stable answered %s, want %s", got.Name(), errs.ParTableNotExist.Name())
			}
			if w.db.Meta("orphan") != nil {
				t.Error("a refused create still added its table to the catalog")
			}

			// Routing is checked against the vnode the batch arrived on, so a name that belongs to a
			// sibling is refused and not created here.
			misrouted := w.otherVgroup(home)
			rsps = w.wantCreate(home, *w.childCreate(misrouted))
			if got := errs.Code(rsps[0].Code); got != errs.VndHashMismatch {
				t.Errorf("%s sent to vgroup %d answered %s, want %s", misrouted, home, got.Name(), errs.VndHashMismatch.Name())
			}
			if w.db.Meta(misrouted) != nil {
				t.Errorf("%s was created even though its hash is elsewhere", misrouted)
			}
			if got := w.code(msgtype.VndCreateTable, w.createBatch(999999, *w.childCreate("d9"))); got != errs.VndInvalidVgroupId {
				t.Errorf("an unknown vgroup answered %s, want %s", got.Name(), errs.VndInvalidVgroupId.Name())
			}

			// Malformed framing never reaches a catalog at all. proto refuses an empty batch on the way
			// out, so a server should never see one; a head whose length lies is what a truncated write
			// looks like.
			if _, err := (&proto.CreateTbBatchReq{}).Encode(); !errors.Is(err, proto.ErrBadCreateTb) {
				t.Errorf("an empty batch encoded to %v, want %s", err, proto.ErrBadCreateTb)
			}
			good := w.createBatch(home, *w.childCreate("d10"))
			lied := append([]byte(nil), good...)
			binary.BigEndian.PutUint32(lied, uint32(len(good)-4))
			w.wantCode(msgtype.VndCreateTable, lied, errs.InvalidMsg)
			w.wantCode(msgtype.VndCreateTable, good[:4], errs.InvalidMsg)
			w.wantCode(msgtype.VndCreateTable, []byte{0x01}, errs.InvalidMsg)
		})
	}
}

// TestConcurrentWritePath drives the catalog the way a client with several vgroup connections does, with
// layout reads, creates and submits in flight together. The fake is what a test measures written rows
// against, so its bookkeeping -- a table's uid, its row count, the per-vgroup totals -- has to survive
// concurrent writers the way an mnode catalog's does, and go test -race is where that gets checked.
func TestConcurrentWritePath(t *testing.T) {
	for _, rel := range releases {
		t.Run(rel.name, func(t *testing.T) {
			w := newWriter(t, rel.cfg)
			const writers, frames, rowsPerFrame = 8, 4, 3

			// The layout is read on the test goroutine before anything fans out: which vgroup a name
			// belongs to is fixed once the database exists, so resolving it here keeps the race under
			// test the one a driver actually has.
			names := make([]string, writers)
			for i := range names {
				names[i] = fmt.Sprintf("c%d", i)
			}
			// Every frame is encoded up front too, because a helper that reports a failure through the
			// testing goroutine does not belong on a worker.
			plan := make([][]struct {
				vgID int32
				body []byte
			}, writers)
			for i, name := range names {
				home := w.ownerOf(name)
				for f := 0; f < frames; f++ {
					// Each write carries its own auto-create, which is what a client whose metadata cache
					// has not caught up sends -- so no writer has to read the uid another one assigned.
					tb := w.rows(rowsPerFrame)
					tb.AutoCreate = w.childCreate(name)
					tb.UID = 0
					plan[i] = append(plan[i], struct {
						vgID int32
						body []byte
					}{home, w.submit(home, tb)})
				}
			}

			type outcome struct {
				err  error
				rows int32
			}
			out := make([]outcome, writers)
			var wg sync.WaitGroup
			for i := range plan {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					// The layout read is the mnode's job and the writes are vnodes', all on one
					// connection here: one listener answers both roles.
					if _, err := w.conn.Do(w.ctx, &transport.Request{
						Type: uint32(msgtype.MndUseDb),
						Body: w.useDBReq(proto.InvalidVGVersion, 0, 0, 0),
					}); err != nil {
						out[i] = outcome{err: fmt.Errorf("writer %d: use db: %w", i, err)}
						return
					}
					var total int32
					for _, fr := range plan[i] {
						rsp, err := w.conn.Do(w.ctx, &transport.Request{Type: uint32(msgtype.VndSubmit), Body: fr.body})
						if err != nil {
							out[i] = outcome{err: fmt.Errorf("writer %d: submit: %w", i, err)}
							return
						}
						if code := errs.FromWire(rsp.Code); code != errs.Success {
							out[i] = outcome{err: fmt.Errorf("writer %d: submit answered %s", i, code.Name())}
							return
						}
						decoded, err := proto.DecodeSubmitRsp(rsp.Body, w.tail)
						if err != nil {
							out[i] = outcome{err: fmt.Errorf("writer %d: decode reply: %w", i, err)}
							return
						}
						total += decoded.AffectedRows
					}
					out[i] = outcome{rows: total}
				}(i)
			}
			wg.Wait()

			for i, o := range out {
				if o.err != nil {
					t.Error(o.err)
					continue
				}
				if o.rows != frames*rowsPerFrame {
					t.Errorf("writer %d reported %d rows, want %d", i, o.rows, frames*rowsPerFrame)
				}
			}
			for _, name := range names {
				if got := w.db.Rows(name); got != frames*rowsPerFrame {
					t.Errorf("%s holds %d rows, want %d", name, got, frames*rowsPerFrame)
				}
			}
			// The fixture's two tables plus one per writer, each with its own uid: a lost update in the
			// catalog shows up here as a missing table or a reused identity.
			metas := w.db.TableNames()
			if len(metas) != 2+writers {
				t.Errorf("the catalog holds %d tables %v, want %d", len(metas), metas, 2+writers)
			}
			seen := map[int64]string{}
			for _, name := range names {
				m := w.db.Meta(name)
				if m == nil {
					t.Errorf("%s is missing from the catalog", name)
					continue
				}
				if other, dup := seen[m.TUID]; dup {
					t.Errorf("%s and %s share uid %d", name, other, m.TUID)
				}
				seen[m.TUID] = name
			}
		})
	}
}
