package td

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/internal/faked"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/types"
)

// The native write path against a fake taosd: USE DB for the layout, TABLE META for the identity, then a
// submit whose bytes the test reads back. These cases hold the *driver* still rather than the protocol --
// proto's own tests pin the encoders, internal/faked's pin the server's answers -- so what they aim at is
// the wiring in between: that a Go value reaches the vgroup that owns it, that a refusal a refresh can fix
// is retried and one it cannot is not, and that rows handed over in the wrong order leave in the order the
// server wants.
//
// The clients here are built directly rather than through Pool, because Pool dials taosadapter first and a
// native fixture has no adapter. The fake listens on one port and answers every role, so the management
// connection and the vgroup connection are the same address -- which is also what a single-dnode cluster
// looks like, and why a write to a many-vgroup database costs one socket rather than one per vgroup.

var nativeReleases = []struct {
	name string
	cfg  faked.Config
}{
	{"3.3.6.0", faked.Config{Version: "3.3.6.0.community"}},
	{"3.4.4.2", faked.Config{Version: faked.DefaultVersion}},
}

// wideCols is a normal table with one column of most of the kinds the value encoder handles, which lets a
// single write exercise the codec end to end.
//
// The widths are SSchema lengths, which for the two string kinds include the bytes TDengine puts in front
// of the content: a VARCHAR of 10 holds 8 bytes of text (a value wider than `bytes - VARSTR_HEADER_SIZE`
// is what tdataformat.c:1361 refuses), and an NCHAR of 12 holds two characters.
var wideCols = []proto.Schema{
	{Type: types.Timestamp, Bytes: 8, Name: "ts"},
	{Type: types.Bool, Bytes: 1, Name: "b"},
	{Type: types.Int, Bytes: 4, Name: "i"},
	{Type: types.BigInt, Bytes: 8, Name: "bi"},
	{Type: types.UTinyInt, Bytes: 1, Name: "ut"},
	{Type: types.Double, Bytes: 8, Name: "d"},
	{Type: types.VarChar, Bytes: 10, Name: "v"},
	{Type: types.NChar, Bytes: 12, Name: "n"},
	{Type: types.SmallInt, Bytes: 2, Name: "sm"},
}

var (
	stableCols = []proto.Schema{
		{Type: types.Timestamp, Bytes: 8, Name: "ts"},
		{Type: types.Float, Bytes: 4, Name: "current"},
		{Type: types.VarChar, Bytes: 16, Name: "phase"},
	}
	// The tags are a VARCHAR and an INT: the length-prefixed value and the fixed-width slot, which are
	// the two shapes an STag blob carries.
	stableTags = []proto.Schema{
		{Type: types.VarChar, Bytes: 32, Name: "location"},
		{Type: types.Int, Bytes: 4, Name: "group_id"},
	}
	pairsCols = []proto.Schema{
		{Type: types.Timestamp, Bytes: 8, Name: "ts"},
		{Type: types.Int, Bytes: 4, Name: "a"},
		{Type: types.VarChar, Bytes: 8, Name: "b"},
	}
)

// nativeEnv is a fake taosd, the database a test built in it, and a client whose only route to it is the
// native one.
type nativeEnv struct {
	t     *testing.T
	cfg   faked.Config
	ctx   context.Context
	addr  string
	setup func(*faked.Server) *faked.Database

	s  *faked.Server
	db *faked.Database
	c  *Client
}

// startNative pins a port, brings the fake up on it, and hands back the fixture.
//
// The port is claimed before the server exists and reused by every instance of it, which is what lets
// killServer rebuild a dead taosd at the address the client has already cached. That is the only way to ask
// "does the driver notice its socket is gone" without a proxy in the middle.
func startNative(t *testing.T, cfg faked.Config, setup func(*faked.Server) *faked.Database) *nativeEnv {
	t.Helper()
	ver := cfg.Version
	if ver == "" {
		ver = faked.DefaultVersion
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	addr := freeAddr(t)
	e := &nativeEnv{
		t: t, cfg: cfg, ctx: ctx, addr: addr, setup: setup,
		c: &Client{native: newNativeSession(
			Config{User: faked.DefaultUser, Password: faked.DefaultPassword}, []string{addr}, ver)},
	}
	e.listen()
	return e
}

func (e *nativeEnv) listen() {
	e.t.Helper()
	s, err := faked.Listen(e.addr, e.cfg)
	if err != nil {
		e.t.Fatalf("faked: listen %s: %v", e.addr, err)
	}
	e.s = s
	e.db = e.setup(s)
	e.t.Cleanup(func() { _ = s.Close() })
}

// killServer drops the server, leaving the client holding sockets to a port nothing listens on.
func (e *nativeEnv) killServer() {
	e.t.Helper()
	if err := e.s.Close(); err != nil {
		e.t.Errorf("faked: close: %v", err)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving a port: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("releasing the reserved port: %v", err)
	}
	return addr
}

func (e *nativeEnv) count(t *testing.T, typ msgtype.Type) int {
	e.t.Helper()
	return len(e.s.RequestsOfType(typ))
}

// submit decodes the last submit the fake received, so a test can assert on the bytes the driver produced
// rather than only on the answer it got.
func (e *nativeEnv) submit(t *testing.T) *proto.TableData {
	t.Helper()
	reqs := e.s.RequestsOfType(msgtype.VndSubmit)
	if len(reqs) == 0 {
		t.Fatal("no submit reached the fake")
	}
	frame, err := proto.DecodeSubmit(reqs[len(reqs)-1].Body)
	if err != nil {
		t.Fatalf("decoding the submit the driver sent: %v", err)
	}
	if len(frame.Tables) != 1 {
		t.Fatalf("frame has %d tables, want 1", len(frame.Tables))
	}
	return &frame.Tables[0]
}

func TestWriteRowsNormalTable(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, wideDB)
			rows := []Row{
				{time.Unix(1700000000, 0), true, int32(-7), int64(-9000000000), uint8(255),
					3.5, "hi", "中", int16(-3)},
				{time.Unix(1700000001, 0), nil, int32(0), int64(0), uint8(0),
					math.Inf(-1), "", "", int16(0)},
			}
			got, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "wide", Rows: rows})
			if err != nil {
				t.Fatalf("WriteRows: %v", err)
			}
			if got != 2 {
				t.Errorf("WriteRows = %d rows, want 2 (the count is the server's answer)", got)
			}
			if n := e.db.Rows("wide"); n != 2 {
				t.Errorf("the fake accepted %d rows, want 2", n)
			}

			tb := e.submit(t)
			if tb.AutoCreate != nil {
				t.Error("a write to a table the server knows carried a create request")
			}
			meta := e.db.Meta("wide")
			if meta == nil {
				t.Fatal("the fixture's table is not in the catalog")
			}
			if tb.UID != meta.TUID || tb.SUID != 0 || tb.SVer != meta.SVer {
				t.Errorf("frame identity = uid %d suid %d sver %d, catalog says %d/0/%d",
					tb.UID, tb.SUID, tb.SVer, meta.TUID, meta.SVer)
			}
			if len(tb.Columns) != len(wideCols) {
				t.Fatalf("frame has %d columns, want %d", len(tb.Columns), len(wideCols))
			}
			// Column ids come from the metadata, not from the position a column happens to sit at in the
			// caller's list, so the server's own schema is what this compares against.
			for i, c := range tb.Columns {
				want := meta.Columns[i]
				if c.CID != want.CID {
					t.Errorf("column %d has cid %d, the metadata says %d", i, c.CID, want.CID)
				}
				if c.Type != want.Type {
					t.Errorf("column %d is typed %s, the metadata says %s", i, c.Type, want.Type)
				}
			}

			ts := column(t, tb, 1)
			if ticks := int64Column(ts); len(ticks) != 2 ||
				ticks[0] != 1700000000000 || ticks[1] != 1700000001000 {
				t.Errorf("timestamps = %v, want the millisecond form of the two rows", ticks)
			}
			// A Go nil is SQL NULL, which the block carries as its own kind rather than as a value.
			if kind := column(t, tb, 2).Cells[1].Kind; kind != proto.CellNull {
				t.Errorf("the nil bool arrived as %v, want CellNull", kind)
			}
			if kind := column(t, tb, 2).Cells[0].Kind; kind != proto.CellValue {
				t.Errorf("the true bool arrived as %v, want CellValue", kind)
			}
			if s := stringColumn(column(t, tb, 7)); len(s) != 2 || s[0] != "hi" || s[1] != "" {
				t.Errorf("VARCHAR column = %q, want [hi \"\"]", s)
			}
			// NCHAR is UCS-4 little-endian, four bytes per character.
			if n := column(t, tb, 8).Cells[0].Val; len(n) != 4 || binary.LittleEndian.Uint32(n) != 0x4e2d {
				t.Errorf("NCHAR 中 = % x, want 2d4e0000", n)
			}
			if d := binary.LittleEndian.Uint64(column(t, tb, 6).Cells[1].Val); !math.IsInf(math.Float64frombits(d), -1) {
				t.Errorf("DOUBLE -Inf arrived as % x", d)
			}
			if ut := column(t, tb, 5).Cells[0].Val; len(ut) != 1 || ut[0] != 255 {
				t.Errorf("TINYINT UNSIGNED 255 arrived as % x", ut)
			}
		})
	}
}

// TestWriteRowsColumnSubsetAndOrder writes three of a table's nine columns, named in an order that is
// neither the schema's nor case-matched, with the rows out of order. The frame has to lead with the
// timestamp and hold the rest by column id -- the order the server binary-searches over -- and the values
// have to follow the sort.
func TestWriteRowsColumnSubsetAndOrder(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, wideDB)
			rows := []Row{
				{"later", time.Unix(1700000002, 0), int64(2)},
				{"earlier", time.Unix(1700000000, 0), int64(1)},
			}
			b := Batch{Table: "wide", Columns: []string{"v", "TS", "bi"}, Rows: rows}
			if _, err := e.c.WriteRows(e.ctx, "wr", b); err != nil {
				t.Fatalf("WriteRows: %v", err)
			}
			tb := e.submit(t)
			var got []int16
			for _, c := range tb.Columns {
				got = append(got, c.CID)
			}
			// ts is cid 1, bi is 4, v is 7: sorted by id, not in the order the caller listed them.
			if len(got) != 3 || got[0] != 1 || got[1] != 4 || got[2] != 7 {
				t.Errorf("column order = %v, want [1 4 7]", got)
			}
			if ticks := int64Column(column(t, tb, 1)); ticks[0] != 1700000000000 {
				t.Errorf("rows were not sorted by timestamp: %v", ticks)
			}
			if v := stringColumn(column(t, tb, 7)); len(v) != 2 || v[0] != "earlier" || v[1] != "later" {
				t.Errorf("the value column did not follow the sort: %q", v)
			}
		})
	}
}

// TestWriteRowsPrecision checks that a time.Time is written in the database's unit rather than in
// milliseconds, which is what the metadata's precision field is for.
func TestWriteRowsPrecision(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, func(s *faked.Server) *faked.Database {
		db := s.AddDB("wr", 0)
		db.SetPrecision(types.Micro)
		db.AddNormal("wide", wideCols)
		return db
	})
	if _, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "wide", Columns: []string{"ts"},
		Rows: []Row{{time.Unix(1, 234000)}}}); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	if got := int64Column(column(t, e.submit(t), 1)); got[0] != 1000234 {
		t.Errorf("microsecond precision wrote %d ticks, want 1000234", got[0])
	}
}

// TestWriteRowsAscending covers the normalisation the C client performs before a submit: rows arrive in
// ascending order, and rows sharing a timestamp become one row where the later value wins and a value the
// later row omitted keeps what was there. 3.4's vnode refuses a frame that is not strictly ascending
// (vnodeSvr.c:3783-3795, which the fake models), so on that release a driver that skipped the sort would be
// caught by the server; the assertions below hold on both.
func TestWriteRowsAscending(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, pairsDB)
			rows := []Row{
				{time.Unix(3, 0), int32(30), "three"},
				{time.Unix(1, 0), int32(10), "one"},
				// Two rows on one key. The merge walks the sorted rows forwards, so the second is the
				// later one: its a replaces the value, and its omitted b leaves the earlier one alone.
				{time.Unix(2, 0), int32(20), "two"},
				{time.Unix(2, 0), 21, None},
			}
			got, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "pairs", Rows: rows})
			if err != nil {
				t.Fatalf("WriteRows: %v", err)
			}
			if got != 3 {
				t.Errorf("WriteRows = %d, want 3: two rows share a timestamp and merge into one", got)
			}
			tb := e.submit(t)
			if ticks := int64Column(column(t, tb, 1)); len(ticks) != 3 ||
				ticks[0] != 1000 || ticks[1] != 2000 || ticks[2] != 3000 {
				t.Errorf("timestamps = %v, want [1000 2000 3000]", ticks)
			}
			if vals := int32Column(column(t, tb, 2)); vals[1] != 21 {
				t.Errorf("the merged row kept a = %d, want 21 (the later value wins)", vals[1])
			}
			b := stringColumn(column(t, tb, 3))
			if len(b) != 3 || b[1] != "two" {
				t.Errorf("the merged row kept b = %q, want \"two\" (an omitted value survives)", b)
			}
			if kind := column(t, tb, 3).Cells[1].Kind; kind != proto.CellValue {
				t.Errorf("the merged VARCHAR cell is %v, want a value", kind)
			}
		})
	}
}

func TestWriteRowsRefusesNullTimestamp(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, pairsDB)
	for _, name := range []string{"null", "omitted"} {
		t.Run(name, func(t *testing.T) {
			v := any(nil)
			if name == "omitted" {
				v = None
			}
			before := e.count(t, msgtype.VndSubmit)
			_, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "pairs", Rows: []Row{{v, int32(1), "x"}}})
			if !errors.Is(err, errs.ParPrimaryKeyIsNull) {
				t.Errorf("WriteRows error = %v, want PAR_PRIMARY_KEY_IS_NULL", err)
			}
			if got := e.count(t, msgtype.VndSubmit); got != before {
				t.Errorf("a frame with no key reached the server (%d submits)", got)
			}
		})
	}
}

func TestWriteRowsAutoCreateChild(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, metersDB)
			b := Batch{
				Table:  "d9",
				Stable: "meters",
				// A Go nil tag is an absent tag, not an empty one: see the assertions below and
				// native_live_test.go, which is where a real vnode says what it reads back.
				Tags: []any{"SF", nil},
				Rows: []Row{
					{time.Unix(1700000000, 0), 12.5, "L1"},
					{time.Unix(1700000001, 0), 13.0, None},
				},
			}
			got, err := e.c.WriteRows(e.ctx, "wr", b)
			if err != nil {
				t.Fatalf("WriteRows: %v", err)
			}
			if got != 2 {
				t.Errorf("WriteRows = %d, want 2", got)
			}
			if n := e.db.Rows("d9"); n != 2 {
				t.Errorf("the fake accepted %d rows into the new child, want 2", n)
			}

			tb := e.submit(t)
			if tb.AutoCreate == nil {
				t.Fatal("the first write to an unknown child carried no create request")
			}
			stb := e.db.Meta("meters")
			if tb.AutoCreate.STBName != "meters" || tb.AutoCreate.SUID != stb.TUID {
				t.Errorf("the create names %q under suid %d, want meters under %d",
					tb.AutoCreate.STBName, tb.AutoCreate.SUID, stb.TUID)
			}
			// The NULL tag is in neither list: the blob holds one entry and the names agree with it, while
			// TagNum stays the stable's count. parInsertSql.c drops the value at :1720 and the name with it
			// at :1703; parInsertUtil.c:197 takes tagNum from the stable regardless. Writing a NULL-typed
			// entry instead is what a real vnode hands back as the value zero -- the live suite checks the
			// read-back; this checks that the frame is the one that produces NULL.
			if names := tb.AutoCreate.TagNames; len(names) != 1 || names[0] != "location" {
				t.Errorf("TagNames = %v, want [location]", names)
			}
			if tb.AutoCreate.TagNum != uint8(len(stb.Tags)) {
				t.Errorf("TagNum = %d, want the stable's %d", tb.AutoCreate.TagNum, len(stb.Tags))
			}
			// struct STag is flags(int8) len(int16) nTag(int16) ver(int32), so the entry count sits at 3.
			if n := int(binary.LittleEndian.Uint16(tb.AutoCreate.Tags[3:5])); n != len(tb.AutoCreate.TagNames) {
				t.Errorf("the blob counts %d entries for %d names", n, len(tb.AutoCreate.TagNames))
			}
			// The rows are written under a uid the vnode assigns, so a driver that has never seen the
			// table sends zero and takes the assigned one back from the response.
			if tb.UID != 0 {
				t.Errorf("an auto-create frame carried uid %d, want 0", tb.UID)
			}
			if tb.SUID != stb.TUID {
				t.Errorf("frame suid = %d, want the stable's %d", tb.SUID, stb.TUID)
			}
			child := e.db.Meta("d9")
			if child == nil {
				t.Fatal("the fake did not create the child table")
			}
			if len(tb.Columns) != len(stableCols) {
				t.Errorf("the child's frame has %d columns, want the stable's %d",
					len(tb.Columns), len(stableCols))
			}

			// The create's response carried the child's metadata, so the next batch to that table needs
			// neither a metadata round trip nor a second create. What the first write spent is not the
			// point: it had to ask about the table (miss) and about its stable (for the suid and the tag
			// schema). The point is that the second write added nothing to the count.
			metas := e.count(t, msgtype.VndTableMeta)
			if _, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "d9",
				Rows: []Row{{time.Unix(1700000002, 0), 14.0, "L2"}}}); err != nil {
				t.Fatalf("second WriteRows: %v", err)
			}
			second := e.submit(t)
			if second.AutoCreate != nil {
				t.Error("the second write still asked to create the table")
			}
			if second.UID != child.TUID {
				t.Errorf("the second write used uid %d, want the uid the create assigned (%d)",
					second.UID, child.TUID)
			}
			if n := e.count(t, msgtype.VndTableMeta); n != metas {
				t.Errorf("%d metadata requests after the second write, want the %d the first one used: "+
					"the create response is the child's schema", n, metas)
			}
			if n := e.db.Rows("d9"); n != 3 {
				t.Errorf("the fake holds %d rows for d9, want 3", n)
			}
		})
	}
}

func TestWriteRowsWritesToExistingChild(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, func(s *faked.Server) *faked.Database {
		db := metersDB(s)
		db.AddChild("meters", "d1")
		return db
	})
	if _, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "d1", Rows: []Row{
		{time.Unix(1700000000, 0), 1.5, "L1"},
	}}); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	tb := e.submit(t)
	if tb.AutoCreate != nil {
		t.Error("a table the server already knows should not be created again")
	}
	meta := e.db.Meta("d1")
	if tb.SUID != meta.SUID || tb.UID != meta.TUID {
		t.Errorf("frame uid/suid = %d/%d, catalog says %d/%d",
			tb.UID, tb.SUID, meta.TUID, meta.SUID)
	}
}

func TestWriteRowsTagCountMismatch(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, metersDB)
	_, err := e.c.WriteRows(e.ctx, "wr", Batch{
		Table: "d7", Stable: "meters",
		// The stable has two tags and one was given. Nothing can be inferred about the other, and a
		// blob with a missing entry reads back as a table with fewer tags than its stable.
		Tags: []any{"SF"},
		Rows: []Row{{time.Unix(1700000000, 0), 1.0, "L1"}},
	})
	if !errors.Is(err, ErrColumn) {
		t.Errorf("error = %v, want ErrColumn", err)
	}
	if n := e.count(t, msgtype.VndSubmit); n != 0 {
		t.Errorf("%d submits reached the fake, want none", n)
	}
}

func TestWriteRowsUnknownTableWithoutStable(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, metersDB)
	_, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "ghost", Rows: []Row{
		{time.Unix(1700000000, 0), 1.0, "L1"},
	}})
	if !errors.Is(err, errs.TdbTableNotExist) {
		t.Errorf("error = %v, want TABLE_NOT_EXIST", err)
	}
	// A missing table is one the driver cannot know is permanent -- another session may have created it a
	// moment ago, which is why TABLE_NOT_EXIST is on the refresh list at all -- so the budget is spent on
	// metadata reads. What is pinned here is that nothing is submitted without a schema to build from, and
	// that the refusal survives the retries.
	if n := e.count(t, msgtype.VndTableMeta); n != proto.MaxRefreshAttempts {
		t.Errorf("%d metadata requests, want one per attempt (%d)", n, proto.MaxRefreshAttempts)
	}
	if n := e.count(t, msgtype.VndSubmit); n != 0 {
		t.Errorf("%d submits, want none", n)
	}
}

// TestWriteRowsRetryBudget drives the refresh loop with an error that never goes away: the vgroup keeps
// saying the table is routed elsewhere. What is pinned is how many times the driver tries, because that
// bound is what stops a split in progress from turning into an infinite loop, and because it is the C's own
// budget rather than a number this package invented.
func TestWriteRowsRetryBudget(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, wideDB)
	e.s.SetHandler(msgtype.VndSubmit, func(*faked.Request) faked.Response {
		return faked.Fail(errs.VndHashMismatch)
	})
	_, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "wide", Rows: []Row{
		{time.Unix(1700000000, 0), true, int32(1), int64(1), uint8(1), 1.0, "a", "b", int16(1)},
	}})
	if !errors.Is(err, errs.VndHashMismatch) {
		t.Errorf("error = %v, want VND_HASH_MISMATCH", err)
	}
	if n := e.count(t, msgtype.VndSubmit); n != proto.MaxRefreshAttempts {
		t.Errorf("%d submits, want the %d-attempt budget", n, proto.MaxRefreshAttempts)
	}
	// A full refresh throws the layout away, so every attempt asks the mnode for it again.
	if n := e.count(t, msgtype.MndUseDb); n != proto.MaxRefreshAttempts {
		t.Errorf("%d USE DB requests, want one per attempt", n)
	}
	// One handshake: retrying a refusal is not a reason to reconnect.
	if n := e.count(t, msgtype.MndConnect); n != 1 {
		t.Errorf("%d handshakes, want 1", n)
	}
}

// TestWriteRowsRefreshesMetaOnStaleSchemaVer is the case where a refresh is what makes the write succeed.
// 3.3.6.0's vnode compares the frame's schema version against its own and refuses the batch
// (vnodeSvr.c:2038-2044 at that tag), which the fake reproduces; 3.4 stopped comparing it for a columnar
// frame, so the case runs on the older release only.
func TestWriteRowsRefreshesMetaOnStaleSchemaVer(t *testing.T) {
	e := startNative(t, faked.Config{Version: "3.3.6.0.community"}, wideDB)
	if _, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "wide", Rows: []Row{
		{time.Unix(1700000000, 0), true, int32(1), int64(1), uint8(1), 1.0, "a", "b", int16(1)},
	}}); err != nil {
		t.Fatalf("first WriteRows: %v", err)
	}
	// An ALTER moved the schema out from under the cache.
	e.db.SetSVer("wide", 9)
	before := e.count(t, msgtype.VndSubmit)
	rows := []Row{
		{time.Unix(1700000001, 0), false, int32(2), int64(2), uint8(2), 2.0, "c", "d", int16(2)},
		{time.Unix(1700000002, 0), false, int32(3), int64(3), uint8(3), 3.0, "e", "f", int16(3)},
	}
	if _, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "wide", Rows: rows}); err != nil {
		t.Fatalf("second WriteRows: %v", err)
	}
	if n := e.db.Rows("wide"); n != 3 {
		t.Errorf("the fake holds %d rows, want 3", n)
	}
	// The cached answer was refused and the fresh one was accepted, so one metadata read each.
	if n := e.count(t, msgtype.VndTableMeta); n != 2 {
		t.Errorf("%d metadata requests, want 2", n)
	}
	if n := e.count(t, msgtype.MndUseDb); n != 1 {
		t.Errorf("%d USE DB requests, want 1: a schema complaint does not invalidate the routing", n)
	}
	// Two submits for this write: the attempt the stale version was refused on, and the one that took.
	if n := e.count(t, msgtype.VndSubmit) - before; n != 2 {
		t.Errorf("%d submits for the second write, want 2", n)
	}
	if got := e.submit(t).SVer; got != 9 {
		t.Errorf("the accepted frame carries sver %d, want the refreshed 9", got)
	}
}

// TestWriteRowsReconnects is the reason the native session dialls lazily instead of at Open: a socket that
// dies between writes has to be noticed, and the routing table read from the old leader is not worth
// keeping.
func TestWriteRowsReconnects(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, wideDB)
	one := Batch{Table: "wide", Columns: []string{"ts", "i"}, Rows: []Row{
		{time.Unix(1700000000, 0), int32(1)},
	}}
	if _, err := e.c.WriteRows(e.ctx, "wr", one); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	if n := e.count(t, msgtype.MndConnect); n != 1 {
		t.Fatalf("%d handshakes, want 1 before the restart", n)
	}
	if _, err := e.c.WriteRows(e.ctx, "wr", one); err != nil {
		t.Fatalf("a second write on a live session: %v", err)
	}
	// Two writes, one session: the sockets are held because a write path that reconnects per batch would
	// pay a handshake for every table it touches.
	if n := e.count(t, msgtype.MndConnect); n != 1 {
		t.Errorf("%d handshakes across two writes, want 1", n)
	}

	e.killServer()
	e.listen()

	// Whether the write that discovers the dead socket itself fails depends on how fast the reader notices,
	// so the assertion is on what follows it: the session recovers on its own, and it re-handshakes to do
	// so.
	_, _ = e.c.WriteRows(e.ctx, "wr", one)
	if _, err := e.c.WriteRows(e.ctx, "wr", one); err != nil {
		t.Fatalf("WriteRows after the server came back: %v", err)
	}
	if n := e.count(t, msgtype.MndConnect); n == 0 {
		t.Fatal("the new server saw no CONNECT: the client wrote on a socket nobody was reading")
	}
	// A reconnect discards the caches, so the layout and the schema were read from the new process.
	if n := e.count(t, msgtype.MndUseDb); n == 0 {
		t.Error("no USE DB request after the reconnect")
	}
	if n := e.db.Rows("wide"); n == 0 {
		t.Error("the rebuilt catalog holds no rows: the write after the reconnect did not land")
	}
}

// TestWriteRowsRefusesBadValues covers the rejections the driver makes out of the metadata rather than out
// of a server's complaint about a frame: the identity of the error is a td sentinel (or a code the C
// computes before it sends), and no submit leaves. The routing reads still happen, because a column's type
// and width are what the refusal is measured against.
func TestWriteRowsRefusesBadValues(t *testing.T) {
	long := make([]byte, 40)
	for i := range long {
		long[i] = 'z'
	}
	tests := []struct {
		name  string
		cols  []string
		row   Row
		table string
		want  error
	}{
		{
			name: "varchar_too_long", table: "wide", cols: []string{"ts", "v"},
			row: Row{time.Unix(1, 0), string(long)}, want: ErrTooLong,
		},
		{
			// 12 bytes hold two UCS-4 characters plus the length prefix, not three.
			name: "nchar_too_long", table: "wide", cols: []string{"ts", "n"},
			row: Row{time.Unix(1, 0), "中文測"}, want: ErrTooLong,
		},
		{
			name: "int_out_of_range", table: "wide", cols: []string{"ts", "i"},
			row: Row{time.Unix(1, 0), int64(1) << 40}, want: ErrRange,
		},
		{
			name: "negative_into_unsigned", table: "wide", cols: []string{"ts", "ut"},
			row: Row{time.Unix(1, 0), int8(-1)}, want: ErrRange,
		},
		{
			name: "string_into_timestamp", table: "wide", cols: []string{"ts"},
			row: Row{"not a time"}, want: ErrValue,
		},
		{
			name: "string_into_int", table: "wide", cols: []string{"ts", "i"},
			row: Row{time.Unix(1, 0), "seven"}, want: ErrValue,
		},
		{
			// The server would iconv-fail the same way; refusing here keeps a bad value out of a frame.
			name: "invalid_utf8_in_nchar", table: "wide", cols: []string{"ts", "n"},
			row: Row{time.Unix(1, 0), string([]byte{0xff, 0xfe})}, want: ErrValue,
		},
		{
			name: "unknown_column", table: "wide", cols: []string{"ts", "nope"},
			row: Row{time.Unix(1, 0), 1}, want: ErrColumn,
		},
		{
			name: "column_listed_twice", table: "wide", cols: []string{"ts", "i", "i"},
			row: Row{time.Unix(1, 0), 1, 2}, want: ErrColumn,
		},
		{
			// The server's own complaint is PAR_INVALID_FIRST_COLUMN, and it is the frame the client
			// refuses to build rather than the round trip that says so.
			name: "no_timestamp_column", table: "wide", cols: []string{"i"},
			row: Row{1}, want: errs.ParInvalidFirstColumn,
		},
		{
			name: "ragged_row", table: "wide", cols: []string{"ts", "i"},
			row: Row{time.Unix(1, 0)}, want: ErrRowLength,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := startNative(t, faked.Config{Version: faked.DefaultVersion}, metersDB)
			_, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: tt.table, Columns: tt.cols, Rows: []Row{tt.row}})
			if err == nil {
				t.Fatal("WriteRows accepted a row it should refuse")
			}
			if !errors.Is(err, tt.want) {
				t.Errorf("error = %v, want %v", err, tt.want)
			}
			if n := e.count(t, msgtype.VndSubmit); n != 0 {
				t.Errorf("%d submits reached the fake, want none", n)
			}
		})
	}
}

func TestWriteRowsArgumentChecks(t *testing.T) {
	ctx := context.Background()
	oneRow := Batch{Table: "t", Rows: []Row{{time.Unix(1, 0)}}}

	t.Run("no_native_route", func(t *testing.T) {
		c := &Client{db: "wr"}
		if _, err := c.WriteRows(ctx, "", oneRow); !errors.Is(err, ErrNoNative) {
			t.Errorf("error = %v, want ErrNoNative", err)
		}
	})
	t.Run("no_database", func(t *testing.T) {
		c := &Client{}
		if _, err := c.WriteRows(ctx, "", oneRow); err == nil || errors.Is(err, ErrNoNative) {
			t.Errorf("error = %v, want a complaint about the missing database", err)
		}
	})
	t.Run("no_table", func(t *testing.T) {
		c := &Client{db: "wr"}
		if _, err := c.WriteRows(ctx, "wr", Batch{}); err == nil {
			t.Error("WriteRows accepted a batch with no table name")
		}
	})
	t.Run("no_batches", func(t *testing.T) {
		c := &Client{db: "wr", native: newNativeSession(Config{User: "root"},
			[]string{"127.0.0.1:1"}, faked.DefaultVersion)}
		if n, err := c.WriteRows(ctx, "wr"); err != nil || n != 0 {
			t.Errorf("WriteRows = (%d, %v), want (0, nil) with nothing to write", n, err)
		}
	})
	t.Run("empty_batch_is_not_an_error", func(t *testing.T) {
		e := startNative(t, faked.Config{Version: faked.DefaultVersion}, wideDB)
		n, err := e.c.WriteRows(e.ctx, "wr", Batch{Table: "wide"})
		if err != nil || n != 0 {
			t.Errorf("WriteRows = (%d, %v), want (0, nil) for a batch with no rows", n, err)
		}
		if got := e.count(t, msgtype.MndUseDb); got != 0 {
			t.Errorf("%d USE DB requests for an empty batch, want none", got)
		}
	})
	t.Run("unparseable_native_version", func(t *testing.T) {
		// The version decides the framing, so a value that does not parse is refused when the session is
		// built rather than as a corrupt handshake later.
		c := &Client{native: newNativeSession(Config{User: "root"}, []string{"127.0.0.1:1"}, "3.4")}
		if _, err := c.WriteRows(ctx, "wr", oneRow); err == nil {
			t.Error("WriteRows accepted an unparseable server version")
		}
	})
}

// TestWriteRowsUsesSessionDatabase checks the two things the mnode needs in a USE DB that a user's string
// does not provide: the qualified name, and the invalid stamp that says "send me the whole layout".
func TestWriteRowsUsesSessionDatabase(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, wideDB)
	e.c.db = "wr"
	if _, err := e.c.WriteRows(e.ctx, "", Batch{Table: "wide", Columns: []string{"ts"},
		Rows: []Row{{time.Unix(1700000000, 0)}}}); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	reqs := e.s.RequestsOfType(msgtype.MndUseDb)
	if len(reqs) != 1 {
		t.Fatalf("%d USE DB requests, want 1", len(reqs))
	}
	req, err := proto.DecodeUseDbReq(reqs[0].Body)
	if err != nil {
		t.Fatalf("decoding the USE DB request: %v", err)
	}
	if req.DBFName != "1.wr" {
		t.Errorf("USE DB asked for %q, want the qualified 1.wr", req.DBFName)
	}
	if req.VGVersion != proto.InvalidVGVersion {
		t.Errorf("a cold layout request sent VGVersion %d, want the invalid stamp %d",
			req.VGVersion, proto.InvalidVGVersion)
	}
}

func TestWriteRowsMultipleBatches(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startNative(t, rel.cfg, metersDB)
			total, err := e.c.WriteRows(e.ctx, "wr",
				Batch{Table: "d1", Stable: "meters", Tags: []any{"SF", int32(1)}, Rows: []Row{
					{time.Unix(1, 0), 1.0, "L1"},
				}},
				// d2 is also new, and its first tag is NULL -- the shape a device reports when it does
				// not know where it is.
				Batch{Table: "d2", Stable: "meters", Tags: []any{nil, int32(2)}, Rows: []Row{
					{time.Unix(2, 0), 2.0, "L2"},
					{time.Unix(3, 0), 3.0, "L3"},
				}},
				// d1 is now cached, so this batch carries no create request.
				Batch{Table: "d1", Rows: []Row{{time.Unix(4, 0), 4.0, "L1"}}},
			)
			if err != nil {
				t.Fatalf("WriteRows: %v", err)
			}
			if total != 4 {
				t.Errorf("total = %d, want 4 (one submit per batch, summed)", total)
			}
			if n := e.db.Rows("d1"); n != 2 {
				t.Errorf("d1 holds %d rows, want 2", n)
			}
			if n := e.db.Rows("d2"); n != 2 {
				t.Errorf("d2 holds %d rows, want 2", n)
			}
			// One submit per batch: the C puts no cap on a frame's row count, so neither does this, and
			// how large a batch to hand over stays the caller's decision.
			if n := e.count(t, msgtype.VndSubmit); n != 3 {
				t.Errorf("%d submits, want 3", n)
			}
		})
	}
}

// TestWriteRowsRefusesVersionMismatch is what Config.NativeVersion exists to be set correctly for. The
// mnode compares the version a CONNECT claims against its own and refuses a peer it cannot speak with
// (taosCheckVersionCompatibleFromStr, called from mndProcessConnectReq at mndProfile.c:647), and the answer
// has to reach the caller with the string to set -- otherwise a wrong belief looks like an authentication
// problem.
//
// An edition mismatch is the case that reaches the mnode at all: the framing generation comes out of the
// major and minor numbers, so a claim that differs there dies in the transport instead, which proto's and
// internal/faked's own tests pin. Here the framing agrees and only the version gate refuses.
func TestWriteRowsRefusesVersionMismatch(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, wideDB)
	c := &Client{native: newNativeSession(
		Config{User: faked.DefaultUser, Password: faked.DefaultPassword}, []string{e.addr}, "3.4.4.2")}
	t.Cleanup(func() { _ = c.Close() })

	_, err := c.WriteRows(e.ctx, "wr", Batch{Table: "wide", Columns: []string{"ts"},
		Rows: []Row{{time.Unix(1, 0)}}})
	if !errors.Is(err, errs.EditionNotCompatible) {
		t.Fatalf("error = %v, want EDITION_NOT_COMPATIBLE", err)
	}
	if want := `"3.4.4.2"`; !strings.Contains(err.Error(), want) {
		// The claim is the thing the caller can change, so the report has to carry it. A bare "edition not
		// compatible" reads like a licensing problem instead.
		t.Errorf("error = %v, want it to name the version that was claimed (%s)", err, want)
	}
	if n := e.count(t, msgtype.VndSubmit); n != 0 {
		t.Errorf("%d submits, want none: a refused handshake leaves no session to write on", n)
	}
}

func TestNativeSessionClose(t *testing.T) {
	e := startNative(t, faked.Config{Version: faked.DefaultVersion}, wideDB)
	one := Batch{Table: "wide", Columns: []string{"ts"}, Rows: []Row{{time.Unix(1700000000, 0)}}}
	if _, err := e.c.WriteRows(e.ctx, "wr", one); err != nil {
		t.Fatalf("WriteRows: %v", err)
	}
	if err := e.c.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := e.c.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if _, err := e.c.WriteRows(e.ctx, "wr", one); !errors.Is(err, ErrClosed) {
		t.Errorf("a write after Close = %v, want ErrClosed", err)
	}
	// A nil session is what a Client holds when Config.Native was left empty, and closing one is a no-op.
	var nilSession *nativeSession
	if err := nilSession.Close(); err != nil {
		t.Errorf("(*nativeSession)(nil).Close() = %v, want nil", err)
	}
}

// ---- fixtures and assertion helpers ----

func wideDB(s *faked.Server) *faked.Database {
	db := s.AddDB("wr", 0)
	db.AddNormal("wide", wideCols)
	return db
}

func pairsDB(s *faked.Server) *faked.Database {
	db := s.AddDB("wr", 0)
	db.AddNormal("pairs", pairsCols)
	return db
}

func metersDB(s *faked.Server) *faked.Database {
	db := s.AddDB("wr", 0)
	db.AddStable("meters", stableCols, stableTags)
	db.AddNormal("wide", wideCols)
	return db
}

func column(t *testing.T, tb *proto.TableData, cid int16) *proto.Column {
	t.Helper()
	for i := range tb.Columns {
		if tb.Columns[i].CID == cid {
			return &tb.Columns[i]
		}
	}
	var got []int16
	for i := range tb.Columns {
		got = append(got, tb.Columns[i].CID)
	}
	t.Fatalf("the frame has no column %d, only %v", cid, got)
	return nil
}

func int64Column(c *proto.Column) []int64 {
	out := make([]int64, len(c.Cells))
	for i := range c.Cells {
		out[i] = int64(binary.LittleEndian.Uint64(c.Cells[i].Val))
	}
	return out
}

func int32Column(c *proto.Column) []int32 {
	out := make([]int32, len(c.Cells))
	for i := range c.Cells {
		out[i] = int32(binary.LittleEndian.Uint32(c.Cells[i].Val))
	}
	return out
}

func stringColumn(c *proto.Column) []string {
	out := make([]string, len(c.Cells))
	for i := range c.Cells {
		out[i] = string(c.Cells[i].Val)
	}
	return out
}
