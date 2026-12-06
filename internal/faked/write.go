// The catalog half of the fake: the mnode's database list and the vnode's write checks, so a native
// INSERT completes against a process instead of a container.
//
// What is modelled is the validation rather than the storage. A submit is screened the way
// vnodeHandleDataWrite screens one (source/dnode/vnode/src/vnd/vnodeSvr.c:3588), a create the way the
// batch preprocessor screens it (:1984), and a metadata read the way vnodeGetTableMeta reads it
// (vnodeQuery.c:189): the vgroup exists, the table's routing hash falls in its range, the uid is known
// here, the suid matches, and -- on 3.3.6.0 only -- the schema version still matches. The rows are then
// counted and dropped, because nothing in td-go reads data back over the native protocol: a SELECT
// travels through taosadapter.
//
// One listener answers every role. Each vgroup's endpoint set is the fake's own address, so a client
// that dials "the vnode" reaches the process that answered CONNECT, and the message type alone decides
// whether the catalog is being read as the mnode or as a vnode.

package faked

import (
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/types"
)

const (
	// tableNumUnit is TSDB_TABLE_NUM_UNIT (tmsg.h:734). USE DB counts tables in units of it, so a
	// database below 100000 tables reports zero and the stamp cannot be what makes a test's cached
	// layout go stale; the mnode's db-level number is the sum of the same quotients (mndDb.c:2419).
	tableNumUnit = 100_000

	// defaultVgroups is TSDB_DEFAULT_VN_PER_DB (tdef.h:568), which mndSetDbCfgFromSql falls back to
	// when the CREATE DATABASE names no count (mndDb.c:691).
	defaultVgroups = 2

	// firstVGID is where vgroup numbering starts: mndAddDbVgroup takes the cluster's highest id and
	// raises it to 2 before assigning (mndVgroup.c:1165), because 1 is MNODE_HANDLE (tdef.h:902).
	firstVGID = 2

	// firstUID is the fake's uid counter start. The C takes uids from tGenIdPI64 (vnodeSvr.c:150), a
	// cluster-wide counter; the value only has to be nonzero and unique here, and starting away from
	// the vgroup ids keeps a failing assertion readable.
	firstUID = 100

	// msgHeadLen is sizeof(SMsgHead) (tmsg.h:31): the int32 contLen and int32 vgId in network order
	// that a vnode handler skips before decoding (vnodeSvr.c:176).
	msgHeadLen = 8
)

// errBadMsgLen reports a vnode message whose SMsgHead contradicts the bytes the transport delivered.
// It is the fake's own strictness, one notch above the C, so a driver that miscounts its own buffer
// fails here instead of arriving as a truncated message.
var errBadMsgLen = errors.New("faked: message length disagrees with its header")

// catalog is the fake's SDB: the databases, the vgroups under each, and the tables routed across them.
// One mutex guards all of it. Every critical section is a map lookup or an append, and no handler holds
// it while encoding a reply, so contention is not a consideration.
type catalog struct {
	mu       sync.Mutex
	byName   map[string]*Database
	nextUID  int64
	nextVGID int32
}

func newCatalog() *catalog {
	return &catalog{byName: map[string]*Database{}, nextUID: firstUID, nextVGID: firstVGID}
}

// find resolves a database by either form of its name: the qualified string the wire carries, or the
// bare one a test typed into AddDB. mndAcquireDb looks the qualified name up (mndDb.c:2533), so the
// bare form is a convenience for the caller rather than something a server would accept.
func (c *catalog) find(name string) *Database {
	if db := c.byName[name]; db != nil {
		return db
	}
	for _, db := range c.byName {
		if db.bare == name {
			return db
		}
	}
	return nil
}

func (c *catalog) byVGID(vgID int32) *Database {
	for _, db := range c.byName {
		for i := range db.vgs {
			if db.vgs[i].VGID == vgID {
				return db
			}
		}
	}
	return nil
}

// Database is one catalog entry: a vgroup layout, and the tables routed over it.
type Database struct {
	cat *catalog

	// fqn is the qualified name the protocol carries, "acctId.db" (tNameExtractFullName,
	// tname.c:34-51); bare is the part after the account id, which is what a user types.
	fqn  string
	bare string

	dbID      int64
	precision types.Precision
	// hashPrefix and hashSuffix are the mnode's hashing adjustments, already widened to count from the
	// qualified table name (mndDb.c:1131-1139), so they apply to proto.TableName's string verbatim.
	// Zero, as AddDB leaves them, is what a default database has.
	hashPrefix int16
	hashSuffix int16
	hashMethod int8
	// mounted is the isMount bit of a 3.4 USE DB reply's flags union (tmsg.h:3216-3221). It only
	// reaches the wire on a 3.4 fake, because 3.3.6.0 sends no flags at all.
	mounted bool
	// vgVersion and stateTs are two of the four stamps mndExtractDbInfo compares against the request
	// (mndDb.c:2490-2491). The other two are the db uid and the table count.
	vgVersion int32
	stateTs   int64
	vgs       []catVG
	tables    []*catTable
	byName    map[string]*catTable
	byUID     map[int64]*catTable
}

// catVG is one SVgroupInfo plus the raw table count, which the mnode divides on the way out
// (mndDb.c:2445).
type catVG struct {
	proto.VgroupInfo
	tables int64
}

// catTable is one table as the fake knows it: enough to route a write to it and to answer with its
// schema, and nothing else.
type catTable struct {
	name string
	stb  string
	typ  types.TableType
	uid  int64
	suid int64
	sver int32
	tver int32
	vgID int32
	cols []proto.Schema
	tags []proto.Schema
	// rows counts the cells the fake accepted, which is what a test asserts on instead of the data.
	rows int64
}

// AddDB puts a database in the catalog, tiles its hash space across vgroups, and installs the handlers
// that answer for it. A vgroup count of zero or less means defaultVgroups. A name without a dot gets the
// account id prefixed, so AddDB("work") on the default account answers a request for "1.work".
//
// Asking twice for one name returns the same database, which is what lets a helper say "give me a
// database" without tracking whether it already did.
func (s *Server) AddDB(name string, vgroups int) *Database {
	if vgroups <= 0 {
		vgroups = defaultVgroups
	}
	fqn, bare := name, name
	if i := strings.IndexByte(name, '.'); i < 0 {
		fqn = strconv.FormatInt(int64(s.cfg.AcctID), 10) + "." + name
	}

	s.cat.mu.Lock()
	db := s.cat.byName[fqn]
	if db == nil {
		db = s.cat.add(fqn, bare, vgroups, s.epSet())
	}
	s.cat.mu.Unlock()

	s.installWriteHandlers()
	return db
}

// DB returns a database the test added, by either form of its name, or nil.
func (s *Server) DB(name string) *Database {
	s.cat.mu.Lock()
	defer s.cat.mu.Unlock()
	return s.cat.find(name)
}

// qualifiedDB is the handler-side lookup, and it is stricter than DB on purpose: the mnode keys its SDB
// by the qualified name and finds nothing for a bare one (mndAcquireDb, mndDb.c:2533). A fake that
// accepted "wr" where taosd answers DB_NOT_EXIST would hide the driver bug of sending a name the user
// typed rather than the one the connection qualified.
func (s *Server) qualifiedDB(name string) *Database {
	s.cat.mu.Lock()
	defer s.cat.mu.Unlock()
	return s.cat.byName[name]
}

// add builds one database. The caller holds the catalog lock.
func (c *catalog) add(fqn, bare string, vgroups int, eps transport.EpSet) *Database {
	db := &Database{
		cat:       c,
		fqn:       fqn,
		bare:      bare,
		dbID:      c.nextUID,
		precision: types.Milli,
		vgVersion: 1,
		byName:    map[string]*catTable{},
		byUID:     map[int64]*catTable{},
	}
	c.nextUID++

	// The tiling is mndAddDbVgroup's (mndVgroup.c:1161-1177): equal intervals, the first range starting
	// at zero and the last ending at the top of the space, so every hash lands somewhere. Every vgroup
	// is advertised at the fake's own address, which is what makes one listener serve both roles.
	interval := uint64(math.MaxUint32) / uint64(vgroups)
	for i := 0; i < vgroups; i++ {
		vg := catVG{VgroupInfo: proto.VgroupInfo{
			VGID:      c.nextVGID,
			HashBegin: uint32(interval * uint64(i)),
			HashEnd:   uint32(interval*uint64(i+1) - 1),
			EpSet:     eps,
		}}
		c.nextVGID++
		if i == vgroups-1 {
			vg.HashEnd = math.MaxUint32
		}
		db.vgs = append(db.vgs, vg)
	}

	c.byName[fqn] = db
	return db
}

// installWriteHandlers registers the catalog-backed answer for every message type the native write path
// uses, leaving alone any type a test claimed first. A test that registers its own handler after an
// AddDB still wins, because SetHandler overwrites.
func (s *Server) installWriteHandlers() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range []struct {
		t msgtype.Type
		f Handler
	}{
		{msgtype.MndUseDb, s.answerUseDb},
		{msgtype.MndGetDbInfo, s.answerUseDb},
		{msgtype.MndTableMeta, s.answerTableMeta},
		{msgtype.VndTableMeta, s.answerTableMeta},
		{msgtype.VndCreateTable, s.answerCreateTable},
		{msgtype.VndSubmit, s.answerSubmit},
	} {
		if _, ok := s.cfg.Handlers[h.t]; !ok {
			s.cfg.Handlers[h.t] = h.f
		}
	}
}

// SetPrecision sets the database's time unit, which a 3.4 USE DB reply carries in its tail and every
// table metadata reply carries unconditionally.
func (db *Database) SetPrecision(p types.Precision) *Database {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	db.precision = p
	return db
}

// SetHash sets the adjustments the routing hash is taken with, which is how a test exercises the window
// branches of proto.TbHashVal. The tables already in the catalog keep the vgroup they were placed in;
// call this before adding them.
func (db *Database) SetHash(prefix, suffix int16) *Database {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	db.hashPrefix, db.hashSuffix = prefix, suffix
	return db
}

// SetHashMethod records a hashMethod other than the default. It changes nothing about routing --
// ctgGetHashFunction returns MurmurHash3_32 for every value (ctgUtil.c:1286-1291) -- and exists so a
// reply can be made to look like one from a database that was configured otherwise.
func (db *Database) SetHashMethod(m int8) *Database {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	db.hashMethod = m
	return db
}

// SetMounted marks the database as mounted from another cluster: bit 0 of a 3.4 reply's flags union, and
// a mount prefix the routing hash trims off first (ctgUtil.c:1414).
func (db *Database) SetMounted() *Database {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	db.mounted = true
	return db
}

// Bump moves the layout stamps, which is what makes the next USE DB from a client that cached the old
// layout get the vgroup list again (mndDb.c:2490-2491).
func (db *Database) Bump() *Database {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	db.vgVersion++
	db.stateTs++
	return db
}

// Name is the database as a user writes it.
func (db *Database) Name() string { return db.bare }

// FName is the qualified name the protocol carries.
func (db *Database) FName() string { return db.fqn }

// DBID is the database's uid.
func (db *Database) DBID() int64 { return db.dbID }

// VGVersion is the layout version a USE DB reply reports.
func (db *Database) VGVersion() int32 {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	return db.vgVersion
}

// Vgroups returns the layout a USE DB reply carries: every vgroup in hash order, each with the range it
// owns and the count divided into units (mndDb.c:2445).
func (db *Database) Vgroups() []proto.VgroupInfo {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	return db.vgroupsLocked()
}

// Rows is how many rows of one table the fake accepted.
func (db *Database) Rows(name string) int64 {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	if t := db.byName[name]; t != nil {
		return t.rows
	}
	return 0
}

// TableNames lists the catalog's tables in the order they were added.
func (db *Database) TableNames() []string {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	out := make([]string, 0, len(db.tables))
	for _, t := range db.tables {
		out = append(out, t.name)
	}
	return out
}

// AddStable adds a super table. The columns are expected to begin with the timestamp, as every
// TDengine table's do; the fake does not check, because it stores nothing. A schema whose CID is zero
// is numbered the way a table built from a parsed statement is: columns from 1, tags continuing.
func (db *Database) AddStable(name string, cols, tags []proto.Schema) *proto.TableMeta {
	return db.add(name, "", types.Super, 0, cols, tags)
}

// AddNormal adds a table that is not derived from a stable.
func (db *Database) AddNormal(name string, cols []proto.Schema) *proto.TableMeta {
	return db.add(name, "", types.Normal, 0, cols, nil)
}

// AddChild adds a table of the stable stb. Its schema and schema versions are the stable's, which is
// what a child created after the last ALTER looks like. nil means the stable is not in the catalog -- a
// fixture that hits it added a child to a stable it never added.
func (db *Database) AddChild(stb, name string) *proto.TableMeta {
	return db.add(name, stb, types.Child, 0, nil, nil)
}

// AddTable adds a table whose uid the test chose, so a write can be pointed at an identity the driver
// learned somewhere else. It is the escape hatch for a fixture that has to reproduce a stale cache.
func (db *Database) AddTable(name string, uid int64, typ types.TableType, cols, tags []proto.Schema) *proto.TableMeta {
	return db.add(name, "", typ, uid, cols, tags)
}

// Meta returns the reply the fake would give for one table, or nil when the table is not in the catalog.
func (db *Database) Meta(name string) *proto.TableMeta {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	if t := db.byName[name]; t != nil {
		return t.meta(db)
	}
	return nil
}

// SetSVer moves a table's schema version, standing in for the ALTER that would have done it. A 3.4 vnode
// never looks at it on a columnar submit (vnodeSvr.c:3652-3655) and a 3.3.6.0 one refuses the write
// (tag vnodeSvr.c:2038-2044), so what a test observes depends on the release being stood in for. For a
// child table it is the stable's version that is compared, so moving the stable's is the faithful way to
// make a child's cached metadata stale (vnodeSvr.c:3657-3668).
func (db *Database) SetSVer(name string, v int32) {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()
	if t := db.byName[name]; t != nil {
		t.sver = v
	}
}

// add is the shared creation path, holding the catalog lock for the whole of it: a table's uid, its
// vgroup, and the vgroup's count have to move together. A name already in the catalog answers with that
// table's metadata unchanged, which keeps a helper that adds the same schema twice idempotent.
func (db *Database) add(name, stb string, typ types.TableType, uid int64, cols, tags []proto.Schema) *proto.TableMeta {
	db.cat.mu.Lock()
	defer db.cat.mu.Unlock()

	if t := db.byName[name]; t != nil {
		return t.meta(db)
	}
	if uid == 0 {
		uid = db.cat.nextUID
		db.cat.nextUID++
	}

	t := &catTable{name: name, typ: typ, uid: uid, sver: 1, tver: 1}
	if typ == types.Child {
		parent := db.byName[stb]
		if parent == nil || parent.typ != types.Super {
			return nil
		}
		t.stb, t.suid, t.sver, t.tver = parent.name, parent.uid, parent.sver, parent.tver
		cols, tags = parent.cols, parent.tags
	}
	t.cols = append([]proto.Schema(nil), cols...)
	t.tags = append([]proto.Schema(nil), tags...)
	numberSchemas(t.cols, t.tags)
	t.vgID = db.vgs[db.vgSlot(name)].VGID

	db.tables = append(db.tables, t)
	db.byName[name] = t
	db.byUID[uid] = t
	db.vgs[db.vgIndex(t.vgID)].tables++
	return t.meta(db)
}

// numberSchemas fills the column ids a caller left zero: columns from 1, tags continuing after them,
// which is the numbering a table built from a parsed CREATE STABLE ends up with. An id the caller set is
// kept and moves the counter past it.
func numberSchemas(cols, tags []proto.Schema) {
	next := int16(1)
	for _, s := range [][]proto.Schema{cols, tags} {
		for i := range s {
			if s[i].CID == 0 {
				s[i].CID = next
			}
			if s[i].CID >= next {
				next = s[i].CID + 1
			}
		}
	}
}

// meta is the STableMetaRsp-shaped view of one table. The caller holds the lock; the returned value is
// the caller's to keep, since the schemas are copied. The tail fields a 3.4 reply adds -- RVer, OwnerID,
// Flag -- stay zero: the fake has no vnode owner to name and no privilege bits to report.
func (t *catTable) meta(db *Database) *proto.TableMeta {
	return &proto.TableMeta{
		TableName: t.name,
		STBName:   t.stb,
		DBFName:   db.fqn,
		DBID:      db.dbID,
		Precision: db.precision,
		TableType: t.typ,
		SVer:      t.sver,
		TVer:      t.tver,
		SUID:      t.suid,
		TUID:      t.uid,
		VgID:      t.vgID,
		Columns:   append([]proto.Schema(nil), t.cols...),
		Tags:      append([]proto.Schema(nil), t.tags...),
	}
}

// vgSlot is the index of the vgroup a table name routes to. The caller holds the lock.
func (db *Database) vgSlot(name string) int {
	hash := db.hashOf(name)
	for i := range db.vgs {
		if holds(db.vgs[i].VgroupInfo, hash) {
			return i
		}
	}
	// Unreachable for a catalog built by add, which tiles the whole space; the first vgroup keeps a
	// hand-made layout from indexing out of range.
	return 0
}

// vgIndex is the slot of one vgroup id, or -1 when the database has no such vgroup.
func (db *Database) vgIndex(vgID int32) int {
	for i := range db.vgs {
		if db.vgs[i].VGID == vgID {
			return i
		}
	}
	return -1
}

// hashOf is the routing hash of one of this database's tables: the qualified database name joined to the
// table name (vnodeSvr.c:1984), with the mount prefix trimmed first for a mounted database
// (vnodeQuery.c:489).
func (db *Database) hashOf(name string) uint32 {
	full := proto.TableName(db.fqn, name)
	if db.mounted {
		full = proto.TrimMountPrefix(full)
	}
	return proto.TbHashVal(full, db.hashPrefix, db.hashSuffix)
}

// holds is the range test vnodeValidateTableHash applies, inclusive at both ends (vnodeCfg.c:511).
func holds(vg proto.VgroupInfo, hash uint32) bool {
	return hash >= vg.HashBegin && hash <= vg.HashEnd
}

// tableStamp is mndGetDBTableNum's answer: the per-vgroup counts, each divided before the summing
// (mndDb.c:2419), so a database of any ordinary size contributes zero.
func (db *Database) tableStamp() int32 {
	var n int32
	for i := range db.vgs {
		n += int32(db.vgs[i].tables / tableNumUnit)
	}
	return n
}

// answerUseDb is mndProcessUseDbReq against a catalog a test filled in: the database's identity and
// stamps, with the vgroup list only when the request's stamps are not current (mndDb.c:2490-2492).
func (s *Server) answerUseDb(req *Request) Response {
	f, err := proto.DecodeUseDbReq(req.Body)
	if err != nil {
		s.logf("use-db: %v", err)
		return Fail(errs.InvalidMsg)
	}

	db := s.qualifiedDB(f.DBFName)
	if db == nil {
		// A database the mnode cannot find is answered with the RPC's code and no body at all
		// (mndDb.c:2533-2541), which is why there is no UseDbRsp with ErrCode set on this path.
		return Fail(errs.MndDbNotExist)
	}

	s.cat.mu.Lock()
	defer s.cat.mu.Unlock()
	rsp := &proto.UseDbRsp{
		DBFName: db.fqn, DBID: db.dbID, VGVersion: db.vgVersion,
		HashPrefix: db.hashPrefix, HashSuffix: db.hashSuffix, HashMethod: db.hashMethod,
		StateTs: db.stateTs, HasTail: s.ver.AtLeast34(),
	}
	if rsp.HasTail {
		rsp.Precision = int8(db.precision)
		if db.mounted {
			rsp.Flags = 1
		}
	} else if db.mounted {
		s.logf("use-db: %s is mounted but a 3.3.6.0 reply carries no flags", db.fqn)
	}
	if f.VGVersion < db.vgVersion || f.DBID != db.dbID || f.StateTs < db.stateTs ||
		db.tableStamp() != f.NumOfTable {
		rsp.Vgroups = db.vgroupsLocked()
	}
	return OK(proto.EncodeUseDbRsp(rsp))
}

// vgroupsLocked is Vgroups for a caller that already holds the lock.
func (db *Database) vgroupsLocked() []proto.VgroupInfo {
	out := make([]proto.VgroupInfo, 0, len(db.vgs))
	for i := range db.vgs {
		vg := db.vgs[i].VgroupInfo
		vg.NumOfTable = int32(db.vgs[i].tables / tableNumUnit)
		out = append(out, vg)
	}
	return out
}

// answerTableMeta serves both TDMT_MND_TABLE_META and TDMT_VND_TABLE_META: mndProcessTableMetaReq
// (mndStb.c:6663) and vnodeGetTableMeta (vnodeQuery.c:160) take the same STableInfoReq and answer with
// the same STableMetaRsp.
func (s *Server) answerTableMeta(req *Request) Response {
	f, err := proto.DecodeTableInfoReq(req.Body)
	if err != nil {
		s.logf("table-meta: %v", err)
		return Fail(errs.InvalidMsg)
	}

	db := s.qualifiedDB(f.DBFName)
	if db == nil {
		return Fail(errs.MndDbNotExist)
	}
	if proto.IsSysDBName(proto.BareDBName(db.fqn)) {
		// The system databases' schemas are built from the mnode's own objects (mndStb.c:6676-6681),
		// which the fake does not have. TABLE_NOT_EXIST is the code a client reacts to by refreshing,
		// and it is what the C answers a table it cannot find with.
		return Fail(errs.ParTableNotExist)
	}

	s.cat.mu.Lock()
	meta, code := db.tableMeta(f, req.Type == uint32(msgtype.VndTableMeta))
	tail := s.ver.AtLeast34()
	s.cat.mu.Unlock()
	if code != 0 {
		return Fail(code)
	}

	body, err := proto.EncodeTableMeta(meta, tail)
	if err != nil {
		s.logf("table-meta: %v", err)
		return Fail(errs.InternalError)
	}
	return OK(body)
}

// tableMeta resolves a STableInfoReq against the catalog. vnode says the request came in on a vgroup
// connection, which is where the C checks the routing hash before it looks the name up
// (vnodeQuery.c:189-196); the mnode reads its own table objects and checks nothing of the kind. The
// caller holds the catalog lock.
func (db *Database) tableMeta(f *proto.TableInfoReq, vnode bool) (*proto.TableMeta, errs.Code) {
	if vnode {
		i := db.vgIndex(f.VgID)
		if i < 0 {
			return nil, errs.VndInvalidVgroupId
		}
		// REQ_OPT_TBUID puts a decimal uid in the name field and skips the hash check a name would
		// need, because there is no name to hash (vnodeQuery.c:183, :189-196).
		if f.Option == proto.ReqOptTableUID {
			return db.metaByUID(f.TBName)
		}
		if !holds(db.vgs[i].VgroupInfo, db.hashOf(f.TBName)) {
			return nil, errs.VndHashMismatch
		}
	}

	if f.Option == proto.ReqOptTableUID {
		return db.metaByUID(f.TBName)
	}
	t := db.byName[f.TBName]
	if t == nil {
		return nil, errs.TdbTableNotExist
	}
	return t.meta(db), 0
}

// metaByUID answers the uid form of a request, where the name field carries a decimal uid: a value that
// does not parse, or parses to zero, is a table that does not exist (vnodeQuery.c:200-204).
func (db *Database) metaByUID(name string) (*proto.TableMeta, errs.Code) {
	uid, err := strconv.ParseUint(name, 10, 64)
	if err != nil || uid == 0 {
		return nil, errs.TdbTableNotExist
	}
	t := db.byUID[int64(uid)]
	if t == nil {
		return nil, errs.TdbTableNotExist
	}
	return t.meta(db), 0
}

// answerCreateTable is vnodeProcessCreateTbBatchReq's answer: one SVCreateTbRsp per request, in order,
// each carrying the metadata of a table this batch made. A request that fails gets its code and no
// metadata, and the batch continues with the next (vnodeSvr.c:1985-1992).
func (s *Server) answerCreateTable(req *Request) Response {
	vgID, err := msgHead(req.Body)
	if err != nil {
		s.logf("create-table: %v", err)
		return Fail(errs.InvalidMsg)
	}
	reqs, err := proto.DecodeCreateTbBatchReq(req.Body[msgHeadLen:])
	if err != nil {
		s.logf("create-table: %v", err)
		return Fail(errs.InvalidMsg)
	}

	s.cat.mu.Lock()
	db := s.cat.byVGID(vgID)
	if db == nil {
		s.cat.mu.Unlock()
		return Fail(errs.VndInvalidVgroupId)
	}
	slot := db.vgIndex(vgID)
	rsps := make([]proto.CreateTableRsp, 0, len(reqs))
	for i := range reqs {
		// No index: a vnode that answers a create of its own leaves the field alone (vnodeSvr.c:1966
		// memsets the entry and the loop never assigns it), so the position in the list is all a client
		// has. Only a create that rode along in a submit gets its slot named, which is what :754 models.
		rsp := proto.CreateTableRsp{}
		// The batch loop validates the hash against the vnode it is running on before it consults the
		// meta for anything (vnodeSvr.c:1983-1986), so a table that belongs to a sibling is refused even
		// when a table of that name already exists here.
		if !holds(db.vgs[slot].VgroupInfo, db.hashOf(reqs[i].Name)) {
			rsp.Code = int32(errs.VndHashMismatch)
		} else {
			t, created, code := db.createChild(&reqs[i], s.ver.AtLeast34())
			rsp.Code = int32(code)
			if created {
				rsp.Meta = t.meta(db)
			}
		}
		rsps = append(rsps, rsp)
	}
	tail := s.ver.AtLeast34()
	s.cat.mu.Unlock()

	body, err := proto.EncodeCreateTbBatchRsp(rsps, tail)
	if err != nil {
		s.logf("create-table: %v", err)
		return Fail(errs.InternalError)
	}
	return OK(body)
}

// answerSubmit is a vnode's side of TDMT_VND_SUBMIT, kept in the order a 3.4 submit is processed: the
// frame's shape is screened before any table is looked up (vnodeProcessSubmitReq runs
// vnodePreProcessSubmitMsg at :468 and vnodeScanSubmitReq at :4571 ahead of the writes at :4580, :4589),
// then the creates are applied, then the identities are screened and the rows counted.
//
// The rows are counted and dropped, because nothing in td-go reads data back over the native protocol.
// What is modelled are the screens a frame has to pass, which differ between the generations in two ways
// a driver can trip: proto's screens run before a table's identity, so a malformed frame is refused even
// when it names a uid that does not exist, and the strictly-ascending timestamp rule exists only on 3.4.
func (s *Server) answerSubmit(req *Request) Response {
	frame, err := proto.DecodeSubmit(req.Body)
	if err != nil {
		s.logf("submit: %v", err)
		return Fail(errs.InvalidMsg)
	}
	strict := s.ver.AtLeast34()
	if code := screenSubmit(frame, strict); code != 0 {
		s.logf("submit: %s", code.Name())
		return Fail(code)
	}

	s.cat.mu.Lock()
	db := s.cat.byVGID(frame.Head.VGID)
	if db == nil {
		s.cat.mu.Unlock()
		return Fail(errs.VndInvalidVgroupId)
	}
	// The write pass. The vnode knows only its own tables, so a table of the database that lives in
	// another vgroup is not "misrouted" here -- it simply does not exist (vnodeSvr.c:3607-3613).
	rows := frame.Rows()
	rsp := &proto.SubmitRsp{}
	var total int64
	var code errs.Code
	for i := range frame.Tables {
		tb := &frame.Tables[i]
		var t *catTable
		// checked says whether the identity screens apply, which on 3.3.6.0 is only true of a table this
		// frame did not ask to create: the whole uid/suid/sver block sits in the else arm (tag :2020-2046).
		checked := true
		if tb.AutoCreate != nil {
			var created bool
			var c errs.Code
			t, created, c = db.createChild(tb.AutoCreate, strict)
			if c == errs.TdbTableAlreadyExist {
				// The submit arm forgives a name it just used: the rows go to the table that is already
				// there and no metadata comes back (vnodeSvr.c:3510-3513).
				c = 0
			}
			if c != 0 {
				code = c
				break
			}
			cr := proto.CreateTableRsp{Index: int32(i)}
			if created {
				cr.Meta = t.meta(db)
			}
			rsp.CreatedTables = append(rsp.CreatedTables, cr)
			// The uid the rows are written under is the create's: vnodePreprocessCreateTableReq looks the
			// name up and, when the table is new, generates one (:148-152), then the same patch rewrites
			// the table's uid field in the buffer with it (:333-341). A driver may therefore send zero,
			// which is what proto.CreateTbReq does (createtb.go:108), and gets the assigned uid back in the
			// metadata blob rather than a complaint.
			checked = strict
		} else {
			t = db.byUID[tb.UID]
			if t == nil || t.vgID != frame.Head.VGID {
				code = errs.TdbTableNotExist
				break
			}
		}
		if checked && t.suid != tb.SUID {
			code = errs.InvalidMsg
			break
		}
		// The schema-version comparison is reached only by data that is not columnar, because of the
		// continue at vnodeSvr.c:3652-3654. proto always writes columnar frames (submit.go:216), so on 3.4
		// no submit is refused for a stale version and on 3.3.6.0 one is (tag :2043-2045).
		if checked && !strict && db.staleSVer(t, tb.SVer) {
			code = errs.TdbInvalidTableSchemaVer
			break
		}
		total += int64(rows[i])
		t.rows += int64(rows[i])
	}
	tail := strict
	s.cat.mu.Unlock()

	if code != 0 {
		return Fail(code)
	}
	// AffectedRows is an int32 on the wire, and proto.MaxSubmitCells bounds what one frame can carry, so
	// the total fits without clamping.
	rsp.AffectedRows = int32(total)
	body, err := proto.EncodeSubmitRsp(rsp, tail)
	if err != nil {
		s.logf("submit: %v", err)
		return Fail(errs.InternalError)
	}
	return OK(body)
}

// screenSubmit is what a column-format frame has to pass before a vnode will apply it, from the two
// catalog-free reads of the message: vnodePreProcessSubmitTbData (vnodeSvr.c:307, tag :246) and, on 3.4,
// vnodeScanColumnData (:3719). Both generations insist that the timestamp column carry a value in every
// row, because the preprocessing reads its value area as TSKEY[nVal] right after checking the flag
// (:382-386, tag :327-330), and that it be the table's first column, numbered 1, typed TIMESTAMP, with rows
// in it (:390-392 with :3732-3733, tag :2053-2061). Both require every other column to describe the same
// number of rows (:3754-3760, tag :2065-2067).
//
// The ordering rule is 3.4's: the scan compares each row key against its predecessor and refuses a frame
// whose timestamps are not strictly ascending (:3783-3795). 3.3.6.0 has no scan pass, and its preprocessing
// checks only that each timestamp lies in the vnode's retention window, so the same unsorted frame is
// accepted there -- which is why a driver that sorts rows before submitting is correct on both and one that
// does not is correct on one. The window itself (minKey from `keep` and maxKey per precision, :365-366 with
// TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE at :397-400) is not modelled: the fake stores nothing, so it has no
// retention to violate, and a test's timestamps are synthetic.
func screenSubmit(frame *proto.SubmitFrame, strict bool) errs.Code {
	for i := range frame.Tables {
		tb := &frame.Tables[i]
		if len(tb.Columns) == 0 {
			return errs.InvalidMsg
		}
		lead := &tb.Columns[0]
		if lead.CID != 1 || lead.Type != types.Timestamp || len(lead.Cells) == 0 {
			return errs.InvalidMsg
		}
		var prev int64
		for j := range lead.Cells {
			c := &lead.Cells[j]
			// A NULL or omitted timestamp is what the flag != HAS_VALUE check refuses; the width test is
			// the C's nData < nVal*sizeof(TSKEY) (:390-392), which the decoder guarantees for a value it
			// handed back but which a frame built by hand can still violate.
			if c.Kind != proto.CellValue || len(c.Val) != 8 {
				return errs.InvalidMsg
			}
			ts := int64(binary.LittleEndian.Uint64(c.Val))
			if strict && j > 0 && ts <= prev {
				return errs.InvalidMsg
			}
			prev = ts
		}
		for _, col := range tb.Columns[1:] {
			if len(col.Cells) != len(lead.Cells) {
				return errs.InvalidMsg
			}
		}
	}
	return 0
}

// staleSVer is the comparison at vnodeSvr.c:3666, made against the stable's version for a child table
// because the vnode re-reads the parent by suid first (vnodeSvr.c:3657-3668, tag vnodeSvr.c:2037-2044).
// The caller holds the catalog lock.
func (db *Database) staleSVer(t *catTable, got int32) bool {
	if t.suid != 0 {
		if p := db.byUID[t.suid]; p != nil {
			return p.sver != got
		}
	}
	return t.sver != got
}

// createChild resolves one child-table create against the catalog and, when the name is new, adds the
// table under its stable. The code is the one a vnode's meta layer returns, and the two arms of the write
// path read it differently: an explicit create batch reports TABLE_ALREADY_EXIST for a name that is taken
// (vnodeSvr.c:2099-2104, which forgives it only under TD_CREATE_IF_NOT_EXISTS, a bit proto.CreateTbReq
// never sets, createtb.go:107), while a create riding inside a submit swallows the same code and writes
// the rows (vnodeSvr.c:3510-3513).
//
// The table with the name is returned whatever the code says, so the submit arm can count rows against it,
// and the bool says whether this call made it -- which is what decides whether a metadata blob rides back.
// metaCreateTable2 leaves *ppRsp untouched on the already-exists path (metaTable2.c:732-738 returning
// before metaBuildCreateChildTableRsp), so a reused name is answered without a schema.
//
// byUID picks the generation's way of finding the stable: 3.4 looks the suid up and never reads the name
// alongside it (metaFetchEntryByUid, metaTable2.c:650), 3.3.6.0 resolves the name and says the stable is
// missing when its uid disagrees with the request (tag metaTable2.c:289-302).
//
// The caller holds the catalog lock.
func (db *Database) createChild(req *proto.CreateTbReq, byUID bool) (*catTable, bool, errs.Code) {
	// A name, a stable name and a nonzero suid are all required before anything is looked up
	// (metaTable2.c:558-562, tag :251-256). proto.CreateTbReq.check refuses them on the way out
	// (createtb.go:86-99), so a driver cannot produce the request; the fake keeps the answer anyway so a
	// hand-built frame gets what taosd would give it.
	if req.Name == "" || req.STBName == "" || req.SUID == 0 {
		return nil, false, errs.InvalidMsg
	}
	if t := db.byName[req.Name]; t != nil {
		// Taken. A table under this name that is not a child of the named stable -- a normal table, or a
		// stable, or a child of another one -- is reported as belonging elsewhere (metaTable2.c:585-597,
		// the returns at :588 and :597, tag :274 and :283), which is also the answer for a normal table
		// or a stable, whose suid is zero.
		if t.suid == 0 || t.suid != req.SUID {
			return t, false, errs.TdbTableInOtherStable
		}
		return t, false, errs.TdbTableAlreadyExist
	}

	var parent *catTable
	if byUID {
		parent = db.byUID[req.SUID]
	} else if t := db.byName[req.STBName]; t != nil && t.uid == req.SUID {
		parent = t
	}
	if parent == nil {
		return nil, false, errs.ParTableNotExist
	}
	if parent.typ != types.Super {
		// The suid names something that is not a stable: a malformed message rather than a missing
		// dependency (metaTable2.c:658-662, tag :314).
		return nil, false, errs.InvalidMsg
	}

	uid := db.cat.nextUID
	db.cat.nextUID++
	t := &catTable{
		name: req.Name, stb: parent.name, typ: types.Child, uid: uid, suid: parent.uid,
		sver: parent.sver, tver: parent.tver,
		cols: append([]proto.Schema(nil), parent.cols...),
		tags: append([]proto.Schema(nil), parent.tags...),
	}
	// The response's stable name is the request's on 3.4 (metaTable2.c:766 overwrites the name
	// metaBuildCreateChildTableRsp just resolved). The catalog keeps the resolved parent's name instead,
	// because that is the stable the table actually belongs to.
	t.vgID = db.vgs[db.vgSlot(t.name)].VGID
	db.tables = append(db.tables, t)
	db.byName[t.name] = t
	db.byUID[t.uid] = t
	db.vgs[db.vgIndex(t.vgID)].tables++
	return t, true, 0
}

// msgHead reads the vgId out of the SMsgHead in front of a vnode message and checks that the length
// agrees with the bytes the transport delivered.
func msgHead(body []byte) (int32, error) {
	if len(body) < msgHeadLen {
		return 0, errBadMsgLen
	}
	if int32(binary.BigEndian.Uint32(body)) != int32(len(body)) {
		return 0, errBadMsgLen
	}
	return int32(binary.BigEndian.Uint32(body[4:])), nil
}
