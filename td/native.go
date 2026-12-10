package td

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/types"
)

// Row is one row of values, matched by position to Batch.Columns.
//
// Each value is written according to the column's type rather than the Go value's, so an int suits a
// BIGINT and a string a VARCHAR. Two values mean something other than themselves: nil is SQL NULL, and
// None leaves the column out of the row, which is how a column default -- or, for a repeated timestamp,
// an earlier row's value -- survives.
type Row []any

// Batch is the rows of one table.
//
// Columns names the fields the Rows carry, in the order they appear in each Row. Empty means every
// column of the table's schema in schema order, which is the common case and spares the caller from
// knowing the column list.
//
// Stable and Tags are what make a child table writable before it exists: TDengine derives a child table
// from its super table plus tag values, so a batch that names both travels with an inline create request
// and the server makes the table if it is missing (SUBMIT_REQ_AUTO_CREATE_TABLE, tmsg.c:24105-24110).
// Leave them empty for a table you know is there, which saves the server the create check.
type Batch struct {
	Table   string
	Columns []string
	Rows    []Row

	Stable string
	Tags   []any
}

// tsColID is PRIMARYKEY_TIMESTAMP_COL_ID (tdef.h:785), the column id every TDengine table gives its
// timestamp. It is the key of a row, which is why a frame must lead with it and why no row may leave it
// out (tColDataSortMerge, tdataformat.c:6372-6378).
const tsColID int16 = 1

// nativeSession is the taosd side of a Client: the connection that answers metadata questions, the
// connections that carry the writes, and the caches in between.
//
// It is built without touching the network, because a Pool hands sessions out eagerly and dialling here
// would leave every session in the pool holding a taosd socket whether or not anything wrote. The first
// write dials.
//
// One write runs at a time: mu is held across the round trips, which keeps the caches and the connection
// set coherent without a lock per cache entry. A program that wants parallel native writes takes more
// sessions from the Pool, as it does for queries.
type nativeSession struct {
	cfg     Config
	addrs   []string
	version proto.Version
	verErr  error
	tcfg    transport.Config

	mu      sync.Mutex
	conns   map[string]*transport.Conn
	mnode   *transport.Conn
	acctID  int32
	mgmt    transport.EpSet
	qnodes  []proto.HbQnodeLoad
	layouts map[string]*proto.UseDbRsp
	metas   map[string]*proto.TableMeta
	// submit is the block submits are encoded into, and scratch is what they are built from. Both belong to
	// the session and live under mu, which is why the frames they hold are only good until the next write.
	submit  []byte
	scratch frameScratch
	closed  bool
	queries sync.Map // request id to *nativeFetchSource

	// The heartbeat identity of this connection, all of it taken from the CONNECT response and all of it
	// under mu: tscRid is the handle id this session reports itself by (the C takes it from the STscObj's
	// rid), connID is the mnode's id for the connection -- which the mnode may replace, since it recreates
	// the object when a heartbeat arrives for one it had freed -- and passVer is the account's password
	// version the handshake authenticated at, which the mnode compares against its own to decide whether
	// to kick this client (mndProfile.c:1015-1028).
	tscRid  int64
	app     string
	connID  uint32
	passVer int32
	// hbErr is the mnode's verdict about this connection, set by a heartbeat answer that killed it. Every
	// later request is refused with it rather than sent, because the server has already dropped the
	// connection and a write would report a socket error that hides the reason.
	hbErr error
	hb    *hbLoop
}

// newNativeSession prepares the native route. version is the server string the caller believes it is
// talking to -- Config.NativeVersion, or what the WebSocket handshake reported -- and it is not
// cosmetic: the mnode refuses a CONNECT whose version is not its own, and the framing's seal and
// compatibility version come out of it.
func newNativeSession(cfg Config, addrs []string, version string) *nativeSession {
	n := &nativeSession{cfg: cfg, addrs: addrs}
	ver, err := proto.ParseVersion(version)
	if err != nil {
		n.verErr = fmt.Errorf("td: native server version %q: %w", version, err)
		return n
	}
	n.version = ver
	// The header fields proto.Dial puts on the management socket. A vgroup connection is a second socket
	// to the same server, and TDengine authenticates it from that header rather than from a second
	// CONNECT -- the client's transporter holds one connection per endpoint and only the mnode sees
	// TDMT_MND_CONNECT.
	user := cfg.User
	if user == "" {
		// The same default the WebSocket half applies, which is the C's: taos_connect fills "root"
		// into the user field when the caller passes nothing.
		user = "root"
	}
	n.tcfg = transport.Config{
		User:              user,
		CompressThreshold: cfg.NativeCompressThreshold,
		DialTimeout:       cfg.DialTimeout, WriteTimeout: cfg.WriteTimeout, ReadTimeout: cfg.ReadTimeout,
		Seal:      ver.Seal(),
		CompatVer: ver.CompatVer(),
	}
	if cfg.Token != "" {
		n.tcfg.UseToken = true
		n.tcfg.Identifier = cfg.Token
	}
	// The identity the heartbeat reports, decided here rather than at dial time so that a session which
	// re-dials ten times keeps telling the mnode it is the same application, which is what it is.
	n.app = cfg.App
	if n.app == "" {
		n.app = proto.DefaultAppName
	}
	n.tscRid = hbRidSeq.Add(1)
	return n
}

// Close drops every connection the session opened. It is idempotent, and a session that never wrote has
// nothing to close.
func (n *nativeSession) Close() error {
	if n == nil {
		return nil
	}
	n.mu.Lock()
	n.closed = true
	hb := n.hb
	n.hb = nil
	err := n.forgetLocked()
	n.mu.Unlock()
	if hb != nil {
		// Outside the lock, because the loop may be inside apply waiting for it. Forgetting the sockets
		// first is what releases a tick parked in a read, so the wait is bounded by a socket close rather
		// than by the round-trip timeout.
		hb.shutdown()
		hb.wait()
	}
	return err
}

// forgetLocked closes the connections and discards the caches. The write that hit the dead socket already
// reported the failure, so nothing is kept to explain it a second time: a caller that wants to know why a
// session re-dialled reads the error it was given.
func (n *nativeSession) forgetLocked() error {
	var err error
	for addr, c := range n.conns {
		err = errors.Join(err, c.Close())
		delete(n.conns, addr)
	}
	n.mnode = nil
	n.queries.Range(func(key, value any) bool {
		value.(*nativeFetchSource).activity.cancel(ErrClosed)
		n.queries.Delete(key)
		return true
	})
	// A reconnect is not a resume: the account id and the mnode endpoints came out of the handshake, and
	// a vgroup whose leader moved is exactly the thing a stale cache hides.
	n.layouts = nil
	n.metas = nil
	return err
}

// ensure brings up the management connection if there is no live one. A session whose socket died takes a
// fresh handshake on the next write rather than reporting the old failure twice.
func (n *nativeSession) ensure(ctx context.Context) error {
	// Every entry point to the native route runs through here, which is what makes a heartbeat's verdict
	// about this connection stick: the socket may be wide open and the mnode still has no connection to
	// write with.
	if err := ctx.Err(); err != nil {
		return err
	}
	if n.hbErr != nil {
		return n.hbErr
	}
	if n.mnode != nil && !n.mnode.IsClosed() {
		return nil
	}
	return n.dial(ctx)
}

// dial tries each configured taosd address until one answers and authenticates. The first failure is what
// is reported if none do, because that is the address the caller's configuration put first.
func (n *nativeSession) dial(ctx context.Context) error {
	if n.closed {
		return ErrClosed
	}
	if n.verErr != nil {
		return n.verErr
	}
	if len(n.addrs) == 0 {
		return ErrNoNative
	}
	if n.conns == nil {
		n.conns = make(map[string]*transport.Conn)
	}
	var first error
	addrs := orderedEndpoints(n.mgmt)
	for _, seed := range n.addrs {
		if !slices.Contains(addrs, seed) {
			addrs = append(addrs, seed)
		}
	}
	for _, addr := range addrs {
		conn, rsp, err := proto.DialConfig(ctx, addr, proto.ConnectReq{
			ConnType: proto.ConnTypeQuery,
			// tcfg holds the resolved user, so the handshake and the vgroup sockets that follow it
			// cannot disagree about who is connecting.
			User: n.tcfg.User, Password: n.cfg.Password, DB: n.cfg.DB, App: n.cfg.App,
			ServerVersion: n.version.Text, Token: n.cfg.Token, SCRAM: n.cfg.NativeSCRAM,
		}, n.tcfg)
		if err != nil {
			if first == nil {
				// The version this session claimed is what the server may have just refused, and it is the
				// thing the caller can change, so it goes in the report. A bare "edition not compatible"
				// reads like a licence problem.
				first = fmt.Errorf("td: native handshake with %s as version %q: %w", addr, n.version.Text, err)
			}
			continue
		}
		if previous := n.conns[addr]; previous != nil {
			_ = previous.Close()
		}
		n.conns[addr] = conn
		n.mnode = conn
		n.acctID = rsp.AcctID
		n.mgmt = rsp.EpSet
		n.connID = rsp.ConnID
		n.passVer = rsp.PassVer
		n.layouts = make(map[string]*proto.UseDbRsp)
		n.metas = make(map[string]*proto.TableMeta)
		n.startHeartbeat()
		return nil
	}
	return first
}

// connFor returns the socket to addr, dialling it if the session does not already have one. Every vgroup
// of a single-dnode deployment sits at the management address, which is what keeps a write to a
// many-vgroup database at one socket rather than one per vgroup.
func (n *nativeSession) connFor(ctx context.Context, addr string) (*transport.Conn, error) {
	if c := n.conns[addr]; c != nil && !c.IsClosed() {
		return c, nil
	}
	c, err := transport.Dial(ctx, addr, n.tcfg)
	if err != nil {
		return nil, fmt.Errorf("td: dial %s: %w", addr, err)
	}
	n.conns[addr] = c
	return c, nil
}

func orderedEndpoints(set transport.EpSet) []string {
	current, ok := set.Current()
	if !ok {
		return nil
	}
	addrs := []string{current.String()}
	for _, ep := range set.Eps {
		if addr := ep.String(); !slices.Contains(addrs, addr) {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

func (n *nativeSession) connForVgroup(ctx context.Context, vg *proto.VgroupInfo) (*transport.Conn, error) {
	if len(vg.EpSet.Eps) == 0 {
		return nil, fmt.Errorf("td: vgroup %d: %w", vg.VGID, proto.ErrNoVgroup)
	}
	var first error
	for _, addr := range orderedEndpoints(vg.EpSet) {
		conn, err := n.connFor(ctx, addr)
		if err == nil {
			return conn, nil
		}
		if first == nil {
			first = err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return nil, first
}

// qualified is the database name the protocol carries: "acctId.db" rather than the bare name a user
// types. tNameSetDbName and tNameExtractFullName build it (parTranslater.c:25620-25625) from the account
// id the CONNECT response reports, and every routing hash, table name and privilege check past that point
// is computed against the qualified form.
func (n *nativeSession) qualified(db string) string {
	return strconv.FormatInt(int64(n.acctID), 10) + "." + db
}

// mnodeDo runs a request on the management connection.
func (n *nativeSession) mnodeDo(ctx context.Context, typ msgtype.Type, body []byte) (*transport.Response, error) {
	if err := n.ensure(ctx); err != nil {
		return nil, err
	}
	for attempt := 1; ; attempt++ {
		resp, err := n.mnode.Do(ctx, &transport.Request{Type: uint32(typ), Body: body})
		if err != nil {
			if ctx.Err() == nil {
				_ = n.forgetLocked()
			}
			return nil, fmt.Errorf("td: native management request: %w", err)
		}
		if resp.EpSet == nil || len(resp.EpSet.Eps) == 0 || resp.EpSet.Equal(n.mgmt) {
			return resp, nil
		}
		n.mgmt = *resp.EpSet
		clear(n.layouts)
		clear(n.metas)
		if errs.FromWire(resp.Code) != errs.SynNotLeader || attempt == proto.MaxRefreshAttempts {
			return resp, nil
		}
		if err := n.dial(ctx); err != nil {
			return nil, err
		}
	}
}

// layout is the database's vgroup table, from the cache or from one USE DB.
//
// A cold request sends the stamps a client that has never seen the database sends: proto.InvalidVGVersion
// and nothing else, which is how the catalog asks (catalog.c:52 with CTG_DEFAULT_INVALID_VERSION at
// catalogInt.h:60). Anything else and the mnode is entitled to answer with no vgroups at all, meaning
// "your cache is still current" (mndDb.c:2490-2493).
func (n *nativeSession) layout(ctx context.Context, db string) (*proto.UseDbRsp, error) {
	if err := n.ensure(ctx); err != nil {
		return nil, err
	}
	fqn := n.qualified(db)
	if l := n.layouts[fqn]; l != nil {
		return l, nil
	}
	body := (&proto.UseDbReq{DBFName: fqn, VGVersion: proto.InvalidVGVersion}).Encode()
	resp, err := n.mnodeDo(ctx, msgtype.MndUseDb, body)
	if err != nil {
		return nil, err
	}
	if code := errs.FromWire(resp.Code); code != errs.Success {
		return nil, fmt.Errorf("td: use %s: %w", db, code)
	}
	rsp, err := proto.DecodeUseDbRsp(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("td: use %s: %w", db, err)
	}
	if rsp.ErrCode != 0 {
		// A USE of a database the mnode cannot find arrives as a successful RPC carrying the code inside
		// the body and no vgroups (mndDb.c:2533-2541). Returning it as an error is what lets the caller's
		// retry classifier see it.
		return nil, fmt.Errorf("td: use %s: %w", db, errs.Code(rsp.ErrCode))
	}
	n.layouts[fqn] = rsp
	return rsp, nil
}

// cachedMeta is the schema already known about a table, with no question asked of the server.
func (n *nativeSession) cachedMeta(l *proto.UseDbRsp, table string) *proto.TableMeta {
	return n.metas[proto.TableName(l.DBFName, table)]
}

// metaOf is the table's schema, from the cache or from the vnode that owns it.
//
// The vnode is asked rather than the mnode, which is the catalog's own order: ctgGetTbMetaFromVnode sends
// TDMT_VND_TABLE_META to the routed vgroup with the table's bare name and the database's qualified one
// (ctgRemote.c:1609-1660), and the mnode is only reached when there is no vgroup to try.
func (n *nativeSession) metaOf(ctx context.Context, l *proto.UseDbRsp, table string) (*proto.TableMeta, error) {
	if m := n.cachedMeta(l, table); m != nil {
		return m, nil
	}
	vg, err := l.Route(table, n.mgmt)
	if err != nil {
		return nil, fmt.Errorf("td: route %s: %w", table, err)
	}
	conn, err := n.connForVgroup(ctx, vg)
	if err != nil {
		return nil, err
	}
	body := (&proto.TableInfoReq{
		DBFName: l.DBFName, TBName: table, VgID: vg.VGID, Option: proto.ReqOptTableName,
	}).Encode()
	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.VndTableMeta), Body: body})
	if err != nil {
		return nil, fmt.Errorf("td: table meta %s: %w", table, err)
	}
	if code := errs.FromWire(resp.Code); code != errs.Success {
		return nil, fmt.Errorf("td: table meta %s: %w", table, code)
	}
	m, err := proto.DecodeTableMeta(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("td: table meta %s: %w", table, err)
	}
	n.metas[proto.TableName(l.DBFName, table)] = m
	return m, nil
}

// write sends one batch, refreshing whatever a server error says is stale and trying again.
//
// The loop runs proto.MaxRefreshAttempts deep because that is how many times the C runs one request before
// it gives up (REQUEST_TOTAL_EXEC_TIMES at query.h:794, compared against the post-incremented count at
// clientMain.c:3336), and how much to throw away comes from proto.RefreshForCode, the port of
// clientGetMetaRefreshScope (clientMain.c:3201-3212). A write that fails for a reason metadata cannot fix
// -- a value out of range, a database that does not exist, a table no create was asked for -- returns on
// the first attempt.
func (n *nativeSession) write(ctx context.Context, db string, b Batch) (int64, error) {
	return n.writeFormat(ctx, db, b, false)
}

func (n *nativeSession) writeFormat(ctx context.Context, db string, b Batch, rowFormat bool) (int64, error) {
	if len(b.Rows) == 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()

	// The handshake runs before any name is built, not inside the first round trip that needs a socket:
	// the account id that qualifies a database -- "1.work" rather than the "work" the user typed -- is
	// something the CONNECT response reports, so a cold session that skipped this would send the bare
	// name and be told the database does not exist.
	if err := n.ensure(ctx); err != nil {
		return 0, err
	}

	for attempt := 1; ; attempt++ {
		// The first attempt trusts the metadata td-go already has. Only a retry, which means the server
		// objected to something about the table, goes looking for it again.
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		rows, scope, err := n.attempt(ctx, db, b, attempt > 1, rowFormat)
		if err == nil {
			return rows, nil
		}
		if scope == proto.RefreshNone || attempt >= proto.MaxRefreshAttempts {
			return 0, err
		}
		n.forgetMeta(db, b, scope)
	}
}

// attempt is one round of route, fetch, encode, send. It reports how much a failure would make the caller
// give up, or RefreshNone when refreshing cannot help.
//
// probe asks the server for the target table's metadata even when a super table was named, which is what a
// retry wants and what a first write to a device that has never been seen does not need.
func (n *nativeSession) attempt(ctx context.Context, db string, b Batch, probe, rowFormat bool) (int64, proto.RefreshScope, error) {
	l, err := n.layout(ctx, db)
	if err != nil {
		return 0, scopeOf(err), err
	}
	frame, stable, scope, err := n.frame(ctx, l, b, probe, rowFormat)
	if err != nil {
		return 0, scope, err
	}
	vg, err := l.Route(b.Table, n.mgmt)
	if err != nil {
		return 0, proto.RefreshFull, fmt.Errorf("td: route %s: %w", b.Table, err)
	}
	rsp, scope, err := n.submitTables(ctx, vg, []proto.TableData{frame})
	if err != nil {
		return 0, scope, fmt.Errorf("td: write %s: %w", b.Table, err)
	}
	n.cacheCreated(l, b, rsp, stable)
	return int64(rsp.AffectedRows), proto.RefreshNone, nil
}

func (n *nativeSession) submitTables(ctx context.Context, vg *proto.VgroupInfo, frames []proto.TableData) (*proto.SubmitRsp, proto.RefreshScope, error) {
	body, err := (&proto.SubmitReq{Tables: frames}).AppendEncode(n.submit[:0], vg.VGID)
	if err != nil {
		return nil, proto.RefreshNone, err
	}
	n.submit = body
	if err := ctx.Err(); err != nil {
		return nil, proto.RefreshNone, err
	}
	conn, err := n.connForVgroup(ctx, vg)
	if err != nil {
		return nil, proto.RefreshFull, err
	}
	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.VndSubmit), Body: body})
	if err != nil {
		if ctx.Err() != nil {
			return nil, proto.RefreshNone, ctx.Err()
		}
		// A lost response can mean the vnode applied the write. Refresh the
		// connection for the next operation without replaying this request.
		_ = n.forgetLocked()
		return nil, proto.RefreshNone, fmt.Errorf("td: submit to vgroup %d: %w", vg.VGID, err)
	}
	if resp.EpSet != nil && len(resp.EpSet.Eps) != 0 {
		vg.EpSet = *resp.EpSet
	}
	if code := errs.FromWire(resp.Code); code != errs.Success {
		return nil, proto.RefreshForCode(code), code
	}
	rsp, err := proto.DecodeSubmitRsp(resp.Body, n.version.AtLeast34())
	return rsp, proto.RefreshNone, err
}

// cacheCreated records what an auto-create taught td-go about the table, so the next batch to it carries the
// real uid and needs no create request.
//
// What the reply carries is less than the name suggests: the create entry's metadata names the child's uid,
// its vgroup and sometimes its schema version, and it has no columns at all -- a vnode answers the create
// with the identity, because the schema is the super table's. That is why the reference driver reads exactly
// those fields and treats a zero version as no answer (dataInserter.c:309-320), and why the schema here comes
// from `stable`, the metadata the frame was encoded against. The column slices are shared with it: nothing
// rewrites a decoded schema, and every child of one super table has the same one.
func (n *nativeSession) cacheCreated(l *proto.UseDbRsp, b Batch, rsp *proto.SubmitRsp, stable *proto.TableMeta) {
	if stable == nil {
		return
	}
	for _, c := range rsp.CreatedTables {
		if c.Meta == nil || c.Meta.TUID == 0 || c.Meta.TableName != "" && c.Meta.TableName != b.Table {
			continue
		}
		child := *stable
		child.TableName = b.Table
		child.STBName = stable.TableName
		child.TUID = c.Meta.TUID
		// A child's suid is its super table's uid, which is the stable metadata's own tuid.
		child.SUID = stable.TUID
		child.TableType = types.Child
		if c.Meta.VgID != 0 {
			child.VgID = c.Meta.VgID
		}
		if c.Meta.SVer != 0 {
			child.SVer = c.Meta.SVer
		}
		n.metas[proto.TableName(l.DBFName, b.Table)] = &child
		return
	}
}

// forgetMeta throws away what a failure says is wrong.
//
// A table-scope refresh drops the schemas, the super table's included, because a stable whose schema moved
// moves every child's tag column ids with it. A full refresh drops the database layout too: the complaint
// was that a table is not in the vgroup it was sent to, and once a split has run a schema read against the
// old routing is not worth keeping either.
func (n *nativeSession) forgetMeta(db string, b Batch, scope proto.RefreshScope) {
	fqn := n.qualified(db)
	if scope == proto.RefreshFull {
		delete(n.layouts, fqn)
	}
	for _, t := range []string{b.Table, b.Stable} {
		if t != "" {
			delete(n.metas, proto.TableName(fqn, t))
		}
	}
}

// frame is one table's SSubmitTbData: the schema the rows are written against, the rows in the order the
// server wants them, and the create request when the table is a child that may not exist yet.
//
// The second result is the super table's metadata, and only when the frame carries a create request: it is
// what cacheCreated turns into the child's own entry. A frame built from the table's own metadata reports nil.
//
// The frame's cells point into the session's scratch, which the next frame on this session writes over, so a
// caller has to encode it into bytes before it builds another one. attempt is that caller, and write holds
// n.mu across both, so nothing else can slip a frame in between.
func (n *nativeSession) frame(ctx context.Context, l *proto.UseDbRsp, b Batch, probe, rowFormat bool) (proto.TableData, *proto.TableMeta, proto.RefreshScope, error) {
	encode := func(m *proto.TableMeta, uid, suid int64) (proto.TableData, error) {
		frame, err := build(m, uid, suid, m.SVer, b, n.scratch.encoder(m.Precision), &n.scratch)
		if err == nil && rowFormat {
			err = frame.SetRowFormat(m.Columns)
		}
		return frame, err
	}
	if m := n.cachedMeta(l, b.Table); m != nil {
		// A table whose metadata is already in hand: uid, schema version and timestamp unit all come from it,
		// and the write needs no create request.
		frame, err := encode(m, m.TUID, m.SUID)
		return frame, nil, scopeOf(err), err
	}
	if b.Stable == "" || probe {
		m, err := n.metaOf(ctx, l, b.Table)
		if err == nil {
			frame, ferr := encode(m, m.TUID, m.SUID)
			return frame, nil, scopeOf(ferr), ferr
		}
		if b.Stable == "" || !isMissingTable(err) {
			// Without a super table named, a table the server does not know is the caller's mistake: refreshing
			// metadata would only delay saying so.
			return proto.TableData{}, nil, scopeOf(err), err
		}
	}
	// A child of a known super table, and -- unless a retry asked for probe -- a table this session has never
	// written. The stable supplies the column ids, the tag cids and the schema version, which is what the
	// server compares a just-created child against; the uid stays zero because the vnode writes the real one
	// into the request before it applies it (vnodePreprocessCreateTableReq, vnodeSvr.c:148-152), which is why
	// proto tolerates a client that has never seen the table.
	//
	// Not asking the vnode about the child first is the point of this branch. A metadata query for a table the
	// server has never heard of is answered by the mnode rather than the vnode, and that round trip measured
	// 45ms on the machine the throughput gate runs on -- forty times the submit it was meant to prepare, and
	// paid once per new device by exactly the bulk loader this route exists for.
	stb, err := n.metaOf(ctx, l, b.Stable)
	if err != nil {
		return proto.TableData{}, nil, scopeOf(err), err
	}
	enc := n.scratch.encoder(stb.Precision)
	frame, err := encode(stb, 0, stb.TUID)
	if err != nil {
		return proto.TableData{}, nil, scopeOf(err), err
	}
	create, err := createReq(stb, b, enc)
	if err != nil {
		return proto.TableData{}, nil, proto.RefreshNone, err
	}
	frame.AutoCreate = create
	return frame, stb, proto.RefreshNone, nil
}

// batchEncoder is what one batch's cells are written with, its rows and its create request sharing the
// arena those bytes land in.
func batchEncoder(prec types.Precision) valueEncoder {
	return valueEncoder{prec: prec, at: &arena{buf: make([]byte, 0, initialArenaBytes)}}
}

// frameScratch is the memory a session builds its submits in, kept from one write to the next instead of
// allocated per batch.
//
// A batch's cells are the largest thing a write allocates: proto.Cell is 32 bytes and holds a slice, so a
// four column write of three thousand rows hands the collector 384KB of pointer-rich memory to mark -- which
// is what runtime.scanobject, over half the CPU profile of the throughput gate, was busy doing. One reusable
// set of arrays makes a stream of same-shaped batches, the shape of every bulk loader, allocate nothing at
// all past the first frame. The arrays and the arena only ever grow, to the widest batch the session sees.
//
// Reuse costs an aliasing rule: the cells a frame is built from belong to the session, and the next write on
// it writes over them, so nothing may hold a proto.TableData once its bytes have been written.
// nativeSession.write is the only route to build, it holds n.mu from the frame through the submit that carries
// it, and an attempt drops its frame as it returns, so the rule is kept by construction rather than by
// convention. A scratch used as a local -- a one-off write, or a test -- has no such caller and no such risk.
type frameScratch struct {
	cols  [][]proto.Cell
	ticks []int64
	at    arena
}

// encoder is what a frame's values are written with. A zero scratch gives each frame a block of its own.
func (sc *frameScratch) encoder(prec types.Precision) valueEncoder {
	if sc == nil {
		return batchEncoder(prec)
	}
	return valueEncoder{prec: prec, at: &sc.at}
}

// begin rewinds the block for a batch of nCols columns and nRows rows and hands back the arrays to fill: one
// cell slice per column, empty with room for the rows, and the timestamp keys. Every row of the batch is
// written by index, so what the arrays held before cannot be read.
func (sc *frameScratch) begin(nCols, nRows int) ([][]proto.Cell, []int64) {
	if sc == nil {
		cols := make([][]proto.Cell, nCols)
		for j := range cols {
			cols[j] = make([]proto.Cell, 0, nRows)
		}
		return cols, make([]int64, nRows)
	}
	sc.at.reset()
	for len(sc.cols) < nCols {
		sc.cols = append(sc.cols, nil)
	}
	cols := sc.cols[:nCols]
	for j := range cols {
		if keep := cols[j][:0]; cap(keep) >= nRows {
			cols[j] = keep
		} else {
			cols[j] = make([]proto.Cell, 0, nRows)
		}
	}
	if cap(sc.ticks) < nRows {
		sc.ticks = make([]int64, nRows)
	}
	return cols, sc.ticks[:nRows]
}

// initialArenaBytes is the block a batch starts with: enough for a few hundred narrow rows, so the growth
// copies stay out of the way of a write that has any volume to it.
const initialArenaBytes = 8 << 10

// build turns a batch's rows into the columns of one submit entry. The cell arrays and the timestamp keys come
// from sc, which a session keeps warm between its writes and a one-off caller leaves nil.
//
// Two orders are fixed here, and both are the C client's job rather than the server's, done in this order
// in the inserter: the columns are sorted by column id (taosArraySort with insColDataComp,
// parInsertUtil.c:1099 and :617), then the rows are sorted by timestamp and rows sharing one are merged
// (tColDataSortMerge, tdataformat.c:6367, called at :1101). Refusing a frame whose lead column is not the
// timestamp, and a row whose timestamp is missing, is what those calls do with PAR_INVALID_FIRST_COLUMN
// and PAR_PRIMARY_KEY_IS_NULL -- on the client, before the request leaves.
func build(m *proto.TableMeta, uid, suid int64, sver int32, b Batch, enc valueEncoder, sc *frameScratch) (proto.TableData, error) {
	idx, err := columnSet(m, b.Columns)
	if err != nil {
		return proto.TableData{}, err
	}
	ts := -1
	for j, i := range idx {
		if m.Columns[i].CID == tsColID {
			ts = j
		}
	}
	if ts < 0 {
		return proto.TableData{}, fmt.Errorf("td: table %s: %w: the write does not include the timestamp column",
			b.Table, errs.ParInvalidFirstColumn)
	}
	if got := m.Columns[idx[ts]].Type; got != types.Timestamp {
		return proto.TableData{}, fmt.Errorf("td: table %s: %w: column id %d is a %s, not a timestamp",
			b.Table, errs.ParInvalidFirstColumn, tsColID, got)
	}

	width := 0
	for _, i := range idx {
		width += int(m.Columns[i].Bytes)
	}
	// The scratch is rewound before anything is written into it, so the reservation below lands in the block
	// this frame's values will use rather than one the previous frame left behind.
	cols, ticks := sc.begin(len(idx), len(b.Rows))
	// One reservation for the batch's declared widths, so the block is sized once instead of between values.
	enc.at.reserve(len(b.Rows), width)

	var keys []int
	for i, s := range m.Columns {
		if s.CID == tsColID || s.Flags&4 == 0 {
			continue
		}
		j := slices.Index(idx, i)
		if j < 0 {
			return proto.TableData{}, fmt.Errorf("td: table %s, column %s: %w", b.Table, s.Name, errs.ParPrimaryKeyIsNone)
		}
		keys = append(keys, j)
	}
	compare := func(a, b int) int {
		if order := cmp.Compare(ticks[a], ticks[b]); order != 0 {
			return order
		}
		for _, k := range keys {
			if order := compareSubmitKey(m.Columns[idx[k]].Type, cols[k][a].Val, cols[k][b].Val); order != 0 {
				return order
			}
		}
		return 0
	}

	plain := true
	for r, row := range b.Rows {
		if len(row) != len(idx) {
			return proto.TableData{}, fmt.Errorf("td: table %s: row %d has %d values, the write names %d columns: %w",
				b.Table, r, len(row), len(idx), ErrRowLength)
		}
		for j, i := range idx {
			cell, err := enc.cell(m.Columns[i], row[j])
			if err != nil {
				return proto.TableData{}, fmt.Errorf("td: table %s: row %d: %w", b.Table, r, err)
			}
			cols[j] = append(cols[j], cell)
		}
		// The key comes out of the cell that was just encoded, so the order the rows are written in and
		// the bytes the server reads cannot drift apart.
		if cols[ts][r].Kind != proto.CellValue {
			return proto.TableData{}, fmt.Errorf("td: table %s: row %d: %w: a row's timestamp cannot be NULL or omitted",
				b.Table, r, errs.ParPrimaryKeyIsNull)
		}
		for _, k := range keys {
			if cols[k][r].Kind != proto.CellValue {
				code := errs.ParPrimaryKeyIsNull
				if cols[k][r].Kind == proto.CellNone {
					code = errs.ParPrimaryKeyIsNone
				}
				return proto.TableData{}, fmt.Errorf("td: table %s, row %d, column %s: %w", b.Table, r, m.Columns[idx[k]].Name, code)
			}
		}
		ticks[r] = int64(binary.LittleEndian.Uint64(cols[ts][r].Val))
		if plain && r > 0 && compare(r-1, r) >= 0 {
			plain = false
		}
	}

	out := make([]proto.Column, len(idx))
	for j, i := range idx {
		s := m.Columns[i]
		out[j] = proto.Column{CID: s.CID, Type: s.Type, CFlag: s.Flags}
	}
	// Appending or updating as the sorted rows are walked is what tColDataMerge does (tdataformat.c:6318-6352:
	// a new key appends one value per column, a repeated key updates the row it already has), and the rule is
	// the update table beside it -- an incoming NONE changes nothing, since every [old][NONE] cell of
	// tColDataUpdateValueImpl is tColDataUpdateNothing (tdataformat.c:4670-4678), while any other kind
	// replaces the row, a NULL included, because the merge passes forward=true (:4646).
	//
	// Rows in strictly increasing time -- the shape of every sensor log, which is what this route is built for,
	// and what the row loop above just noticed it was -- have no key to merge, so the columns it built are the
	// answer and are handed over rather than copied.
	if plain {
		for j := range out {
			out[j].Cells = cols[j]
		}
	} else {
		order := sortedRows(len(ticks), compare)
		for k, r := range order {
			updated := k > 0 && compare(r, order[k-1]) == 0
			for j := range out {
				last := len(out[j].Cells) - 1
				if updated && last >= 0 {
					out[j].Cells[last] = mergeCell(out[j].Cells[last], cols[j][r])
					continue
				}
				out[j].Cells = append(out[j].Cells, cols[j][r])
			}
		}
	}
	slices.SortFunc(out, func(a, b proto.Column) int { return cmp.Compare(a.CID, b.CID) })

	return proto.TableData{
		UID: uid, SUID: suid, SVer: sver,
		CTime:   time.Now().UnixMilli(),
		Columns: out,
	}, nil
}

// createReq is the child table's SVCreateTbReq, with the tag values as the super table defines them.
//
// The tags resolve against the stable rather than against the order the caller listed them in, which is
// what the C does when it replays a create: it reads the super table's metadata and rewrites each tag's
// column id to the stable's (reBuildTag, clientRawBlockWrite.c:736-772), because a child table's tag cids
// are the stable's. TagNum is the stable's tag count, not the number of entries, which is what the C
// sends for a blob that carries every tag anyway (parInsertUtil.c:197).
//
// A NULL tag is in neither the blob nor the names: the blob has no way to say "present and null", so the
// parser leaves the tag out of both lists (parInsertSql.c:1703 and :1720) and a reader that does not find
// the column id reports NULL.
func createReq(stb *proto.TableMeta, b Batch, enc valueEncoder) (*proto.CreateTbReq, error) {
	if len(b.Tags) != len(stb.Tags) {
		return nil, fmt.Errorf("td: table %s: %w: the super table %s has %d tags, %d were given",
			b.Table, ErrColumn, b.Stable, len(stb.Tags), len(b.Tags))
	}
	vals := make([]proto.TagVal, 0, len(stb.Tags))
	names := make([]string, 0, len(stb.Tags))
	for i, s := range stb.Tags {
		v, err := enc.tag(s, b.Tags[i])
		if err != nil {
			return nil, fmt.Errorf("td: table %s: %w", b.Table, err)
		}
		if v.Type == types.Null {
			continue
		}
		vals = append(vals, v)
		names = append(names, s.Name)
	}
	blob, err := proto.EncodeTags(vals)
	if err != nil {
		return nil, fmt.Errorf("td: table %s: tags: %w", b.Table, err)
	}
	return &proto.CreateTbReq{
		Name: b.Table, STBName: b.Stable, SUID: stb.TUID,
		Tags: blob, TagNum: uint8(len(stb.Tags)), TagNames: names,
	}, nil
}

// columnSet maps the caller's column names onto positions in the schema, or returns the whole schema when
// no list was given.
func columnSet(m *proto.TableMeta, want []string) ([]int, error) {
	if len(want) == 0 {
		idx := make([]int, len(m.Columns))
		for i := range m.Columns {
			idx[i] = i
		}
		return idx, nil
	}
	seen := make(map[string]bool, len(want))
	idx := make([]int, 0, len(want))
	for _, name := range want {
		if seen[name] {
			return nil, fmt.Errorf("td: column %s listed twice: %w", name, ErrColumn)
		}
		seen[name] = true
		i := indexOfColumn(m, name)
		if i < 0 {
			return nil, fmt.Errorf("td: table %s has no column %s: %w", m.TableName, name, ErrColumn)
		}
		idx = append(idx, i)
	}
	return idx, nil
}

// indexOfColumn finds a data column by name. The name is matched as the metadata stores it first, then
// case-insensitively, because TDengine lower-cases an unquoted identifier at DDL time and a caller typing
// "TS" means the column the server calls "ts".
func indexOfColumn(m *proto.TableMeta, name string) int {
	if _, i, ok := m.ColumnByName(name); ok {
		return i
	}
	for i := range m.Columns {
		if strings.EqualFold(m.Columns[i].Name, name) {
			return i
		}
	}
	return -1
}

// sortedRows is tColDataSort's answer: the rows in ascending timestamp order with the original order kept
// among equal ones. The C uses a merge sort for exactly that stability (tColDataSort at tdataformat.c:6288
// through tColDataMergeSort at :6265), and stability is what decides which of two rows sharing a timestamp
// is the later one -- the merge walks the sorted array forwards, so the row that came last in the batch
// wins.
func sortedRows(n int, compare func(a, b int) int) []int {
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, compare)
	return order
}

func compareSubmitKey(typ types.Type, a, b []byte) int {
	if typ.IsVarLen() {
		return bytes.Compare(a, b)
	}
	var x, y uint64
	for i := range a {
		x |= uint64(a[i]) << (8 * i)
		y |= uint64(b[i]) << (8 * i)
	}
	switch typ {
	case types.TinyInt, types.SmallInt, types.Int, types.BigInt:
		sign := uint64(1) << (8*len(a) - 1)
		x, y = x^sign, y^sign
	}
	return cmp.Compare(x, y)
}

// mergeCell is one row of one column arriving at a row that already exists.
func mergeCell(old, in proto.Cell) proto.Cell {
	if in.Kind == proto.CellNone {
		return old
	}
	return in
}

// WriteRows inserts rows on the native route, one submit per Batch.
//
// It is what the native protocol is for: no SQL is parsed and no text is rendered, the values going as the
// columnar block the server stores (proto.SubmitReq). The cost of that directness is that td-go has to
// know where the rows belong, so each Batch is routed by hashing the table's full name into the database's
// vgroup ranges (proto.Route), and its schema read from the vnode that owns the table when it is not
// already cached.
//
// db names the database to write to; empty means the session's own, set by Config.DB or by Use. The values
// are normalised the way TDengine's own client normalises them before submitting: timestamps ascending,
// rows sharing one timestamp merged with the later value winning, a column a row said nothing about left as
// an earlier row put it.
//
// The count is the server's answer, so it counts what landed rather than what was handed in. A failure a
// refreshed layout or schema could fix is retried; anything else returns at once, with the TDengine code
// inside it so errors.Is finds it.
//
// A Batch with no Stable writes to a table that must already exist. With one, the submit carries the child
// table's create request and the server makes the table if it is missing, so the first write to a new
// device needs no DDL round trip. Config.Native is what gives a Client this route; without it WriteRows
// reports ErrNoNative.
func (c *Client) WriteRows(ctx context.Context, db string, batches ...Batch) (int64, error) {
	if db == "" {
		db = c.DB()
	}
	if db == "" {
		return 0, errors.New("td: WriteRows needs a database: pass one, or set Config.DB")
	}
	for _, b := range batches {
		if b.Table == "" {
			return 0, errors.New("td: Batch.Table is required")
		}
	}
	n := c.native
	if n == nil {
		return 0, ErrNoNative
	}
	var total int64
	for _, b := range batches {
		rows, err := n.write(ctx, db, b)
		if err != nil {
			return total, err
		}
		total += rows
	}
	return total, nil
}

// epAddr is the endpoint a vgroup's leader sits at, in the form transport.Dial wants. The catalog reads the
// same field of the same reply: ctgRemote.c:1621 takes epSet.eps[inUse].
func epAddr(vg *proto.VgroupInfo) (string, error) {
	ep, ok := vg.EpSet.Current()
	if !ok {
		return "", fmt.Errorf("td: vgroup %d has no endpoint: %w", vg.VGID, proto.ErrNoVgroup)
	}
	return ep.String(), nil
}

// isMissingTable reports the codes that mean "this vnode has no such table", which is what a write to a
// child table that has not been created yet answers, and the only reason to reach for a create request.
func isMissingTable(err error) bool {
	code, ok := codeOf(err)
	return ok && (code == errs.TdbTableNotExist || code == errs.ParTableNotExist)
}

// scopeOf is the refresh scope an error carries, which comes from the code inside it rather than from
// anything the wrapping says.
func scopeOf(err error) proto.RefreshScope {
	code, ok := codeOf(err)
	if !ok {
		return proto.RefreshNone
	}
	return proto.RefreshForCode(code)
}

func codeOf(err error) (errs.Code, bool) {
	var code errs.Code
	if errors.As(err, &code) {
		return code, code != errs.Success
	}
	return 0, false
}
