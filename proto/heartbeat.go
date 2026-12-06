// Heartbeat: the report a connection files with the mnode so the cluster can see that it exists, and the
// channel through which the mnode tells a client that its connection was killed or its password changed.
//
// What follows translates tSerializeSClientHbReq and tSerializeSClientHbBatchReq (tmsg.c:410, :755) with
// their readers (:486, :785), and the response codecs beside them (:658, :821, :692, :858), field for field,
// so a request td-go builds is byte-identical to one libtaos builds and a reply td-go reads is one the C
// client would have read the same way.
//
// Protocol gate 5: a request carries no scope of its own on 3.3.6.0 (ver-3.3.6.0's tmsg.c:246 has no
// tStartEncode) and one per report on 3.4, and the two readers disagree about where the first field begins.
// Nothing in the bytes tells them apart, so the encoder has to be told -- the same AtLeast34 the submit path
// consults. The fields behind a report's kv list moved too: 3.4 appends the dual-stack IP range, the server
// version, the connector string, the user and its token, and the password version, each group read behind a
// !tDecodeIsEnd guard (:527-548). That asymmetry is one-directional: a short 3.3 report parses on a 3.4
// mnode, a long 3.4 report does not parse on a 3.3 one.
//
// The response needs no such branch. 3.4 appends two audit bytes, an audit level and a flags varint after
// 3.3's enableStrongPass (:841-845), and its reader tests for them instead of assuming (:905-928), so one
// decoder covers a reply from either generation.

package proto

import (
	"errors"
	"fmt"

	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wire"
)

// The HEARTBEAT_KEY_* ids of an info entry (tmsg.h:165-174). 3.3.6.0 stops at TSMA (ver-3.3.6.0's
// tmsg.h:165-171); the last three are how a 3.4 mnode pushes a transaction rollback or an external-source
// change to a client that is not otherwise talking to it.
const (
	HbInfoAuth      int32 = 1  // HEARTBEAT_KEY_USER_AUTHINFO
	HbInfoDB        int32 = 2  // HEARTBEAT_KEY_DBINFO
	HbInfoStb       int32 = 3  // HEARTBEAT_KEY_STBINFO
	HbInfoTMQ       int32 = 4  // HEARTBEAT_KEY_TMQ
	HbInfoDynView   int32 = 5  // HEARTBEAT_KEY_DYN_VIEW
	HbInfoView      int32 = 6  // HEARTBEAT_KEY_VIEWINFO
	HbInfoTSMA      int32 = 7  // HEARTBEAT_KEY_TSMA
	HbInfoTxnAlive  int32 = 8  // HEARTBEAT_KEY_TXN_KEEPALIVE
	HbInfoTxnKilled int32 = 9  // HEARTBEAT_KEY_TXN_KILLED
	HbInfoExtSource int32 = 10 // HEARTBEAT_KEY_EXTSOURCE
)

// KillKind is SQueryHbRspBasic.killConnection (tmsg.h:6883-6884), the mnode's instruction about a
// connection the client still believes it has.
type KillKind int8

const (
	// KeepConn is the ordinary answer: nothing has happened to this connection.
	KeepConn KillKind = 0
	// KillConn closes the connection, which is what KILL CONNECTION eventually does to a client that is
	// otherwise idle.
	KillConn KillKind = 1
	// KillConnAuth means the password moved underneath the session, so the next request has to be
	// authenticated again rather than merely refused.
	KillConnAuth KillKind = 2
)

// The sizes of the fixed char arrays a report's strings land in on the server (tmsg.h:6912-6930). Each one
// bounds what the wire may carry: the reader hands the string to tDecodeCStrTo, which refuses the message
// when the bytes, terminator included, exceed the destination (tencode.h:494-501). A driver that sent a
// 40-character user name would have the whole heartbeat rejected, so clamp cuts to size-1 the way the
// client's own tstrncpy does.
const (
	hbUserLen   = 24   // TSDB_USER_LEN = TSDB_UNI_LEN (tdef.h:277)
	hbAppLen    = 24   // TSDB_APP_NAME_LEN (tdef.h:361)
	hbTokenLen  = 32   // TSDB_TOKEN_NAME_LEN (taos.h:169)
	hbVerLen    = 32   // TSDB_VERSION_LEN (tdef.h:434)
	hbInfoLen   = 256  // CONNECTOR_INFO_LEN (tdef.h:940)
	hbSqlLen    = 2048 // TSDB_SHOW_SQL_LEN (tdef.h:458)
	hbFqdnLen   = 128  // TSDB_FQDN_LEN = TD_FQDN_LEN (osDef.h:280)
	hbStatusLen = 32   // TSDB_JOB_STATUS_LEN (tdef.h:436)
)

// connTypeMax is CONN_TYPE__MAX (tmsg.h:156-162), one past the last connection type the mnode accepts. A
// report whose connType is outside [0, connTypeMax) is rejected before anything else is read (tmsg.c:493).
const connTypeMax int8 = 5

var (
	// ErrBadHbReq reports a heartbeat request td-go will not send: a connection type the mnode rejects, a
	// count that does not match the values beside it, or a length the wire cannot carry.
	ErrBadHbReq = errors.New("proto: heartbeat request is not encodable")
	// ErrBadHbRsp reports a reply td-go cannot make sense of. The counts a response carries are promises
	// about the bytes behind them, so a reply that over-promises is refused rather than walked.
	ErrBadHbRsp = errors.New("proto: heartbeat response is not decodable")
)

// HbConnKey is SClientHbKey (tmsg.h:6796): which handle a report is about, and what kind of connection that
// handle holds. Both halves of the pair travel in a response too, which is how a client matches an answer to
// the connection it reported.
type HbConnKey struct {
	// TscRid is the client's own handle id. The mnode does not allocate it and does not look it up; it
	// echoes it back so the client can route the answer, which is why a driver may pick it freely.
	TscRid int64
	// Conn selects the sections a report carries: only QUERY and TMQ fill in the application block
	// (tmsg.c:413 with ver-3.3.6.0's tmsg.c:248, which names QUERY alone).
	Conn ConnType
}

// HbKV is one SKv (tmsg.h:6790): an id, a byte count, and the bytes. The value is opaque here on purpose.
// Each HEARTBEAT_KEY_* names its own payload -- the TMQ one carries an SMqHbInfo, the auth one a user record
// -- and those belong to the package that understands them rather than to this one.
type HbKV struct {
	Key   int32
	Value []byte
}

// HbSummary is SAppClusterSummary (tmsg.h:6909), the per-connection counters the mnode keeps for
// information_schema. One field of the C struct -- numOfQueryReq -- never reaches the wire: the encoder
// writes fetchBytes and then queryElapsedTime, skipping its neighbour (tmsg.c:421-426), and the reader
// matches (tmsg.c:503-508). Porting the struct field for field would put four bytes on the wire that no
// server reads.
type HbSummary struct {
	Inserts       uint64
	InsertRows    uint64
	InsertElapsed int64
	InsertBytes   int64
	FetchBytes    uint64
	QueryElapsed  uint64
	SlowQueries   uint64
	TotalReqs     uint64
	CurrentReqs   uint64
}

// HbApp is SAppHbReq (tmsg.h:6917): the application a connection belongs to, with its counters.
type HbApp struct {
	// ID is appId, the rid of the client's app object, and the key the mnode groups connections under for
	// information_schema.app.
	ID        int64
	PID       int32
	Name      string
	StartTime int64
	Summary   HbSummary
}

// HbSubDesc is SQuerySubDesc (tmsg.h:6801): one sub-task of a distributed query. StartTs and the two phase
// fields below it exist only in a 3.4 report (tmsg.c:452); 3.3.6.0 stops after status (ver-3.3.6.0's
// tmsg.c:288).
type HbSubDesc struct {
	TID     int64
	Status  string
	StartTs int64
}

// HbQueryDesc is SQueryDesc (tmsg.h:6875), one query the connection has in flight. The mnode keeps these so
// SHOW QUERIES can list a client's running queries and KILL QUERY can reach them: a driver that reports
// nothing is invisible to both.
type HbQueryDesc struct {
	SQL       string
	QueryID   uint64
	Useconds  int64
	StartTime int64
	ReqRid    int64
	Stable    bool
	SubQuery  bool
	FQDN      string
	// SubPlans doubles as the count the mnode checks: the C writes subPlanNum and then the array length,
	// and rejects a message where the two differ (tmsg.c:590). td-go derives both from this slice, so they
	// cannot disagree.
	SubPlans   []HbSubDesc
	ExecPhase  int32
	PhaseStart int64
}

// HbQueryReq is SQueryHbReqBasic (tmsg.h:6880): the connection id the CONNECT response handed out, plus the
// queries in flight. connId is the half the mnode acts on -- it is what maps a report back to the SConnObj
// the handshake created.
type HbQueryReq struct {
	ConnID uint32
	Descs  []HbQueryDesc
}

// HbIPRange is SIpRange (tmsg.h:2377). The heartbeat path is the one caller that passes supportNeg, so both
// bytes are always present (tmsg.c:4213 with :531). A client with no dual-stack address sends the zero
// value, which reads as an empty IPv4 range.
type HbIPRange struct {
	V6   bool
	Neg  bool
	IP   uint32
	Mask uint32
	Addr [2]uint64
}

// HbReq is one SClientHbReq (tmsg.h:6934): everything the mnode learns about one connection in one tick.
//
// clusterId and extSrcDdlGenAtSend from the C struct are absent because the encoder never writes them
// (tmsg.c:410-482).
type HbReq struct {
	Key   HbConnKey
	App   HbApp
	Query *HbQueryReq
	// Info holds the keyed payloads. The C keeps them in a hash keyed by the int32 id, which is unordered;
	// a slice fixes the order instead, which is what makes a captured frame reproducible.
	Info []HbKV
	// UserIP is the IPv4 address of the client as it sees itself, in network order.
	UserIP    uint32
	UserApp   string
	DualIP    HbIPRange
	ServerVer string
	// ConnInfo is the connector string, which is how the mnode records "Go driver 3.9.0" in
	// information_schema.connections.
	ConnInfo string
	User     string
	Token    string
	// PassVer is the password version the connection authenticated with; the mnode compares it against its
	// own to notice a change (tmsg.c:548 with clientHb.c:243). -1 means "not reported", which is what a
	// message that stops before the field decodes to (tmsg.c:489).
	PassVer int32
}

// HbBatchReq is SClientHbBatchReq (tmsg.h:6940): the reports of every connection of one application,
// gathered into the single message one heartbeat tick sends to the mnode.
type HbBatchReq struct {
	// ReqID ties the reply to this batch; the C takes it from generateRequestId (clientHb.c:1665).
	ReqID int64
	Reqs  []HbReq
	// IPWhiteListVer lets the mnode push a changed white list to a client that is otherwise quiet
	// (clientHb.c:1727). Zero asks for nothing.
	IPWhiteListVer int64
}

// HbMonitorParas is SMonitorParas (tmsg.h:1655), echoed to the client so its slow-query log matches the
// cluster's. Note the field order: the encoder writes scope before max-len and threshold, which is not the
// order the C struct declares them in (tmsg.c:91-101).
type HbMonitorParas struct {
	Enable        bool
	Interval      int32
	SlowLogScope  int32
	SlowLogMaxLen int32
	SlowLogThresh int32
	// SlowLogThreshTest is the obsolete neighbour the encoder still writes, so dropping it from the struct
	// would misalign the database name behind it.
	SlowLogThreshTest int32
	SlowLogExceptDB   string
}

// HbQnodeLoad is SQueryNodeLoad (tmsg.h:3457): a query node and how busy it is, which is what a client
// schedules the next query against.
type HbQnodeLoad struct {
	NodeID int32
	EpSet  transport.EpSet
	Load   uint64
}

// HbQueryRsp is SQueryHbRspBasic (tmsg.h:6895): what the mnode wants done about a connection, and what the
// cluster looks like now. EpSet is the authoritative management endpoints, which makes a heartbeat the
// cheapest place for a driver to notice that a dnode moved.
type HbQueryRsp struct {
	ConnID       uint32
	KillRid      uint64
	TotalDnodes  int32
	OnlineDnodes int32
	Kill         KillKind
	EpSet        transport.EpSet
	Qnodes       []HbQnodeLoad
}

// HbRsp is one SClientHbRsp (tmsg.h:6962): the answer about one connection. Status is the code the mnode
// chose for it -- a failed authentication arrives here rather than as an RPC error, because one heartbeat
// carries many connections and one of them may be broken.
type HbRsp struct {
	Key    HbConnKey
	Status int32
	Query  *HbQueryRsp
	Info   []HbKV
}

// HbBatchRsp is SClientHbBatchRsp (tmsg.h:6968). The fields after Rsps are optional in the wire sense: a
// 3.3.6.0 reply stops after EnableStrongPass, and a 3.4 one adds the rest. Absent fields are zero here,
// which is what the C's own reader defaults them to (tmsg.c:892-928).
type HbBatchRsp struct {
	ReqID        int64
	RspID        int64
	SvrTimestamp int32
	Rsps         []HbRsp
	Monitor      HbMonitorParas
	// HasMonitor says the reply carried the monitoring block. A 3.3.6.0 reply always does and a malformed
	// one may not, and every flag below is meaningless without it.
	HasMonitor        bool
	EnableAuditDelete int8
	EnableStrongPass  int8
	EnableAuditSelect int8
	EnableAuditInsert int8
	AuditLevel        int8
	Flags             uint32
}

// Encode returns the body of a TDMT_MND_HEARTBEAT request. tail says which generation this will be sent to:
// 3.4 wraps every report in its own scope, 3.3.6.0 does not. See the protocol gate 5 note at the top of
// this file.
func (r *HbBatchReq) Encode(tail bool) ([]byte, error) {
	for i := range r.Reqs {
		if err := r.Reqs[i].check(); err != nil {
			return nil, fmt.Errorf("proto: heartbeat report %d: %w", i, err)
		}
	}
	e := wire.NewEncoder()
	e.Start()
	e.I64(r.ReqID)
	e.I32(int32(len(r.Reqs)))
	for i := range r.Reqs {
		r.Reqs[i].encode(e, tail)
	}
	e.I64(r.IPWhiteListVer)
	e.End()
	return e.Bytes(), nil
}

func (r *HbReq) check() error {
	if k := int8(r.Key.Conn); k < 0 || k >= connTypeMax {
		return fmt.Errorf("%w: unknown conn type %d", ErrBadHbReq, r.Key.Conn)
	}
	for i := range r.Info {
		if len(r.Info[i].Value) > int(maxInt32) {
			return fmt.Errorf("%w: info %d is %d bytes", ErrBadHbReq, i, len(r.Info[i].Value))
		}
	}
	return nil
}

const maxInt32 = 1<<31 - 1

// encode writes one SClientHbReq. connType is read from the key rather than from a flag, so a UDF report
// carries the key, the kvs and the tail and nothing between; see connReportsApp for which kinds report an
// application block, and the protocol gate 5 note at the top of the file for the scope.
func (r *HbReq) encode(e *wire.Encoder, tail bool) {
	if tail {
		e.Start()
	}
	r.Key.encode(e)

	if connReportsApp(r.Key.Conn, tail) {
		r.App.encode(e)
		if r.Query == nil {
			e.I32(0)
		} else {
			e.I32(1)
			r.Query.encode(e, tail)
		}
	}

	e.I32(int32(len(r.Info)))
	for i := range r.Info {
		r.Info[i].encode(e)
	}

	// Everything past the kvs arrived after 3.3.6.0 was cut, and the 3.3 mnode stops reading at userApp
	// (ver-3.3.6.0's tmsg.c:298-300), so a request aimed at that generation ends here.
	e.U32(r.UserIP)
	e.CStr(clamp(r.UserApp, hbAppLen))
	if !tail {
		return
	}
	r.DualIP.encode(e)
	e.CStr(clamp(r.ServerVer, hbVerLen))
	e.CStr(clamp(r.ConnInfo, hbInfoLen))
	e.CStr(clamp(r.User, hbUserLen))
	e.CStr(clamp(r.Token, hbTokenLen))
	e.I32(r.PassVer)
	if tail {
		e.End()
	}
}

func (k HbConnKey) encode(e *wire.Encoder) {
	e.I64(k.TscRid)
	e.I8(int8(k.Conn))
}

// connReportsApp says whether a report of this connection kind carries the application and query blocks.
// 3.4 names QUERY and TMQ (tmsg.c:413); 3.3.6.0 names QUERY alone (ver-3.3.6.0's tmsg.c:248), so a TMQ
// connection of that generation files only its key, its info entries and its address. Getting this wrong is
// not cosmetic: the reader takes the first four bytes of the block it expected as the info count.
func connReportsApp(conn ConnType, tail bool) bool {
	switch conn {
	case ConnTypeQuery:
		return true
	case ConnTypeTMQ:
		return tail
	default:
		return false
	}
}

func (a HbApp) encode(e *wire.Encoder) {
	e.I64(a.ID)
	e.I32(a.PID)
	e.CStr(clamp(a.Name, hbAppLen))
	e.I64(a.StartTime)
	e.U64(a.Summary.Inserts)
	e.U64(a.Summary.InsertRows)
	e.I64(a.Summary.InsertElapsed)
	e.I64(a.Summary.InsertBytes)
	e.U64(a.Summary.FetchBytes)
	e.U64(a.Summary.QueryElapsed)
	e.U64(a.Summary.SlowQueries)
	e.U64(a.Summary.TotalReqs)
	e.U64(a.Summary.CurrentReqs)
}

// encode writes the query block: the connection id, then the count of in-flight queries, then each one.
// tail decides whether a sub-task's start time and a query's phase survive, since 3.3.6.0 has no slot for
// either.
func (q *HbQueryReq) encode(e *wire.Encoder, tail bool) {
	e.U32(q.ConnID)
	e.I32(int32(len(q.Descs)))
	for i := range q.Descs {
		d := &q.Descs[i]
		e.CStr(clamp(d.SQL, hbSqlLen))
		e.U64(d.QueryID)
		e.I64(d.Useconds)
		e.I64(d.StartTime)
		e.I64(d.ReqRid)
		e.I8(boolByte(d.Stable))
		e.I8(boolByte(d.SubQuery))
		e.CStr(clamp(d.FQDN, hbFqdnLen))
		// subPlanNum then the array length: the C client keeps two separate fields and the server requires
		// them to agree, which one slice cannot violate.
		e.I32(int32(len(d.SubPlans)))
		e.I32(int32(len(d.SubPlans)))
		for j := range d.SubPlans {
			e.I64(d.SubPlans[j].TID)
			e.CStr(clamp(d.SubPlans[j].Status, hbStatusLen))
			if tail {
				e.I64(d.SubPlans[j].StartTs)
			}
		}
		if tail {
			e.I32(d.ExecPhase)
			e.I64(d.PhaseStart)
		}
	}
}

func (v HbKV) encode(e *wire.Encoder) {
	e.I32(v.Key)
	e.I32(int32(len(v.Value)))
	e.Binary(v.Value)
}

func (r HbIPRange) encode(e *wire.Encoder) {
	if r.V6 {
		e.I8(1)
	} else {
		e.I8(0)
	}
	e.I8(boolByte(r.Neg))
	if r.V6 {
		e.U64(r.Addr[0])
		e.U64(r.Addr[1])
		e.U32(r.Mask)
		return
	}
	e.U32(r.IP)
	e.U32(r.Mask)
}

// clamp cuts s to what a char[size] field can hold: the tstrncpy the C client uses runs strncpy over size
// bytes and then forces the last one to a NUL (osString.h:82-87), so a longer name is reported as its first
// size-1 characters. Doing the same here is what keeps an over-long application name from getting the whole
// heartbeat refused -- tDecodeCStrAndLen rejects a message whose string, terminator included, does not fit
// the destination (tencode.h:499).
func clamp(s string, size int) string {
	if n := size - 1; len(s) > n {
		return s[:n]
	}
	return s
}

// DecodeHbBatchReq reads the body of a TDMT_MND_HEARTBEAT request (tmsg.c:785). It exists for the fake
// server and for turning a captured frame back into a report; td-go only writes requests.
func DecodeHbBatchReq(body []byte, tail bool) (*HbBatchReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	req := &HbBatchReq{ReqID: d.I64()}
	n := int(d.I32())
	// A report is at least a key, a query-count and a kv-count, so a number larger than the bytes behind it
	// describes a message no client sent. The C mallocs reqNum * sizeof(SClientHbReq) before it reads the
	// first one (tmsg.c:771), which is the allocation this bound replaces.
	if n < 0 || n > d.Remaining()/hbReqMinLen {
		return nil, fmt.Errorf("%w: %d reports in %d bytes", ErrBadHbReq, n, d.Remaining())
	}
	if n > 0 {
		req.Reqs = make([]HbReq, 0, n)
	}
	for i := 0; i < n; i++ {
		r, err := decodeHbReq(d, tail)
		if err != nil {
			return nil, fmt.Errorf("proto: heartbeat report %d: %w", i, err)
		}
		req.Reqs = append(req.Reqs, r)
	}
	// ipWhiteListVer is optional in both readers (tmsg.c:810 with ver-3.3.6.0's tmsg.c:547), so a short
	// message is a request an older client sent rather than a broken one.
	if !d.IsEnd() {
		req.IPWhiteListVer = d.I64()
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: heartbeat request: %w", err)
	}
	return req, nil
}

// hbReqMinLen is the shortest report either generation can decode: the 9-byte key, the kv count, the
// client's IPv4 address and an empty user-app string. The application and query blocks are not counted
// because a UDF or auth-test report carries neither, and neither is a 3.4 report's own scope, so under
// that generation the bound is four bytes per report looser than it needs to be.
const hbReqMinLen = 9 + 4 + 4 + 2

func decodeHbReq(d *wire.Decoder, tail bool) (HbReq, error) {
	var req HbReq
	// The default is what the C sets before it reads (tmsg.c:489): a report that stops before the field did
	// not report a password version, which is not the same as version zero.
	req.PassVer = -1
	if tail {
		d.Start()
	}
	req.Key = decodeHbConnKey(d)
	if k := int8(req.Key.Conn); k < 0 || k >= connTypeMax {
		return req, fmt.Errorf("%w: unknown conn type %d", ErrBadHbReq, req.Key.Conn)
	}
	if connReportsApp(req.Key.Conn, tail) {
		req.App = decodeHbApp(d)
		if d.I32() != 0 {
			q, err := decodeHbQueryReq(d, tail)
			if err != nil {
				return req, err
			}
			req.Query = q
		}
	}
	n := int(d.I32())
	if n < 0 || n > d.Remaining()/hbKVMinLen {
		return req, fmt.Errorf("%w: %d info entries in %d bytes", ErrBadHbReq, n, d.Remaining())
	}
	if n > 0 {
		req.Info = make([]HbKV, 0, n)
	}
	for i := 0; i < n; i++ {
		kv, err := decodeHbKV(d, ErrBadHbReq)
		if err != nil {
			return req, fmt.Errorf("proto: heartbeat info %d: %w", i, err)
		}
		req.Info = append(req.Info, kv)
	}
	// The groups behind the kvs are optional in the order the 3.4 reader tests for them (tmsg.c:527-548), so
	// a report that stops early decodes with the fields it managed to carry.
	if !d.IsEnd() {
		req.UserIP = d.U32()
		req.UserApp = d.CStr()
	}
	if tail && !d.IsEnd() {
		req.DualIP = decodeHbIPRange(d)
		req.ServerVer = d.CStr()
		req.ConnInfo = d.CStr()
	}
	if tail && !d.IsEnd() {
		req.User = d.CStr()
		req.Token = d.CStr()
	}
	if tail && !d.IsEnd() {
		req.PassVer = d.I32()
	}
	if tail {
		d.End()
	}
	if err := d.Err(); err != nil {
		return req, fmt.Errorf("proto: heartbeat request: %w", err)
	}
	return req, nil
}

func decodeHbConnKey(d *wire.Decoder) HbConnKey {
	return HbConnKey{TscRid: d.I64(), Conn: ConnType(d.I8())}
}

func decodeHbApp(d *wire.Decoder) HbApp {
	a := HbApp{ID: d.I64(), PID: d.I32(), Name: d.CStr(), StartTime: d.I64()}
	s := &a.Summary
	s.Inserts = d.U64()
	s.InsertRows = d.U64()
	s.InsertElapsed = d.I64()
	s.InsertBytes = d.I64()
	s.FetchBytes = d.U64()
	s.QueryElapsed = d.U64()
	s.SlowQueries = d.U64()
	s.TotalReqs = d.U64()
	s.CurrentReqs = d.U64()
	return a
}

func decodeHbQueryReq(d *wire.Decoder, tail bool) (*HbQueryReq, error) {
	q := &HbQueryReq{ConnID: d.U32()}
	n := int(d.I32())
	// Each description is a dozen fields, so a count the bytes cannot hold is refused here rather than
	// turned into a long loop over nothing.
	if n < 0 || n > d.Remaining()/hbDescMinLen {
		return q, fmt.Errorf("%w: %d query descriptions in %d bytes", ErrBadHbReq, n, d.Remaining())
	}
	if n > 0 {
		q.Descs = make([]HbQueryDesc, 0, n)
	}
	for i := 0; i < n; i++ {
		var desc HbQueryDesc
		desc.SQL = d.CStr()
		desc.QueryID = d.U64()
		desc.Useconds = d.I64()
		desc.StartTime = d.I64()
		desc.ReqRid = d.I64()
		desc.Stable = d.Bool()
		desc.SubQuery = d.Bool()
		desc.FQDN = d.CStr()
		planNum := int(d.I32())
		subNum := int(d.I32())
		// The C requires subPlanNum to equal the number of sub-descriptions it reads (tmsg.c:590), and a
		// message that splits them is refused rather than trusted.
		if planNum != subNum {
			return q, fmt.Errorf("%w: query %d claims %d sub-plans and %d descriptions", ErrBadHbReq, i, planNum, subNum)
		}
		if subNum < 0 || subNum > d.Remaining()/hbSubMinLen {
			return q, fmt.Errorf("%w: %d sub-tasks in %d bytes", ErrBadHbReq, subNum, d.Remaining())
		}
		if subNum > 0 {
			desc.SubPlans = make([]HbSubDesc, 0, subNum)
		}
		for j := 0; j < subNum; j++ {
			var sub HbSubDesc
			sub.TID = d.I64()
			sub.Status = d.CStr()
			if tail {
				sub.StartTs = d.I64()
			}
			desc.SubPlans = append(desc.SubPlans, sub)
		}
		if tail {
			desc.ExecPhase = d.I32()
			desc.PhaseStart = d.I64()
		}
		q.Descs = append(q.Descs, desc)
	}
	return q, nil
}

// hbDescMinLen is the shortest description this decoder will accept: the two NUL-terminated strings at
// their emptiest (a length and the terminator, tEncodeCStr), the four counters, the two flags and the two
// sub-task counts. Understating it would refuse a valid message, so the strings are counted at their floor
// rather than at any realistic length. hbSubMinLen is a sub-task's id and its status string; the start time
// only a 3.4 report adds is deliberately left out, so the floor holds whichever generation is being read.
const (
	hbDescMinLen = 2 + 8 + 8 + 8 + 8 + 1 + 1 + 2 + 4 + 4
	hbSubMinLen  = 8 + 2
)

// hbKVMinLen is a key, a length and one byte of payload.
const hbKVMinLen = 4 + 4 + 1

// decodeHbKV reads one SKv (tmsg.h:7050). bad names the sentinel this decoder should report with, which
// differs between the request reader and the response reader because the same struct travels both ways.
func decodeHbKV(d *wire.Decoder, bad error) (HbKV, error) {
	kv := HbKV{Key: d.I32()}
	n := int(d.I32())
	// tDecodeSKv rejects a negative length outright (tmsg.h:7053), and the count is redundant with the
	// varint beside it, so a disagreement between the two is corruption.
	if n < 0 {
		return kv, fmt.Errorf("%w: info %d has length %d", bad, kv.Key, n)
	}
	if int(d.U32v()) != n {
		return kv, fmt.Errorf("%w: info %d claims %d bytes", bad, kv.Key, n)
	}
	kv.Value = d.Raw(n)
	return kv, nil
}

func decodeHbIPRange(d *wire.Decoder) HbIPRange {
	var r HbIPRange
	if d.I8() == 1 {
		r.V6 = true
	}
	r.Neg = d.I8() != 0
	if r.V6 {
		r.Addr[0] = d.U64()
		r.Addr[1] = d.U64()
		r.Mask = d.U32()
		return r
	}
	r.IP = d.U32()
	r.Mask = d.U32()
	return r
}

// DecodeHbBatchRsp reads the body of a TDMT_MND_HEARTBEAT answer (tmsg.c:858). One decoder covers both
// generations: whatever a 3.3.6.0 reply leaves out is absent rather than wrong, and the fields behind the
// connection answers are tested for instead of assumed.
func DecodeHbBatchRsp(body []byte) (*HbBatchRsp, error) {
	d := wire.NewDecoder(body)
	d.Start()
	rsp := &HbBatchRsp{ReqID: d.I64(), RspID: d.I64(), SvrTimestamp: d.I32()}
	n := int(d.I32())
	if n < 0 || n > d.Remaining()/hbRspMinLen {
		return nil, fmt.Errorf("%w: %d connection answers in %d bytes", ErrBadHbRsp, n, d.Remaining())
	}
	if n > 0 {
		rsp.Rsps = make([]HbRsp, 0, n)
	}
	for i := 0; i < n; i++ {
		r, err := decodeHbRsp(d)
		if err != nil {
			return nil, fmt.Errorf("proto: heartbeat response: connection %d: %w", i, err)
		}
		rsp.Rsps = append(rsp.Rsps, r)
	}
	if !d.IsEnd() {
		rsp.HasMonitor = true
		rsp.Monitor = decodeMonitorParas(d)
	}
	if !d.IsEnd() {
		rsp.EnableAuditDelete = d.I8()
		rsp.EnableStrongPass = d.I8()
	}
	if !d.IsEnd() {
		rsp.EnableAuditSelect = d.I8()
		rsp.EnableAuditInsert = d.I8()
		rsp.AuditLevel = d.I8()
	}
	if !d.IsEnd() {
		rsp.Flags = d.U32v()
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: heartbeat response: %w", err)
	}
	return rsp, nil
}

// hbRspMinLen is the shortest connection answer: a key, a status, a query count and a kv count.
const hbRspMinLen = 9 + 4 + 4 + 4

func decodeHbRsp(d *wire.Decoder) (HbRsp, error) {
	var rsp HbRsp
	rsp.Key = decodeHbConnKey(d)
	rsp.Status = d.I32()
	if d.I32() != 0 {
		q := &HbQueryRsp{
			ConnID:       d.U32(),
			KillRid:      d.U64(),
			TotalDnodes:  d.I32(),
			OnlineDnodes: d.I32(),
			Kill:         KillKind(d.I8()),
		}
		// The endpoint set is the reason a driver reads a heartbeat at all: it is the mnode's own view of
		// where the cluster is, and it arrives unprompted.
		es, err := transport.DecodeSEpSet(d)
		if err != nil {
			return rsp, fmt.Errorf("proto: heartbeat response: endpoints: %w", err)
		}
		q.EpSet = es
		n := int(d.I32())
		if n < 0 || n > d.Remaining()/hbQnodeMinLen {
			return rsp, fmt.Errorf("%w: %d query nodes in %d bytes", ErrBadHbRsp, n, d.Remaining())
		}
		if n > 0 {
			q.Qnodes = make([]HbQnodeLoad, 0, n)
		}
		for i := 0; i < n; i++ {
			var node HbQnodeLoad
			node.NodeID = d.I32()
			es, err := transport.DecodeSEpSet(d)
			if err != nil {
				return rsp, fmt.Errorf("proto: heartbeat response: query node %d: %w", i, err)
			}
			node.EpSet = es
			node.Load = d.U64()
			q.Qnodes = append(q.Qnodes, node)
		}
		rsp.Query = q
	}
	m := int(d.I32())
	if m < 0 || m > d.Remaining()/hbKVMinLen {
		return rsp, fmt.Errorf("%w: %d info entries in %d bytes", ErrBadHbRsp, m, d.Remaining())
	}
	if m > 0 {
		rsp.Info = make([]HbKV, 0, m)
	}
	for i := 0; i < m; i++ {
		kv, err := decodeHbKV(d, ErrBadHbRsp)
		if err != nil {
			return rsp, fmt.Errorf("proto: heartbeat response: info %d: %w", i, err)
		}
		rsp.Info = append(rsp.Info, kv)
	}
	if err := d.Err(); err != nil {
		return rsp, fmt.Errorf("proto: heartbeat response: %w", err)
	}
	return rsp, nil
}

func decodeMonitorParas(d *wire.Decoder) HbMonitorParas {
	return HbMonitorParas{
		Enable:            d.Bool(),
		Interval:          d.I32(),
		SlowLogScope:      d.I32(),
		SlowLogMaxLen:     d.I32(),
		SlowLogThresh:     d.I32(),
		SlowLogThreshTest: d.I32(),
		SlowLogExceptDB:   d.CStr(),
	}
}

// hbQnodeMinLen is a query node entry: its id, an endpoint set -- all TSDB_MAX_REPLICA slots travel whether
// filled or not, so the size is fixed -- and the load.
const hbQnodeMinLen = 4 + transport.EpSetLen + 8

// EncodeHbBatchRsp writes the body of a TDMT_MND_HEARTBEAT answer, the counterpart of DecodeHbBatchRsp, for
// the fake server and for replaying a captured reply. tail says whether to write the fields only a 3.4
// mnode appends.
func EncodeHbBatchRsp(rsp *HbBatchRsp, tail bool) ([]byte, error) {
	e := wire.NewEncoder()
	e.Start()
	e.I64(rsp.ReqID)
	e.I64(rsp.RspID)
	e.I32(rsp.SvrTimestamp)
	e.I32(int32(len(rsp.Rsps)))
	for i := range rsp.Rsps {
		if err := rsp.Rsps[i].encode(e); err != nil {
			return nil, fmt.Errorf("proto: heartbeat response: connection %d: %w", i, err)
		}
	}
	// A real mnode always writes the monitoring block (tmsg.c:839); skipping it is how a fake server
	// reproduces the short reply HasMonitor exists to record. The flags have no place to sit without it, so
	// they stop with it -- which is also what the reader does with them (tmsg.c:905-928).
	if rsp.HasMonitor {
		rsp.Monitor.encode(e)
		e.I8(rsp.EnableAuditDelete)
		e.I8(rsp.EnableStrongPass)
		if tail {
			e.I8(rsp.EnableAuditSelect)
			e.I8(rsp.EnableAuditInsert)
			e.I8(rsp.AuditLevel)
			e.U32v(rsp.Flags)
		}
	}
	e.End()
	return e.Bytes(), nil
}

func (m HbMonitorParas) encode(e *wire.Encoder) {
	e.Bool(m.Enable)
	e.I32(m.Interval)
	e.I32(m.SlowLogScope)
	e.I32(m.SlowLogMaxLen)
	e.I32(m.SlowLogThresh)
	e.I32(m.SlowLogThreshTest)
	e.CStr(m.SlowLogExceptDB)
}

func (r *HbRsp) encode(e *wire.Encoder) error {
	r.Key.encode(e)
	e.I32(r.Status)
	if r.Query == nil {
		e.I32(0)
	} else {
		e.I32(1)
		q := r.Query
		e.U32(q.ConnID)
		e.U64(q.KillRid)
		e.I32(q.TotalDnodes)
		e.I32(q.OnlineDnodes)
		e.I8(int8(q.Kill))
		if int8(q.Kill) < 0 || q.Kill > KillConnAuth {
			return fmt.Errorf("%w: unknown kill instruction %d", ErrBadHbRsp, q.Kill)
		}
		transport.EncodeSEpSet(e, q.EpSet)
		e.I32(int32(len(q.Qnodes)))
		for i := range q.Qnodes {
			e.I32(q.Qnodes[i].NodeID)
			transport.EncodeSEpSet(e, q.Qnodes[i].EpSet)
			e.U64(q.Qnodes[i].Load)
		}
	}
	e.I32(int32(len(r.Info)))
	for i := range r.Info {
		r.Info[i].encode(e)
	}
	return nil
}
