// Which vnode holds a table is a question only the mnode can answer, and USE DB is the message that
// answers it: the reply carries the database's vgroups, each with the hash range it owns and the
// dnodes that serve it. Everything else on the native write path -- picking a vnode, sending the
// submit, noticing that a split moved a table -- starts here.
//
// Two message types reach the same handler and produce this reply: TDMT_MND_USE_DB (0x0137) and
// TDMT_MND_GET_DB_INFO (0x0033), which mndSetMsgHandle points at mndProcessUseDbReq as well
// (mndDb.c:97, :104). The write path uses the second one: the inserter sets only the database name on
// a SUseDbReq, sends it to the current mnode endpoints, and reads the answer as a SUseDbRsp
// (dataInserter.c:774-797).
//
// 3.4 appended two fields where 3.3.6.0's encoder stops (tmsg.c:11044-11045 against the tag's
// tmsg.c:5127-5128), and 3.4's decoder reads them only behind !tDecodeIsEnd (tmsg.c:11154-11159).
// The difference is a tail and nothing else, so one decoder serves both releases.

package proto

import (
	"errors"
	"fmt"

	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wire"
)

const (
	// InvalidVGVersion is CTG_DEFAULT_INVALID_VERSION (catalogInt.h:60): what a client that has never
	// seen the database sends, which is also what forces the mnode to answer with the full vgroup
	// list rather than an empty one.
	InvalidVGVersion int32 = -1

	// dbFNameMaxLen is TSDB_DB_FNAME_LEN - 1 (tdef.h:316: the 11-character account id at :284, the dot
	// at :274, and the 65-character database name at :315). The db field of the request and the reply is
	// that fixed array, and tDecodeCStrTo refuses anything longer (tencode.h:508-528), so a name beyond
	// it cannot have come from taosd.
	dbFNameMaxLen = 76

	// vgroupMinLen is the smallest a SVgroupInfo can occupy on the wire: vgId, hashBegin, hashEnd, an
	// endpoint set -- all MaxReplicas slots are written whether filled or not -- and numOfTable.
	vgroupMinLen = 4 + 4 + 4 + transport.EpSetLen + 4
)

// ErrBadUseDbRsp reports a USE DB reply that cannot be read.
var ErrBadUseDbRsp = errors.New("proto: use db response is malformed")

// ErrBadUseDbReq reports a USE DB request that cannot be read. The fake server answers one with the
// same code the mnode's own failure path uses, so the two directions get separate sentinels.
var ErrBadUseDbReq = errors.New("proto: use db request is malformed")

// UseDbReq is SUseDbReq (tmsg.h:3197-3203), the body of TDMT_MND_USE_DB.
type UseDbReq struct {
	// DBFName is the qualified database name, "acctId.db" rather than the bare name the user typed:
	// translateUseDatabase builds it with tNameSetDbName and tNameExtractFullName
	// (parTranslater.c:25620-25625), and mndAcquireDb looks the database up by that string
	// (mndDb.c:2533). The account id comes from the CONNECT response (clientMsgHandler.c:339), and
	// ConnectRsp.AcctID carries it.
	DBFName string
	// DBID is the database's uid as the client last knew it, 0 for a database it has not seen. The
	// mnode compares it against the real uid to decide whether the caller's cache is current
	// (mndDb.c:2490).
	DBID int64
	// VGVersion is the vgroup version the client holds; InvalidVGVersion asks for everything.
	VGVersion int32
	// NumOfTable and StateTs are the other two cache stamps the mnode checks (mndDb.c:2490-2491).
	// NumOfTable is a count in units of TSDB_TABLE_NUM_UNIT (tmsg.h:734), which is how the mnode
	// derives it too (mndDb.c:2419), so the comparison only has to agree with that quantization. A
	// client that knows nothing sends zeros -- the inserter sets only the name on the request it
	// allocates (dataInserter.c:774-777).
	NumOfTable int32
	StateTs    int64
}

// Encode returns the message body. There is no SMsgHead in front of it: the transport writes that
// head, and tSerializeSUseDbReq produces only the tencode scope. Both generations write the same five
// fields in the same order (tmsg.c:8344, tag tmsg.c:4499), so one encoder serves either server.
func (r *UseDbReq) Encode() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(r.DBFName)
	e.I64(r.DBID)
	e.I32(r.VGVersion)
	e.I32(r.NumOfTable)
	e.I64(r.StateTs)
	e.End()
	return e.Bytes()
}

// DecodeUseDbReq reads the body of a TDMT_MND_USE_DB or TDMT_MND_GET_DB_INFO request
// (tDeserializeSUseDbReq, tmsg.c:8369): the five fields tSerializeSUseDbReq wrote, in that order, with no
// optional tail in either generation (tag tmsg.c:4499 writes the same five). A server needs the three
// cache stamps back in order to answer an unchanged database with no vgroup list (mndDb.c:2490-2493).
func DecodeUseDbReq(body []byte) (*UseDbReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	req := &UseDbReq{
		DBFName:    d.CStr(),
		DBID:       d.I64(),
		VGVersion:  d.I32(),
		NumOfTable: d.I32(),
		StateTs:    d.I64(),
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadUseDbReq, err)
	}
	if len(req.DBFName) > dbFNameMaxLen {
		return nil, fmt.Errorf("%w: database name is %d characters, the server stores %d",
			ErrBadUseDbReq, len(req.DBFName), dbFNameMaxLen)
	}
	return req, nil
}

// VgroupInfo is SVgroupInfo (tmsg.h:4572-4581), one vgroup of a database.
type VgroupInfo struct {
	VGID int32
	// HashBegin and HashEnd are the inclusive range of table-hash values this vgroup owns. The
	// vgroups of a database tile the whole 32-bit space (mndVgroup.c:1173-1177 divides it into equal
	// intervals), and the client finds a table's vgroup by searching for the range that contains it.
	HashBegin uint32
	HashEnd   uint32
	// EpSet is the vgroup's dnodes, with the leader marked in InUse (mndDb.c:2460-2461). It is the
	// address to write to.
	EpSet transport.EpSet
	// NumOfTable is the vgroup's table count in units of TSDB_TABLE_NUM_UNIT (tmsg.h:734), which the
	// mnode divides before sending (mndDb.c:2445) and no routing decision depends on. In C the field
	// shares storage with a stream task id (tmsg.h:4578), which is why a reply from a stream context
	// can hold a number that is not a table count.
	NumOfTable int32
}

// UseDbRsp is SUseDbRsp (tmsg.h:3208-3227) as tDeserializeSUseDbRspImp reads it (tmsg.c:11124).
type UseDbRsp struct {
	// DBFName is the qualified name, echoed from the database object rather than from the request
	// when the database exists (mndDb.c:2495).
	DBFName string
	// DBID is the database's uid; C calls the field uid.
	DBID int64
	// VGVersion is the version of the layout being handed back, which the next request sends so an
	// unchanged database costs the mnode no work (mndDb.c:2490).
	VGVersion int32
	// HashPrefix and HashSuffix are the database's hashing adjustments, already widened to count from
	// the qualified name rather than the table name: mndCreateDb adds strlen(fullDbName)+1 to
	// hashPrefix (mndDb.c:1131-1139). Use them with the name TbHashVal is given, verbatim.
	HashPrefix int16
	HashSuffix int16
	// HashMethod is the database's configured hash function. It selects nothing in code that exists
	// today: ctgGetHashFunction returns MurmurHash3_32 for every value (ctgUtil.c:1286-1293).
	HashMethod int8
	// Vgroups is empty when the mnode decided the caller's cache is still current (mndDb.c:2490-2493)
	// or when the request named a database it could not find. It is sorted by HashBegin, the way the
	// catalog and the inserter both sort before searching (ctgMakeVgArray at ctgUtil.c:1341 with
	// ctgVgInfoComp at :1358; dataInserter.c:829).
	Vgroups []VgroupInfo
	// ErrCode is the reason the database could not be used, carried inside a successful RPC: the mnode
	// answers a USE of a missing database with the RPC's own code and no vgroups (mndDb.c:2533-2541).
	ErrCode int32
	// StateTs is the database's state timestamp, the fourth cache stamp.
	StateTs int64
	// Flags and Precision exist only in a 3.4 reply (tmsg.c:11044-11045). HasTail says whether this
	// one carried them, because a zero Precision from a 3.3.6.0 reply means "not reported" while the
	// same zero from a 3.4 reply means milliseconds.
	//
	// Flags is the union at tmsg.h:3216-3221, of which bit 0 is isMount -- a database mounted from
	// another cluster. Routing a table of such a database away with the name as stored hashes the mount
	// prefix in, which is why the catalog trims it first (ctgUtil.c:1414).
	Flags     uint8
	Precision int8
	HasTail   bool
}

// DecodeUseDbRsp reads the body of a USE DB answer. Like the metadata reply, it is a tencode scope
// with no SMsgHead in front of it (tmsg.c:11163-11171).
func DecodeUseDbRsp(body []byte) (*UseDbRsp, error) {
	d := wire.NewDecoder(body)
	d.Start()
	rsp, err := decodeUseDbRsp(d)
	if err != nil {
		return nil, err
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadUseDbRsp, err)
	}
	return rsp, nil
}

func decodeUseDbRsp(d *wire.Decoder) (*UseDbRsp, error) {
	rsp := &UseDbRsp{}
	rsp.DBFName = d.CStr()
	rsp.DBID = d.I64()
	rsp.VGVersion = d.I32()
	vgNum := d.I32()
	rsp.HashPrefix = d.I16()
	rsp.HashSuffix = d.I16()
	rsp.HashMethod = d.I8()
	if d.Err() != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadUseDbRsp, d.Err())
	}
	if len(rsp.DBFName) > dbFNameMaxLen {
		return nil, fmt.Errorf("%w: database name is %d characters, the server stores %d",
			ErrBadUseDbRsp, len(rsp.DBFName), dbFNameMaxLen)
	}

	// The count needs no separate bound: every vgroup costs at least vgroupMinLen, so the bytes left
	// in the scope say how many could possibly be there. The C allocates vgNum entries before it
	// reads any of them (tmsg.c:11133-11134), which is the step this check replaces.
	if vgNum < 0 || int(vgNum) > d.Remaining()/vgroupMinLen {
		return nil, fmt.Errorf("%w: %d vgroups in %d bytes", ErrBadUseDbRsp, vgNum, d.Remaining())
	}
	if vgNum > 0 {
		rsp.Vgroups = make([]VgroupInfo, 0, vgNum)
	}
	for i := int32(0); i < vgNum; i++ {
		vg := VgroupInfo{VGID: d.I32(), HashBegin: d.U32(), HashEnd: d.U32()}
		es, err := transport.DecodeSEpSet(d)
		if err != nil {
			return nil, fmt.Errorf("proto: vgroup %d endpoints: %w", i, err)
		}
		vg.EpSet = es
		vg.NumOfTable = d.I32()
		if d.Err() != nil {
			return nil, fmt.Errorf("proto: vgroup %d: %w", i, d.Err())
		}
		rsp.Vgroups = append(rsp.Vgroups, vg)
	}

	rsp.ErrCode = d.I32()
	rsp.StateTs = d.I64()
	if !d.IsEnd() {
		rsp.HasTail = true
		rsp.Flags = d.U8()
		if !d.IsEnd() {
			rsp.Precision = d.I8()
		}
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadUseDbRsp, err)
	}

	sortVgroupsByHash(rsp.Vgroups)
	return rsp, nil
}

// EncodeUseDbRsp writes a reply in the form tSerializeSUseDbRspImp produces (tmsg.c:11024). The tail
// follows HasTail, so a fake server can answer as either release.
func EncodeUseDbRsp(rsp *UseDbRsp) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(rsp.DBFName)
	e.I64(rsp.DBID)
	e.I32(rsp.VGVersion)
	e.I32(int32(len(rsp.Vgroups)))
	e.I16(rsp.HashPrefix)
	e.I16(rsp.HashSuffix)
	e.I8(rsp.HashMethod)
	for _, vg := range rsp.Vgroups {
		e.I32(vg.VGID)
		e.U32(vg.HashBegin)
		e.U32(vg.HashEnd)
		transport.EncodeSEpSet(e, vg.EpSet)
		e.I32(vg.NumOfTable)
	}
	e.I32(rsp.ErrCode)
	e.I64(rsp.StateTs)
	if rsp.HasTail {
		e.U8(rsp.Flags)
		e.I8(rsp.Precision)
	}
	e.End()
	return e.Bytes()
}
