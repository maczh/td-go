// Creating a table natively comes in two shapes: the standalone TDMT_VND_CREATE_TABLE batch, and the
// same SVCreateTbReq embedded in a submit so one round trip creates a child table and fills it. This
// file ports tEncodeSVCreateTbReq (source/common/src/msg/tmsg.c:21642) for child and normal tables.
//
// 3.4 appended fields where 3.3.6.0's encoder stops (tag tmsg.c:11039-11044). For a child table only
// two are reached: the batch-meta transaction id and its status (tmsg.c:21705-21708), both zero
// outside a transaction. They go on the wire anyway because a 3.3.6.0 decoder cannot be harmed by
// them -- tDecodeSVCreateTbReq closes with tEndDecode (tag tmsg.c:11046), which jumps to the end of the
// scope whatever is left, and 3.4's own decoder gates the tail on !tDecodeIsEnd (tmsg.c:21892) so a
// request without it still reads. Same one-directional superset as the CONNECT payload.

package proto

import (
	"errors"
	"fmt"
	"strings"

	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

// createCommentUnset is SVCreateTbReq.commentLen as both auto-create builders leave it: -1, not 0
// (parInsertUtil.c:206, dataInserter.c:863). The encoder writes the number and skips the string
// because the test is commentLen > 0 (tmsg.c:21654-21656), so 0 would say "an empty comment" and
// leave the decoder's pointer uninitialised rather than saying "no comment".
const createCommentUnset = -1

// reqFromApp is TD_REQ_FROM_APP (tmsg.h:8082), the source byte SVCreateTbBatchReq ends with. A
// request from a driver is not the mnode's own, which is the only thing the value distinguishes.
const reqFromApp = 0x0

// submitAutoCreate is SUBMIT_REQ_AUTO_CREATE_TABLE (tmsg.h:8083), the flag bit telling the vnode an
// SVCreateTbReq precedes the rows. The version byte that rides in the same field does not affect it:
// the C encoder tests the unmixed flags (tmsg.c:24105) while the version is only OR'd into the value
// being written (tmsg.c:24097).
const submitAutoCreate = 0x1

// createRspIndexLen is sizeof(int32_t): SVCreateTbRsp.index, the field that follows an embedded
// metadata reply inside the response's own scope (tmsg.c:22110). Reserving it is what lets the optional
// tail of the metadata decoder stop where the metadata stops.
const createRspIndexLen = 4

// createRspMinLen is the smallest SVCreateTbRsp that can exist: its own int32 scope, the int32 code and
// the int32 metadata flag (tmsg.c:22104-22106), which is 12 bytes; a 3.4 one adds index and so is 16, as
// goldCreateRspNoMeta336 and goldCreateRspNoMeta in the tests show. DecodeCreateTbBatchRsp divides the
// message by it to see how many responses could possibly fit, so the smaller of the two shapes is the bound
// that is always safe.
const createRspMinLen = 12

var (
	// ErrNoTags reports an auto-create request with no tag blob. A child table always has its
	// stable's tags encoded, so an empty blob means the caller has not built one yet.
	ErrNoTags = errors.New("proto: child table create is missing its tag values")
	// ErrBadCreateTb reports a create request missing a field the server needs to place the table.
	ErrBadCreateTb = errors.New("proto: child table create is incomplete")
	// ErrBadNormalTable reports a locally invalid normal-table definition.
	ErrBadNormalTable = errors.New("proto: normal table create is invalid")
	// ErrBadCreateRsp reports a create-table response that cannot be read.
	ErrBadCreateRsp = errors.New("proto: create table response is malformed")
)

// CreateNormalTableReq is the normal-table arm of SVCreateTbReq. It deliberately
// exposes only the fields needed by an application-created, non-virtual table.
type CreateNormalTableReq struct {
	Name        string
	Columns     []Field
	IfNotExists bool
	TTL         int32
}

// Encode returns one-item TDMT_VND_CREATE_TABLE batch for a normal table.
func (r CreateNormalTableReq) Encode() ([]byte, error) {
	if r.Name == "" || len(r.Name) > 270 || strings.ContainsRune(r.Name, 0) || r.TTL < 0 || len(r.Columns) < 2 || len(r.Columns) > 4096 || r.Columns[0].Type != types.Timestamp {
		return nil, fmt.Errorf("%w: invalid definition", ErrBadNormalTable)
	}
	seen := make(map[string]bool, len(r.Columns))
	cols := make([]Schema, len(r.Columns))
	for i, f := range r.Columns {
		key := strings.ToLower(f.Name)
		if key == "" || len(f.Name) > 64 || strings.ContainsRune(f.Name, 0) || seen[key] || !f.Type.Valid() || f.Type == types.Null || f.Bytes <= 0 {
			return nil, fmt.Errorf("%w: invalid field %q", ErrBadNormalTable, f.Name)
		}
		if w := f.Type.Size(); w > 0 && int32(w) != f.Bytes {
			return nil, fmt.Errorf("%w: invalid width for %s", ErrBadNormalTable, f.Name)
		}
		seen[key] = true
		// TDengine reserves column id zero; user columns start at one.
		cols[i] = Schema{Type: f.Type, Bytes: f.Bytes, CID: int16(i + 1), Name: f.Name}
	}
	e := wire.NewEncoder()
	e.Start()
	e.I32v(1)
	e.Start()
	flags := int32(0)
	if r.IfNotExists {
		flags = 1
	}
	e.I32v(flags)
	e.CStr(r.Name)
	e.I64(0) // uid assigned by vnode
	e.I64(0) // btime
	e.I32(r.TTL)
	e.U8(normalTableType)
	e.I32(createCommentUnset)
	if err := (&SchemaWrapper{NCols: int32(len(cols)), Version: 1, Cols: cols}).encode(e); err != nil {
		return nil, err
	}
	e.I32(0) // SQL text length
	// The wrapper carries one default (zero algorithm) entry per column. The server
	// selects each column's type-specific codec from this zero value.
	e.I32v(int32(len(cols)))
	e.I32v(0)
	for i := range cols {
		e.I16v(int16(i + 1))
		e.U32(0)
	}
	e.U8(0)   // no extended schema modifiers
	e.I64v(0) // userId
	e.I64(0)  // batch-meta txnId
	e.I8(0)   // batch-meta txnStatus
	e.End()
	e.I8(reqFromApp)
	e.End()
	return e.Bytes(), nil
}

const normalTableType = 3

// CreateTbReq is the child-table arm of SVCreateTbReq (tmsg.h:6509-6547).
type CreateTbReq struct {
	// Name is the child table on its own, without the database prefix: the C client hands this field
	// straight to toName(acctId, currentDb, name) when it routes a create (clientRawBlockWrite.c:715),
	// so the prefix is the connection's business rather than the message's.
	Name string
	// STBName and SUID name the stable. Both are sent: the vnode resolves the uid and falls back to
	// the name when it does not know the uid yet.
	STBName string
	SUID    int64
	// Tags is the STag blob from EncodeTags. TagNum is the number of tag *columns* in the stable,
	// which is what the C client sends -- not the number of entries in the blob, and not the number of
	// tags bound to values (parInsertUtil.c:197 assigns ctb.tagNum from the stable's count, which the
	// caller takes from getNumOfTags, parInsertSql.c:3429).
	Tags   []byte
	TagNum uint8
	// TagNames lists the names of the tags the blob carries, in ascending column id order, which is
	// the order the C client sorts them in before encoding (parInsertStmt.c:267 with tTagNameCompare,
	// which compares the cid stored after each name, tdataformat.c:3239).
	TagNames []string
	// TTL is the table's time-to-live in days. The auto-create path sends the default, zero
	// (parInsertSql.c:3429 and dataInserter.c:1259 pass TSDB_DEFAULT_TABLE_TTL, tdef.h:727).
	TTL int32
}

// check rejects the shapes the server refuses anyway, naming the field that is missing.
func (r *CreateTbReq) check() error {
	switch {
	case r.Name == "":
		return fmt.Errorf("%w: no table name", ErrBadCreateTb)
	case r.STBName == "":
		return fmt.Errorf("%w: no super table name", ErrBadCreateTb)
	case r.SUID == 0:
		return fmt.Errorf("%w: no super table uid", ErrBadCreateTb)
	case len(r.Tags) == 0:
		return fmt.Errorf("%w: super table %q reports %d tags", ErrNoTags, r.STBName, r.TagNum)
	case int(r.TagNum) < len(r.TagNames):
		return fmt.Errorf("%w: %d tag names for %d tag columns", ErrBadCreateTb, len(r.TagNames), r.TagNum)
	}
	return nil
}

// encode writes one SVCreateTbReq scope, child arm (tmsg.c:21642). Flags, uid, btime, comment,
// sql and the extended-schema marker are fixed: the vnode assigns the uid from the name, there is no
// original SQL to echo, and a child table inherits its schema and so has no column options.
func (r *CreateTbReq) encode(e *wire.Encoder) {
	e.Start()
	e.I32v(0) // flags
	e.CStr(r.Name)
	e.I64(0) // uid
	e.I64(0) // btime
	e.I32(r.TTL)
	e.I8(int8(childTableType))
	e.I32(createCommentUnset)
	e.CStr(r.STBName)
	e.U8(r.TagNum)
	e.I64(r.SUID)
	// tEncodeTag is tEncodeBinary(pTag, pTag->len) (tdataformat.c:3429): the blob's own int16 length
	// is inside it, and this varint says the same number again.
	e.Binary(r.Tags)
	e.I32(int32(len(r.TagNames)))
	for _, n := range r.TagNames {
		e.CStr(n)
	}
	e.I32(0) // sqlLen
	// A child table takes neither the column-compression wrapper nor the virtual-table reference
	// wrapper (tmsg.c:21681-21686).
	e.I8(0) // hasExtSchemas
	e.I64(0)
	e.I8(0) // txnId, txnStatus: 3.4 only, and zero outside a batch-meta transaction
	e.End() // tEndEncode, tmsg.c:21774
}

// childTableType is TSDB_CHILD_TABLE (include/common/taosdef.h:38), the value types.Child carries. The
// encoder writes the byte, so it is spelled out here rather than reached through the Go enum.
const childTableType = 2

// CreateTbBatchReq is SVCreateTbBatchReq (tmsg.h:6553-6560), the body of TDMT_VND_CREATE_TABLE.
// td-go sends it for an explicit create; a write that relies on auto-create carries the single
// request inside the submit frame instead.
type CreateTbBatchReq struct {
	Reqs []CreateTbReq
}

// Encode returns the message body. Like every tencode message it begins with its own int32 scope
// length, so the transport only has to put an SMsgHead in front of it.
func (r *CreateTbBatchReq) Encode() ([]byte, error) {
	if len(r.Reqs) == 0 {
		return nil, fmt.Errorf("%w: no tables", ErrBadCreateTb)
	}
	e := wire.NewEncoder()
	e.Start()
	e.I32v(int32(len(r.Reqs)))
	for i := range r.Reqs {
		if err := r.Reqs[i].check(); err != nil {
			return nil, fmt.Errorf("proto: create table %d: %w", i, err)
		}
		r.Reqs[i].encode(e)
	}
	e.I8(reqFromApp)
	e.End()
	return e.Bytes(), nil
}

// DecodeCreateTbBatchReq reads the body of a TDMT_VND_CREATE_TABLE request (tmsg.c:22069), which is
// what a fake server needs in order to apply a create the way a vnode does.
func DecodeCreateTbBatchReq(body []byte) ([]CreateTbReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	n := int(d.I32v())
	if n < 0 || n > d.Remaining() {
		return nil, fmt.Errorf("%w: %d requests in %d bytes", ErrBadCreateTb, n, d.Remaining())
	}
	reqs := make([]CreateTbReq, 0, n)
	for i := 0; i < n; i++ {
		req, err := decodeCreateTbReq(d)
		if err != nil {
			return nil, fmt.Errorf("proto: create table %d: %w", i, err)
		}
		reqs = append(reqs, *req)
	}
	// source is the last field and 3.3.6.0 wrote it too (tmsg.c:22084), so it is skipped rather than
	// required: a driver that stops at the requests should still decode.
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadCreateTb, err)
	}
	return reqs, nil
}

// decodeCreateTbReq is tDecodeSVCreateTbReq (tmsg.c:21778) for the child-table arm, the only one a
// write path carries. A stable or normal table create arrives through DDL, whose schema fields this
// decoder would have to build a tableMeta from, so it says so instead of returning a half-read
// request.
//
// Tags are kept as the blob rather than decoded into values: a caller that needs to know which tag
// holds what is a query path, and tTagValidate is where the server stops too.
func decodeCreateTbReq(d *wire.Decoder) (*CreateTbReq, error) {
	req := &CreateTbReq{}
	d.Start()
	d.I32v() // flags: only the use-suid bit, which no client sets on this path
	req.Name = d.CStr()
	d.I64() // uid: the vnode assigns it from the name, so a request carries zero
	d.I64() // btime, the retention start, which a child table inherits
	req.TTL = d.I32()
	if typ := d.U8(); typ != childTableType {
		return nil, fmt.Errorf("%w: table type %d", ErrBadCreateTb, typ)
	}
	// commentLen is -1 for a request built by a driver (createCommentUnset); a positive one carries a
	// string that td-go has nowhere to put, so it is consumed and dropped.
	if n := d.I32(); n > 0 {
		d.CStr()
	}
	req.STBName = d.CStr()
	req.TagNum = d.U8()
	req.SUID = d.I64()
	req.Tags = d.Binary()
	if n := int(d.I32()); n > 0 {
		// The C requires each name's payload to end inside its own NUL (tmsg.c:21830), which is what
		// tEncodeCStr writes, so a name without one is a malformed message rather than an empty tag.
		//
		// The count is not used as a capacity. C sizes its array from it before reading a single name
		// (taosArrayInit(len, TSDB_COL_NAME_LEN), tmsg.c:21822), so a large count over a short message is
		// an allocation there; here the loop just runs out of bytes, and append grows by what it read.
		var names []string
		for i := 0; i < n; i++ {
			b := d.Binary()
			if len(b) == 0 || b[len(b)-1] != 0 {
				return nil, fmt.Errorf("%w: tag name %d is not NUL terminated", ErrBadCreateTb, i)
			}
			names = append(names, string(b[:len(b)-1]))
		}
		req.TagNames = names
	}
	// The tail is optional because a 3.3.6.0 request stops before it (tmsg.c:21849), and each field
	// inside it is gated the same way the C gates it.
	if !d.IsEnd() {
		if n := d.I32(); n > 0 {
			d.Binary() // the original SQL, which a driver-written request does not carry
		}
		if !d.IsEnd() && d.Bool() {
			return nil, fmt.Errorf("%w: a child table has no extended schemas", ErrBadCreateTb)
		}
		if !d.IsEnd() {
			d.I64() // txnId
			d.I8()  // txnStatus
		}
	}
	// The transaction tail is the last thing a child-table request writes, so anything past it means the
	// scope length and the contents disagree. The C's tEndDecode skips leftovers instead; being strict
	// here is what lets a decoded request re-encode to the bytes it arrived as.
	if !d.IsEnd() {
		return nil, fmt.Errorf("%w: %d bytes past the request", ErrBadCreateTb, d.Remaining())
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, err
	}
	switch {
	case req.Name == "":
		return nil, fmt.Errorf("%w: no table name", ErrBadCreateTb)
	case req.STBName == "":
		return nil, fmt.Errorf("%w: no super table name", ErrBadCreateTb)
	case len(req.Tags) == 0:
		return nil, fmt.Errorf("%w: no tag values", ErrNoTags)
	}
	return req, nil
}

// CreateTableRsp is one SVCreateTbRsp (tmsg.h:6566-6570): the outcome for one table, with the
// metadata of the table that now exists when the answer is a success that created something.
type CreateTableRsp struct {
	// Code is TSDB_CODE_SUCCESS when the table exists, whether this request created it or a
	// concurrent one did.
	Code int32
	// Index is the position of the request this answer belongs to, and only a 3.4-or-later server can
	// report it: the field is not on the wire before that, and a create that reaches a vnode as its own
	// batch leaves it zero anyway (vnodeSvr.c memsets the entry before filling it, :1966). Only the
	// submit path assigns it, as its loop runs (vnodeSvr.c:3490 and :3566). Nothing in the C client reads
	// it -- the answers are walked in the order they arrived (clientImpl.c:2038-2040) -- so td-go matches
	// them to requests by position too.
	Index int32
	// Meta is nil unless the server sent the table's schema along, which an auto-create write needs
	// in order to learn the uid and schema version it did not have.
	Meta *TableMeta
}

// decodeCreateTbRsp reads one SVCreateTbRsp scope from a decoder positioned at its length prefix
// (tmsg.c:22116). Both callers -- the batch response and the submit response -- hand it a scope.
//
// tail says the reply came from a 3.4-or-later server, which is the generation that writes index after
// the metadata (tmsg.c:22110 versus ver-3.3.6.0's tmsg.c:11195, where the response stops at the metadata).
// It is not something the bytes can show: the metadata is embedded with no scope of its own, so the only
// way to know where it ends is to know which fields the sender wrote. Guessing instead cuts four bytes off
// the end of a 3.3.6.0 metadata -- past its virtualStb and numOfColRefs -- and the reply then fails to
// decode for a reason that has nothing to do with what went wrong.
func decodeCreateTbRsp(d *wire.Decoder, tail bool) (CreateTableRsp, error) {
	rsp := CreateTableRsp{}
	d.Start()
	rsp.Code = d.I32()
	if d.I32() != 0 {
		reserved := 0
		if tail {
			reserved = createRspIndexLen
		}
		body := d.Raw(d.Remaining() - reserved)
		if err := d.Err(); err != nil {
			return rsp, fmt.Errorf("%w: table metadata truncated: %w", ErrBadCreateRsp, err)
		}
		meta, err := decodeTableMetaInline(body)
		if err != nil {
			return rsp, fmt.Errorf("proto: create table metadata: %w", err)
		}
		rsp.Meta = meta
	}
	if tail {
		rsp.Index = d.I32()
	}
	d.End()
	if err := d.Err(); err != nil {
		return rsp, fmt.Errorf("%w: %w", ErrBadCreateRsp, err)
	}
	return rsp, nil
}

// DecodeCreateTbBatchRsp reads the body of a TDMT_VND_CREATE_TABLE answer (tmsg.c:20656). tail says which
// generation sent it; see decodeCreateTbRsp.
func DecodeCreateTbBatchRsp(body []byte, tail bool) ([]CreateTableRsp, error) {
	d := wire.NewDecoder(body)
	d.Start()
	n := int(d.I32v())
	if d.Err() != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadCreateRsp, d.Err())
	}
	if n < 0 {
		return nil, fmt.Errorf("%w: negative table count", ErrBadCreateRsp)
	}
	// The count bounds the allocation as well as the loop: a well-formed response is createRspMinLen
	// bytes, so a count larger than the message could hold describes a reply no server sent. C mallocs
	// nRsps * sizeof(SVCreateTbRsp) before it reads the first one (tmsg.c:20658), which is the step this
	// check replaces.
	if n > d.Remaining()/createRspMinLen {
		return nil, fmt.Errorf("%w: %d responses in %d bytes", ErrBadCreateRsp, n, d.Remaining())
	}
	rsps := make([]CreateTableRsp, 0, n)
	for i := 0; i < n; i++ {
		rsp, err := decodeCreateTbRsp(d, tail)
		if err != nil {
			return nil, fmt.Errorf("proto: create table response %d: %w", i, err)
		}
		rsps = append(rsps, rsp)
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadCreateRsp, err)
	}
	return rsps, nil
}

// EncodeCreateTbRsp returns one SVCreateTbRsp scope as tEncodeSVCreateTbRsp writes it (tmsg.c:22102):
// the code, whether metadata follows, the metadata inline with no scope of its own, and -- on 3.4 only --
// the index. tail decides both which generation's metadata fields are written and whether the index is
// there at all; see EncodeTableMeta.
func EncodeCreateTbRsp(rsp *CreateTableRsp, tail bool) ([]byte, error) {
	e := wire.NewEncoder()
	if err := encodeCreateTbRsp(e, rsp, tail); err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}

func encodeCreateTbRsp(e *wire.Encoder, rsp *CreateTableRsp, tail bool) error {
	e.Start()
	e.I32(rsp.Code)
	if rsp.Meta != nil {
		e.I32(1)
		if err := encodeTableMeta(e, rsp.Meta, tail); err != nil {
			return err
		}
	} else {
		// A refusal carries no metadata: the server that could not create the table has none to hand
		// back, which is why the field is a presence flag rather than a length.
		e.I32(0)
	}
	if tail {
		e.I32(rsp.Index)
	}
	e.End()
	return nil
}

// EncodeCreateTbBatchRsp returns the body of a TDMT_VND_CREATE_TABLE answer
// (tEncodeSVCreateTbBatchRsp, tmsg.c:20641), the counterpart of DecodeCreateTbBatchRsp. The answers come
// back one per request, in request order: the vnode's loop pushes an entry for every table it was asked
// about, whether it created it or refused it (vnodeSvr.c:2077, :2091, :2115). A batch shorter than the
// request is possible but exceptional -- the loop gives up on an allocation failure (rcode = -1 at
// vnodeSvr.c:2117) -- so a caller matches by position and stops when either list runs out.
func EncodeCreateTbBatchRsp(rsps []CreateTableRsp, tail bool) ([]byte, error) {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(int32(len(rsps)))
	for i := range rsps {
		if err := encodeCreateTbRsp(e, &rsps[i], tail); err != nil {
			return nil, fmt.Errorf("proto: create table response %d: %w", i, err)
		}
	}
	e.End()
	return e.Bytes(), nil
}
