// SPDX-License-Identifier: AGPL-3.0-or-later
// Wire fixtures for the renderer tests. Each helper mirrors one tEncode* function in
// source/common/src/msg/tmsg.c field for field, because the renderer is handed a vnode's request bytes and
// nothing else: a fixture that skips a field the decoder reads shifts every later field by its width and
// the test then proves the wrong thing. The writers are deliberately more literal than the decoders -- a
// test that reused the decoder's optional-tail logic could not tell "the field is absent" apart from "the
// field was forgotten".

package metajson

import (
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// col is one SSchema of a fixture schema. The column id is derived from the position, as the mnode's is,
// because the renderer never prints it and a hand-written one only invites a mismatch with the codec list.
type col struct {
	t     types.Type
	flags int8
	bytes int32
	name  string
}

// keyCol is the timestamp column every schema starts with, flagged COL_IS_KEY the way a real create is.
func keyCol() col {
	return col{t: types.Timestamp, flags: proto.ColIsKey, bytes: 8, name: "ts"}
}

func strCol(name string, width int32) col {
	return col{t: types.VarChar, bytes: width + varStrHeaderBytes, name: name}
}

func ncharCol(name string, chars int32) col {
	return col{t: types.NChar, bytes: chars*ncharBytes + varStrHeaderBytes, name: name}
}

// encodeSchemaWrapper writes SSchemaWrapper: the count, the version, then one SSchema each.
func encodeSchemaWrapper(e *wire.Encoder, cols []col) {
	e.I32v(int32(len(cols)))
	e.I32v(1)
	for i, c := range cols {
		e.U8(uint8(c.t))
		e.I8(c.flags)
		e.I32v(c.bytes)
		e.I16v(int16(i + 1))
		e.CStr(c.name)
	}
}

// encodeColCmpr writes SColCmprWrapper, the per-column codec words buildCreateTableJson reads.
func encodeColCmpr(e *wire.Encoder, cmpr []proto.ColCmpr) {
	e.I32v(int32(len(cmpr)))
	e.I32v(1)
	for _, c := range cmpr {
		e.I16v(c.ID)
		e.U32(c.Alg)
	}
}

// encodeColRefs writes the SColRefWrapper of a virtual table. The tag-reference count is emitted as zero:
// the renderer reads only the column list, but the decoder consults IsEnd to decide whether the tail
// exists at all, so leaving the count out would make a following optional field look like the tag list.
func encodeColRefs(e *wire.Encoder, refs []proto.DDLColRef) {
	e.I32v(int32(len(refs)))
	e.I32v(1)
	for _, r := range refs {
		e.I8(b2i8(r.HasRef))
		e.I16v(r.ID)
		if r.HasRef {
			e.CStr(r.RefDB)
			e.CStr(r.RefTable)
			e.CStr(r.RefCol)
		}
	}
	e.I32v(0)
}

func b2i8(v bool) int8 {
	if v {
		return 1
	}
	return 0
}

// record frames one metadata message: the SMsgHead the renderer steps over, then the request. vgID is
// nonzero so a test that reads it back cannot mistake the head for payload.
func record(mt msgtype.Type, body []byte) Record {
	e := wire.NewEncoder()
	e.U32(uint32(len(body) + msgHeadBytes))
	e.I32(7)
	e.Raw(body)
	return Record{MsgType: mt, Content: e.Bytes()}
}

// stbReq is a TDMT_VND_CREATE_STB record. Fields the renderer never prints -- suid, source, keep, the
// transaction marks -- are written as constants rather than left to each test.
type stbReq struct {
	name        string
	cols        []col
	tags        []col
	cmpr        []proto.ColCmpr
	typeMods    []int32
	virtual     bool
	numParents  int8
	parentNames []string
	ownCol      int16
	ownTag      int16
	alterOri    []byte
}

func (s stbReq) record() Record { return s.frame(msgtype.VndCreateStb) }

// frame writes the same body under another message type: an ALTER STABLE reaches the consumer as this
// create-shaped record, whose alterOriData holds the mnode request the renderer switches on.
func (s stbReq) frame(mt msgtype.Type) Record {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(s.name)
	e.I64(11) // suid
	e.Bool(false)
	encodeSchemaWrapper(e, s.cols)
	encodeSchemaWrapper(e, s.tags)
	e.I32(int32(len(s.alterOri)))
	if len(s.alterOri) > 0 {
		e.Binary(s.alterOri)
	}
	e.I8(0) // source
	e.I8(0) // colCmpred
	encodeColCmpr(e, s.cmpr)
	e.I64(0) // keep
	e.Bool(len(s.typeMods) > 0)
	for _, m := range s.typeMods {
		e.I32v(m)
	}
	e.Bool(s.virtual)
	e.I64v(0) // ownerId
	e.Bool(false)
	e.I8(0) // securityLevel
	e.U64v(0)
	e.I8(s.numParents)
	for i := int8(0); i < s.numParents; i++ {
		e.I64(int64(100) + int64(i))
	}
	e.I16(s.ownCol)
	e.I16(s.ownTag)
	for _, n := range s.parentNames {
		e.CStr(n)
	}
	e.End()
	return record(mt, e.Bytes())
}

// alterStbReq is the SMAlterStbReq an ALTER STABLE stores inside a create-stable record's alterOriData.
type alterStbReq struct {
	name        string
	typ         int8
	fields      []proto.AlterField
	typeMods    []int32
	numParents  int8
	parentNames []string
}

func (a alterStbReq) body() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(a.name)
	e.I8(a.typ)
	e.I32(int32(len(a.fields)))
	for _, f := range a.fields {
		e.U8(uint8(f.Type))
		e.I32(f.Bytes)
		e.CStr(f.Name)
		// SFieldWithOptions, which only this one action allocates.
		if a.typ == proto.AlterAddColumnWithCompress {
			e.U32(f.Compress)
		}
	}
	e.I32(0) // ttl
	e.I32(0) // comment length
	e.I64(0) // keep
	e.I32(0) // sql length
	if a.typ == proto.AlterAddColumn || a.typ == proto.AlterAddColumnWithCompress {
		e.I8(b2i8(len(a.typeMods) > 0))
		for _, m := range a.typeMods {
			e.I32(m) // STypeMod list, fixed-width (tmsg.c:1380)
		}
	}
	if a.typ == proto.AlterUpdateOptions {
		e.I8(0) // secureDelete
		e.I8(0) // securityLevel
	}
	e.I64(0) // txnId
	if a.typ == proto.AlterAddBaseOn || a.typ == proto.AlterDropBaseOn {
		e.I8(a.numParents)
		for _, n := range a.parentNames {
			e.CStr(n)
		}
	}
	e.End()
	return e.Bytes()
}

// alterInCreateReq wraps an alter as the record the consumer actually receives: a create-stable whose
// alterOriData holds the serialized mnode request.
func alterInCreateReq(a alterStbReq) Record {
	return stbReq{name: a.name, cols: []col{keyCol()}, alterOri: a.body()}.frame(msgtype.VndAlterStb)
}

// tbReq is one SVCreateTbReq of a TDMT_VND_CREATE_TABLE record or of a data answer's auto-create list.
type tbReq struct {
	name     string
	kind     types.TableType
	cols     []col
	stb      string
	tagNum   uint8
	tagData  []byte
	tagNames []string
	refs     []proto.DDLColRef
	cmpr     []proto.ColCmpr
	typeMods []int32
}

func (t tbReq) write(e *wire.Encoder) {
	e.Start()
	e.I32v(0) // flags
	e.CStr(t.name)
	e.I64(21) // uid
	e.I64(0)  // btime
	e.I32(0)  // ttl
	e.I8(int8(t.kind))
	e.I32(0) // comment length
	switch t.kind {
	case types.Child, types.VirtualCh:
		e.CStr(t.stb)
		e.U8(t.tagNum)
		e.I64(11) // suid
		e.Binary(t.tagData)
		e.I32(int32(len(t.tagNames)))
		for _, n := range t.tagNames {
			e.CStr(n)
		}
	default:
		encodeSchemaWrapper(e, t.cols)
	}
	e.I32(0) // the SQL text, which the metadata JSON does not print
	switch t.kind {
	case types.Normal, types.Super:
		encodeColCmpr(e, t.cmpr)
	case types.Virtual, types.VirtualCh:
		encodeColRefs(e, t.refs)
	}
	e.Bool(len(t.typeMods) > 0)
	for _, m := range t.typeMods {
		e.I32v(m)
	}
	if t.kind == types.Normal || t.kind == types.Virtual {
		e.I64v(0) // userId
	}
	if t.kind == types.VirtualCh {
		for _, r := range t.refs {
			if r.HasRef {
				e.CStr(r.ColName)
			}
		}
	}
	e.End()
}

func (t tbReq) body() []byte {
	e := wire.NewEncoder()
	t.write(e)
	return e.Bytes()
}

// createTbRecord frames one request as a whole TDMT_VND_CREATE_TABLE batch.
func createTbRecord(reqs ...tbReq) Record {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(int32(len(reqs)))
	for _, r := range reqs {
		r.write(e)
	}
	e.End()
	return record(msgtype.VndCreateTable, e.Bytes())
}

// autoCreateBodies renders the same requests as the separate blobs a data answer carries. Each element is
// one request with its own scope and nothing around it, which is what taosArrayDecodeWithSize hands to
// tDecodeSVCreateTbReq after reading the element length.
func autoCreateBodies(reqs ...tbReq) [][]byte {
	out := make([][]byte, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, r.body())
	}
	return out
}

// alterTbReq is a TDMT_VND_ALTER_TABLE record. One struct covers every action, with the fields an action
// does not use left at zero -- a fixture that carried a per-action payload type would have to duplicate
// the switch this mirrors to prove anything.
type alterTbReq struct {
	tb          string
	action      int8
	col         string
	typ         types.Type
	bytes       int32
	typeMod     int32
	hasTypeMod  bool
	colModType  types.Type
	colModBytes int32
	newName     string
	compress    uint32
	refDB       string
	refTable    string
	refCol      string
	tables      []proto.UpdateTableTagVal
	multiTags   []proto.UpdatedTagVal
	where       []byte
}

func (a alterTbReq) record() Record {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(a.tb)
	e.I8(a.action)
	e.I32(1) // the head column id
	switch a.action {
	case proto.AlterAddColumn, proto.AlterAddTag:
		encodeAlterColumn(e, a)
	case proto.AlterDropColumn, proto.AlterDropTag, proto.AlterRemoveColumnRef:
		e.CStr(a.col)
	case proto.AlterUpdateColumnBytes:
		e.CStr(a.col)
		e.I8(int8(a.colModType))
		e.I32v(a.colModBytes)
	case proto.AlterUpdateColumnName, proto.AlterUpdateTagName:
		e.CStr(a.col)
		e.CStr(a.newName)
	case proto.AlterUpdateOptions:
		e.I8(0) // ttl changed
		e.I32v(0)
	case proto.AlterUpdateColumnCompress:
		e.CStr(a.col)
		e.U32(a.compress)
	case proto.AlterAddColumnWithCompress:
		encodeAlterColumn(e, a)
		e.U32(a.compress)
	case proto.AlterAlterColumnRef, proto.AlterAlterTagRef:
		e.CStr(a.col)
		encodeAlterRefs(e, a)
		e.I8(0)
		e.CStr("") // the aggregation expression
		e.CStr("") // series alias
	case proto.AlterAddColumnWithColumnRef, proto.AlterAddTagWithTagRef:
		encodeAlterColumn(e, a)
		encodeAlterRefs(e, a)
		if a.action == proto.AlterAddColumnWithColumnRef {
			e.I8(0)
			e.CStr("")
			e.CStr("")
		}
	case proto.AlterUpdateMultiTableTagVal:
		e.I32v(int32(len(a.tables)))
		for _, t := range a.tables {
			e.CStr(t.TbName)
			encodeUpdatedTags(e, t.Tags)
		}
	case proto.AlterUpdateTagVal:
		encodeLegacyTag(e, a.multiTags[0])
	case proto.AlterUpdateMultiTagVal:
		e.I32v(int32(len(a.multiTags)))
		for _, t := range a.multiTags {
			e.I32v(1) // the column id, which the decoder consumes and drops
			encodeLegacyTag(e, t)
		}
	case proto.AlterUpdateChildTableTagVal:
		encodeUpdatedTags(e, a.multiTags)
		e.I32v(int32(len(a.where)))
		if len(a.where) > 0 {
			e.Binary(a.where)
		}
	}
	e.I64(0) // ctimeMs
	e.I8(0)  // source
	if a.hasTypeMod {
		e.I32(a.typeMod)
	}
	e.End()
	return record(msgtype.VndAlterTable, e.Bytes())
}

func encodeAlterColumn(e *wire.Encoder, a alterTbReq) {
	e.CStr(a.col)
	e.I8(int8(a.typ))
	e.I8(0) // flags
	e.I32v(a.bytes)
}

func encodeAlterRefs(e *wire.Encoder, a alterTbReq) {
	e.CStr(a.refDB)
	e.CStr(a.refTable)
	e.CStr(a.refCol)
}

// encodeUpdatedTags writes SUpdatedTagVal list in the current order: the regexp flag leads, the column id
// is consumed and dropped, and a regexp entry has neither a null marker nor a value behind it.
func encodeUpdatedTags(e *wire.Encoder, tags []proto.UpdatedTagVal) {
	e.I32v(int32(len(tags)))
	for _, t := range tags {
		e.I8(b2i8(t.HasRegexp))
		e.I32v(1)
		e.CStr(t.TagName)
		e.I8(int8(t.TagType))
		if t.HasRegexp {
			e.CStr(t.Regexp)
			e.CStr(t.Repl)
			continue
		}
		e.I8(b2i8(t.IsNull))
		if !t.IsNull {
			e.Binary(t.Val)
		}
	}
}

// encodeLegacyTag writes SUpdatedTagVal in the order the two deprecated set-tag actions encoded it: the
// name as a NUL-terminated blob, the null marker ahead of the type, and no regexp field at all
// (decodeAlterTableUpdateTagVal, tmsg.c:22655).
func encodeLegacyTag(e *wire.Encoder, t proto.UpdatedTagVal) {
	e.CStr(t.TagName)
	e.I8(b2i8(t.IsNull))
	e.I8(int8(t.TagType))
	if !t.IsNull {
		e.Binary(t.Val)
	}
}

func dropStbRecord(name string) Record {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(name)
	e.I64(11)
	e.End()
	return record(msgtype.VndDropStb, e.Bytes())
}

func dropTbRecord(names ...string) Record {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(int32(len(names)))
	for _, n := range names {
		e.Start()
		e.CStr(n)
		e.U64(11) // suid
		e.I64(21) // uid
		e.I8(0)   // ignore if not exists
		e.End()
	}
	e.End()
	return record(msgtype.VndDropTable, e.Bytes())
}

// deleteRecord is the one metadata message with no tStartEncode scope of its own, so the body the renderer
// receives after the head is a flat field list.
func deleteRecord(tableFName, tsCol string, skey, ekey int64) Record {
	e := wire.NewEncoder()
	e.U64(11) // suid
	e.I32v(0) // no uid list
	e.I64(skey)
	e.I64(ekey)
	e.I64v(3) // affected rows
	e.CStr(tableFName)
	e.CStr(tsCol)
	return record(msgtype.VndDelete, e.Bytes())
}
