// A driver that writes to a table has to know the table's uid, its schema version, which vgroup
// holds it and what its columns are. libtaos gets that from its in-process catalog; td-go asks the
// server, which is what this file ports: tSerializeSTableInfoReq and tDecodeSTableMetaRsp
// (source/common/src/msg/tmsg.c:13509 and :13120).
//
// The reply is the widest message the driver decodes, because STableMetaRsp accreted a field per
// release. 3.3.6.0's decoder stops after the column references (tag tmsg.c:6354) and 3.4.4.2's
// reads eight more sections behind if (!tDecodeIsEnd(...)) gates (tmsg.c:13204 onward), so a server
// of either generation is served by one decoder that reads the prefix it models and stops. td-go
// stops where 3.3.6.0 does: the 3.4-only tail (series entries, reference-extension column
// metadata, filter conditions, the vtable reference marker) belongs to virtual tables reading an
// external source, which no write path here needs. Not reading it is not a version branch; it is
// the same "optional trailing fields" rule the C decoders use.

package proto

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// The two bounds 3.4's decoder enforces before it allocates the schema array (tmsg.c:13137, from
// include/util/tdef.h:288 and :385). A corrupt length would otherwise turn one reply into an
// arbitrary allocation, so they are checked here too.
const (
	maxTableColumns = 32767
	maxTableTags    = 128
)

// REQ_OPT_TBNAME and REQ_OPT_TBUID (tmsg.h:4549-4550) say what the tbName field of a table-info
// request holds: the table's name, which is what a driver sends, or its uid.
const (
	ReqOptTableName uint8 = 0
	ReqOptTableUID  uint8 = 1
)

// tableInfoHeadLen is the SMsgHead tSerializeSTableInfoReq reserves in front of the body
// (tmsg.c:13510-13515, filled at :13536): int32 contLen then int32 vgId, both network order, where
// contLen counts the head itself. The mnode's tDeserializeSTableInfoReq skips exactly these eight
// bytes before it starts the scope (tmsg.c:13548, :13560), so a request without them is rejected as
// malformed.
const tableInfoHeadLen = 8

var (
	// ErrBadTableMeta reports a reply whose column counts cannot describe a table.
	ErrBadTableMeta = errors.New("proto: table metadata is out of range")
	// ErrShortTableMeta reports a reply that ends in the middle of a field.
	ErrShortTableMeta = errors.New("proto: table metadata truncated")
	// ErrBadTableInfoReq reports a table-metadata request that cannot be read -- the shape a fake server
	// answers with TSDB_CODE_INVALID_MSG, so it needs its own sentinel.
	ErrBadTableInfoReq = errors.New("proto: table info request is malformed")
	// ErrUnencodableMeta reports metadata this package cannot put on the wire: counts no server would
	// answer with, or a 3.4-shaped reply for a virtual table, whose reference extensions are not modelled.
	ErrUnencodableMeta = errors.New("proto: table metadata cannot be encoded")
)

// Schema is one SSchema (include/common/ttypes.h), the stored form of a column: what it is, what it
// is called, and how the server encodes it. tEncodeSSchema writes type, flags, bytes, colId, name
// (include/common/tmsg.h:1845), in that order, identically in both generations.
//
// Bytes is the declared width: for VARCHAR and friends it is the character budget the column was
// created with, not the length of a value.
type Schema struct {
	Type  types.Type
	Flags int8
	Bytes int32
	CID   int16
	Name  string
}

// SchemaExt is one SSchemaExt (tmsg.h:1886): the per-column options that a compression clause or a
// decimal type modifier sets, carried beside the schema rather than inside it.
type SchemaExt struct {
	CID      int16
	Compress uint32
	TypeMod  int32
}

// ColRef is one SColRef (tmsg.h:1900): where a virtual table's column is read from instead of
// stored. Only virtual tables carry any.
type ColRef struct {
	HasRef   bool
	ID       int16
	RefDB    string
	RefTable string
	RefCol   string
}

// TableMeta is the part of STableMetaRsp a driver acts on.
//
// SUID is the stable's uid (zero for a normal table), TUID the table's own, and VgID the vgroup the
// rows belong to -- the value a submit message names in its header. Columns and Tags come from one
// array on the wire, columns first (tmsg.c:13141), which is the order the server stores them in and
// the order a raw-block write must follow.
type TableMeta struct {
	TableName string
	STBName   string
	DBFName   string

	DBID      int64
	Precision types.Precision
	TableType types.TableType
	// SVer is the schema version and TVer the tag version; both move when the table is altered, and
	// SVer is what a submit carries so the server can tell a stale writer to refresh.
	SVer int32
	TVer int32
	// RVer is a virtual table's reference version, absent on 3.3.6.0.
	RVer    int32
	SUID    int64
	TUID    int64
	VgID    int32
	OwnerID int64
	// Flag is the reply's bitfield (tmsg.h:1567-1573): one bit for system-table privileges, plus a
	// category and level. Kept raw because td-go reads none of it.
	Flag uint8
	// VirtualStb marks a stable whose data lives elsewhere.
	VirtualStb bool

	Columns []Schema
	Tags    []Schema
	// Exts is empty unless the table type has an extended schema and the server sent one.
	Exts    []SchemaExt
	ColRefs []ColRef
	TagRefs []ColRef
}

// TagByName finds a tag by name, and reports its position in the tag list -- the position a create
// request needs, because the tag count it sends is a count of tags bound, in schema order.
func (m *TableMeta) TagByName(name string) (Schema, int, bool) {
	for i := range m.Tags {
		if m.Tags[i].Name == name {
			return m.Tags[i], i, true
		}
	}
	return Schema{}, -1, false
}

// ColumnByName finds a data column by name.
func (m *TableMeta) ColumnByName(name string) (Schema, int, bool) {
	for i := range m.Columns {
		if m.Columns[i].Name == name {
			return m.Columns[i], i, true
		}
	}
	return Schema{}, -1, false
}

// TableInfoReq is STableInfoReq (tmsg.h:4551-4558), the request that fills a TableMeta. It goes to the
// mnode as TDMT_MND_TABLE_META for a stable, and to a vnode as TDMT_VND_TABLE_META for a child or
// normal table; the reply is the same message either way.
type TableInfoReq struct {
	// DBFName is the database in the form the mnode keys it by, which is what a CREATE DATABASE
	// used -- the plain name for a single-account server. TBName is the table without the database
	// prefix: the server joins them itself (mndStb.c:6688).
	DBFName string
	TBName  string
	// VgID goes in the inner SMsgHead. Zero for the mnode; a vnode request names the vgroup.
	VgID int32
	// Option says what TBName holds, ReqOptTableName (the zero value, what td-go sends) or
	// ReqOptTableUID. The server reads it to decide whether to look the table up by name
	// (mndStb.c:6688) or by uid.
	Option uint8
	// AutoCreateCtb asks a vnode to answer with the metadata a not-yet-created child table would
	// have, which is how the C client prepares an auto-create write (tmsg.h:4556, whose
	// sibling at :1216 documents 0x01 as the auto-create value).
	AutoCreateCtb bool
	// TxnID is 3.4 batch-meta-transaction state, zero outside a transaction. A 3.3.6.0 server stops
	// reading before it, so sending it costs nothing there.
	TxnID int64
}

// Encode returns the message body, inner SMsgHead included. The tencode scope is self-delimiting,
// so contLen is computed rather than back-patched.
func (r *TableInfoReq) Encode() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(r.DBFName)
	e.CStr(r.TBName)
	e.U8(r.Option) // REQ_OPT_TBNAME, since TBName is a name rather than a uid
	if r.AutoCreateCtb {
		e.U8(1)
	} else {
		e.U8(0)
	}
	e.I64(r.TxnID)
	e.End()
	body := e.Bytes()

	total := tableInfoHeadLen + len(body)
	out := make([]byte, 0, total)
	out = binary.BigEndian.AppendUint32(out, uint32(total))
	out = binary.BigEndian.AppendUint32(out, uint32(r.VgID))
	return append(out, body...)
}

// DecodeTableInfoReq reads the body of a table-metadata request, the inverse of Encode and the field
// list of tDeserializeSTableInfoReq (tmsg.c:13547). The inner SMsgHead is read rather than stepped over
// because its vgId is what tells a vnode which of its own vgroups was addressed -- the check a fake
// server needs in order to refuse a write that a driver routed to the wrong one.
//
// contLen has to agree with the length of the message, which is stricter than the C: it only requires
// the buffer to hold the head (tmsg.c:13550-13552). A fake that were as lax would let a driver's framing
// bug through, and finding it later looks like a server problem.
func DecodeTableInfoReq(body []byte) (*TableInfoReq, error) {
	if len(body) < tableInfoHeadLen {
		return nil, fmt.Errorf("%w: %d bytes, the head alone is %d", ErrBadTableInfoReq, len(body), tableInfoHeadLen)
	}
	contLen := int32(binary.BigEndian.Uint32(body))
	if int(contLen) != len(body) {
		return nil, fmt.Errorf("%w: contLen %d for a %d byte message", ErrBadTableInfoReq, contLen, len(body))
	}
	req := &TableInfoReq{VgID: int32(binary.BigEndian.Uint32(body[4:]))}

	d := wire.NewDecoder(body[tableInfoHeadLen:])
	d.Start()
	req.DBFName = d.CStr()
	req.TBName = d.CStr()
	// Everything after the names is optional, which is how a request from before the fields existed
	// still reads (tmsg.c:13566, :13571, :13576 each gate on !tDecodeIsEnd).
	if !d.IsEnd() {
		req.Option = d.U8()
	}
	if !d.IsEnd() {
		req.AutoCreateCtb = d.U8() != 0
	}
	if !d.IsEnd() {
		req.TxnID = d.I64()
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadTableInfoReq, err)
	}
	if req.Option > ReqOptTableUID {
		return nil, fmt.Errorf("%w: option %d", ErrBadTableInfoReq, req.Option)
	}
	return req, nil
}

// DecodeTableMeta reads a standalone STableMetaRsp: the body of a TDMT_MND_TABLE_META or
// TDMT_VND_TABLE_META reply, or one embedded in a create-table response. It starts with the int32
// scope length, with no SMsgHead in front of it: tSerializeSTableMetaRsp wraps the field list in
// tStartEncode/tEndEncode and reserves no head (tmsg.c:13303, :13310, :13312), and
// tDeserializeSTableMetaRsp undoes exactly that (tmsg.c:13370, :13378, :13381). A table-metadata
// query takes the same path: queryProcessTableMetaRsp hands the content straight to that function
// (querymsg.c:1249, :1259).
//
// A metadata reply that is *not* standalone -- the one inside SVCreateTbRsp -- carries no length
// prefix, because tEncodeSVCreateTbRsp calls tEncodeSTableMetaRsp directly rather than the
// serializer (tmsg.c:22108). That case is decodeTableMetaInline's job.
func DecodeTableMeta(body []byte) (*TableMeta, error) {
	d := wire.NewDecoder(body)
	d.Start()
	m, err := decodeTableMeta(d)
	if err != nil {
		return nil, err
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, decodeTableMetaErr(err)
	}
	return m, nil
}

// decodeTableMetaInline reads a metadata reply that has no scope of its own, given the exact bytes it
// occupies. A decoder over that slice reports IsEnd at the end of the metadata, which is what makes the
// optional tail stop in the right place: tDecodeSTableMetaRsp is written to be the last thing in its
// buffer, and where it is embedded the enclosing message has to make that true.
func decodeTableMetaInline(body []byte) (*TableMeta, error) {
	return decodeTableMeta(wire.NewDecoder(body))
}

// decodeTableMeta reads the field list of tDecodeSTableMetaRsp (tmsg.c:13120) from a decoder already
// positioned at its first field.
func decodeTableMeta(d *wire.Decoder) (*TableMeta, error) {
	m := &TableMeta{}

	m.TableName = d.CStr()
	m.STBName = d.CStr()
	m.DBFName = d.CStr()
	m.DBID = d.I64()
	numTags := d.I32()
	numCols := d.I32()
	m.Precision = types.Precision(d.I8())
	m.TableType = types.TableType(d.I8())
	m.SVer = d.I32()
	m.TVer = d.I32()
	m.SUID = int64(d.U64())
	m.TUID = int64(d.U64())
	m.VgID = d.I32()

	// 3.4 checks these before allocating (tmsg.c:13137-13138) and the check on a zero column count is how
	// it rejects a stable-less child that carries tags: only a child table may report no columns.
	if d.Err() != nil {
		return nil, decodeTableMetaErr(d.Err())
	}
	if numCols < 0 || int(numCols) > maxTableColumns || numTags < 0 || int(numTags) > maxTableTags ||
		(numCols == 0 && (m.TableType != types.Child || numTags != 0)) {
		return nil, fmt.Errorf("%w: %d columns, %d tags", ErrBadTableMeta, numCols, numTags)
	}

	// One array, columns first, then tags (tmsg.c:13141-13156).
	m.Columns = make([]Schema, 0, numCols)
	for i := int32(0); i < numCols; i++ {
		s, err := decodeSchema(d)
		if err != nil {
			return nil, fmt.Errorf("proto: table metadata column %d: %w", i, err)
		}
		m.Columns = append(m.Columns, s)
	}
	m.Tags = make([]Schema, 0, numTags)
	for i := int32(0); i < numTags; i++ {
		s, err := decodeSchema(d)
		if err != nil {
			return nil, fmt.Errorf("proto: table metadata tag %d: %w", i, err)
		}
		m.Tags = append(m.Tags, s)
	}

	// Everything below is optional, which is what makes one decoder serve both generations.
	if !d.IsEnd() && withExtSchema(m.TableType) && numCols > 0 {
		m.Exts = make([]SchemaExt, 0, numCols)
		for i := int32(0); i < numCols; i++ {
			ext := SchemaExt{CID: d.I16v(), Compress: d.U32(), TypeMod: d.I32()}
			m.Exts = append(m.Exts, ext)
		}
	}
	if !d.IsEnd() {
		m.VirtualStb = d.I8() != 0
		numRefs := d.I32()
		// The count is written for every table type, but only a virtual table's reply holds the
		// entries (tmsg.c:12794), and 3.4 rejects a virtual table that claims more references than
		// it has columns (tmsg.c:13176).
		if hasColRef(m.TableType) {
			if numRefs < 0 || int(numRefs) > int(numCols) {
				return nil, fmt.Errorf("%w: %d column references for %d columns", ErrBadTableMeta, numRefs, numCols)
			}
			for i := int32(0); i < numRefs; i++ {
				m.ColRefs = append(m.ColRefs, decodeColRef(d))
			}
		}
	}
	if !d.IsEnd() {
		m.RVer = d.I32()
	}
	if !d.IsEnd() {
		m.OwnerID = d.I64()
	}
	if !d.IsEnd() {
		m.Flag = d.U8()
	}
	if !d.IsEnd() {
		d.Skip(1) // secureDelete, which only a drop-and-purge path reads
	}
	if !d.IsEnd() {
		numTagRefs := d.I32()
		// C gates this loop on hasTagRef (tcol.c:391), whose body is identical to hasColRef's.
		if hasColRef(m.TableType) {
			for i := int32(0); i < numTagRefs; i++ {
				m.TagRefs = append(m.TagRefs, decodeColRef(d))
			}
		}
	}
	if err := d.Err(); err != nil {
		return nil, decodeTableMetaErr(err)
	}
	return m, nil
}

func decodeSchema(d *wire.Decoder) (Schema, error) {
	s := Schema{
		Type:  types.Type(d.U8()),
		Flags: d.I8(),
		Bytes: d.I32v(),
		CID:   d.I16v(),
		Name:  d.CStr(),
	}
	// tDecodeSSchema rejects a name that cannot fit the fixed array it is read into
	// (tmsg.h:1879); the Go string has no such limit, but a type outside the table the server
	// knows about means the reply came from a release this decoder cannot follow.
	if !s.Type.Valid() {
		return s, fmt.Errorf("%w: column %q has type %s", ErrBadTableMeta, s.Name, s.Type)
	}
	if d.Err() != nil {
		// Classify here rather than at the caller: the loop that reads a column wraps the error with its
		// position, and a reply that stops in the middle of a schema still has to report the truncation
		// rather than arriving as an unclassified wire error.
		return s, decodeTableMetaErr(d.Err())
	}
	return s, nil
}

func decodeColRef(d *wire.Decoder) ColRef {
	r := ColRef{HasRef: d.I8() != 0, ID: d.I16()}
	if r.HasRef {
		r.RefDB = d.CStr()
		r.RefTable = d.CStr()
		r.RefCol = d.CStr()
	}
	return r
}

func decodeTableMetaErr(err error) error {
	// A field that runs past the scope means the reply stopped early, which is a different thing to
	// retry than a reply that makes no sense.
	if errors.Is(err, wire.ErrOutOfRange) {
		return fmt.Errorf("%w: %w", ErrShortTableMeta, err)
	}
	return fmt.Errorf("%w: %w", ErrBadTableMeta, err)
}

// withExtSchema and hasColRef mirror tcol.c:382-393. The first says the reply carries the extended
// per-column options; the second says the table is virtual, the only kind with column references.
// 3.3.6.0 names the second hasRefCol (tag tcol.c:357) and its withExtSchema omits the virtual
// types it does not have, so both agree for every table type td-go can be pointed at.
func withExtSchema(t types.TableType) bool {
	switch t {
	case types.Super, types.Normal, types.Child, types.Virtual, types.VirtualCh:
		return true
	default:
		return false
	}
}

func hasColRef(t types.TableType) bool { return t.IsVirtual() }

// EncodeTableMeta returns the body of a table-metadata answer: the int32 scope tSerializeSTableMetaRsp
// puts around tEncodeSTableMetaRsp (tmsg.c:13303, :13310, :12766), which is what
// TDMT_MND_TABLE_META and TDMT_VND_TABLE_META carry.
//
// tail decides which generation's reply is written. The fields from rversion on exist only in a 3.4
// reply (tmsg.c:12800); the 3.3.6.0 encoder ends after the column references (tag tmsg.c:6349), and
// DecodeTableMeta reads either, so a fake server answers as whichever release it is standing in for.
// Dropping the tail costs the RVer, OwnerID and Flag a driver would otherwise see, which is the point
// rather than a flaw: those are the fields 3.3.6.0 does not send.
func EncodeTableMeta(m *TableMeta, tail bool) ([]byte, error) {
	e := wire.NewEncoder()
	e.Start()
	if err := encodeTableMeta(e, m, tail); err != nil {
		return nil, err
	}
	e.End()
	return e.Bytes(), nil
}

// encodeTableMeta writes the field list into an encoder already inside its scope, so the same code
// serves the standalone reply and the one embedded in SVCreateTbRsp, which tEncodeSVCreateTbRsp calls
// without a scope of its own (tmsg.c:22108).
func encodeTableMeta(e *wire.Encoder, m *TableMeta, tail bool) error {
	numCols, numTags := int32(len(m.Columns)), int32(len(m.Tags))
	// The bounds the decoder insists on are the ones a server insists on, from the same lines
	// (tmsg.c:13137, and the child-table rule at :13139-13145): a reply outside them is one this
	// package would refuse to read back, so there is no sense writing it.
	if numCols > maxTableColumns || numTags > maxTableTags ||
		(numCols == 0 && (m.TableType != types.Child || numTags != 0)) {
		return fmt.Errorf("%w: %d columns, %d tags of type %s", ErrUnencodableMeta, numCols, numTags, m.TableType)
	}
	// A virtual table's 3.4 reply repeats the reference counts and, between them and after them, writes
	// the reference extensions, the filter conditions and the marker (tmsg.c:12833-12853). None of that is
	// modelled here, and a tail written without it is a reply whose counts lie about the entries.
	if tail && hasColRef(m.TableType) {
		return fmt.Errorf("%w: a %s table's 3.4 reply carries reference extensions", ErrUnencodableMeta, m.TableType)
	}
	if !hasColRef(m.TableType) && (len(m.ColRefs) > 0 || len(m.TagRefs) > 0) {
		return fmt.Errorf("%w: a %s table has no column references", ErrUnencodableMeta, m.TableType)
	}
	if len(m.Exts) > 0 && (!withExtSchema(m.TableType) || int32(len(m.Exts)) != numCols) {
		return fmt.Errorf("%w: %d extended schemas for %d columns of type %s",
			ErrUnencodableMeta, len(m.Exts), numCols, m.TableType)
	}

	e.CStr(m.TableName)
	e.CStr(m.STBName)
	e.CStr(m.DBFName)
	e.I64(m.DBID)
	e.I32(numTags)
	e.I32(numCols)
	e.I8(int8(m.Precision))
	e.I8(int8(m.TableType))
	e.I32(m.SVer)
	e.I32(m.TVer)
	e.U64(uint64(m.SUID))
	e.U64(uint64(m.TUID))
	e.I32(m.VgID)
	for i := range m.Columns {
		if err := encodeSchema(e, m.Columns[i]); err != nil {
			return err
		}
	}
	for i := range m.Tags {
		if err := encodeSchema(e, m.Tags[i]); err != nil {
			return err
		}
	}

	// One entry per column for a type with extended schemas, whether the caller filled any in: C indexes
	// pSchemaExt[i] for i < numOfColumns (tmsg.c:12785-12789), and a table created with no compression
	// clause has an array of zeros rather than no array.
	if withExtSchema(m.TableType) {
		for i := int32(0); i < numCols; i++ {
			var ext SchemaExt
			if int(i) < len(m.Exts) {
				ext = m.Exts[i]
			}
			e.I16v(ext.CID)
			e.U32(ext.Compress)
			e.I32(ext.TypeMod)
		}
	}

	// The counts are the array lengths, which is what a server's are for a table whose references it
	// fills in; for a type without references both are zero, as the gate above ensures.
	numRefs := int32(len(m.ColRefs))
	e.I8(boolByte(m.VirtualStb))
	e.I32(numRefs)
	if hasColRef(m.TableType) {
		for _, r := range m.ColRefs {
			encodeColRef(e, r)
		}
	}
	if !tail {
		return nil
	}
	e.I32(m.RVer)
	e.I64(m.OwnerID)
	e.U8(m.Flag)
	// secureDelete is read by a drop-and-purge path only (tmsg.c:12803), so td-go carries no field for it
	// and every reply it writes says ordinary delete.
	e.I8(0)
	numTagRefs := int32(len(m.TagRefs))
	e.I32(numTagRefs)
	if hasColRef(m.TableType) {
		for _, r := range m.TagRefs {
			encodeColRef(e, r)
		}
	}
	// Then what this decoder does not read: the series list (tmsg.c:12815), the inheritor marker
	// (:12831), and the two reference counts again ahead of the extension entries (:12833, :12839) that
	// only a virtual table has, which tail && hasColRef already refused. Written as C does, so a 3.4
	// reply has the 31 bytes of tail a 3.3.6.0 reply lacks and nothing else.
	e.I32(0)
	e.I8(0)
	e.I32(numRefs)
	e.I32(numTagRefs)
	return nil
}

// encodeSchema writes one SSchema in tEncodeSSchema's order -- type, flags, declared bytes, column id,
// name (tmsg.h:1845) -- refusing a type the server has no codec for, which is the one field a caller
// cannot be trusted with: the decoder rejects such a reply (tmsg.h:1879), so writing one would only
// produce something that cannot be read back.
func encodeSchema(e *wire.Encoder, s Schema) error {
	if !s.Type.Valid() {
		return fmt.Errorf("%w: column %q has type %s", ErrUnencodableMeta, s.Name, s.Type)
	}
	e.U8(uint8(s.Type))
	e.I8(s.Flags)
	e.I32v(s.Bytes)
	e.I16v(s.CID)
	e.CStr(s.Name)
	return nil
}

// encodeColRef writes one SColRef (tmsg.h:1900): the flag, the column id, and the three names a
// referenced column needs.
func encodeColRef(e *wire.Encoder, r ColRef) {
	e.I8(boolByte(r.HasRef))
	e.I16(r.ID)
	if r.HasRef {
		e.CStr(r.RefDB)
		e.CStr(r.RefTable)
		e.CStr(r.RefCol)
	}
}
