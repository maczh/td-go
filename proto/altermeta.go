// SPDX-License-Identifier: AGPL-3.0-or-later
// The two alter messages a TMQ metadata record can carry. They are unrelated structs that the renderer
// reaches through different doors: a vnode alter (SVAlterTbReq) arrives as the metadata payload itself,
// while a super-table alter (SMAlterStbReq) arrives as an mnode request stored, still serialized, inside
// the alterOriData blob of a create-stable record (processAlterStb, clientRawBlockJson.c:442).
//
// SVAlterTbReq is where the format history is most visible: three generations of "set tag" payloads
// coexist (tmsg.c:22658, 22715, 22773) because the action id is the only dispatcher, and the two older
// ones are rewritten into the newest shape as they are read. The rewrite is not cosmetic -- it changes
// what the metadata says the alter was, so a driver that keeps the wire value prints a different action
// number than the C does.
//
// Neither decoder reads past the last field the renderer wants. Both messages end in optional tails the
// C skips with tEndDecode, so stopping early is the same observable behavior rather than a shortcut.

package proto

import (
	"fmt"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// The alter actions, TSDB_ALTER_TABLE_* (tmsg.h:678-706). The numbers are the wire values, and two of
// them are deprecated aliases that the decoder replaces with UPDATE_MULTI_TABLE_TAG_VAL before anything
// reads them.
const (
	AlterAddTag                 int8 = 1
	AlterDropTag                int8 = 2
	AlterUpdateTagName          int8 = 3
	AlterUpdateTagVal           int8 = 4 // deprecated: rewritten as AlterUpdateMultiTableTagVal
	AlterAddColumn              int8 = 5
	AlterDropColumn             int8 = 6
	AlterUpdateColumnBytes      int8 = 7
	AlterUpdateTagBytes         int8 = 8
	AlterUpdateOptions          int8 = 9
	AlterUpdateColumnName       int8 = 10
	AlterUpdateColumnCompress   int8 = 13
	AlterAddColumnWithCompress  int8 = 14 // TSDB_ALTER_TABLE_ADD_COLUMN_WITH_COMPRESS_OPTION
	AlterUpdateMultiTagVal      int8 = 15 // deprecated: rewritten as AlterUpdateMultiTableTagVal
	AlterAlterColumnRef         int8 = 16
	AlterRemoveColumnRef        int8 = 17
	AlterAddColumnWithColumnRef int8 = 18
	AlterUpdateMultiTableTagVal int8 = 19
	AlterUpdateChildTableTagVal int8 = 20
	AlterAlterTagRef            int8 = 21
	AlterAddSeries              int8 = 22
	AlterRemoveSeries           int8 = 23
	AlterAddBaseOn              int8 = 24
	AlterDropBaseOn             int8 = 25
	AlterAddTagWithTagRef       int8 = 26
	AlterAddReference           int8 = 27
	AlterModifyReference        int8 = 28
	AlterRemoveReference        int8 = 29
)

// UpdatedTagVal is SUpdatedTagVal, one tag in a set-tag alter. The renderer prints the name, and either
// the regexp pair or the value: which pair of keys appears is decided by whether regexp was set at all,
// not by whether it is non-empty (clientRawBlockJson.c:707), so HasRegexp is a separate fact from the
// text. Regexp and replacement can only both be present, which is why one flag covers them.
type UpdatedTagVal struct {
	TagName string
	TagType types.Type

	// IsNull is the explicit null marker. A tag that is not null is followed by the raw value blob, whose
	// width the renderer feeds to the same type-directed conversion a query result uses.
	IsNull bool
	Val    []byte

	HasRegexp bool
	Regexp    string
	Repl      string
}

// UpdateTableTagVal is SUpdateTableTagVal: one table of a multi-table set-tag alter.
type UpdateTableTagVal struct {
	TbName string
	Tags   []UpdatedTagVal
}

// AlterTbReq is SVAlterTbReq as a vnode encodes it (tDecodeSVAlterTbReq, tmsg.c:23129). Only the fields
// the metadata renderer reads are kept; the series, reference and charset tails past typeMod are walked by
// nobody and skipped by tEndDecode in C, so they are skipped here by not being read.
type AlterTbReq struct {
	// Action is the alter action exactly as the message carries it, which is what the renderer prints as
	// "alterType" and branches on for "tableType" and "tableName".
	Action int8
	TbName string

	// ColName/Type/Bytes/TypeMod describe the column being added, for the three add-column actions.
	ColName    string
	Type       types.Type
	Bytes      int32
	TypeMod    int32
	HasTypeMod bool

	// ColModType/ColModBytes belong to UPDATE_COLUMN_BYTES, which reports the new width under the *new*
	// type rather than the column's own.
	ColModType  types.Type
	ColModBytes int32

	// ColNewName is the rename target of UPDATE_COLUMN_NAME and UPDATE_TAG_NAME.
	ColNewName string

	// Compress is the option word for UPDATE_COLUMN_COMPRESS and ADD_COLUMN_WITH_COMPRESS_OPTION.
	Compress uint32

	// RefDB/RefTable/RefCol name the upstream column of ALTER_COLUMN_REF and ADD_COLUMN_WITH_COLUMN_REF.
	RefDB    string
	RefTable string
	RefCol   string

	// Tables carries the set-tag payload: the batch action's own table list, and for the two legacy actions
	// one entry naming the table the request was sent to.
	Tables []UpdateTableTagVal

	// MultiTags carries the virtual-stable set-tag payload (action 20), which has no table list of its
	// own -- the where clause below says which children it applies to.
	MultiTags []UpdatedTagVal

	// WhereLen is the byte length of the encoded where node. Rendering it needs the query-plan decoder and
	// a SQL unparser, so a non-zero value is reported as unsupported rather than silently dropped.
	WhereLen int32
}

// DecodeAlterTbReq reads the body of a TDMT_VND_ALTER_TABLE metadata record, which is the scope
// tEncodeSVAlterTbReq wrote -- SMsgHead excluded, exactly as the C hands it over (processAlterTable
// steps over sizeof(SMsgHead) and decodes the rest, clientRawBlockJson.c:761-764).
func DecodeAlterTbReq(body []byte) (*AlterTbReq, error) {
	d := wire.NewDecoder(body)
	d.Start()
	r := &AlterTbReq{
		// tbName goes through tDecodeCStr, which puts no requirement on the payload beyond that it is
		// cut at its first terminator (tmsg.c:22881).
		TbName: d.CStr(),
		Action: d.I8(),
	}
	d.I32() // the head colId, which the legacy actions hand to their tags and the renderer prints nowhere
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: alter table: %w", err)
	}
	var err error
	switch r.Action {
	case AlterAddColumn, AlterAddTag:
		if r.ColName, r.Type, r.Bytes, err = decodeAlterColumn(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterDropColumn, AlterDropTag:
		if r.ColName, err = decodeAlterColName(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterUpdateColumnBytes:
		if r.ColName, err = decodeAlterColName(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		r.ColModType = types.Type(d.I8())
		r.ColModBytes = d.I32v()
		if err := d.Err(); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterUpdateColumnName, AlterUpdateTagName:
		if r.ColName, err = decodeAlterColName(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		// colNewName is read with tDecodeCStrAndLen and then checked by hand, which rejects both an empty
		// name and one that does not terminate inside its payload (tmsg.c:22915-22924) -- metaAlterTable*
		// copies it into a fixed array.
		if r.ColNewName, err = decodeNameCStr(d, 0); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterUpdateTagVal, AlterUpdateMultiTagVal:
		// The two forms of SET TAG that 3.3 wrote and 3.4 keeps only for wire compatibility (tmsg.c:22658-22768).
		// Both land in the one-entry table list the batch form uses, because the tag values themselves are
		// decoded the same way; the action is left as the wire spelled it, since that is what the renderer
		// prints and the two generations print these differently -- 3.3 renders them flat, 3.4 has no case for
		// them at all. The single-tag version takes its column id from the message head, the multi-tag one from
		// the tag; neither reaches the JSON.
		var tags []UpdatedTagVal
		if r.Action == AlterUpdateTagVal {
			tag, e := decodeLegacyTagVal(d)
			tags = []UpdatedTagVal{tag}
			err = e
		} else {
			tags, err = decodeLegacyTagVals(d)
		}
		if err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		r.Tables = []UpdateTableTagVal{{TbName: r.TbName, Tags: tags}}
	case AlterUpdateMultiTableTagVal:
		if r.Tables, err = decodeUpdateTables(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterUpdateChildTableTagVal:
		if r.MultiTags, err = decodeUpdatedTags(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		if n := d.I32v(); d.Err() == nil {
			if n > 0 {
				r.WhereLen = int32(len(d.Binary()))
			}
		}
		if err := d.Err(); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterUpdateOptions:
		// Nothing of this action is rendered, but its payload gates the fields that follow.
		if d.Err() == nil {
			if d.I8() != 0 {
				d.I32v() // newTTL
			}
			if n := d.I32v(); d.Err() == nil && n > 0 {
				// The blob must be exactly newCommentLen + 1 bytes and terminate at the last one
				// (tmsg.c:23021), because downstream copies strlen bytes out of a buffer of that size.
				b := d.Binary()
				if d.Err() != nil {
					return nil, fmt.Errorf("proto: alter table: %w", d.Err())
				}
				if len(b) != int(n)+1 || b[len(b)-1] != 0 {
					return nil, fmt.Errorf("%w: comment of %d bytes has payload of %d", ErrBadDDL, n+1, len(b))
				}
			}
		}
	case AlterUpdateColumnCompress:
		if r.ColName, err = decodeAlterColName(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		r.Compress = d.U32()
		if err := d.Err(); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterAddColumnWithCompress:
		if r.ColName, r.Type, r.Bytes, err = decodeAlterColumn(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		r.Compress = d.U32()
		if err := d.Err(); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterAlterColumnRef, AlterAlterTagRef:
		if r.ColName, err = decodeAlterColName(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		if r.RefDB, r.RefTable, r.RefCol, err = decodeAlterRefNames(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		d.I8() // refType
		if _, err := decodeBlobCStr(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		if _, err := decodeTerminatedCStr(d); err != nil { // seriesAlias
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterRemoveColumnRef:
		if r.ColName, err = decodeAlterColName(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterAddColumnWithColumnRef:
		if r.ColName, r.Type, r.Bytes, err = decodeAlterColumn(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		if r.RefDB, r.RefTable, r.RefCol, err = decodeAlterRefNames(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		d.I8() // refType
		if _, err := decodeBlobCStr(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		if _, err := decodeTerminatedCStr(d); err != nil { // seriesAlias
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	case AlterAddSeries:
		for i := 0; i < 4; i++ {
			if _, err := decodeTerminatedCStr(d); err != nil {
				return nil, fmt.Errorf("proto: alter table: series name %d: %w", i, err)
			}
		}
		if n := d.I32(); d.Err() == nil && n > 0 {
			// The tag condition has to be exactly n bytes long with its terminator at the end
			// (tmsg.c:23081), because the persistence path re-encodes n bytes from a strlen-sized copy.
			b := d.Binary()
			if d.Err() != nil {
				return nil, fmt.Errorf("proto: alter table: %w", d.Err())
			}
			if len(b) != int(n) || b[len(b)-1] != 0 {
				return nil, fmt.Errorf("%w: series tag condition of %d bytes has payload of %d", ErrBadDDL, n, len(b))
			}
		}
	case AlterRemoveSeries, AlterAddReference, AlterModifyReference, AlterRemoveReference:
		if _, err := decodeTerminatedCStr(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: alias: %w", err)
		}
	case AlterAddTagWithTagRef:
		if r.ColName, r.Type, r.Bytes, err = decodeAlterColumn(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
		if r.RefDB, r.RefTable, r.RefCol, err = decodeAlterRefNames(d); err != nil {
			return nil, fmt.Errorf("proto: alter table: %w", err)
		}
	default:
		// An unknown action carries no payload, which is what makes skipping the rest of the message safe.
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: alter table: %w", err)
	}

	// The optional tails, in order: ctimeMs, source, then the type modifier -- which the encoder writes
	// only for the three add-column actions, and which getLength needs (tmsg.c:23141-23153).
	if !d.IsEnd() {
		d.I64() // ctimeMs
	}
	if !d.IsEnd() {
		d.I8() // source
	}
	switch r.Action {
	case AlterAddColumn, AlterAddColumnWithCompress, AlterAddColumnWithColumnRef:
		if !d.IsEnd() {
			r.TypeMod = d.I32()
			r.HasTypeMod = true
		}
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: alter table: %w", err)
	}
	return r, nil
}

// decodeAlterColName reads the column name that every rename, drop and compress action leads with. It goes
// through tDecodeCStr, so an unterminated payload is cut at the first terminator inside it rather than
// rejected -- the name is only ever printed.
func decodeAlterColName(d *wire.Decoder) (string, error) {
	name := d.CStr()
	if err := d.Err(); err != nil {
		return "", err
	}
	return name, nil
}

// decodeAlterColumn reads the add-column triple: a name, a type byte, the flags the renderer never looks
// at, and a varint width (tmsg.c:22886-22889).
func decodeAlterColumn(d *wire.Decoder) (string, types.Type, int32, error) {
	name := d.CStr()
	typ := types.Type(d.I8())
	d.I8() // flags
	bytes := d.I32v()
	if err := d.Err(); err != nil {
		return "", typ, bytes, err
	}
	return name, typ, bytes, nil
}

// decodeBlobCStr is the guard the SET TAG decoders put on a tDecodeBinary payload that is used as a C
// string (tmsg.c:22683, 22741, 22806): the terminator has to be the last payload byte, and an absent
// payload is refused because the pointer would land on the next field. An empty string -- a payload of
// one terminator byte -- stays legal, which is what separates this from decodeNameCStr.
func decodeBlobCStr(d *wire.Decoder) (string, error) {
	b := d.Binary()
	if d.Err() != nil {
		return "", d.Err()
	}
	if len(b) == 0 || b[len(b)-1] != 0 {
		return "", fmt.Errorf("%w: name field is missing or not terminated", ErrBadDDL)
	}
	return cutAtNUL(b), nil
}

// decodeAlterRefNames reads the three upstream names of a column-reference alter. Each is a
// length-prefixed blob checked the same way (tDecodeAlterRefName, tmsg.c:22862).
func decodeAlterRefNames(d *wire.Decoder) (db, table, col string, err error) {
	if db, err = decodeBlobCStr(d); err != nil {
		return
	}
	if table, err = decodeBlobCStr(d); err != nil {
		return
	}
	col, err = decodeBlobCStr(d)
	return
}

// decodeLegacyTagVal reads one tag in the order the two deprecated SET TAG actions use, where the null
// marker precedes the type (tmsg.c:22686-22692). The column id is not part of it: the single-tag form takes
// that from the message head and the multi-tag one reads a varint just before the tag, which is why the
// count loop consumes it and this one does not.
func decodeLegacyTagVal(d *wire.Decoder) (UpdatedTagVal, error) {
	var tag UpdatedTagVal
	var err error
	if tag.TagName, err = decodeBlobCStr(d); err != nil {
		return tag, err
	}
	tag.IsNull = d.I8() != 0
	tag.TagType = types.Type(d.I8())
	if !tag.IsNull {
		tag.Val = d.Binary()
	}
	return tag, d.Err()
}

// decodeLegacyTagVals reads the second generation's list: a count, then per tag a varint column id and the
// order above (tmsg.c:22726-22754).
func decodeLegacyTagVals(d *wire.Decoder) ([]UpdatedTagVal, error) {
	n := d.I32v()
	if err := tagListBound(d, n); err != nil {
		return nil, err
	}
	tags := make([]UpdatedTagVal, 0, n)
	for i := int32(0); i < n; i++ {
		d.I32v() // colId
		tag, err := decodeLegacyTagVal(d)
		if err != nil {
			return nil, fmt.Errorf("proto: tag %d: %w", i, err)
		}
		tags = append(tags, tag)
	}
	return tags, d.Err()
}

// tagListBound turns a tag count into something safe to preallocate: a negative count is an error rather
// than an empty list, and a count the remaining bytes cannot fill is corruption -- the smallest tag this
// decoder accepts costs two bytes of length prefix and terminator, so remaining/2 is a bound no legal
// message exceeds.
func tagListBound(d *wire.Decoder, n int32) error {
	if d.Err() != nil {
		return d.Err()
	}
	if n < 0 || int(n) > d.Remaining()/2 {
		return fmt.Errorf("%w: %d tags in %d bytes", ErrBadDDL, n, d.Remaining())
	}
	return nil
}

// decodeUpdatedTags reads the current order, used by both multi-table and child-table set-tag actions:
// the regexp flag leads, the type comes before the null marker, and a regexp tag has neither marker nor
// value behind it (tmsg.c:22793-22838).
func decodeUpdatedTags(d *wire.Decoder) ([]UpdatedTagVal, error) {
	n := d.I32v()
	if err := tagListBound(d, n); err != nil {
		return nil, err
	}
	tags := make([]UpdatedTagVal, 0, n)
	for i := int32(0); i < n; i++ {
		tag, err := decodeUpdatedTag(d)
		if err != nil {
			return nil, fmt.Errorf("proto: tag %d: %w", i, err)
		}
		tags = append(tags, tag)
	}
	return tags, d.Err()
}

func decodeUpdatedTag(d *wire.Decoder) (UpdatedTagVal, error) {
	var tag UpdatedTagVal
	tag.HasRegexp = d.I8() != 0
	d.I32v() // colId, not printed
	var err error
	if tag.TagName, err = decodeBlobCStr(d); err != nil {
		return tag, err
	}
	tag.TagType = types.Type(d.I8())
	if tag.HasRegexp {
		if tag.Regexp, err = decodeBlobCStr(d); err != nil {
			return tag, err
		}
		if tag.Repl, err = decodeBlobCStr(d); err != nil {
			return tag, err
		}
		return tag, nil
	}
	tag.IsNull = d.I8() != 0
	if !tag.IsNull {
		tag.Val = d.Binary()
	}
	return tag, d.Err()
}

// decodeUpdateTables reads the multi-table set-tag body: a count, then per table a name read with
// tDecodeCStr and a tag list (tmsg.c:22778-22842).
func decodeUpdateTables(d *wire.Decoder) ([]UpdateTableTagVal, error) {
	n := d.I32v()
	if d.Err() != nil {
		return nil, d.Err()
	}
	if n < 0 || int(n) > d.Remaining()/2 {
		return nil, fmt.Errorf("%w: %d tables in %d bytes", ErrBadDDL, n, d.Remaining())
	}
	if n == 0 {
		return nil, nil
	}
	tables := make([]UpdateTableTagVal, 0, n)
	for i := int32(0); i < n; i++ {
		tb := UpdateTableTagVal{TbName: d.CStr()}
		tags, err := decodeUpdatedTags(d)
		if err != nil {
			return nil, fmt.Errorf("proto: table %d: %w", i, err)
		}
		tb.Tags = tags
		tables = append(tables, tb)
	}
	return tables, d.Err()
}

// AlterField is one entry of SMAlterStbReq.pFields. C allocates the array with the element size chosen by
// alterType -- SField, or SFieldWithOptions when the action is ADD_COLUMN_WITH_COMPRESS_OPTION -- and the
// renderer reaches it through whichever of the two it expects, so the compress word only exists for that
// one action (tmsg.c:1329-1358).
type AlterField struct {
	Name        string
	Type        types.Type
	Bytes       int32
	HasCompress bool
	Compress    uint32
}

// AlterStbReq is SMAlterStbReq (tDeserializeSMAlterStbReq, tmsg.c:1315-1430), the mnode-side alter of a
// super table. TMQ hands it over serialized inside a create-stable record's alterOriData, which is why the
// renderer decodes a fresh copy of it (buildAlterSTableJson, clientRawBlockJson.c:263-269).
type AlterStbReq struct {
	// Name is a full table name -- dbname.tbname -- which the renderer splits before printing it, so the
	// value here keeps the account and database prefixes the mnode stored.
	Name      string
	AlterType int8

	// Fields is what the alter did to the schema: one entry for add and drop and resize, two for a rename
	// (old at 0, new at 1). The renderer refuses a list shorter than the action needs.
	Fields []AlterField

	// TypeMods trails the field list for ADD_COLUMN and ADD_COLUMN_WITH_COMPRESS_OPTION, one int32 per
	// field, and only for the first of them the renderer asks the width question.
	TypeMods []int32

	// NumParents and ParentStbFNames carry the VST inheritance list of ADD_BASE_ON and DROP_BASE_ON, the
	// only alter actions that add anything to the JSON beyond the field list.
	NumParents      int8
	ParentStbFNames []string
}

// DecodeAlterStbReq reads the alterOriData blob of a create-stable record. The blob is a scope of its own
// -- the mnode serialized the request with tSerializeSMAlterStbReq and the client deserializes it from the
// bytes -- so this opens a window rather than reading a field list.
func DecodeAlterStbReq(data []byte) (*AlterStbReq, error) {
	d := wire.NewDecoder(data)
	d.Start()
	r := &AlterStbReq{Name: d.CStrTo(tableFNameCap), AlterType: d.I8()}
	nFields := d.I32()
	if d.Err() != nil {
		return nil, fmt.Errorf("proto: alter stable: %w", d.Err())
	}
	// A field costs six bytes at the least -- a type byte, a fixed width and one byte of name length -- so a
	// count the payload cannot fill is corruption. C allocates the array before it reads anything.
	if nFields < 0 || int(nFields) > d.Remaining()/6 {
		return nil, fmt.Errorf("%w: %d fields in %d bytes", ErrBadDDL, nFields, d.Remaining())
	}
	withCompress := r.AlterType == AlterAddColumnWithCompress
	if nFields > 0 {
		r.Fields = make([]AlterField, 0, nFields)
	}
	for i := int32(0); i < nFields; i++ {
		f := AlterField{Type: types.Type(d.U8()), Bytes: d.I32()}
		// The name goes into a TSDB_COL_NAME_LEN array, and for a resize or a rename this is the only place
		// the column's identity survives, so the capacity check is not optional.
		f.Name = d.CStrTo(colNameCap)
		if withCompress {
			f.HasCompress = true
			f.Compress = d.U32()
		}
		if d.Err() != nil {
			return nil, fmt.Errorf("proto: alter stable: field %d: %w", i, d.Err())
		}
		r.Fields = append(r.Fields, f)
	}
	d.I32() // ttl
	commentLen := d.I32()
	if d.Err() != nil {
		return nil, fmt.Errorf("proto: alter stable: %w", d.Err())
	}
	if commentLen > 0 {
		if _, err := decodeBoundedComment(d, commentLen); err != nil {
			return nil, fmt.Errorf("proto: alter stable: %w", err)
		}
	}
	if !d.IsEnd() {
		d.I64() // keep
	}
	if !d.IsEnd() {
		if n := d.I32(); d.Err() == nil && n > 0 {
			d.Binary() // the SQL text, which the metadata JSON does not render
		}
	}
	// The type modifiers sit after the SQL, gated the same way, and the decoder reads numOfFields of them
	// regardless of how many the caller had -- the encoder writes that many or nothing at all. Fixed-width,
	// unlike the SExtSchema list a create request carries (tmsg.c:1284).
	if !d.IsEnd() && (r.AlterType == AlterAddColumn || withCompress) {
		if d.I8() == 1 && d.Err() == nil {
			mods, err := decodeFixedTypeMods(d, nFields)
			if err != nil {
				return nil, fmt.Errorf("proto: alter stable: %w", err)
			}
			r.TypeMods = mods
		}
	}
	if r.AlterType == AlterUpdateOptions && !d.IsEnd() {
		d.I8() // secureDelete
		if !d.IsEnd() {
			d.I8() // securityLevel
		}
	}
	if !d.IsEnd() {
		d.I64() // txnId
	}
	if (r.AlterType == AlterAddBaseOn || r.AlterType == AlterDropBaseOn) && !d.IsEnd() {
		r.NumParents = d.I8()
		if d.Err() != nil {
			return nil, fmt.Errorf("proto: alter stable: %w", d.Err())
		}
		if r.NumParents < 0 || int(r.NumParents) > maxVSTParents {
			return nil, fmt.Errorf("%w: %d parents", ErrBadDDL, r.NumParents)
		}
		for i := int8(0); i < r.NumParents && !d.IsEnd(); i++ {
			name := d.CStrTo(tableFNameCap)
			if d.Err() != nil {
				return nil, fmt.Errorf("proto: alter stable: parent %d: %w", i, d.Err())
			}
			r.ParentStbFNames = append(r.ParentStbFNames, name)
		}
	}
	d.End()
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("proto: alter stable: %w", err)
	}
	return r, nil
}
