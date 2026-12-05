// SPDX-License-Identifier: AGPL-3.0-or-later
// The create branches of the metadata renderer: a stable's column and tag schema, and a child table's
// name, its USING stable, and its tag values. Ported from buildCreateTableJson, buildChildElement and
// buildCreateCTableJson (clientRawBlockJson.c:73, :461, :566).

package metajson

import (
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/internal/cjson"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// ErrBadTagList reports a tag value the renderer cannot name or print. The C answers the same cases by
// setting code from terrno, which is usually still success, and stops filling the tag array there; this
// port reports the failure instead, because a record that silently loses its later tags cannot be told
// apart from one that never had them.
var ErrBadTagList = errors.New("metajson: tag values do not match the tag list")

// createTableJSON renders the schema of a super table or a (virtual) normal table. The C signature takes
// the table's suid or uid and never prints it, so it is left out here; what decides the output is the
// schema, the virtual flag, and the two lists that qualify the columns.
//
// extTypeMods is the SExtSchema array, which the wire carries only when the request says it exists. The
// C indexes it by column position without a bound check, so this reads a modifier only while the list
// lasts and treats a missing one as zero.
func createTableJSON(schemaRow, schemaTag *proto.SchemaWrapper, extTypeMods []int32, name string,
	t types.TableType, isVirtual bool, colRef *proto.ColRefList, colCmpr *proto.ColCmprWrapper) (*cjson.Value, error) {
	if schemaRow == nil {
		// buildCreateTableJson refuses a NULL schema row; the request decoders only leave one absent for a
		// table type that has no schema at all.
		return nil, fmt.Errorf("%w: a create record with no column schema", ErrBadMeta)
	}
	json := cjson.NewObject()
	tableType := "normal"
	if t == types.Super {
		tableType = "super"
	}
	json.AddString("type", "create")
	json.AddString("tableType", tableType)
	if isVirtual {
		json.AddBool("isVirtual", true)
	}
	json.AddString("tableName", name)

	columns := json.AddArray("columns")
	for i, col := range schemaRow.Cols {
		column := columns.AddObject("")
		if column == nil {
			return nil, ErrBadMeta
		}
		column.AddString("name", col.Name)
		column.AddNumber("type", float64(col.Type))
		typeMod := int32(0)
		if i < len(extTypeMods) {
			typeMod = extTypeMods[i]
		}
		if length := colLength(col.Type, col.Bytes, typeMod); length > 0 {
			column.AddNumber("length", float64(length))
		}
		// The reference block is keyed by column position, and only a virtual table's columns have one.
		if isVirtual && colRef != nil && i < len(colRef.ColRefs) && colRef.ColRefs[i].HasRef {
			ref := column.AddObject("ref")
			if ref == nil {
				return nil, ErrBadMeta
			}
			r := colRef.ColRefs[i]
			ref.AddString("refDbName", r.RefDB)
			ref.AddString("refTableName", r.RefTable)
			ref.AddString("refColName", r.RefCol)
		}
		column.AddBool("isPrimarykey", col.Flags&proto.ColIsKey != 0)
		alg := colCmpr.AlgForColumn(i, col.Type)
		column.AddString("encode", proto.EncodeName(proto.L1Encoder(alg)))
		column.AddString("compress", proto.CompressName(proto.L2Compressor(alg)))
		column.AddString("level", proto.LevelName(proto.L2Level(alg)))
	}

	tags := json.AddArray("tags")
	if schemaTag != nil {
		for _, col := range schemaTag.Cols {
			tag := tags.AddObject("")
			if tag == nil {
				return nil, ErrBadMeta
			}
			tag.AddString("name", col.Name)
			tag.AddNumber("type", float64(col.Type))
			// A tag's length never consults the type modifiers, so a DECIMAL tag prints without one.
			if length := colLength(col.Type, col.Bytes, 0); length > 0 {
				tag.AddNumber("length", float64(length))
			}
		}
	}
	return json, nil
}

// colLength is getLength (clientRawBlockJson.c:61): the width a schema entry reports, with the variable
// header removed and NCHAR divided down to characters. The value is only printed when it comes out
// positive, which is how a schema narrower than its own header loses the key.
func colLength(t types.Type, bytes int32, typeMod int32) int32 {
	switch {
	case t == types.VarChar || t == types.VarBinary || t == types.Geometry:
		return bytes - varStrHeaderBytes
	case t == types.NChar:
		return (bytes - varStrHeaderBytes) / ncharBytes
	case t == types.Blob || t == types.MediumBlob:
		return bytes - blobStrHeaderBytes
	case t == types.Decimal || t == types.Decimal64:
		return typeMod
	default:
		return 0
	}
}

// The three header widths getLength subtracts, from include/util/types.h: VarDataLenT is two bytes
// (:83), TdUcs4 is four (:95), BlobDataLenT is four (:98).
const (
	varStrHeaderBytes  = 2
	ncharBytes         = 4
	blobStrHeaderBytes = 4
)

// childTableJSON renders a child table batch. The first request becomes the record itself, and a batch
// of more than one repeats the whole list -- the first element included -- under "createList", so a
// consumer that replays the JSON creates every table in the batch exactly once.
func childTableJSON(reqs []proto.CreateTableMeta, nReqs int) (*cjson.Value, error) {
	json := cjson.NewObject()
	json.AddString("type", "create")
	json.AddString("tableType", "child")
	if err := childElement(json, &reqs[0]); err != nil {
		return nil, err
	}
	createList := json.AddArray("createList")
	if createList == nil {
		return nil, ErrBadMeta
	}
	for i := 0; nReqs > 1 && i < nReqs; i++ {
		item := createList.AddObject("")
		if item == nil {
			return nil, ErrBadMeta
		}
		if err := childElement(item, &reqs[i]); err != nil {
			return nil, err
		}
	}
	return json, nil
}

// childElement fills one object with a child table's identity and tag values. The C refuses a request of
// any other kind here rather than read the tag union of, say, a stable (clientRawBlockJson.c:467).
func childElement(json *cjson.Value, req *proto.CreateTableMeta) error {
	if req.Kind != types.Child && req.Kind != types.VirtualCh {
		return fmt.Errorf("%w: table type %d in a child element", ErrBadMeta, req.Kind)
	}
	json.AddString("tableName", req.Name)
	if req.Kind == types.VirtualCh {
		refs := json.AddArray("refs")
		if refs == nil {
			return ErrBadMeta
		}
		for _, r := range req.ColRefs.ColRefs {
			if !r.HasRef {
				continue
			}
			ref := refs.AddObject("")
			if ref == nil {
				return ErrBadMeta
			}
			ref.AddString("colName", r.ColName)
			ref.AddString("refDbName", r.RefDB)
			ref.AddString("refTableName", r.RefTable)
			ref.AddString("refColName", r.RefCol)
		}
	}
	json.AddString("using", req.StbName)
	json.AddNumber("tagNum", float64(req.TagNum))

	tags := json.AddArray("tags")
	if tags == nil {
		return ErrBadMeta
	}
	vals, err := proto.DecodeTags(req.TagData)
	if err != nil {
		// tTagToValArray bounds every entry by the blob's own length and fails on a bad one, which the
		// caller turns into an error for the whole record.
		return fmt.Errorf("%w: %w", ErrBadTagList, err)
	}
	if isJSONTag(req.TagData) {
		// p->nTag == 0 leaves the record as it stands -- an empty tags array and success -- because the C
		// jumps to its end without setting a code.
		if len(vals) == 0 {
			return nil
		}
		tag := tags.AddObject("")
		if tag == nil {
			return ErrBadMeta
		}
		name, err := tagName(req, 0)
		if err != nil {
			return err
		}
		tag.AddString("name", name)
		tag.AddNumber("type", float64(types.JSON))
		tag.AddString("value", tagJSONString(req.TagData))
		return nil
	}

	for i, v := range vals {
		name, err := tagName(req, i)
		if err != nil {
			return err
		}
		tag := tags.AddObject("")
		if tag == nil {
			return ErrBadMeta
		}
		tag.AddString("name", name)
		tag.AddNumber("type", float64(v.Type))
		if v.Type.IsVarLen() {
			if v.Type == types.Blob || v.Type == types.MediumBlob {
				// The C stops the loop without an error: a blob tag truncates the list it is in.
				return nil
			}
			text, cerr := dataToStr(v.Type, v.Val)
			if cerr != nil {
				return cerr
			}
			tag.AddString("value", text)
			continue
		}
		number, nerr := tagNumber(v.Type, v.Val)
		if nerr != nil {
			return nerr
		}
		tag.AddNumber("value", number)
	}
	return nil
}

// tagName is the taosArrayGet followed by a NULL check that pairs each tag value with its name. A value
// with no name at its index is a message that does not describe itself, so this reports it rather than
// printing the empty name the C would have leaked.
func tagName(req *proto.CreateTableMeta, i int) (string, error) {
	if i < 0 || i >= len(req.TagNames) {
		return "", fmt.Errorf("%w: tag %d of %s has no name", ErrBadTagList, i, req.Name)
	}
	return req.TagNames[i], nil
}

// isJSONTag reads the TD_TAG_JSON bit the C tests with tTagIsJson (tdataformat.c:3079) before it looks at
// any entry, so a blob whose flag says json renders as one nested value. The bit is 0x40 (tdataformat.h:431),
// the same one proto/tag.go sets when it writes a JSON tag.
func isJSONTag(blob []byte) bool { return len(blob) > 0 && blob[0]&0x40 != 0 }

// addBaseOn appends the VST inheritance descriptor, which the C only writes when the table inherits from
// something: an empty "baseOn" is still an array, so a record with numParents == 0 gains no key at all.
func addBaseOn(json *cjson.Value, numParents int8, names []string, ownColStart, ownTagStart int16) error {
	if numParents <= 0 {
		return nil
	}
	if err := baseOnArray(json, numParents, names); err != nil {
		return err
	}
	json.AddNumber("ownColStart", float64(ownColStart))
	json.AddNumber("ownTagStart", float64(ownTagStart))
	return nil
}

// baseOnArray lists the parents by bare table name. An unresolved parent reaches the record as an empty
// string -- the mnode leaves the slot set when a suid has no name -- and is skipped, since an empty
// element would replay as `BASE ON ``` and fail to parse.
func baseOnArray(json *cjson.Value, numParents int8, names []string) error {
	arr := json.AddArray("baseOn")
	if arr == nil {
		return ErrBadMeta
	}
	for i := 0; i < int(numParents) && i < len(names); i++ {
		if names[i] == "" {
			continue
		}
		bare, err := bareTableName(names[i])
		if err != nil {
			return fmt.Errorf("metajson: parent name %q: %w", names[i], err)
		}
		arr.AppendString(bare)
	}
	return nil
}
