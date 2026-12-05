// SPDX-License-Identifier: AGPL-3.0-or-later
// The alter branches of the metadata renderer. Two records reach here by different routes: a vnode alter
// arrives as the metadata payload itself, and a super-table alter arrives wrapped in a create-stable
// record's alterOriData field, which is why the entry point for the second one takes a decoded request
// rather than a buffer. Ported from buildAlterSTableJson (clientRawBlockJson.c:258) and from both
// generations of processAlterTable (clientRawBlockWrite.c:653 for 3.3, clientRawBlockJson.c:738 for 3.4).

package metajson

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/internal/cjson"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// ErrNoWhere says the filter of a tag update cannot be turned back into SQL. The C runs the stored
// expression tree through nodesMsgToNode and nodesNodeToSQL to print it; this driver decodes poll
// messages but not plan nodes, so a record that carries a filter has no faithful rendering.
var ErrNoWhere = errors.New("metajson: the WHERE clause of a tag update is not rendered")

// alterStableJSON renders the SMAlterStbReq that an ALTER STABLE hides inside a create-stable record.
// The name it carries is the fully qualified one the mnode stored, so it goes through the same stripping
// the parent list uses before it prints.
func alterStableJSON(req *proto.AlterStbReq) (*cjson.Value, error) {
	if req == nil {
		return nil, fmt.Errorf("%w: an alter record with no request", ErrBadMeta)
	}
	bare, err := bareTableName(req.Name)
	if err != nil {
		return nil, fmt.Errorf("metajson: alter stable name %q: %w", req.Name, err)
	}
	json := cjson.NewObject()
	json.AddString("type", "alter")
	json.AddString("tableType", "super")
	json.AddString("tableName", bare)
	json.AddNumber("alterType", float64(req.AlterType))

	switch req.AlterType {
	case proto.AlterAddTag, proto.AlterAddColumn:
		// The mnode builds one field per alter of this kind, and a record with more would print the first
		// and drop the rest, so the C refuses it outright.
		field, ferr := singleField(req)
		if ferr != nil {
			return nil, ferr
		}
		addFieldColumn(json, field, stbTypeMod(req))
	case proto.AlterAddColumnWithCompress:
		field, ferr := firstField(req)
		if ferr != nil {
			return nil, ferr
		}
		addFieldColumn(json, field, stbTypeMod(req))
		setCompressOption(json, field.Compress)
	case proto.AlterDropTag, proto.AlterDropColumn:
		field, ferr := firstField(req)
		if ferr != nil {
			return nil, ferr
		}
		json.AddString("colName", field.Name)
	case proto.AlterUpdateTagBytes, proto.AlterUpdateColumnBytes:
		field, ferr := singleField(req)
		if ferr != nil {
			return nil, ferr
		}
		json.AddString("colName", field.Name)
		json.AddNumber("colType", float64(field.Type))
		// A width change is reported with no type modifier, so a DECIMAL column loses its scale here.
		if length := colLength(field.Type, field.Bytes, 0); length > 0 {
			json.AddNumber("colLength", float64(length))
		}
	case proto.AlterUpdateTagName, proto.AlterUpdateColumnName:
		if len(req.Fields) < 2 {
			return nil, fmt.Errorf("%w: a rename carries %d fields, two are needed", ErrBadMeta, len(req.Fields))
		}
		json.AddString("colName", req.Fields[0].Name)
		json.AddString("colNewName", req.Fields[1].Name)
	case proto.AlterUpdateColumnCompress:
		field, ferr := firstField(req)
		if ferr != nil {
			return nil, ferr
		}
		json.AddString("colName", field.Name)
		// The stored SField has no compress word, so the alter reuses the width one for it.
		setCompressOption(json, uint32(field.Bytes))
	case proto.AlterAddBaseOn, proto.AlterDropBaseOn:
		if err := baseOnArray(json, req.NumParents, req.ParentStbFNames); err != nil {
			return nil, err
		}
	default:
		// Every other alter type -- the option updates, the series and reference edits -- prints the four
		// header keys and nothing else.
	}
	return json, nil
}

// stbTypeMod is the modifier the alter-stable renderer hands getLength for field zero: the request's own
// list while it lasts. The decoder reads that list only for the two add-column kinds, and C leaves the
// value at zero otherwise, so a resize or a rename never prints a DECIMAL scale.
func stbTypeMod(req *proto.AlterStbReq) int32 {
	if req.AlterType != proto.AlterAddColumn && req.AlterType != proto.AlterAddColumnWithCompress {
		return 0
	}
	if len(req.TypeMods) == 0 {
		return 0
	}
	return req.TypeMods[0]
}

// firstField is taosArrayGet(pFields, 0) with the NULL check that follows it.
func firstField(req *proto.AlterStbReq) (*proto.AlterField, error) {
	if len(req.Fields) == 0 {
		return nil, fmt.Errorf("%w: alter type %d with no field", ErrBadMeta, req.AlterType)
	}
	return &req.Fields[0], nil
}

// singleField is the explicit count check the add and resize branches make before they read field zero.
func singleField(req *proto.AlterStbReq) (*proto.AlterField, error) {
	if len(req.Fields) != 1 {
		return nil, fmt.Errorf("%w: alter type %d carries %d fields", ErrBadMeta, req.AlterType, len(req.Fields))
	}
	return &req.Fields[0], nil
}

// addFieldColumn prints a field's name, type and -- when the width leaves room for one -- its length.
func addFieldColumn(json *cjson.Value, field *proto.AlterField, typeMod int32) {
	json.AddString("colName", field.Name)
	json.AddNumber("colType", float64(field.Type))
	if length := colLength(field.Type, field.Bytes, typeMod); length > 0 {
		json.AddNumber("colLength", float64(length))
	}
}

// tbTypeMod is SVAlterTbReq.typeMod as the renderer reads it: zero unless the record carried the
// modifier tail, which the decoder only walks for the three add-column actions.
func tbTypeMod(req *proto.AlterTbReq) int32 {
	if !req.HasTypeMod {
		return 0
	}
	return req.TypeMod
}

// setCompressOption prints at most one of the three codec keys, the way the C reads a compression word:
// the encoder wins, then the compressor, then the level, and a zero word prints nothing at all.
func setCompressOption(json *cjson.Value, para uint32) {
	if e := proto.L1Encoder(para); e != 0 {
		json.AddString("encode", proto.EncodeName(e))
		return
	}
	if c := proto.L2Compressor(para); c != 0 {
		json.AddString("compress", proto.CompressName(c))
		return
	}
	if l := proto.L2Level(para); l != 0 {
		json.AddString("level", proto.LevelName(l))
	}
}

// alterTableJSON renders one vnode ALTER TABLE record.
//
// The generation decides both the envelope and which actions print anything. 3.3's processAlterTable
// (clientRawBlockWrite.c:653-890) labels the two per-table set-tag forms "child" and every other action
// "normal", always names the table, and has no case at all for the reference actions or for renaming a tag.
// 3.4's (clientRawBlockJson.c:738) replaced the set-tag forms with a batch form that names no table and a
// virtual-stable form, gave the reference actions an empty table type, and dropped the legacy set-tag actions
// from its switch, so a record still carrying one renders as the envelope alone.
func alterTableJSON(req *proto.AlterTbReq, v proto.Version) (*cjson.Value, error) {
	if req == nil {
		return nil, fmt.Errorf("%w: an alter record with no request", ErrBadMeta)
	}
	json := cjson.NewObject()
	json.AddString("type", "alter")

	tableType, tableName := "normal", req.TbName
	switch {
	case !v.AtLeast34():
		if req.Action == proto.AlterUpdateTagVal || req.Action == proto.AlterUpdateMultiTagVal {
			tableType = "child"
		}
	case req.Action == proto.AlterUpdateMultiTableTagVal:
		// The batch form names no single table, so the key is present and empty.
		tableType, tableName = "child", ""
	case req.Action == proto.AlterUpdateChildTableTagVal:
		tableType = "super"
	case req.Action == proto.AlterAlterColumnRef || req.Action == proto.AlterRemoveColumnRef:
		tableType = ""
	}
	json.AddString("tableType", tableType)
	json.AddString("tableName", tableName)
	json.AddNumber("alterType", float64(req.Action))

	if !v.AtLeast34() {
		if err := legacyAlterBody(json, req); err != nil {
			return nil, err
		}
		return json, nil
	}

	switch req.Action {
	case proto.AlterAddColumn, proto.AlterAddColumnWithColumnRef:
		json.AddString("colName", req.ColName)
		json.AddNumber("colType", float64(req.Type))
		if length := colLength(req.Type, req.Bytes, tbTypeMod(req)); length > 0 {
			json.AddNumber("colLength", float64(length))
		}
		if req.Action == proto.AlterAddColumnWithColumnRef {
			json.AddString("refDbName", req.RefDB)
			json.AddString("refTbName", req.RefTable)
			json.AddString("refColName", req.RefCol)
		}
	case proto.AlterAddColumnWithCompress:
		json.AddString("colName", req.ColName)
		json.AddNumber("colType", float64(req.Type))
		if length := colLength(req.Type, req.Bytes, tbTypeMod(req)); length > 0 {
			json.AddNumber("colLength", float64(length))
		}
		setCompressOption(json, req.Compress)
	case proto.AlterDropColumn:
		json.AddString("colName", req.ColName)
	case proto.AlterUpdateColumnBytes:
		json.AddString("colName", req.ColName)
		json.AddNumber("colType", float64(req.ColModType))
		if length := colLength(req.ColModType, req.ColModBytes, tbTypeMod(req)); length > 0 {
			json.AddNumber("colLength", float64(length))
		}
	case proto.AlterUpdateColumnName, proto.AlterUpdateTagName:
		json.AddString("colName", req.ColName)
		json.AddString("colNewName", req.ColNewName)
	case proto.AlterUpdateMultiTableTagVal:
		if len(req.Tables) == 0 {
			return nil, fmt.Errorf("%w: a multi-table tag update names no table", ErrBadMeta)
		}
		tables := json.AddArray("tables")
		if tables == nil {
			return nil, ErrBadMeta
		}
		for _, table := range req.Tables {
			obj := tables.AddObject("")
			if obj == nil {
				return nil, ErrBadMeta
			}
			obj.AddString("tableName", table.TbName)
			tags := obj.AddArray("tags")
			if tags == nil {
				return nil, ErrBadMeta
			}
			for _, tag := range table.Tags {
				if err := updatedTagVal(tags, tag); err != nil {
					return nil, err
				}
			}
		}
	case proto.AlterUpdateChildTableTagVal:
		if len(req.MultiTags) == 0 {
			return nil, fmt.Errorf("%w: a child-table tag update names no tag", ErrBadMeta)
		}
		tags := json.AddArray("tags")
		if tags == nil {
			return nil, ErrBadMeta
		}
		for _, tag := range req.MultiTags {
			if err := updatedTagVal(tags, tag); err != nil {
				return nil, err
			}
		}
		if req.WhereLen > 0 {
			return nil, ErrNoWhere
		}
	case proto.AlterUpdateColumnCompress:
		json.AddString("colName", req.ColName)
		setCompressOption(json, req.Compress)
	case proto.AlterAlterColumnRef:
		json.AddString("colName", req.ColName)
		json.AddString("refDbName", req.RefDB)
		json.AddString("refTbName", req.RefTable)
		json.AddString("refColName", req.RefCol)
	case proto.AlterRemoveColumnRef:
		json.AddString("colName", req.ColName)
	default:
		// The series, reference and option actions carry no field the record prints.
	}
	return json, nil
}

// legacyAlterBody renders the body of a 3.3-era ALTER TABLE record -- the switch at
// clientRawBlockWrite.c:694-880. The actions are the same ids the current format uses, but the set-tag ones
// print flat (a single tag as top-level keys, a list of them as a "tags" array), and the width of an added
// or resized column is reported whenever the type is a variable one, without the "> 0" test added later.
// Nothing here consults a type modifier, which this generation's length arithmetic does not know about.
func legacyAlterBody(json *cjson.Value, req *proto.AlterTbReq) error {
	switch req.Action {
	case proto.AlterAddColumn:
		addLegacyColumn(json, req.ColName, req.Type, req.Bytes)
	case proto.AlterAddColumnWithCompress:
		addLegacyColumn(json, req.ColName, req.Type, req.Bytes)
		setCompressOption(json, req.Compress)
	case proto.AlterDropColumn:
		json.AddString("colName", req.ColName)
	case proto.AlterUpdateColumnBytes:
		json.AddString("colName", req.ColName)
		json.AddNumber("colType", float64(req.ColModType))
		addLegacyColumnLength(json, req.ColModType, req.ColModBytes)
	case proto.AlterUpdateColumnName:
		json.AddString("colName", req.ColName)
		json.AddString("colNewName", req.ColNewName)
	case proto.AlterUpdateTagVal:
		tags, err := legacyTags(req)
		if err != nil {
			return err
		}
		tag := tags[0]
		json.AddString("colName", tag.TagName)
		return legacyTagValue(json, tag, true)
	case proto.AlterUpdateMultiTagVal:
		tags, err := legacyTags(req)
		if err != nil {
			return err
		}
		// An empty list makes the C jump to its cleanup, so the record would come back as the envelope
		// alone; this driver reports it instead.
		list := json.AddArray("tags")
		if list == nil {
			return ErrBadMeta
		}
		for _, tag := range tags {
			member := list.AddObject("")
			if member == nil {
				return ErrBadMeta
			}
			member.AddString("colName", tag.TagName)
			if err := legacyTagValue(member, tag, false); err != nil {
				return err
			}
		}
	case proto.AlterUpdateColumnCompress:
		json.AddString("colName", req.ColName)
		setCompressOption(json, req.Compress)
	default:
		// The tag, option, series and reference actions print no body: renaming a tag and every
		// column-reference action have no case in this switch, and the set-tag list is the batch form's.
	}
	return nil
}

// legacyTags is the one-entry table list the decoder builds for both deprecated set-tag actions, checked
// for holding a tag: a record whose payload decoded to nothing has no name to print.
func legacyTags(req *proto.AlterTbReq) ([]proto.UpdatedTagVal, error) {
	if len(req.Tables) == 0 || len(req.Tables[0].Tags) == 0 {
		return nil, fmt.Errorf("%w: alter type %d carries no tag", ErrBadMeta, req.Action)
	}
	return req.Tables[0].Tags, nil
}

// addLegacyColumn prints an added column: the name, the type, and -- for the three byte-sized string
// types and NCHAR -- the width with the storage header removed.
func addLegacyColumn(json *cjson.Value, name string, t types.Type, bytes int32) {
	json.AddString("colName", name)
	json.AddNumber("colType", float64(t))
	addLegacyColumnLength(json, t, bytes)
}

func addLegacyColumnLength(json *cjson.Value, t types.Type, bytes int32) {
	// The width is printed for these types because of what they are, not because the arithmetic came out
	// positive: a two-byte VARCHAR header leaves nothing, and the C still prints the zero.
	switch t {
	case types.VarChar, types.VarBinary, types.Geometry:
		json.AddNumber("colLength", float64(bytes-varStrHeaderBytes))
	case types.NChar:
		json.AddNumber("colLength", float64((bytes-varStrHeaderBytes)/ncharBytes))
	}
}

// legacyTagValue prints the value half of a set-tag entry: the marker first, since an empty JSON object
// turns a not-null record into a null one, then the value for everything that is not null, then colValueNull.
// The multi-tag action passes allowJSON false, which is the C's outright refusal of a JSON tag there.
func legacyTagValue(obj *cjson.Value, tag proto.UpdatedTagVal, allowJSON bool) error {
	null := tag.IsNull
	if tag.TagType == types.JSON {
		if !allowJSON {
			return fmt.Errorf("%w: a multi-tag update of a JSON tag", ErrBadValue)
		}
		empty, err := jsonTagEmpty(tag.Val)
		if err != nil {
			return err
		}
		null = null || empty
	}
	if !null {
		if tag.TagType == types.JSON {
			// The blob has to carry the JSON flag itself; a tag declared JSON whose bytes are an ordinary
			// list has no faithful rendering, because tTagIsJson makes the C abandon the record.
			if !isJSONTag(tag.Val) {
				return fmt.Errorf("%w: tag %q is typed JSON but stored as a list", ErrBadValue, tag.TagName)
			}
			obj.AddString("colValue", tagJSONString(tag.Val))
		} else {
			text, err := dataToStr(tag.TagType, tag.Val)
			if err != nil {
				return err
			}
			obj.AddString("colValue", text)
		}
	}
	obj.AddBool("colValueNull", null)
	return nil
}

// jsonTagEmpty reads STag.nTag (include/common/tdataformat.h:320: flags, len, nTag, ver) the way the C
// casts the blob and looks at the field, without walking the entries -- so a list the tag decoder cannot
// parse still answers the null question the same way the server's client does.
func jsonTagEmpty(blob []byte) (bool, error) {
	const nTagOffset = 3
	if len(blob) < nTagOffset+2 {
		return false, fmt.Errorf("%w: a json tag blob of %d bytes", ErrBadValue, len(blob))
	}
	return binary.LittleEndian.Uint16(blob[nTagOffset:]) == 0, nil
}

// updatedTagVal adds one entry of a tag-value list: the name, then either the regular expression that
// replaces the value or the value itself, then -- only on the value branch -- the null flag. A regular
// expression suppresses colValueNull entirely, which is how a consumer tells the two forms apart.
func updatedTagVal(tags *cjson.Value, tag proto.UpdatedTagVal) error {
	member := tags.AddObject("")
	if member == nil {
		return ErrBadMeta
	}
	member.AddString("colName", tag.TagName)
	if tag.HasRegexp {
		member.AddString("regexp", tag.Regexp)
		member.AddString("replacement", tag.Repl)
		return nil
	}
	if !tag.IsNull {
		text, err := dataToStr(tag.TagType, tag.Val)
		if err != nil {
			return err
		}
		member.AddString("colValue", text)
	}
	member.AddBool("colValueNull", tag.IsNull)
	return nil
}
