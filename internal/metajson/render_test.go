// SPDX-License-Identifier: AGPL-3.0-or-later
// The renderer's expected output, written from source/client/src/clientRawBlockJson.c rather than copied
// from a run: a golden that came from the code it tests would only detect a change in that code. Two
// details make the strings worth reading closely -- a tag's text value carries the quotes dataConverToStr
// wrote into the buffer cJSON then had to escape, and a number prints as an integer whenever the double
// holds one.

package metajson

import (
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/types"
)

func TestMetaCreateStable(t *testing.T) {
	r := stbReq{
		name: "d.meters",
		cols: []col{keyCol(), {t: types.Int, bytes: 4, name: "v"}, strCol("s", 8), ncharCol("n", 4)},
		tags: []col{{t: types.Int, bytes: 4, name: "gid"}, strCol("loc", 10)},
	}.record()
	// The codec words are the per-type defaults, and the length key appears only for the two string
	// columns: an INT's width of 4 is not a length, and neither is a timestamp's.
	const want = `{"type":"create","tableType":"super","tableName":"d.meters","columns":[` +
		`{"name":"ts","type":9,"isPrimarykey":true,"encode":"delta-i","compress":"lz4","level":"medium"},` +
		`{"name":"v","type":4,"isPrimarykey":false,"encode":"simple8b","compress":"lz4","level":"medium"},` +
		`{"name":"s","type":8,"length":8,"isPrimarykey":false,"encode":"disabled","compress":"zstd","level":"medium"},` +
		`{"name":"n","type":10,"length":4,"isPrimarykey":false,"encode":"disabled","compress":"zstd","level":"medium"}` +
		`],"tags":[{"name":"gid","type":4},{"name":"loc","type":8,"length":10}]}`
	assertMeta(t, r, want)
}

func TestMetaCreateStableVariants(t *testing.T) {
	t.Run("virtual", func(t *testing.T) {
		r := stbReq{name: "vs", cols: []col{keyCol()}, virtual: true}.record()
		assertMeta(t, r, `{"type":"create","tableType":"super","isVirtual":true,"tableName":"vs","columns":[`+
			`{"name":"ts","type":9,"isPrimarykey":true,"encode":"delta-i","compress":"lz4","level":"medium"}],`+
			`"tags":[]}`)
	})
	t.Run("zero codec word prints unknown", func(t *testing.T) {
		// A stored word of zero has no encoder, compressor or level, and the printers answer "unknown"
		// for the absent setting instead of omitting the keys.
		r := stbReq{name: "st", cols: []col{keyCol()}, cmpr: []proto.ColCmpr{{ID: 1, Alg: 0}}}.record()
		assertMeta(t, r, `{"type":"create","tableType":"super","tableName":"st","columns":[`+
			`{"name":"ts","type":9,"isPrimarykey":true,"encode":"unknown","compress":"unknown","level":"unknown"}],`+
			`"tags":[]}`)
	})
	t.Run("decimal length needs the type modifier", func(t *testing.T) {
		r := stbReq{
			name:     "dec",
			cols:     []col{keyCol(), {t: types.Decimal, bytes: 16, name: "d"}},
			typeMods: []int32{0, 18},
		}.record()
		// Only the decimal column reports a length, and it reports the scale its modifier carries.
		assertMeta(t, r, `{"type":"create","tableType":"super","tableName":"dec","columns":[`+
			`{"name":"ts","type":9,"isPrimarykey":true,"encode":"delta-i","compress":"lz4","level":"medium"},`+
			`{"name":"d","type":17,"length":18,"isPrimarykey":false,"encode":"disabled","compress":"zstd","level":"medium"}`+
			`],"tags":[]}`)
	})
	t.Run("base on", func(t *testing.T) {
		r := stbReq{
			name: "vst", cols: []col{keyCol()},
			// The empty slot is a parent suid the mnode could not name: nothing is appended for it, and the
			// two offsets trail the list.
			numParents: 2, parentNames: []string{"1.d.parent", ""}, ownCol: 3, ownTag: 1,
		}.record()
		assertMeta(t, r, `{"type":"create","tableType":"super","tableName":"vst","columns":[`+
			`{"name":"ts","type":9,"isPrimarykey":true,"encode":"delta-i","compress":"lz4","level":"medium"}],`+
			`"tags":[],"baseOn":["parent"],"ownColStart":3,"ownTagStart":1}`)
	})
}

func TestMetaCreateChildTable(t *testing.T) {
	tags, err := proto.EncodeTags([]proto.TagVal{
		{CID: 1, Type: types.Int, Val: i32b(7)},
		{CID: 2, Type: types.VarChar, Val: []byte("abc")},
		{CID: 3, Type: types.VarBinary, Val: []byte{0xAB, 0xCD}},
		{CID: 4, Type: types.NChar, Val: ucs4b("中")},
		{CID: 5, Type: types.Bool, Val: []byte{1}},
		{CID: 6, Type: types.Double, Val: f64b(2.25)},
		{CID: 7, Type: types.VarChar, Val: []byte("a\x00bc")},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := createTbRecord(tbReq{
		name: "ct1", kind: types.Child, stb: "meters", tagNum: 7, tagData: tags,
		tagNames: []string{"gid", "loc", "bin", "nch", "ok", "dbl", "nul"},
	})
	// The string forms arrive already quoted, which is why their JSON values carry escaped quotes; the
	// VARBINARY is the upper-case hex spelling of its bytes and the NCHAR went through the converter. The
	// last tag shows what an embedded terminator does: the closing quote is written after it, so the
	// strlen that sizes the buffer drops it.
	const want = `{"type":"create","tableType":"child","tableName":"ct1","using":"meters","tagNum":7,"tags":[` +
		`{"name":"gid","type":4,"value":7},` +
		`{"name":"loc","type":8,"value":"\"abc\""},` +
		`{"name":"bin","type":16,"value":"\"\\xABCD\""},` +
		`{"name":"nch","type":10,"value":"\"中\""},` +
		`{"name":"ok","type":1,"value":1},` +
		`{"name":"dbl","type":7,"value":2.25},` +
		`{"name":"nul","type":8,"value":"\"a"}],"createList":[]}`
	assertMeta(t, r, want)
}

func TestMetaCreateChildTableJSONTag(t *testing.T) {
	tags, err := proto.EncodeJSONTags([]proto.TagVal{
		{Key: "a", Type: types.Double, Val: f64b(1.5)},
		{Key: "b", Type: types.NChar, Val: ucs4b("x")},
		{Key: "c", Type: types.Bool, Val: []byte{0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := createTbRecord(tbReq{
		name: "ctj", kind: types.Child, stb: "meters", tagNum: 1, tagData: tags, tagNames: []string{"j"},
	})
	// One entry, whatever the blob holds: a JSON tag column is a single value whose text is itself JSON,
	// so the nested object is printed as a string.
	assertMeta(t, r, `{"type":"create","tableType":"child","tableName":"ctj","using":"meters","tagNum":1,`+
		`"tags":[{"name":"j","type":15,"value":"{\"a\":1.5,\"b\":\"x\",\"c\":false}"}],"createList":[]}`)
}

func TestMetaCreateChildTableBlobTag(t *testing.T) {
	// A blob tag lives in an SBlobSet rather than inline, and buildChildElement stops the tag list there
	// without failing the record.
	tags, err := proto.EncodeTags([]proto.TagVal{
		{CID: 1, Type: types.VarChar, Val: []byte("first")},
		{CID: 2, Type: types.VarChar, Val: []byte("second")},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Both entries encode identically up to the type byte, which is one byte wide either way, so rewriting
	// the last one leaves every offset in the blob still true.
	at := strings.LastIndexByte(string(tags), byte(types.VarChar))
	if at < 0 {
		t.Fatal("fixture has no variable-width tag to turn into a blob")
	}
	tags[at] = byte(types.Blob)
	r := createTbRecord(tbReq{
		name: "ctb", kind: types.Child, stb: "meters", tagNum: 2, tagData: tags, tagNames: []string{"a", "b"},
	})
	assertMeta(t, r, `{"type":"create","tableType":"child","tableName":"ctb","using":"meters","tagNum":2,`+
		`"tags":[{"name":"a","type":8,"value":"\"first\""},{"name":"b","type":18}],"createList":[]}`)
}

func TestMetaCreateChildBatch(t *testing.T) {
	mk := func(name string, gid int32) tbReq {
		tags, err := proto.EncodeTags([]proto.TagVal{{CID: 1, Type: types.Int, Val: i32b(gid)}})
		if err != nil {
			t.Fatal(err)
		}
		return tbReq{name: name, kind: types.Child, stb: "meters", tagNum: 1, tagData: tags,
			tagNames: []string{"gid"}}
	}
	// A batch repeats the whole list under createList -- the first table included, because the C walks
	// numOfCreateReq from zero -- so a consumer can replay the batch from that key alone.
	r := createTbRecord(mk("c1", 1), mk("c2", 2))
	assertMeta(t, r, `{"type":"create","tableType":"child","tableName":"c1","using":"meters","tagNum":1,`+
		`"tags":[{"name":"gid","type":4,"value":1}],`+
		`"createList":[{"tableName":"c1","using":"meters","tagNum":1,"tags":[{"name":"gid","type":4,"value":1}]},`+
		`{"tableName":"c2","using":"meters","tagNum":1,"tags":[{"name":"gid","type":4,"value":2}]}]}`)

	// One request leaves createList present but empty rather than dropping the key.
	assertMeta(t, createTbRecord(mk("only", 9)),
		`{"type":"create","tableType":"child","tableName":"only","using":"meters","tagNum":1,`+
			`"tags":[{"name":"gid","type":4,"value":9}],"createList":[]}`)
}

func TestMetaCreateVirtualChildRefs(t *testing.T) {
	tags, err := proto.EncodeTags([]proto.TagVal{{CID: 1, Type: types.Int, Val: i32b(4)}})
	if err != nil {
		t.Fatal(err)
	}
	r := createTbRecord(tbReq{
		name: "vct", kind: types.VirtualCh, stb: "meters", tagNum: 1, tagData: tags, tagNames: []string{"gid"},
		refs: []proto.DDLColRef{
			{HasRef: true, ID: 2, ColName: "v", RefDB: "src", RefTable: "up", RefCol: "power"},
			{HasRef: false, ID: 3},
		},
	})
	// The unreferenced column contributes no element: the loop skips it rather than printing an empty ref.
	assertMeta(t, r, `{"type":"create","tableType":"child","tableName":"vct","refs":[`+
		`{"colName":"v","refDbName":"src","refTableName":"up","refColName":"power"}],`+
		`"using":"meters","tagNum":1,"tags":[{"name":"gid","type":4,"value":4}],"createList":[]}`)
}

func TestMetaAlterStable(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  alterStbReq
		want string
	}{
		{
			// The name is stripped of the account and database the mnode stored with it, and the one field
			// the alter added is printed under the same keys a create uses.
			name: "add column",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterAddColumn,
				fields: []proto.AlterField{{Name: "c", Type: types.Int, Bytes: 4}}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":5,"colName":"c","colType":4}`,
		},
		{
			name: "add tag",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterAddTag,
				fields: []proto.AlterField{{Name: "loc", Type: types.VarChar, Bytes: 12}}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":1,"colName":"loc","colType":8,"colLength":10}`,
		},
		{
			// A drop needs the name alone, so the extra field the C stored beside it never reaches the JSON.
			name: "drop tag",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterDropTag,
				fields: []proto.AlterField{{Name: "loc", Type: types.VarChar, Bytes: 12}, {Name: "spare"}}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":2,"colName":"loc"}`,
		},
		{
			name: "rename column",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterUpdateColumnName,
				fields: []proto.AlterField{{Name: "old"}, {Name: "new"}}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":10,"colName":"old","colNewName":"new"}`,
		},
		{
			name: "resize tag",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterUpdateTagBytes,
				fields: []proto.AlterField{{Name: "loc", Type: types.NChar, Bytes: 18}}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":8,"colName":"loc","colType":10,"colLength":4}`,
		},
		{
			// The word carries an encoder, so that is the only key setCompressOption writes.
			name: "column compress option",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterUpdateColumnCompress,
				fields: []proto.AlterField{{Name: "v", Type: types.Int, Bytes: int32(0x01000302)}}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":13,"colName":"v","encode":"simple8b"}`,
		},
		{
			// SFieldWithOptions: the compress word is the field's own, not its width.
			name: "add column with compress",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterAddColumnWithCompress,
				fields: []proto.AlterField{{Name: "v", Type: types.Double, Bytes: 8, HasCompress: true, Compress: 0x000302}}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":14,"colName":"v","colType":7,"compress":"zstd"}`,
		},
		{
			name: "add base on",
			req: alterStbReq{name: "1.d.meters", typ: proto.AlterAddBaseOn, numParents: 1,
				parentNames: []string{"1.d.other"}},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":24,"baseOn":["other"]}`,
		},
		{
			name: "update options prints the header only",
			req:  alterStbReq{name: "1.d.meters", typ: proto.AlterUpdateOptions},
			want: `{"type":"alter","tableType":"super","tableName":"meters","alterType":9}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertMeta(t, alterInCreateReq(tc.req), tc.want)
		})
	}
}

func TestMetaAlterStableDecimalLength(t *testing.T) {
	r := alterInCreateReq(alterStbReq{
		name: "1.d.st", typ: proto.AlterAddColumn,
		fields:   []proto.AlterField{{Name: "d", Type: types.Decimal, Bytes: 16}},
		typeMods: []int32{12},
	})
	assertMeta(t, r, `{"type":"alter","tableType":"super","tableName":"st","alterType":5,`+
		`"colName":"d","colType":17,"colLength":12}`)
}

func TestMetaAlterStableErrors(t *testing.T) {
	v := newVersion(t)
	// The add and resize actions refuse a field list of any length but one, because printing the first and
	// discarding the rest would silently drop part of the DDL.
	two := alterInCreateReq(alterStbReq{name: "1.d.st", typ: proto.AlterAddColumn,
		fields: []proto.AlterField{{Name: "a"}, {Name: "b"}}})
	if _, err := Meta(two, v); !errors.Is(err, ErrBadMeta) {
		t.Errorf("two fields for add column: got %v, want ErrBadMeta", err)
	}
	none := alterInCreateReq(alterStbReq{name: "1.d.st", typ: proto.AlterDropColumn})
	if _, err := Meta(none, v); !errors.Is(err, ErrBadMeta) {
		t.Errorf("no field for drop column: got %v, want ErrBadMeta", err)
	}
	// A name the C cannot split is a refused record: the alter-stable renderer runs tNameFromString and
	// abandons the JSON when it fails.
	bad := alterInCreateReq(alterStbReq{name: "nostartdot", typ: proto.AlterDropColumn,
		fields: []proto.AlterField{{Name: "c"}}})
	if _, err := Meta(bad, v); !errors.Is(err, ErrBadName) {
		t.Errorf("unqualified name: got %v, want ErrBadName", err)
	}
}

func TestMetaAlterTable(t *testing.T) {
	gid := proto.UpdatedTagVal{TagName: "gid", TagType: types.Int, Val: i32b(7)}
	reg := proto.UpdatedTagVal{TagName: "loc", TagType: types.VarChar, HasRegexp: true, Regexp: "^a$", Repl: "b"}
	nul := proto.UpdatedTagVal{TagName: "note", TagType: types.VarChar, IsNull: true}

	for _, tc := range []struct {
		name string
		req  alterTbReq
		want string
	}{
		{
			name: "add column",
			req:  alterTbReq{tb: "ct1", action: proto.AlterAddColumn, col: "c", typ: types.Int, bytes: 4},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":5,"colName":"c","colType":4}`,
		},
		{
			name: "add column with reference",
			req: alterTbReq{tb: "ct1", action: proto.AlterAddColumnWithColumnRef, col: "c",
				typ: types.BigInt, bytes: 8, refDB: "src", refTable: "up", refCol: "p"},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":18,"colName":"c",` +
				`"colType":5,"refDbName":"src","refTbName":"up","refColName":"p"}`,
		},
		{
			name: "add column with compress",
			req: alterTbReq{tb: "ct1", action: proto.AlterAddColumnWithCompress, col: "v",
				typ: types.VarChar, bytes: 10, compress: 0x000201},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":14,"colName":"v",` +
				`"colType":8,"colLength":8,"compress":"zlib"}`,
		},
		{
			name: "drop column",
			req:  alterTbReq{tb: "ct1", action: proto.AlterDropColumn, col: "v"},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":6,"colName":"v"}`,
		},
		{
			// The new width is reported under the new type, which is why colType is 10 for an INT column
			// that became NCHAR(5).
			name: "resize column",
			req:  alterTbReq{tb: "ct1", action: proto.AlterUpdateColumnBytes, col: "s", colModType: types.NChar, colModBytes: 22},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":7,"colName":"s",` +
				`"colType":10,"colLength":5}`,
		},
		{
			name: "rename column",
			req:  alterTbReq{tb: "ct1", action: proto.AlterUpdateColumnName, col: "a", newName: "b"},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":10,"colName":"a","colNewName":"b"}`,
		},
		{
			// A batch of this kind names no single table, so tableName is present and empty, and a value
			// prints through the same text conversion a tag in a create record uses -- which is why an
			// integer tag is the string "7" here.
			name: "set tag on many tables",
			req: alterTbReq{tb: "ignored", action: proto.AlterUpdateMultiTableTagVal,
				tables: []proto.UpdateTableTagVal{
					{TbName: "c1", Tags: []proto.UpdatedTagVal{gid, reg}},
					{TbName: "c2", Tags: []proto.UpdatedTagVal{nul}},
				}},
			want: `{"type":"alter","tableType":"child","tableName":"","alterType":19,"tables":[` +
				`{"tableName":"c1","tags":[{"colName":"gid","colValue":"7","colValueNull":false},{"colName":"loc","regexp":"^a$","replacement":"b"}]},` +
				`{"tableName":"c2","tags":[{"colName":"note","colValueNull":true}]}]}`,
		},
		{
			// 3.4 dropped the two per-table set-tag actions from its switch, so a record still carrying one
			// renders as the envelope alone -- with the wire's own action number, since nothing rewrites it.
			name: "legacy set tag has no 3.4 body",
			req:  alterTbReq{tb: "c1", action: proto.AlterUpdateTagVal, multiTags: []proto.UpdatedTagVal{gid}},
			want: `{"type":"alter","tableType":"normal","tableName":"c1","alterType":4}`,
		},
		{
			// The value branch keeps its null marker, the regexp branch suppresses it entirely.
			name: "set tag on a virtual stable",
			req: alterTbReq{tb: "vst", action: proto.AlterUpdateChildTableTagVal,
				multiTags: []proto.UpdatedTagVal{gid, nul}},
			want: `{"type":"alter","tableType":"super","tableName":"vst","alterType":20,"tags":[` +
				`{"colName":"gid","colValue":"7","colValueNull":false},{"colName":"note","colValueNull":true}]}`,
		},
		{
			// Only the level is set in the word, so it is the only key.
			name: "column compress option",
			req:  alterTbReq{tb: "ct1", action: proto.AlterUpdateColumnCompress, col: "v", compress: 0x000002},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":13,"colName":"v","level":"medium"}`,
		},
		{
			name: "alter a column reference",
			req: alterTbReq{tb: "ct1", action: proto.AlterAlterColumnRef, col: "c",
				refDB: "src", refTable: "up", refCol: "p"},
			want: `{"type":"alter","tableType":"","tableName":"ct1","alterType":16,"colName":"c",` +
				`"refDbName":"src","refTbName":"up","refColName":"p"}`,
		},
		{
			name: "remove a column reference",
			req:  alterTbReq{tb: "ct1", action: proto.AlterRemoveColumnRef, col: "c"},
			want: `{"type":"alter","tableType":"","tableName":"ct1","alterType":17,"colName":"c"}`,
		},
		{
			name: "update options prints the header only",
			req:  alterTbReq{tb: "ct1", action: proto.AlterUpdateOptions},
			want: `{"type":"alter","tableType":"normal","tableName":"ct1","alterType":9}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertMeta(t, tc.req.record(), tc.want)
		})
	}
}

func TestMetaAlterTableLegacy(t *testing.T) {
	v := legacyVersion(t)
	gid := proto.UpdatedTagVal{TagName: "gid", TagType: types.Int, Val: i32b(7)}
	nul := proto.UpdatedTagVal{TagName: "note", TagType: types.VarChar, IsNull: true}
	hex := proto.UpdatedTagVal{TagName: "raw", TagType: types.VarBinary, Val: []byte("ABC")}
	blob := proto.UpdatedTagVal{TagName: "info", TagType: types.JSON, Val: jsonTagBlob(t)}
	empty := proto.UpdatedTagVal{TagName: "info", TagType: types.JSON, Val: emptyJSONTagBlob(t)}

	// 3.3 renders a set tag against the table named in the record, flat, and calls the table type "child"
	// for both of its per-table forms (clientRawBlockWrite.c:678-684).
	assertMetaAt(t, v, alterTbReq{tb: "d0", action: proto.AlterUpdateTagVal, multiTags: []proto.UpdatedTagVal{gid}}.record(),
		`{"type":"alter","tableType":"child","tableName":"d0","alterType":4,`+
			`"colName":"gid","colValue":"7","colValueNull":false}`)
	assertMetaAt(t, v, alterTbReq{tb: "d0", action: proto.AlterUpdateMultiTagVal,
		multiTags: []proto.UpdatedTagVal{gid, nul, hex}}.record(),
		`{"type":"alter","tableType":"child","tableName":"d0","alterType":15,"tags":[`+
			`{"colName":"gid","colValue":"7","colValueNull":false},`+
			`{"colName":"note","colValueNull":true},`+
			`{"colName":"raw","colValue":"\"\\x414243\"","colValueNull":false}]}`)
	// A JSON tag prints as the object its blob holds, and an empty one is the null case the C folds into
	// the marker before it looks at the value (clientRawBlockWrite.c:800-803).
	assertMetaAt(t, v, alterTbReq{tb: "d0", action: proto.AlterUpdateTagVal, multiTags: []proto.UpdatedTagVal{blob}}.record(),
		`{"type":"alter","tableType":"child","tableName":"d0","alterType":4,`+
			`"colName":"info","colValue":"{\"a\":1}","colValueNull":false}`)
	assertMetaAt(t, v, alterTbReq{tb: "d0", action: proto.AlterUpdateTagVal, multiTags: []proto.UpdatedTagVal{empty}}.record(),
		`{"type":"alter","tableType":"child","tableName":"d0","alterType":4,`+
			`"colName":"info","colValueNull":true}`)

	// The width of an added column is printed because of its type, not because the arithmetic left room:
	// a VARCHAR declared two bytes wide -- the header alone -- still gains the key, at zero.
	assertMetaAt(t, v, alterTbReq{tb: "ct1", action: proto.AlterAddColumn, col: "s", typ: types.VarChar, bytes: 2}.record(),
		`{"type":"alter","tableType":"normal","tableName":"ct1","alterType":5,"colName":"s","colType":8,"colLength":0}`)
	// A DECIMAL has no modifier on this path, so no length at all -- the type is outside the four the
	// renderer knows how to shorten.
	assertMetaAt(t, v, alterTbReq{tb: "ct1", action: proto.AlterAddColumn, col: "d", typ: types.Decimal, bytes: 16}.record(),
		`{"type":"alter","tableType":"normal","tableName":"ct1","alterType":5,"colName":"d","colType":17}`)
	// The reference actions and renaming a tag have no case in this generation's switch.
	assertMetaAt(t, v, alterTbReq{tb: "ct1", action: proto.AlterRemoveColumnRef, col: "c"}.record(),
		`{"type":"alter","tableType":"normal","tableName":"ct1","alterType":17}`)
	assertMetaAt(t, v, alterTbReq{tb: "ct1", action: proto.AlterUpdateTagName, col: "a", newName: "b"}.record(),
		`{"type":"alter","tableType":"normal","tableName":"ct1","alterType":3}`)
}

func TestMetaAlterTableLegacyErrors(t *testing.T) {
	v := legacyVersion(t)
	// The multi-tag form refuses an empty list and a JSON tag, which the single-tag form prints.
	empty := alterTbReq{tb: "d0", action: proto.AlterUpdateMultiTagVal}
	if _, err := Meta(empty.record(), v); !errors.Is(err, ErrBadMeta) {
		t.Errorf("empty multi-tag list: got %v, want ErrBadMeta", err)
	}
	jsonTag := proto.UpdatedTagVal{TagName: "info", TagType: types.JSON, Val: jsonTagBlob(t)}
	list := alterTbReq{tb: "d0", action: proto.AlterUpdateMultiTagVal, multiTags: []proto.UpdatedTagVal{jsonTag}}
	if _, err := Meta(list.record(), v); !errors.Is(err, ErrBadValue) {
		t.Errorf("json tag in a multi-tag list: got %v, want ErrBadValue", err)
	}
	// A tag declared JSON whose bytes are an ordinary list fails the flag check the C makes before it
	// converts, so there is nothing to print.
	ordinary := proto.UpdatedTagVal{TagName: "info", TagType: types.JSON,
		Val: tagBlob(t, proto.TagVal{CID: 1, Type: types.Int, Val: i32b(3)})}
	lying := alterTbReq{tb: "d0", action: proto.AlterUpdateTagVal, multiTags: []proto.UpdatedTagVal{ordinary}}
	if _, err := Meta(lying.record(), v); !errors.Is(err, ErrBadValue) {
		t.Errorf("json type over a list blob: got %v, want ErrBadValue", err)
	}
}

func TestMetaAlterTableErrors(t *testing.T) {
	v := newVersion(t)
	// A tag update against a virtual stable carries its filter as an encoded plan node. Rendering that
	// needs the query-plan decoder, so the record is refused rather than printed without its WHERE clause.
	withWhere := alterTbReq{tb: "vst", action: proto.AlterUpdateChildTableTagVal,
		multiTags: []proto.UpdatedTagVal{
			{TagName: "gid", TagType: types.Int, Val: i32b(1)},
		},
		where: []byte{0x01, 0x02}}
	if _, err := Meta(withWhere.record(), v); !errors.Is(err, ErrNoWhere) {
		t.Errorf("where clause: got %v, want ErrNoWhere", err)
	}
	// An empty table list is a record that would replay as a SET TAG over nothing.
	empty := alterTbReq{tb: "x", action: proto.AlterUpdateMultiTableTagVal}
	if _, err := Meta(empty.record(), v); !errors.Is(err, ErrBadMeta) {
		t.Errorf("no tables: got %v, want ErrBadMeta", err)
	}
}

func TestMetaDropAndDelete(t *testing.T) {
	// A dropped stable prints the name the request carries verbatim -- this branch does no stripping --
	// while a delete rebuilds the statement with every identifier backtick-quoted.
	assertMeta(t, dropStbRecord("db.meters"), `{"type":"drop","tableType":"super","tableName":"db.meters"}`)
	assertMeta(t, dropTbRecord("c1", "c2"), `{"type":"drop","tableNameList":["c1","c2"]}`)
	assertMeta(t, deleteRecord("db.t", "ts", 1000, 2000),
		`{"type":"delete","sql":"delete from `+"`db.t`"+` where `+"`ts`"+` >= 1000 and `+"`ts`"+` <= 2000"}`)

	// A backtick inside a server-supplied name is doubled so it cannot close the quote it sits in.
	assertMeta(t, deleteRecord("db`t", "ts", -5, 5),
		`{"type":"delete","sql":"delete from `+"`db``t`"+` where `+"`ts`"+` >= -5 and `+"`ts`"+` <= 5"}`)

	// An empty name is refused: the quoting helper would print two backticks, which is not a name.
	if _, err := Meta(deleteRecord("", "ts", 1, 2), newVersion(t)); !errors.Is(err, ErrBadName) {
		t.Errorf("empty table name: got %v, want ErrBadName", err)
	}
}

func TestBatch(t *testing.T) {
	v := newVersion(t)
	// A record with no branch falls out of the list instead of failing the batch, which is what
	// processBatchMetaToJson does with the NULL that processSimpleMeta leaves behind.
	records := []Record{
		dropStbRecord("st"),
		record(msgtype.VndCreateRsma, []byte("012345678")),
		deleteRecord("db.t", "ts", 1, 2),
	}
	got, err := Batch(records, v)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"tmq_meta_version":"1.0","metas":[` +
		`{"type":"drop","tableType":"super","tableName":"st"},` +
		`{"type":"delete","sql":"delete from ` + "`db.t`" + ` where ` + "`ts`" + ` >= 1 and ` + "`ts`" + ` <= 2"}]}`
	if got != want {
		t.Errorf("batch\n got %q\nwant %q", got, want)
	}

	empty, err := Batch(nil, v)
	if err != nil {
		t.Fatal(err)
	}
	if empty != `{"tmq_meta_version":"1.0","metas":[]}` {
		t.Errorf("empty batch: %s", empty)
	}

	// A record too short to hold its head is a malformed message, not a missing branch.
	short := Record{MsgType: msgtype.VndDropStb, Content: []byte("0123456")}
	if _, err := Batch([]Record{short}, v); !errors.Is(err, ErrShortMeta) {
		t.Errorf("short record: got %v, want ErrShortMeta", err)
	}
}

func TestAutoCreate(t *testing.T) {
	child := func(name string, gid int32) tbReq {
		tags, err := proto.EncodeTags([]proto.TagVal{{CID: 1, Type: types.Int, Val: i32b(gid)}})
		if err != nil {
			t.Fatal(err)
		}
		return tbReq{name: name, kind: types.Child, stb: "st", tagNum: 1, tagData: tags, tagNames: []string{"g"}}
	}
	got, err := AutoCreate(autoCreateBodies(child("a", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"type":"create","tableType":"child","tableName":"a","using":"st","tagNum":1,` +
		`"tags":[{"name":"g","type":4,"value":1}],"createList":[]}`; got != want {
		t.Errorf("auto create\n got %s\nwant %s", got, want)
	}

	got, err = AutoCreate(autoCreateBodies(tbReq{name: "n1", kind: types.Normal, cols: []col{keyCol()}}))
	if err != nil {
		t.Fatal(err)
	}
	// A normal table renders its schema and never reaches the child branch, so no using or tag values
	// follow it.
	if want := `{"type":"create","tableType":"normal","tableName":"n1","columns":[` +
		`{"name":"ts","type":9,"isPrimarykey":true,"encode":"delta-i","compress":"lz4","level":"medium"}],` +
		`"tags":[]}`; got != want {
		t.Errorf("auto create normal\n got %s\nwant %s", got, want)
	}

	// The auto-create path refuses every type the record path renders as a schema, a virtual table of
	// either kind included -- that check is narrower than the one on a metadata record.
	if _, err := AutoCreate(autoCreateBodies(tbReq{name: "v", kind: types.Virtual, cols: []col{keyCol()}})); !errors.Is(err, ErrBadMeta) {
		t.Errorf("virtual table in an auto-create list: got %v, want ErrBadMeta", err)
	}
	if _, err := AutoCreate(nil); !errors.Is(err, ErrNothingToRender) {
		t.Errorf("empty list: got %v, want ErrNothingToRender", err)
	}
}

func TestMetaNoBranch(t *testing.T) {
	v := newVersion(t)
	// A create-table batch with no request in it renders as nothing at all.
	if _, err := Meta(createTbRecord(), v); !errors.Is(err, ErrNothingToRender) {
		t.Errorf("empty create-table batch: got %v, want ErrNothingToRender", err)
	}
	unknown := record(msgtype.VndCreateRsma, []byte("012345678"))
	if _, err := Meta(unknown, v); !errors.Is(err, ErrNothingToRender) {
		t.Errorf("unknown message type: got %v, want ErrNothingToRender", err)
	}
	// A known type whose payload does not parse is an error, not an absent branch.
	truncated := record(msgtype.VndDropStb, []byte("01234567"))
	if _, err := Meta(truncated, v); err == nil {
		t.Error("truncated drop request decoded")
	}
	// The head is what separates a record from raw request bytes, so a payload of exactly eight bytes is
	// empty rather than short -- and an empty request still has to parse.
	if _, err := Meta(Record{MsgType: msgtype.VndDropStb, Content: []byte("01234567")}, v); err == nil {
		t.Error("drop request with no body decoded")
	}
}

func TestDataToStr(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  types.Type
		in   []byte
		want string
		err  bool
	}{
		{name: "bool", typ: types.Bool, in: []byte{2}, want: "true"},
		{name: "tinyint", typ: types.TinyInt, in: []byte{0xfe}, want: "-2"},
		{name: "unsigned int", typ: types.UInt, in: i32b(-1), want: "4294967295"},
		{name: "bigint minimum", typ: types.BigInt, in: i64b(math.MinInt64), want: "-9223372036854775808"},
		// "%e" is six fraction digits and an exponent of at least two, which is not what Go's default
		// float formatting produces for the same value.
		{name: "float", typ: types.Float, in: f32b(1.5), want: "1.500000e+00"},
		{name: "double", typ: types.Double, in: f64b(1e30), want: "1.000000e+30"},
		{name: "timestamp", typ: types.Timestamp, in: i64b(1700000000123), want: "1700000000123"},
		{name: "varchar", typ: types.VarChar, in: []byte("ab"), want: `"ab"`},
		{name: "nchar", typ: types.NChar, in: ucs4b("中文"), want: `"中文"`},
		// The hex spelling means a VARBINARY cannot lose its tail to a terminator the way a VARCHAR can.
		{name: "varbinary", typ: types.VarBinary, in: []byte{0x00, 0x1f, 0xff}, want: `"\x001FFF"`},
		{name: "varchar past terminator", typ: types.VarChar, in: []byte("a\x00bc"), want: `"a`},
		{name: "empty varchar", typ: types.VarChar, in: nil, want: `""`},
		{name: "short int", typ: types.Int, in: []byte{1, 2}, err: true},
		{name: "odd nchar", typ: types.NChar, in: []byte{1, 0, 0}, err: true},
		{name: "nchar surrogate", typ: types.NChar, in: binary.LittleEndian.AppendUint32(nil, 0xd800), err: true},
		{name: "nchar past the last rune", typ: types.NChar, in: binary.LittleEndian.AppendUint32(nil, 0x110000), err: true},
		// A JSON column is not a tag value the renderer can print, and a decimal needs a type modifier the
		// metadata record does not carry.
		{name: "json", typ: types.JSON, in: []byte("x"), err: true},
		{name: "decimal", typ: types.Decimal, in: make([]byte, 16), err: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := dataToStr(tc.typ, tc.in)
			if tc.err {
				if !errors.Is(err, ErrBadValue) {
					t.Fatalf("got %q/%v, want ErrBadValue", got, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestTagNumber(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  types.Type
		in   []byte
		want float64
		err  bool
	}{
		{name: "bool", typ: types.Bool, in: []byte{1}, want: 1},
		{name: "smallint", typ: types.SmallInt, in: []byte{0xff, 0xff}, want: -1},
		{name: "unsigned smallint", typ: types.USmallInt, in: []byte{0xff, 0xff}, want: 65535},
		{name: "bigint", typ: types.BigInt, in: i64b(9007199254740993), want: 9007199254740992},
		{name: "double", typ: types.Double, in: f64b(-2.5), want: -2.5},
		// A NULL tag has no arm of its own in GET_TYPED_DATA, so the macro's default reads the two bytes
		// of a VARSTR length back out of the slot it was copied into.
		{name: "null", typ: types.Null, in: []byte{2, 0}, want: 2},
		{name: "decimal", typ: types.Decimal, in: make([]byte, 16), err: true},
		{name: "short", typ: types.Int, in: []byte{1}, err: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tagNumber(tc.typ, tc.in)
			if tc.err {
				if !errors.Is(err, ErrBadValue) {
					t.Fatalf("got %v/%v, want ErrBadValue", got, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestColLength(t *testing.T) {
	for _, tc := range []struct {
		typ     types.Type
		bytes   int32
		typeMod int32
		want    int32
	}{
		{typ: types.Timestamp, bytes: 8, want: 0},
		{typ: types.VarChar, bytes: 10, want: 8},
		{typ: types.VarBinary, bytes: 5, want: 3},
		{typ: types.Geometry, bytes: 6, want: 4},
		{typ: types.NChar, bytes: 18, want: 4},
		// A width no larger than the header divides down to nothing, which is why the key is skipped
		// rather than printed as zero.
		{typ: types.NChar, bytes: 2, want: 0},
		{typ: types.Blob, bytes: 10, want: 6},
		{typ: types.Decimal, bytes: 16, typeMod: 18, want: 18},
		{typ: types.Int, bytes: 4, want: 0},
	} {
		if got := colLength(tc.typ, tc.bytes, tc.typeMod); got != tc.want {
			t.Errorf("%s bytes=%d mod=%d: got %d, want %d", tc.typ, tc.bytes, tc.typeMod, got, tc.want)
		}
	}
}

func TestBareTableName(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
	}{
		{in: "1.db.tbl", want: "tbl"},
		{in: "a.b.c.d", want: "c.d"},
		// One separator is the quirk: the database step leaves its cursor null, so the table step starts
		// over from the beginning of the name and the whole thing prints.
		{in: "db.tbl", want: "db.tbl"},
		{in: "1.d.t", want: "t"},
	} {
		got, err := bareTableName(tc.in)
		if err != nil {
			t.Errorf("%q: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%q: got %q, want %q", tc.in, got, tc.want)
		}
	}
	for _, bad := range []string{
		"",
		"nodothere",
		"1..t", // an empty database segment
		"1." + strings.Repeat("d", dbNameCap) + ".t",
		"1.d." + strings.Repeat("t", tableNameCap),
	} {
		if got, err := bareTableName(bad); !errors.Is(err, ErrBadName) {
			t.Errorf("%q: got %q/%v, want ErrBadName", bad, got, err)
		}
	}
}

// assertMeta renders one record and compares the whole string, because a renderer that gets key order or
// number spelling wrong is wrong for the consumer replaying it.
func assertMeta(t *testing.T, r Record, want string) {
	t.Helper()
	assertMetaAt(t, newVersion(t), r, want)
}

func assertMetaAt(t *testing.T, v proto.Version, r Record, want string) {
	t.Helper()
	got, err := Meta(r, v)
	if err != nil {
		t.Fatalf("Meta: %v", err)
	}
	if got != want {
		t.Errorf("\n got %s\nwant %s", got, want)
	}
}

// legacyVersion is a 3.3 server, the generation whose ALTER TABLE renderer still has cases for the two
// deprecated set-tag actions and no cases for renaming a tag or touching a reference.
func legacyVersion(t *testing.T) proto.Version {
	t.Helper()
	v, err := proto.ParseVersion("3.3.6.0")
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func tagBlob(t *testing.T, vals ...proto.TagVal) []byte {
	t.Helper()
	b, err := proto.EncodeTags(vals)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func jsonTagBlob(t *testing.T) []byte {
	t.Helper()
	b, err := proto.EncodeJSONTags([]proto.TagVal{{Key: "a", Type: types.Double, Val: f64b(1)}})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// emptyJSONTagBlob is a JSON-flagged tag with no entries, which is what an unset JSON column arrives as.
func emptyJSONTagBlob(t *testing.T) []byte {
	t.Helper()
	b, err := proto.EncodeJSONTags(nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// newVersion is the server generation the fixtures are written for: 3.4, whose create-stable tail is the
// longest. The roll-up shape is the only thing the version decides on these paths, and no fixture uses it.
func newVersion(t *testing.T) proto.Version {
	t.Helper()
	v, err := proto.ParseVersion("3.4.4.2")
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func i32b(v int32) []byte { return binary.LittleEndian.AppendUint32(nil, uint32(v)) }

func i64b(v int64) []byte { return binary.LittleEndian.AppendUint64(nil, uint64(v)) }

func f32b(v float32) []byte { return i32b(int32(math.Float32bits(v))) }

func f64b(v float64) []byte { return i64b(int64(math.Float64bits(v))) }

// ucs4b is how a NCHAR value is stored: four bytes per code point, little-endian.
func ucs4b(s string) []byte {
	var out []byte
	for _, r := range s {
		out = binary.LittleEndian.AppendUint32(out, uint32(r))
	}
	return out
}
