package proto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// The metadata goldens come from ./gen/golden_create.py, a Python transcription of
// tEncodeSTableMetaRsp and its friends (tmsg.c:12766, :13120, :13303, tmsg.h:1845, :1886, :1900)
// written without reading this package.

const goldTableInfoMnode = "0000001d00000000110000000264000374310000000000000000000000" // 29 bytes

const goldTableInfoVnode = "0000001d00000007110000000264000374310000010900000000000000" // 29 bytes

// wantMeta is what both the 3.3.6.0-shaped and the 3.4-shaped fixture describe: a child table of
// d.st, three columns and two tags, with per-column options.
func wantMeta() *TableMeta {
	return &TableMeta{
		TableName: "t1", STBName: "st", DBFName: "d",
		DBID: 100, Precision: types.Milli, TableType: types.Child,
		SVer: 5, TVer: 1, SUID: 256, TUID: 512, VgID: 7,
		Columns: []Schema{
			{Type: types.Timestamp, Flags: 0, Bytes: 8, CID: 1, Name: "ts"},
			{Type: types.Float, Flags: 0, Bytes: 4, CID: 2, Name: "cur"},
			{Type: types.VarChar, Flags: 0, Bytes: 16, CID: 3, Name: "note"},
		},
		Tags: []Schema{
			{Type: types.VarChar, Flags: 1, Bytes: 8, CID: 4, Name: "gid"},
			{Type: types.BigInt, Flags: 1, Bytes: 8, CID: 5, Name: "loc"},
		},
		Exts: []SchemaExt{
			{CID: 1, Compress: 0x0100},
			{CID: 2, Compress: 0x0100},
			{CID: 3, Compress: 0x0100},
		},
	}
}

// The goldens below are what `./gen/golden_create.py` prints, placed by `./gen/golden_apply.py`.
// Do not retype them: two rounds of hand-transcription of these strings each introduced a nibble
// error that a test then failed to notice, which is why the generator emits Go text at all.
const goldMeta336 = "8600000003743100037374000264006400000000000000020000000300000000" +
	"0205000000010000000001000000000000000200000000000007000000090010" +
	"020374730006000804046375720008002006056e6f7465000801100804676964" +
	"000501100a046c6f630002000100000000000004000100000000000006000100" +
	"00000000000000000000" // 138 bytes

const goldMeta344 = "a500000003743100037374000264006400000000000000020000000300000000" +
	"0205000000010000000001000000000000000200000000000007000000090010" +
	"020374730006000804046375720008002006056e6f7465000801100804676964" +
	"000501100a046c6f630002000100000000000004000100000000000006000100" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"000000000000000000" // 169 bytes

const goldMetaVirtual = "ad00000003763100037673000264006400000000000000010000000200000001" +
	"0901000000020000000700000000000000080000000000000003000000090010" +
	"0203747300060008040463757200080110060467696400020001000000000000" +
	"0400010000000000000102000000010100047372630003737400037473000002" +
	"000b000000630000000000000005010100000001030004737263000373740004" +
	"6769640000000000000200000001000000" // 177 bytes

// TestDecodeTableMetaBothGenerations is the whole point of the single lenient decoder: one reply
// shape per release, one Go type for both. The 3.4 reply's extra thirteen bytes (series count, the
// inheritor marker, and the two reference counts repeated) are not modelled, and not reading them
// must not change what is read.
func TestDecodeTableMetaBothGenerations(t *testing.T) {
	want := wantMeta()
	for _, tt := range []struct{ name, hex string }{
		{"3.3.6.0", goldMeta336},
		{"3.4.4.2", goldMeta344},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DecodeTableMeta(mustHex(t, tt.hex))
			if err != nil {
				t.Fatalf("DecodeTableMeta: %v", err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("DecodeTableMeta() =\n%+v\nwant\n%+v\ncolumns %+v / %+v\ntags %+v / %+v exts %+v / %+v",
					got, want, got.Columns, want.Columns, got.Tags, want.Tags, got.Exts, want.Exts)
			}
		})
	}
}

func TestDecodeTableMetaVirtual(t *testing.T) {
	// A virtual child table is the only shape carrying column references, and the only reply long
	// enough to exercise every optional section: extended schemas, the virtual-stable marker,
	// references, rversion, ownerId, flag, secureDelete, tag references.
	got, err := DecodeTableMeta(mustHex(t, goldMetaVirtual))
	if err != nil {
		t.Fatalf("DecodeTableMeta: %v", err)
	}
	want := &TableMeta{
		TableName: "v1", STBName: "vs", DBFName: "d",
		DBID: 100, Precision: types.Micro, TableType: types.VirtualCh,
		SVer: 1, TVer: 2, RVer: 11, SUID: 7, TUID: 8, VgID: 3,
		OwnerID: 99, Flag: 5, VirtualStb: true,
		Columns: []Schema{
			{Type: types.Timestamp, Flags: 0, Bytes: 8, CID: 1, Name: "ts"},
			{Type: types.Float, Flags: 0, Bytes: 4, CID: 2, Name: "cur"},
		},
		Tags: []Schema{{Type: types.VarChar, Flags: 1, Bytes: 8, CID: 3, Name: "gid"}},
		Exts: []SchemaExt{{CID: 1, Compress: 0x0100}, {CID: 2, Compress: 0x0100}},
		ColRefs: []ColRef{
			{HasRef: true, ID: 1, RefDB: "src", RefTable: "st", RefCol: "ts"},
			{HasRef: false, ID: 2},
		},
		TagRefs: []ColRef{{HasRef: true, ID: 3, RefDB: "src", RefTable: "st", RefCol: "gid"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("DecodeTableMeta() =\n%+v\nwant\n%+v\ncolumns %+v colRefs %+v tagRefs %+v",
			got, want, got.Columns, got.ColRefs, got.TagRefs)
	}
}

// metaBody writes the head of an STableMetaRsp so a test can state one field it wants wrong without
// hand-counting byte offsets in a golden.
func metaBody(numTags, numCols int32, ttype types.TableType, cols, tags []Schema) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr("d.t1")
	e.CStr("d.st")
	e.CStr("d")
	e.I64(100)
	e.I32(numTags)
	e.I32(numCols)
	e.I8(0)
	e.I8(int8(ttype))
	e.I32(5)
	e.I32(1)
	e.U64(256)
	e.U64(512)
	e.I32(7)
	for _, s := range cols {
		putSchema(e, s)
	}
	for _, s := range tags {
		putSchema(e, s)
	}
	e.End()
	return e.Bytes()
}

// putSchema mirrors tEncodeSSchema (tmsg.h:1845): type, flags, declared bytes, column id, name.
func putSchema(e *wire.Encoder, s Schema) {
	e.U8(uint8(s.Type))
	e.I8(s.Flags)
	e.I32v(s.Bytes)
	e.I16v(s.CID)
	e.CStr(s.Name)
}

func oneCol() []Schema {
	return []Schema{{Type: types.Timestamp, Bytes: 8, CID: 1, Name: "ts"}}
}

func TestDecodeTableMetaRejectsBounds(t *testing.T) {
	tests := []struct {
		name  string
		body  []byte
		wants error
	}{
		{
			// 3.4 checks both counts before allocating (tmsg.c:13137), from tdef.h:288 and :385.
			name:  "columns_over_the_limit",
			body:  metaBody(0, maxTableColumns+1, types.Normal, nil, nil),
			wants: ErrBadTableMeta,
		},
		{
			name:  "tags_over_the_limit",
			body:  metaBody(maxTableTags+1, 1, types.Super, oneCol(), nil),
			wants: ErrBadTableMeta,
		},
		{
			name:  "negative_column_count",
			body:  metaBody(0, -1, types.Normal, nil, nil),
			wants: ErrBadTableMeta,
		},
		{
			// A reply that promises a column and does not deliver one is caught by the schema
			// reader running out, not by the count check.
			name:  "column_count_not_delivered",
			body:  metaBody(0, 1, types.Normal, nil, nil),
			wants: ErrShortTableMeta,
		},
		{
			// Only a child table may report no columns, and then no tags either: it inherits both.
			name:  "normal_table_with_no_columns",
			body:  metaBody(1, 0, types.Normal, nil, nil),
			wants: ErrBadTableMeta,
		},
		{
			name:  "child_table_with_tags_and_no_columns",
			body:  metaBody(1, 0, types.Child, nil, nil),
			wants: ErrBadTableMeta,
		},
		{
			// A type outside the table the server knows means the reply came from a release this
			// decoder cannot follow.
			name: "column_of_unknown_type",
			body: metaBody(0, 1, types.Normal,
				[]Schema{{Type: types.Max, Bytes: 1, CID: 1, Name: "x"}}, nil),
			wants: ErrBadTableMeta,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeTableMeta(tt.body); !errors.Is(err, tt.wants) {
				t.Fatalf("DecodeTableMeta error = %v, want %v", err, tt.wants)
			}
		})
	}
}

func TestDecodeTableMetaRejectsTruncation(t *testing.T) {
	full := mustHex(t, goldMeta336)

	// A scope that lies about being longer than the reply: tStartDecode sees pos+n past the buffer
	// and reports ErrMalformed, which belongs with the replies that make no sense.
	over := append([]byte(nil), full...)
	binary.LittleEndian.PutUint32(over, uint32(len(over)+8))
	if _, err := DecodeTableMeta(over); !errors.Is(err, ErrBadTableMeta) {
		t.Errorf("an oversized scope was reported as %v, want ErrBadTableMeta", err)
	}

	// A scope shorter than the fields it holds: a reader running past the scope end is the reply
	// stopping early, which is what ErrShortTableMeta is for.
	under := append([]byte(nil), full...)
	binary.LittleEndian.PutUint32(under, 40)
	if _, err := DecodeTableMeta(under); !errors.Is(err, ErrShortTableMeta) {
		t.Errorf("an undersized scope was reported as %v, want ErrShortTableMeta", err)
	}

	// Cut replies, at every boundary the decoder has to notice.
	for _, cut := range []int{0, 1, 3, 4, 10, 16, 19, 27, 31, 36, 45, 57, 65, 70} {
		if cut >= len(full) {
			continue
		}
		if _, err := DecodeTableMeta(full[:cut]); err == nil {
			t.Errorf("truncating to %d bytes decoded without error", cut)
		}
	}
}

// TestDecodeTableMetaInlineStopsAtTheBody pins why the inline variant exists: an embedded reply has
// no scope of its own, so a decoder over the exact bytes it occupies is what makes IsEnd land in the
// right place.
func TestDecodeTableMetaInlineStopsAtTheBody(t *testing.T) {
	full := mustHex(t, goldMeta336)
	// Drop the four-byte scope prefix: that is the inline form.
	m, err := decodeTableMetaInline(full[4:])
	if err != nil {
		t.Fatalf("decodeTableMetaInline: %v", err)
	}
	if !reflect.DeepEqual(m, wantMeta()) {
		t.Errorf("decodeTableMetaInline() = %+v, want the same fields as the scoped form", m)
	}
	// The scoped form is not the same call: hand it the inline bytes and the first four field bytes
	// are read as a length, which cannot describe what follows.
	if _, err := DecodeTableMeta(full[4:]); err == nil {
		t.Error("DecodeTableMeta accepted a reply with no scope prefix")
	}
}

func TestTableMetaLookup(t *testing.T) {
	m := wantMeta()
	if tag, i, ok := m.TagByName("loc"); !ok || tag.CID != 5 || i != 1 {
		t.Errorf("TagByName(loc) = %+v, %d, %v, want cid 5 at index 1", tag, i, ok)
	}
	if _, i, ok := m.TagByName("nope"); ok || i != -1 {
		t.Errorf("TagByName(nope) = %d, %v, want -1, false", i, ok)
	}
	if col, i, ok := m.ColumnByName("note"); !ok || col.Type != types.VarChar || i != 2 {
		t.Errorf("ColumnByName(note) = %+v, %d, %v, want VARCHAR at index 2", col, i, ok)
	}
	if _, i, ok := m.ColumnByName("gid"); ok || i != -1 {
		t.Errorf("ColumnByName(gid) = %d, %v, want -1, false -- a tag is not a column", i, ok)
	}
}

func TestTableInfoReqEncode(t *testing.T) {
	tests := []struct {
		name string
		req  TableInfoReq
		hex  string
	}{
		{
			// A mnode request: 0000001d contLen (29 = the 8-byte head plus 21 bytes of body),
			// 00000000 vgId, then 11000000 scope of 17, the two names, option 0 (a table name
			// rather than a uid) and autoCreateCtb 0, then the zero transaction id. The table is
			// named on its own, unqualified, with the database in the field before it.
			name: "mnode_by_name",
			req:  TableInfoReq{DBFName: "d", TBName: "t1"},
			hex:  goldTableInfoMnode,
		},
		{
			// A vnode request asking for the metadata a child table would get if it were created:
			// contLen counts the head it sits in (tmsg.c:13536), and vgId is network order too.
			name: "vnode_auto_create",
			req:  TableInfoReq{DBFName: "d", TBName: "t1", VgID: 7, AutoCreateCtb: true, TxnID: 9},
			hex:  goldTableInfoVnode,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.req.Encode()
			if want := mustHex(t, tt.hex); !bytes.Equal(got, want) {
				t.Errorf("Encode()\n got %x\nwant %x", got, want)
			}
			// The head is the only part of a request the transport does not build, so check its
			// arithmetic directly: contLen is the whole message, big-endian, head included.
			if n := int(binary.BigEndian.Uint32(got[:4])); n != len(got) {
				t.Errorf("contLen = %d, message is %d bytes", n, len(got))
			}
			if n := int(binary.LittleEndian.Uint32(got[8:12])); n != len(got)-12 {
				t.Errorf("scope length = %d, body is %d bytes", n, len(got)-12)
			}
		})
	}
}

// TestEncodeTableMetaBothGenerations is the reply-side half of what the lenient decoder claims: one
// TableMeta, and tail deciding which release's bytes come out. The goldens are the generator's own
// transcription of tEncodeSTableMetaRsp (tmsg.c:12766, tag tmsg.c:6316), written without reading this
// file, so matching them is matching the C rather than matching this encoder to itself.
func TestEncodeTableMetaBothGenerations(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		tail bool
	}{
		{"3.3.6.0", goldMeta336, false},
		{"3.4.4.2", goldMeta344, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			full := mustHex(t, tt.hex)

			got, err := EncodeTableMeta(wantMeta(), tt.tail)
			if err != nil {
				t.Fatalf("EncodeTableMeta: %v", err)
			}
			if !bytes.Equal(got, full) {
				t.Errorf("EncodeTableMeta()\n got %x\nwant %x", got, full)
			}

			// What the fake server actually does: read a reply shape, hand back the same one.
			m, err := DecodeTableMeta(full)
			if err != nil {
				t.Fatalf("DecodeTableMeta: %v", err)
			}
			again, err := EncodeTableMeta(m, tt.tail)
			if err != nil {
				t.Fatalf("EncodeTableMeta after decode: %v", err)
			}
			if !bytes.Equal(again, full) {
				t.Errorf("decode then encode changed the reply\n got %x\nwant %x", again, full)
			}
			if n := int(binary.LittleEndian.Uint32(got)); n != len(got)-4 {
				t.Errorf("scope length = %d, body is %d bytes", n, len(got)-4)
			}
		})
	}

	// The tail is a fixed 31 bytes for a table with no references: rversion, ownerId, flag,
	// secureDelete, numOfTagRefs, numOfSeries, hasInheritors and the two counts repeated
	// (tmsg.c:12800-12840). Anything else about the two goldens would mean the fields before the tail
	// were written differently, which is the bug worth catching here.
	if d := len(mustHex(t, goldMeta344)) - len(mustHex(t, goldMeta336)); d != 31 {
		t.Errorf("the 3.4 tail is %d bytes, want 31", d)
	}
}

// TestEncodeTableMetaVirtual covers the one shape the tail cannot describe: a virtual table's 3.4 reply
// repeats its reference counts and then writes extension entries, filter conditions and a marker
// (tmsg.c:12833-12853) that no decoder here reads. Refusing is what stops the encoder from writing
// counts that lie about the bytes after them.
func TestEncodeTableMetaVirtual(t *testing.T) {
	full := mustHex(t, goldMetaVirtual)
	v, err := DecodeTableMeta(full)
	if err != nil {
		t.Fatalf("DecodeTableMeta: %v", err)
	}
	if _, err := EncodeTableMeta(v, true); !errors.Is(err, ErrUnencodableMeta) {
		t.Errorf("a virtual table's 3.4 reply was encoded as %x, want a refusal", err)
	}

	// The 3.3.6.0 shape is the modelled prefix, so past its own scope length it has to be the front of
	// the 3.4 fixture -- same fields, same order, no invented bytes.
	head, err := EncodeTableMeta(v, false)
	if err != nil {
		t.Fatalf("EncodeTableMeta without the tail: %v", err)
	}
	if !bytes.HasPrefix(full[4:], head[4:]) {
		t.Errorf("the 3.3.6.0-shaped reply is not a prefix of the golden\n got %x\nof   %x", head[4:], full[4:])
	}
	back, err := DecodeTableMeta(head)
	if err != nil {
		t.Fatalf("DecodeTableMeta of the reply td-go wrote: %v", err)
	}
	// Four fields live in the tail -- the reference version, the owner, the privilege byte, and the tag
	// references, which 3.3.6.0 has no section for at all (tag tmsg.c:6349) -- so a round trip through a
	// 3.3.6.0-shaped reply loses them and nothing else.
	if back.RVer != 0 || back.OwnerID != 0 || back.Flag != 0 || back.TagRefs != nil {
		t.Errorf("a reply with no tail decoded back rver %d owner %d flag %d tagRefs %+v, want all empty",
			back.RVer, back.OwnerID, back.Flag, back.TagRefs)
	}
	want := *v
	want.RVer, want.OwnerID, want.Flag, want.TagRefs = 0, 0, 0, nil
	if !reflect.DeepEqual(back, &want) {
		t.Errorf("the prefix round trip changed the metadata:\n got %+v\nwant %+v", back, &want)
	}
}

func TestEncodeTableMetaRejects(t *testing.T) {
	base := wantMeta()
	with := func(f func(m *TableMeta)) *TableMeta {
		m := *base
		m.Columns = append([]Schema(nil), base.Columns...)
		m.Tags = append([]Schema(nil), base.Tags...)
		m.Exts = append([]SchemaExt(nil), base.Exts...)
		f(&m)
		return &m
	}
	wideTags := make([]Schema, maxTableTags+1)
	for i := range wideTags {
		wideTags[i] = Schema{Type: types.VarChar, Flags: 1, Bytes: 8, CID: int16(10 + i), Name: "t"}
	}

	tests := []struct {
		name string
		m    *TableMeta
		tail bool
	}{
		{
			// The same rule the decoder applies (tmsg.c:13139-13145): only a child table with no tags
			// may inherit its columns from a stable.
			name: "normal_table_with_no_columns",
			m:    with(func(m *TableMeta) { m.Columns, m.Exts = nil, nil; m.TableType = types.Normal }),
		},
		{
			name: "tags_over_the_limit",
			m:    with(func(m *TableMeta) { m.Tags = wideTags; m.TableType = types.Super }),
		},
		{
			// References exist only on a virtual table, so a reply that names them on a child is one no
			// server sent.
			name: "column_references_on_a_child",
			m:    with(func(m *TableMeta) { m.ColRefs = []ColRef{{ID: 1, HasRef: true}} }),
		},
		{
			name: "tag_references_on_a_child",
			m:    with(func(m *TableMeta) { m.TagRefs = []ColRef{{ID: 4, HasRef: true}} }),
		},
		{
			// Extended schemas are read for the column types that have them (tcol.c:382), so options on a
			// system table would be written nowhere and read back as a reference count.
			name: "extended_schemas_on_a_type_without_them",
			m: with(func(m *TableMeta) {
				m.TableType = types.System
				m.Columns = []Schema{{Type: types.Timestamp, Bytes: 8, CID: 1, Name: "ts"}}
				m.Exts = []SchemaExt{{CID: 1, Compress: 0x0100}}
			}),
		},
		{
			name: "too_few_extended_schemas",
			m:    with(func(m *TableMeta) { m.Exts = m.Exts[:2] }),
		},
		{
			// A type outside the table the server has codecs for is refused on the way in
			// (tmsg.h:1879), so it cannot be written on the way out either.
			name: "column_of_unknown_type",
			m: with(func(m *TableMeta) {
				m.Columns = []Schema{{Type: types.Max, Bytes: 1, CID: 1, Name: "x"}}
				m.Exts = nil
			}),
		},
		{
			name: "virtual_table_with_the_tail",
			m:    with(func(m *TableMeta) { m.TableType = types.Virtual }),
			tail: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := EncodeTableMeta(tt.m, tt.tail); !errors.Is(err, ErrUnencodableMeta) {
				t.Fatalf("EncodeTableMeta error = %v, want %v", err, ErrUnencodableMeta)
			}
		})
	}
}

// TestDecodeTableInfoReq is the server-side half of the request: what the fake reads to know which
// table a driver wants metadata for, and which vgroup it thinks that table lives in.
func TestDecodeTableInfoReq(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		want TableInfoReq
	}{
		{"mnode_by_name", goldTableInfoMnode, TableInfoReq{DBFName: "d", TBName: "t1"}},
		{
			"vnode_auto_create", goldTableInfoVnode,
			TableInfoReq{DBFName: "d", TBName: "t1", VgID: 7, AutoCreateCtb: true, TxnID: 9},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			full := mustHex(t, tt.hex)
			got, err := DecodeTableInfoReq(full)
			if err != nil {
				t.Fatalf("DecodeTableInfoReq: %v", err)
			}
			if !reflect.DeepEqual(got, &tt.want) {
				t.Errorf("DecodeTableInfoReq() = %+v, want %+v", got, tt.want)
			}
			// The request a driver writes and the one a server reads have to be the same bytes, since
			// the fake's refusals are only meaningful if it saw what was actually sent.
			if again := got.Encode(); !bytes.Equal(again, full) {
				t.Errorf("re-encoding the request changed it\n got %x\nwant %x", again, full)
			}
		})
	}

	// A request by uid rather than by name is a different lookup, and the field that says so has to
	// survive the trip.
	byUID := TableInfoReq{DBFName: "d", TBName: "512", Option: ReqOptTableUID}
	got, err := DecodeTableInfoReq(byUID.Encode())
	if err != nil {
		t.Fatalf("DecodeTableInfoReq of a uid request: %v", err)
	}
	if got.Option != ReqOptTableUID || got.TBName != "512" {
		t.Errorf("a uid request decoded as %+v", got)
	}
}

func TestDecodeTableInfoReqRejects(t *testing.T) {
	full := mustHex(t, goldTableInfoVnode)
	tests := []struct {
		name string
		body []byte
	}{
		// Too short to hold the head, let alone the names.
		{"no_head", full[:4]},
		{"empty", nil},
		// contLen is the whole message (tmsg.c:13536), so a value that disagrees with the bytes the
		// transport delivered is a framing bug rather than a shorter request.
		{"contLen_short", patchLenBE(full, len(full)-1)},
		{"contLen_long", patchLenBE(full, len(full)+1)},
		// A scope longer than the message it sits in: the reader would run past the reply.
		{"scope_over_bytes", tableInfoReqBody(7, scopeOf("d", "t1", 40))},
		// An option outside the two the server defines (tmsg.h:4549-4550).
		{"unknown_option", tableInfoReqBody(7, scopeOf("d", "t1", 0, 7))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeTableInfoReq(tt.body); !errors.Is(err, ErrBadTableInfoReq) {
				t.Errorf("DecodeTableInfoReq(%x) error = %v, want it to wrap %v", tt.body, err, ErrBadTableInfoReq)
			}
		})
	}

	// A request truncated inside the scope, which is what a driver that mis-counted contLen produces
	// when the bytes are shorter than the scope claims.
	if _, err := DecodeTableInfoReq(patchLenBE(full, 12)); !errors.Is(err, ErrBadTableInfoReq) {
		t.Errorf("a head shorter than the message: error = %v, want it to wrap %v", err, ErrBadTableInfoReq)
	}
}

// tableInfoReqBody puts the inner SMsgHead in front of a body so a test can state the scope and leave
// the framing to one place.
func tableInfoReqBody(vgID int32, scope []byte) []byte {
	out := make([]byte, tableInfoHeadLen+len(scope))
	binary.BigEndian.PutUint32(out, uint32(len(out)))
	binary.BigEndian.PutUint32(out[4:], uint32(vgID))
	copy(out[tableInfoHeadLen:], scope)
	return out
}

// scopeOf writes a table-info scope of the given field values, with wantLen forcing the scope prefix
// away from the truth for the tests that need it to be wrong.
func scopeOf(db, tb string, wantLen int, fields ...uint8) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(db)
	e.CStr(tb)
	for _, f := range fields {
		e.U8(f)
	}
	e.End()
	if wantLen != 0 {
		binary.LittleEndian.PutUint32(e.Bytes(), uint32(wantLen))
	}
	return e.Bytes()
}

// patchLenBE returns a copy of a message with its big-endian contLen set to n.
func patchLenBE(body []byte, n int) []byte {
	out := append([]byte(nil), body...)
	binary.BigEndian.PutUint32(out, uint32(n))
	return out
}
