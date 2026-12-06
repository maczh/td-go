package proto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"sort"
	"testing"

	"github.com/maczh/td-go/v3/types"
)

// The STag goldens below come from ./gen/golden_create.py, a Python transcription of tTagNew and
// tPutTagVal (tdataformat.c:3247, :2975) written without reading this package, so agreement means two
// transcriptions of the C agree rather than that one bug matches another.

const goldTagsTimestampVarChar = "001b00020001000000000a02090068e5cf8b010000040803686579" // 27 bytes

const goldTagsLarge = "20b300020001000000000067000208647a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a" +
	"7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a" +
	"7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a" +
	"7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a7a04083c797979797979797979" +
	"7979797979797979797979797979797979797979797979797979797979797979" +
	"79797979797979797979797979797979797979" // 179 bytes

const goldTagsChild = "001a00020001000000000508080273660a052a00000000000000" // 26 bytes

const goldTagsNull = "002000030001000000000a0e02090068e5cf8b010000040000000604f9ffffff" // 32 bytes // filled by ./gen/golden_apply.py

const goldTagsJSON = "402400020001000000001006616c706861000507000000000000000562657461" +
	"00080178" // 36 bytes

func i64(v int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(v))
	return b
}

// checkSTagHeader asserts the invariant tTagValidateHeader (tdataformat.c:3436) enforces on every
// blob the server receives: the self-described length is the whole blob, and only the two known flag
// bits are set.
func checkSTagHeader(t *testing.T, blob []byte, wantTags int, wantFlags uint8) {
	t.Helper()
	if len(blob) < tagHeaderLen {
		t.Fatalf("blob is %d bytes, shorter than the header", len(blob))
	}
	if got := blob[0]; got != wantFlags {
		t.Errorf("flags = %#02x, want %#02x", got, wantFlags)
	}
	if got := binary.LittleEndian.Uint16(blob[1:3]); int(got) != len(blob) {
		t.Errorf("STag.len = %d, blob is %d bytes", got, len(blob))
	}
	if got := binary.LittleEndian.Uint16(blob[3:5]); int(got) != wantTags {
		t.Errorf("STag.nTag = %d, want %d", got, wantTags)
	}
	if got := binary.LittleEndian.Uint32(blob[5:9]); got != tagVersion {
		t.Errorf("STag.ver = %d, want %d", got, tagVersion)
	}
	if got := blob[0] &^ (tagJSON | tagLarge); got != 0 {
		t.Errorf("unknown tag flags %#02x set", got)
	}
}

func TestEncodeTagsGolden(t *testing.T) {
	tests := []struct {
		name      string
		vals      []TagVal
		hex       string
		wantFlags uint8
	}{
		{
			// The caller's order is cid 2 then cid 1; the blob has to be 1 then 2, because tTagGet
			// binary-searches idx[] (tdataformat.c:3380). 001b is flags 00 and len 27, then nTag 0002
			// and ver 01000000, then the one-byte offsets 00 and 0a, then the entries: 02 09 is cid 1
			// (zigzag) of type TIMESTAMP followed by eight raw bytes, 04 08 03 686579 is cid 2,
			// VARCHAR, three length-prefixed bytes.
			name: "sorted_by_cid",
			vals: []TagVal{
				{CID: 2, Type: types.VarChar, Val: []byte("hey")},
				{CID: 1, Type: types.Timestamp, Val: i64(1700000000000)},
			},
			hex:       goldTagsTimestampVarChar,
			wantFlags: 0,
		},
		{
			// 166 value bytes push the offsets past INT8_MAX, so TD_TAG_LARGE (0x20) is set and the
			// table is two bytes wide: 20 b300 0200 01000000 then 0000 6700 (0 and 103).
			name: "large_offsets",
			vals: []TagVal{
				{CID: 1, Type: types.VarChar, Val: bytes.Repeat([]byte("z"), 100)},
				{CID: 2, Type: types.VarChar, Val: bytes.Repeat([]byte("y"), 60)},
			},
			hex:       goldTagsLarge,
			wantFlags: tagLarge,
		},
		{
			// The blob an auto-create write carries: VARCHAR tag 4 and BIGINT tag 5.
			name: "child_table_tags",
			vals: []TagVal{
				{CID: 4, Type: types.VarChar, Val: []byte("sf")},
				{CID: 5, Type: types.BigInt, Val: i64(42)},
			},
			hex:       goldTagsChild,
			wantFlags: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := EncodeTags(tt.vals)
			if err != nil {
				t.Fatalf("EncodeTags: %v", err)
			}
			if want := mustHex(t, tt.hex); !bytes.Equal(got, want) {
				t.Errorf("EncodeTags()\n got %x\nwant %x", got, want)
			}
			checkSTagHeader(t, got, len(tt.vals), tt.wantFlags)
		})
	}
}

// TestEncodeTagsLeavesInputAlone pins the copy: encodeTags sorts a clone, so a caller that keeps its
// tag list in binding order -- stmt2 reuses one list across rows -- does not find it rearranged.
func TestEncodeTagsLeavesInputAlone(t *testing.T) {
	vals := []TagVal{
		{CID: 7, Type: types.Int, Val: i32(1)},
		{CID: 3, Type: types.Int, Val: i32(2)},
	}
	if _, err := EncodeTags(vals); err != nil {
		t.Fatalf("EncodeTags: %v", err)
	}
	if vals[0].CID != 7 || vals[1].CID != 3 {
		t.Errorf("caller's slice was reordered: %d then %d", vals[0].CID, vals[1].CID)
	}
}

func TestEncodeJSONTagsGolden(t *testing.T) {
	// TD_TAG_JSON makes the entries keyed by name, so CID is ignored and Key is written as a
	// NUL-terminated string, sorted by strcmp: alpha before beta. 40 2400 0200 01000000 then the
	// offsets 00 and 10 -- the first entry is 7 bytes of key, one of type, eight of value.
	vals := []TagVal{
		{Key: "beta", Type: types.VarChar, Val: []byte("x")},
		{Key: "alpha", Type: types.BigInt, Val: i64(7)},
	}
	got, err := EncodeJSONTags(vals)
	if err != nil {
		t.Fatalf("EncodeJSONTags: %v", err)
	}
	want := mustHex(t, goldTagsJSON)
	if !bytes.Equal(got, want) {
		t.Errorf("EncodeJSONTags()\n got %x\nwant %x", got, want)
	}
	checkSTagHeader(t, got, len(vals), tagJSON)
}

// TestEncodeTagsPassesValueBytesVerbatim covers the rule the package header states: the encoder adds
// no NUL and trims nothing, so a driver that must reproduce libtaos' stored bytes -- including a
// trailing NUL on a VARCHAR -- can hand them over as they are.
func TestEncodeTagsPassesValueBytesVerbatim(t *testing.T) {
	raw := []byte{0x00, 'a', 0xff, 0x00, 'b'}
	got, err := EncodeTags([]TagVal{{CID: 1, Type: types.VarBinary, Val: raw}})
	if err != nil {
		t.Fatalf("EncodeTags: %v", err)
	}
	if !bytes.Contains(got, raw) {
		t.Errorf("value bytes %x not present verbatim in %x", raw, got)
	}
	// The length prefix says five, not four: no truncation at the embedded NUL, which is what
	// distinguishes tPutBinary from the tPutCStr used for a JSON key.
	if !bytes.Contains(got, append([]byte{0x05}, raw...)) {
		t.Errorf("no 5-byte length prefix ahead of the value in %x", got)
	}
}

// TestEncodeTagsNullTagWidth covers the one type whose tag slot is not its block width:
// tDataTypes[TSDB_DATA_TYPE_NULL].bytes is two (ttypes.c:48), where a query's NULL column is one byte,
// and tPutTagVal reserves the descriptor's width whatever the type (tdataformat.c:2992-2995). The
// fixture therefore puts a value *after* the NULL: a blob that spent one byte on it would shift that
// entry, and the server's tGetTagVal -- which advances by the same descriptor -- would read the
// following tag out of the middle of its predecessor's bytes.
func TestEncodeTagsNullTagWidth(t *testing.T) {
	// A writer other than a driver can put a NULL-typed entry in a blob, so reading one has to consume the
	// two bytes its descriptor reserves. td-go never writes one: the layer above leaves a NULL tag out of
	// the array before EncodeTags is called (parInsertSql.c:1720), which is the shape taosd reads back as
	// NULL. This case pins the width rule, not a message the driver sends.
	vals := []TagVal{
		{CID: 1, Type: types.Timestamp, Val: i64(1700000000000)},
		{CID: 2, Type: types.Null, Val: make([]byte, nullTagBytes)},
		{CID: 3, Type: types.Int, Val: []byte{0xf9, 0xff, 0xff, 0xff}},
	}
	got, err := EncodeTags(vals)
	if err != nil {
		t.Fatalf("EncodeTags: %v", err)
	}
	want := mustHex(t, goldTagsNull)
	if !bytes.Equal(got, want) {
		t.Errorf("EncodeTags(NULL tag)\n got %x\nwant %x", got, want)
	}
	checkSTagHeader(t, got, len(vals), 0)

	// The offset table is the same claim in another form: the entries are 10, 4 and 6 bytes, the
	// NULL's two value bytes included.
	if idx := got[tagHeaderLen : tagHeaderLen+3]; idx[0] != 0 || idx[1] != 10 || idx[2] != 14 {
		t.Errorf("idx = %v, want [0 10 14]", idx)
	}
	// And the trap the helper exists for: a caller reading the block width would write one byte here.
	if types.Null.Size() == nullTagBytes {
		t.Errorf("types.Null.Size() = %d, so tagFixedBytes has nothing to correct", types.Null.Size())
	}
}

func TestEncodeTagsRejects(t *testing.T) {
	tests := []struct {
		name string
		vals []TagVal
		json bool
		want error
	}{
		{
			name: "int_too_short",
			vals: []TagVal{{CID: 1, Type: types.Int, Val: []byte{1, 2}}},
			want: ErrBadTag,
		},
		{
			// The block width, not the tag width: the bug this check exists to catch.
			name: "null_one_byte",
			vals: []TagVal{{CID: 1, Type: types.Null, Val: []byte{0}}},
			want: ErrBadTag,
		},
		{
			name: "bigint_too_long",
			vals: []TagVal{{CID: 1, Type: types.BigInt, Val: append(i64(1), 0)}},
			want: ErrBadTag,
		},
		{
			name: "type_out_of_range",
			vals: []TagVal{{CID: 1, Type: types.Max, Val: []byte{0}}},
			want: ErrBadTag,
		},
		{
			// A blob tag lives in an SBlobSet beside the blob, not inside it, which is why tTagNew
			// has no case for one and neither does this encoder.
			name: "blob_tag",
			vals: []TagVal{{CID: 1, Type: types.Blob, Val: []byte("x")}},
			want: ErrBlobColumn,
		},
		{
			name: "medium_blob_tag",
			vals: []TagVal{{CID: 1, Type: types.MediumBlob, Val: []byte("x")}},
			want: ErrBlobColumn,
		},
		{
			name: "json_entry_without_key",
			vals: []TagVal{{CID: 1, Type: types.VarChar, Val: []byte("x")}},
			json: true,
			want: ErrBadTag,
		},
		{
			// tPutCStr writes strlen+1 bytes, so the value after the first NUL would be lost.
			name: "json_key_with_nul",
			vals: []TagVal{{Key: "a\x00b", Type: types.VarChar, Val: []byte("x")}},
			json: true,
			want: ErrBadTag,
		},
		{
			// One entry wider than STag.len can say: 32767 value bytes plus key and type.
			name: "one_value_over_int16",
			vals: []TagVal{{CID: 1, Type: types.VarChar, Val: bytes.Repeat([]byte("a"), 32767)}},
			want: ErrTagTooLarge,
		},
		{
			// Each entry fits; together with the header and offset table they do not.
			name: "blob_over_int16",
			vals: []TagVal{
				{CID: 1, Type: types.VarChar, Val: bytes.Repeat([]byte("a"), 20000)},
				{CID: 2, Type: types.VarChar, Val: bytes.Repeat([]byte("b"), 20000)},
			},
			want: ErrTagTooLarge,
		},
		{
			name: "more_tags_than_n_tag_holds",
			vals: make([]TagVal, tagMaxLen+1),
			want: ErrTooManyTags,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []byte
			var err error
			if tt.json {
				got, err = EncodeJSONTags(tt.vals)
			} else {
				got, err = EncodeTags(tt.vals)
			}
			if !errors.Is(err, tt.want) {
				t.Fatalf("EncodeTags error = %v, want %v (encoded %d bytes)", err, tt.want, len(got))
			}
			if got != nil {
				t.Errorf("a rejected tag set returned %d bytes", len(got))
			}
		})
	}
}

// TestDecodeTags walks the same goldens the encoder is pinned to, so a blob written by the Python
// transcription of tTagNew has to read back as the entries it was built from. The order is the blob's
// own (sorted by cid or key), not the caller's.
func TestDecodeTags(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		want []TagVal
	}{
		{
			"timestamp_varchar", goldTagsTimestampVarChar,
			[]TagVal{
				{CID: 1, Type: types.Timestamp, Val: i64(1700000000000)},
				{CID: 2, Type: types.VarChar, Val: []byte("hey")},
			},
		},
		{
			"large_offsets", goldTagsLarge,
			[]TagVal{
				{CID: 1, Type: types.VarChar, Val: bytes.Repeat([]byte("z"), 100)},
				{CID: 2, Type: types.VarChar, Val: bytes.Repeat([]byte("y"), 60)},
			},
		},
		{
			"child_table_tags", goldTagsChild,
			[]TagVal{
				{CID: 4, Type: types.VarChar, Val: []byte("sf")},
				{CID: 5, Type: types.BigInt, Val: i64(42)},
			},
		},
		{
			// The NULL entry's two descriptor bytes are consumed, which is what keeps the Int behind it
			// readable at all.
			"null_width", goldTagsNull,
			[]TagVal{
				{CID: 1, Type: types.Timestamp, Val: i64(1700000000000)},
				{CID: 2, Type: types.Null, Val: make([]byte, nullTagBytes)},
				{CID: 3, Type: types.Int, Val: []byte{0xf9, 0xff, 0xff, 0xff}},
			},
		},
		{
			"json_keys", goldTagsJSON,
			[]TagVal{
				{Key: "alpha", Type: types.BigInt, Val: i64(7)},
				{Key: "beta", Type: types.VarChar, Val: []byte("x")},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := DecodeTags(mustHex(t, tt.hex))
			if err != nil {
				t.Fatalf("DecodeTags: %v", err)
			}
			if len(got) != len(tt.want) {
				t.Fatalf("decoded %d tags, want %d: %+v", len(got), len(tt.want), got)
			}
			for i := range got {
				if got[i].CID != tt.want[i].CID || got[i].Key != tt.want[i].Key ||
					got[i].Type != tt.want[i].Type || !bytes.Equal(got[i].Val, tt.want[i].Val) {
					t.Errorf("tag %d = %+v, want %+v", i, got[i], tt.want[i])
				}
			}
		})
	}
}

// TestDecodeTagsRoundTrip feeds the decoder what the encoder produced, including the cases the goldens
// do not cover: an embedded NUL in a VARBINARY, and the empty blob a table with no tags carries.
func TestDecodeTagsRoundTrip(t *testing.T) {
	for _, vals := range [][]TagVal{
		{{CID: 1, Type: types.VarBinary, Val: []byte{0x00, 'a', 0xff, 0x00, 'b'}}},
		{{CID: 9, Type: types.Bool, Val: []byte{1}}, {CID: 3, Type: types.NChar, Val: []byte{0x3d, 0x4e, 0x00, 0x00}}},
		{{Key: "k", Type: types.Double, Val: i64(int64(math.Float64bits(1.5)))}},
	} {
		blob, err := EncodeTags(vals)
		if err == nil && vals[0].Key != "" {
			// A keyed entry only survives the plain form as cid 0, so the JSON form is the one that
			// has to be written here.
			blob, err = EncodeJSONTags(vals)
		}
		if err != nil {
			t.Fatalf("encode %+v: %v", vals, err)
		}
		got, err := DecodeTags(blob)
		if err != nil {
			t.Fatalf("decode %+v: %v", vals, err)
		}
		if len(got) != len(vals) {
			t.Fatalf("got %d entries, want %d", len(got), len(vals))
		}
		// Sorted order is expected back, which is what the C reader relies on too.
		sorted := append([]TagVal(nil), vals...)
		sort.SliceStable(sorted, func(a, b int) bool {
			if sorted[a].Key != "" || sorted[b].Key != "" {
				return sorted[a].Key < sorted[b].Key
			}
			return sorted[a].CID < sorted[b].CID
		})
		for i := range got {
			if got[i].Type != sorted[i].Type || !bytes.Equal(got[i].Val, sorted[i].Val) ||
				got[i].CID != sorted[i].CID || got[i].Key != sorted[i].Key {
				t.Errorf("entry %d = %+v, want %+v", i, got[i], sorted[i])
			}
		}
	}
}

// TestDecodeTagsRejects covers the bounds tTagGetBody and tTagGetEntry enforce (tdataformat.c:3361-3377)
// against a blob that was persisted rather than validated on the way in.
func TestDecodeTagsRejects(t *testing.T) {
	tests := []struct {
		name string
		hex  string
	}{
		{"short_header", "001b000200"},
		{"zero_len", "000000020001000000"},
		{"len_past_blob", "00ff00020001000000000a"},
		{"too_many_tags", "000a00640001000000"},
		{"negative_offset", "001b00020001000000ff0a02090068e5cf8b010000040803686579"},
		{"offset_past_values", "001b000200010000001e0a02090068e5cf8b010000040803686579"},
		{"truncated_entry", "001b00020001000000000a02090068e5cf8b01"},
		{"bad_type", "001b00020001000000000a027f0068e5cf8b010000040803686579"},
		{"json_key_unterminated", "400d000100010000000005616263"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeTags(mustHex(t, tt.hex)); !errors.Is(err, ErrBadTag) {
				t.Fatalf("DecodeTags() error = %v, want ErrBadTag", err)
			}
		})
	}
}
