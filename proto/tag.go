// A child table's identity is its tag values, so an auto-create write has to carry them in the form
// the server stores: an STag blob. This file translates tTagNew and tPutTagVal
// (source/common/src/tdataformat.c:3247 and :2975).
//
// The blob is not a tencode message -- it is a packed struct with a raw byte array behind it, which
// is why its fields go through wire.Encoder one at a time rather than inside a scope. Both
// generations agree on the layout: struct STag is flags, len, nTag, ver, then idx[] (tag
// tdataformat.h:433-440 versus include/common/tdataformat.h:435-440), and one entry per tag is
// cid-or-key, type, value.
//
// A NULL tag has no flag of its own, because it has no entry: the parser drops a tag whose value is NULL
// from the array before tTagNew runs (parInsertSql.c:1720) and leaves its name out of the list beside it
// (:1703), so the blob holds only the tags that carry something and a reader that does not find a column
// id answers NULL. The NULL type still needs a width, because a blob built by another writer may contain
// such an entry and reading it has to consume the bytes it wrote -- which is all tagFixedBytes decides.

package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/maczh/td-go/types"
	"github.com/maczh/td-go/wire"
)

const (
	// tagHeaderLen is sizeof(STag), packed: int8 flags, int16 len, int16 nTag, int32 ver.
	tagHeaderLen = 9
	// tagVersion is what every C caller passes as tTagNew's version argument -- 1, at
	// clientRawBlockWrite.c:618 and parInsertSql.c:1990 -- and nothing reads it back.
	tagVersion = 1
	// TD_TAG_JSON and TD_TAG_LARGE, from tdataformat.h:431-432.
	tagJSON  = 0x40
	tagLarge = 0x20
	// tagLargeLimit is INT8_MAX: value bytes past it move the offset table to two bytes per entry,
	// because an int8 offset could no longer address the last entry (tdataformat.c:3266-3271).
	tagLargeLimit = math.MaxInt8
	// tagMaxLen is INT16_MAX, the width of STag.len and of a large offset (tdataformat.c:3274).
	tagMaxLen = math.MaxInt16
	// nullTagBytes is tDataTypes[TSDB_DATA_TYPE_NULL].bytes, the two bytes a NULL tag occupies in
	// the blob (ttypes.c:47). See tagFixedBytes.
	nullTagBytes = 2
)

var (
	// ErrTagTooLarge reports a tag set whose blob cannot be described by a 16-bit length. 3.3.6.0
	// builds such a blob anyway and writes a wrapped STag.len; refusing is the 3.4 behaviour.
	ErrTagTooLarge = errors.New("proto: tag values too large to encode")
	// ErrBadTag reports a tag value whose length contradicts its type, or a JSON tag with no key.
	ErrBadTag = errors.New("proto: tag value does not match its tag")
	// ErrTooManyTags reports a tag count STag.nTag cannot hold.
	ErrTooManyTags = errors.New("proto: too many tags")
)

// tagFixedBytes is the slot tPutTagVal reserves for a fixed-width tag value: the type's
// tDataTypes[].bytes, copied out of an int64 (tdataformat.c:2992-2995, table at ttypes.c:47, field
// order at ttypes.h:368-379).
//
// It differs from types.Type.Size() in exactly one place: the NULL type, whose descriptor is two
// bytes where a query's block column holds one. Getting this wrong is not cosmetic -- the reader
// consumes tDataTypes[type].bytes per entry, so a blob that wrote one byte for a NULL tag would
// desync every entry behind it.
func tagFixedBytes(t types.Type) int {
	if t == types.Null {
		return nullTagBytes
	}
	return t.Size()
}

// TagVal is one tag value: which tag, of what type, holding which stored bytes.
//
// Val follows the same convention as Cell in submit.go -- little-endian for a fixed-width type, no
// length prefix of its own for a variable-width one, four bytes per character for NCHAR. Key
// replaces CID in the JSON form, where tags are named rather than numbered. A NULL tag is not one of
// these at all: EncodeTags is tTagNew, and the caller has already left the tag out of the array the way
// parseTagValue does (see nullTagBytes for what a NULL entry means when reading one back).
type TagVal struct {
	CID  int16
	Key  string
	Type types.Type
	Val  []byte
}

// EncodeTags builds the plain form: one entry per tag, ordered by column id.
func EncodeTags(vals []TagVal) ([]byte, error) {
	return encodeTags(vals, false)
}

// EncodeJSONTags builds the blob for a JSON tag column, where entries are keyed by field name and
// TD_TAG_JSON tells the server to read names instead of column ids.
func EncodeJSONTags(vals []TagVal) ([]byte, error) {
	return encodeTags(vals, true)
}

// encodeTags writes [header][offsets][entries].
//
// The entries are sorted before anything is measured because the server looks a tag up by binary
// search over idx[] (tTagGet, tdataformat.c:3380), so an unsorted blob reads back as if tags were
// missing. Sorting a copy keeps the caller's slice in its own order.
func encodeTags(vals []TagVal, isJSON bool) ([]byte, error) {
	if len(vals) > tagMaxLen {
		return nil, fmt.Errorf("%w: %d", ErrTooManyTags, len(vals))
	}

	ordered := make([]TagVal, len(vals))
	copy(ordered, vals)
	if isJSON {
		// tTagValJsonCmprFn is strcmp (tdataformat.c:2878), which is Go's byte-wise string <.
		sort.SliceStable(ordered, func(a, b int) bool { return ordered[a].Key < ordered[b].Key })
	} else {
		// tTagValCmprFn compares cid only (tdataformat.c:2869-2877).
		sort.SliceStable(ordered, func(a, b int) bool { return ordered[a].CID < ordered[b].CID })
	}

	entries := make([][]byte, len(ordered))
	values := 0
	for i := range ordered {
		e, err := tagEntry(ordered[i], isJSON)
		if err != nil {
			return nil, fmt.Errorf("proto: tag %d: %w", i, err)
		}
		entries[i] = e
		values += len(e)
	}

	large := values > tagLargeLimit
	idxWidth := 1
	if large {
		idxWidth = 2
	}
	total := tagHeaderLen + idxWidth*len(entries) + values
	if total > tagMaxLen {
		return nil, fmt.Errorf("%w: %d bytes", ErrTagTooLarge, total)
	}

	var flags uint8
	if isJSON {
		flags |= tagJSON
	}
	if large {
		flags |= tagLarge
	}

	out := make([]byte, 0, total)
	out = append(out, flags)
	out = binary.LittleEndian.AppendUint16(out, uint16(total))
	out = binary.LittleEndian.AppendUint16(out, uint16(len(entries)))
	out = binary.LittleEndian.AppendUint32(out, uint32(tagVersion))
	// idx[i] is the start of entry i inside the value area, not inside the blob
	// (tdataformat.c:3304-3310), and the table is sized by the value bytes measured above, which is
	// why one long string pushes every offset into two bytes.
	at := 0
	for _, e := range entries {
		if large {
			out = binary.LittleEndian.AppendUint16(out, uint16(at))
		} else {
			out = append(out, byte(at))
		}
		at += len(e)
	}
	for _, e := range entries {
		out = append(out, e...)
	}
	return out, nil
}

// tagEntry encodes one STag entry: key, type byte, value.
//
// The key is a zigzag LEB128 column id in the plain form and a NUL-terminated string in the JSON
// one; the value is raw little-endian bytes for a fixed-width type and a U32v length plus bytes for
// a variable-width one (tPutTagVal, tdataformat.c:2975-2995).
func tagEntry(v TagVal, isJSON bool) ([]byte, error) {
	if !v.Type.Valid() {
		return nil, fmt.Errorf("%w: type %s", ErrBadTag, v.Type)
	}
	if v.Type.IsVarLen() {
		// BLOB and MEDIUMBLOB are variable-width but live in an SBlobSet rather than inline, which
		// the submit path refuses for the same reason (ErrBlobColumn).
		if v.Type == types.Blob || v.Type == types.MediumBlob {
			return nil, fmt.Errorf("%w: %s", ErrBlobColumn, v.Type)
		}
	} else if n := tagFixedBytes(v.Type); len(v.Val) != n {
		return nil, fmt.Errorf("%w: %s needs %d bytes, got %d", ErrBadTag, v.Type, n, len(v.Val))
	}
	if isJSON && v.Key == "" {
		return nil, fmt.Errorf("%w: a JSON tag needs a key", ErrBadTag)
	}
	// tPutCStr writes strlen+1 bytes, so an embedded NUL would silently cut the key short.
	if isJSON && strings.IndexByte(v.Key, 0) >= 0 {
		return nil, fmt.Errorf("%w: a JSON tag key cannot contain a NUL byte", ErrBadTag)
	}

	e := wire.NewEncoder()
	if isJSON {
		e.CStr(v.Key)
	} else {
		e.I16v(v.CID)
	}
	e.I8(int8(v.Type))
	if v.Type.IsVarLen() {
		e.Binary(v.Val)
	} else {
		// The C code copies tDataTypes[type].bytes bytes out of an int64 (tdataformat.c:2994), which
		// on a little-endian host is exactly the low slice of the value -- what Cell.Val already is.
		e.Raw(v.Val)
	}
	if len(e.Bytes()) > tagMaxLen {
		return nil, fmt.Errorf("%w: one tag value is %d bytes", ErrTagTooLarge, len(e.Bytes()))
	}
	return e.Bytes(), nil
}
