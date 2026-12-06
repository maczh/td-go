// SPDX-License-Identifier: AGPL-3.0-or-later
// How one stored value becomes text inside metadata JSON. The C client reaches for two helpers here --
// dataConverToStr for the variable-width types a tag may hold, and the GET_TYPED_DATA macro for the fixed
// ones -- and both have details that decide whether the output matches byte for byte: a VARBINARY prints
// as an escaped hex literal rather than as its bytes, an NCHAR prints through iconv so an embedded U+0000
// silently shortens it, and a NULL tag falls into the macro's default arm and prints the two length bytes
// of the slot as a number.

package metajson

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/maczh/td-go/v3/internal/cjson"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/types"
)

// ErrBadValue reports a value that cannot be turned into the text TDengine would print. The C answers
// every case below with an error code that tmq_get_json_meta turns into a NULL string.
var ErrBadValue = errors.New("metajson: value cannot be rendered")

// hexDigits is the table taosAscii2Hex indexes with a nibble (osString.c:1258-1291): upper case, so a
// VARBINARY tag prints as \x414243 rather than \x414243 in lower case.
const hexDigits = "0123456789ABCDEF"

// dataToStr is dataConverToStr (queryUtil.c:502-610) for one tag value, returned as the string cJSON
// would see: the buffer it writes is calloc'd and then strlen'd, so a NUL inside a BINARY or NCHAR
// payload cuts the value short and drops the closing quote that follows it.
//
// The capacity argument of the C function is left out because none of the call sites consult the length
// it returns -- they hand the buffer straight to cJSON_AddStringToObject -- and dataConverToStr does not
// bound the memcpy of a variable-width value with it anyway. The renderer sizes each buffer as the C
// does, so a value that needs more room than that is a bug in this file rather than in the message.
func dataToStr(t types.Type, b []byte) (string, error) {
	switch t {
	case types.Null:
		// Unreachable from the renderer, which only calls this for IS_VAR_DATA_TYPE, but the C
		// switch has the arm and a NULL tag reaching it must not print as a number.
		return "null", nil
	case types.Bool:
		return boolWord(b)
	case types.TinyInt:
		return fixedWord(b, t, func(b []byte) string { return strconv.FormatInt(int64(int8(b[0])), 10) })
	case types.SmallInt:
		return fixedWord(b, t, func(b []byte) string {
			return strconv.FormatInt(int64(int16(binary.LittleEndian.Uint16(b))), 10)
		})
	case types.Int:
		return fixedWord(b, t, func(b []byte) string {
			return strconv.FormatInt(int64(int32(binary.LittleEndian.Uint32(b))), 10)
		})
	case types.BigInt, types.Timestamp:
		return fixedWord(b, t, func(b []byte) string {
			return strconv.FormatInt(int64(binary.LittleEndian.Uint64(b)), 10)
		})
	case types.Float:
		return fixedWord(b, t, func(b []byte) string {
			// "%e" of a float promoted to double, which is what the varargs call does.
			return expForm(float64(math.Float32frombits(binary.LittleEndian.Uint32(b))))
		})
	case types.Double:
		return fixedWord(b, t, func(b []byte) string {
			return expForm(math.Float64frombits(binary.LittleEndian.Uint64(b)))
		})
	case types.UTinyInt:
		return fixedWord(b, t, func(b []byte) string { return strconv.FormatUint(uint64(b[0]), 10) })
	case types.USmallInt:
		return fixedWord(b, t, func(b []byte) string {
			return strconv.FormatUint(uint64(binary.LittleEndian.Uint16(b)), 10)
		})
	case types.UInt:
		return fixedWord(b, t, func(b []byte) string {
			return strconv.FormatUint(uint64(binary.LittleEndian.Uint32(b)), 10)
		})
	case types.UBigInt:
		return fixedWord(b, t, func(b []byte) string {
			return strconv.FormatUint(binary.LittleEndian.Uint64(b), 10)
		})
	case types.VarBinary:
		return cutAtNUL(asciiToHex(b)), nil
	case types.VarChar, types.Geometry:
		return cutAtNUL(quote(b)), nil
	case types.NChar:
		text, err := ucs4ToMbs(b)
		if err != nil {
			return "", err
		}
		return cutAtNUL(quote(text)), nil
	default:
		// JSON, the two blobs and every type above Max: the C returns TSC_INVALID_VALUE, which makes
		// buildChildElement abandon the whole record.
		return "", fmt.Errorf("%w: tag type %d", ErrBadValue, t)
	}
}

// fixedWord reads one fixed-width value, refusing a payload shorter than the type's own width. C reads
// tDataTypes[type].bytes from a slot the tag decoder filled, so a short slice here means the blob lied.
func fixedWord(b []byte, t types.Type, f func([]byte) string) (string, error) {
	want := t.Size()
	if t == types.Null {
		want = nullTagBytes
	}
	if len(b) < want {
		return "", fmt.Errorf("%w: type %d needs %d bytes, the tag holds %d", ErrBadValue, t, want, len(b))
	}
	return f(b), nil
}

func boolWord(b []byte) (string, error) {
	if len(b) < 1 {
		return "", fmt.Errorf("%w: a bool tag holds %d bytes", ErrBadValue, len(b))
	}
	if b[0] != 0 {
		return "true", nil
	}
	return "false", nil
}

func quote(b []byte) []byte {
	out := make([]byte, 0, len(b)+2)
	out = append(out, '"')
	out = append(out, b...)
	return append(out, '"')
}

// asciiToHex is taosAscii2Hex (osString.c:1292): a backslash-x prefix then two upper-case digits per
// byte, which is why a VARBINARY buffer is sized at nData*2 + 2 + 3.
func asciiToHex(b []byte) []byte {
	out := make([]byte, 0, 2+2*len(b)+2)
	out = append(out, '"', '\\', 'x')
	for _, v := range b {
		out = append(out, hexDigits[v>>4], hexDigits[v&0x0f])
	}
	return append(out, '"')
}

// expForm is printf's "%e": six digits after the point, a sign, and an exponent of at least two digits.
func expForm(f float64) string {
	return strconv.FormatFloat(f, 'e', 6, 64)
}

// ucs4ToMbs is taosUcs4ToMbs against the client's UTF-8 default (osString.c:606), including the
// validation that runs first: a length that is not whole characters, a code point past U+10FFFF, or a
// surrogate all fail the conversion, and the renderer then abandons the record rather than printing a
// replacement character.
func ucs4ToMbs(b []byte) ([]byte, error) {
	if len(b) == 0 {
		return nil, nil
	}
	if len(b)%4 != 0 {
		return nil, fmt.Errorf("%w: an nchar payload is %d bytes", ErrBadValue, len(b))
	}
	out := make([]byte, 0, len(b))
	for i := 0; i+4 <= len(b); i += 4 {
		r := rune(binary.LittleEndian.Uint32(b[i:]))
		if r > 0x10ffff || (r >= 0xd800 && r <= 0xdfff) {
			return nil, fmt.Errorf("%w: nchar code point U+%X", ErrBadValue, r)
		}
		out = utf8.AppendRune(out, r)
	}
	return out, nil
}

// tagNumber is GET_TYPED_DATA(val, double, type, &i64, 0) (ttypes.h:72) as buildChildElement reads a
// fixed-width tag: the stored bytes widened to a double, with the macro's default arm -- which a NULL
// tag falls into -- reading the slot's first two bytes as a VARSTR length.
func tagNumber(t types.Type, b []byte) (float64, error) {
	switch t {
	case types.Bool, types.TinyInt:
		v, err := fixedBytes(b, t, 1)
		return float64(int8(v[0])), err
	case types.UTinyInt:
		v, err := fixedBytes(b, t, 1)
		return float64(v[0]), err
	case types.SmallInt:
		v, err := fixedBytes(b, t, 2)
		return float64(int16(binary.LittleEndian.Uint16(v[:2]))), err
	case types.USmallInt:
		v, err := fixedBytes(b, t, 2)
		return float64(binary.LittleEndian.Uint16(v[:2])), err
	case types.Int:
		v, err := fixedBytes(b, t, 4)
		return float64(int32(binary.LittleEndian.Uint32(v[:4]))), err
	case types.UInt:
		v, err := fixedBytes(b, t, 4)
		return float64(binary.LittleEndian.Uint32(v[:4])), err
	case types.BigInt, types.Timestamp:
		v, err := fixedBytes(b, t, 8)
		return float64(int64(binary.LittleEndian.Uint64(v[:8]))), err
	case types.UBigInt:
		v, err := fixedBytes(b, t, 8)
		return float64(binary.LittleEndian.Uint64(v[:8])), err
	case types.Float:
		v, err := fixedBytes(b, t, 4)
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(v[:4]))), err
	case types.Double:
		v, err := fixedBytes(b, t, 8)
		return math.Float64frombits(binary.LittleEndian.Uint64(v[:8])), err
	case types.Decimal, types.Decimal64:
		// The C widens these through doubleFromDecimal128 with a type modifier of 0, and the meta
		// record carries no modifier for a tag, so there is no faithful value to print.
		return 0, fmt.Errorf("%w: a decimal tag has no type modifier here", ErrBadValue)
	default:
		// varDataLen(&i64): the two bytes the tag decoder copied into the low half of the slot.
		v, err := fixedBytes(b, t, 2)
		return float64(binary.LittleEndian.Uint16(v[:2])), err
	}
}

// fixedBytes returns the type's own width from b in a slot zero-filled like the int64 the C copies the
// value into before GET_TYPED_DATA reads it. proto.DecodeTags hands back exactly tDataTypes[type].bytes
// per fixed-width entry, so a short one is corruption; the error comes back with the zeroes rather than a
// nil slice so that a caller that reads the width anyway cannot panic on a malformed message.
func fixedBytes(b []byte, t types.Type, want int) ([8]byte, error) {
	var v [8]byte
	if len(b) < want {
		return v, fmt.Errorf("%w: type %d needs %d bytes, the tag holds %d", ErrBadValue, t, want, len(b))
	}
	copy(v[:], b)
	return v, nil
}

// tagJSONString is parseTagDatatoJson (queryUtil.c:616): the text a JSON tag column prints as. Every
// failure path in the C -- an empty blob, a tag type outside NULL, NCHAR, DOUBLE and BOOL, a bad
// conversion -- abandons the object and strdup's "null", so this returns that word instead of an error.
func tagJSONString(blob []byte) string {
	vals, err := proto.DecodeTags(blob)
	if err != nil || len(vals) == 0 {
		return "null"
	}
	obj := cjson.NewObject()
	for _, v := range vals {
		key := jsonTagKey(v.Key)
		switch v.Type {
		case types.Null:
			obj.AddNull(key)
		case types.NChar:
			text, cerr := ucs4ToMbs(v.Val)
			if cerr != nil {
				return "null"
			}
			obj.AddString(key, cutAtNUL(text))
		case types.Double:
			if len(v.Val) < 8 {
				return "null"
			}
			obj.AddNumber(key, math.Float64frombits(binary.LittleEndian.Uint64(v.Val)))
		case types.Bool:
			if len(v.Val) < 1 {
				return "null"
			}
			obj.AddBool(key, v.Val[0] != 0)
		default:
			return "null"
		}
	}
	printed, ok := obj.Print()
	if !ok {
		return "null"
	}
	return printed
}

// jsonTagKey is the tstrncpy into a 256-byte stack buffer that names a JSON tag's field
// (queryUtil.c:712): at most 255 bytes, cut at the first NUL.
func jsonTagKey(s string) string {
	if i := strings.IndexByte(s, 0); i >= 0 {
		s = s[:i]
	}
	if len(s) > 255 {
		s = s[:255]
	}
	return s
}
