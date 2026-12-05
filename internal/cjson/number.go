package cjson

import (
	"errors"
	"math"
	"strconv"
)

// dblEpsilon is C's DBL_EPSILON, the relative margin cJSON's compare_double uses to
// decide whether the 15-digit spelling of a double still describes it.
const dblEpsilon = 2.220446049250313e-16

// int32Value reproduces the clamp cJSON_CreateNumber applies on the way in
// (cJSON.c:2455, "use saturation in case of overflow") and that
// cJSON_AddNumberToObject shares (cJSON.c:388). The clamped field is what
// appendNumber compares against, so an out-of-range float never takes the integer
// spelling branch even though a saturating cast would say otherwise: -1e300
// saturates to MinInt32, and -1e300 is not equal to -2147483648.
func int32Value(d float64) int32 {
	switch {
	case d >= math.MaxInt32:
		return math.MaxInt32
	case d <= math.MinInt32:
		return math.MinInt32
	default:
		return int32(d)
	}
}

// compareDouble is cJSON's compare_double (cJSON.c:547): closeness relative to the
// larger magnitude, not an exact match, which is what lets a 15-digit spelling of a
// value whose 17-digit form differs by one ulp still be used.
func compareDouble(a, b float64) bool {
	if a == b {
		return true
	}
	af, bf := math.Abs(a), math.Abs(b)
	maxVal := af
	if bf > maxVal {
		maxVal = bf
	}
	return math.Abs(a-b) <= maxVal*dblEpsilon
}

// appendNumber writes a number the way print_number (cJSON.c:553) does.
//
// Three spellings are possible, in this order:
//
//   - NaN and either infinity print as the bare word null, which is not valid JSON
//     for a number but is what upstream emits.
//   - A value that equals its own clamped int32 prints as that integer. This is why
//     a timestamp in seconds, a column length, or a boolean-as-number arrives without
//     a decimal point, and why negative zero prints as 0.
//   - Otherwise %1.15g, and if re-reading those 15 digits does not recover the value,
//     %1.17g. The two-precision dance is why 1/3 arrives as
//     0.33333333333333331 rather than 0.333333333333333.
//
// Go's strconv implements C's %g, including the switch to exponential at
// exponent >= precision and the two-digit exponent, and it rounds the same way
// glibc does; internal/cjson/testdata pins that against a cJSON oracle.
func appendNumber(dst []byte, d float64) []byte {
	if math.IsNaN(d) || math.IsInf(d, 0) {
		return append(dst, "null"...)
	}
	if vi := int32Value(d); d == float64(vi) {
		return strconv.AppendInt(dst, int64(vi), 10)
	}
	s := strconv.AppendFloat(nil, d, 'g', 15, 64)
	// ErrRange still means the digits parsed: C's sscanf yields HUGE_VAL, whose
	// relative tolerance in compareDouble is infinite, so the 15-digit spelling stays.
	if t, err := strconv.ParseFloat(string(s), 64); (err != nil && !errors.Is(err, strconv.ErrRange)) || !compareDouble(t, d) {
		s = strconv.AppendFloat(nil, d, 'g', 17, 64)
	}
	return append(dst, s...)
}

// hexDigits is the lowercase nibble table, matching the "u%04x" that
// print_string_ptr falls back to for a control byte.
const hexDigits = "0123456789abcdef"

// appendString writes a quoted string the way print_string_ptr (cJSON.c:625) does.
//
// The escape set is the narrow one cJSON uses: the quotation mark, the backslash,
// and the five single-character escapes. Every other byte below 0x20 becomes \u00xx
// with lowercase hex; 0x7f and every byte from 0x80 up are copied unchanged, so a
// UTF-8 name or a tag value arrives as its own bytes rather than as \u escapes.
//
// A NUL byte ends the C's string, so a value td-go carries that contains one cannot
// have come from libtaos in the first place; here it is escaped like any other
// control byte, which is the only safe reading of those bytes.
func appendString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c > 31 && c != '"' && c != '\\':
			dst = append(dst, c)
		case c == '"':
			dst = append(dst, '\\', '"')
		case c == '\\':
			dst = append(dst, '\\', '\\')
		case c == '\b':
			dst = append(dst, '\\', 'b')
		case c == '\f':
			dst = append(dst, '\\', 'f')
		case c == '\n':
			dst = append(dst, '\\', 'n')
		case c == '\r':
			dst = append(dst, '\\', 'r')
		case c == '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hexDigits[(c>>4)&0xf], hexDigits[c&0xf])
		}
	}
	return append(dst, '"')
}
