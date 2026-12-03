// Package types holds TDengine's column types, the numbers a query result uses
// to say what each column is.
//
// They come from the #defines in include/client/taos.h rather than from Go's
// database/sql kinds because the driver has to report what the server said:
// TSDB_DATA_TYPE_UTINYINT and TSDB_DATA_TYPE_TINYINT both fit in a Go int16 but
// are different columns to a user, and TDengine 3.x added types (VARBINARY,
// GEOMETRY, DECIMAL64) that have no SQL counterpart at all.
package types

import (
	"strconv"
	"time"
)

// Type is a TSDB_DATA_TYPE_* value, carried as one byte in both the native
// protocol's field arrays and the block header.
type Type uint8

// The numbers are the ones on the wire, written as TDengine does with
// #defines rather than by counting: a later release that adds a type appends it,
// and IS_INVALID_TYPE rejects anything at or above Max.
const (
	Null       Type = 0  // TSDB_DATA_TYPE_NULL, one byte
	Bool       Type = 1  // one byte, 0 or 1
	TinyInt    Type = 2  // int8
	SmallInt   Type = 3  // int16
	Int        Type = 4  // int32
	BigInt     Type = 5  // int64
	Float      Type = 6  // float32
	Double     Type = 7  // float64
	VarChar    Type = 8  // length-prefixed bytes
	Timestamp  Type = 9  // int64, unit decided by the database
	NChar      Type = 10 // length-prefixed UTF-16LE, four bytes per character
	UTinyInt   Type = 11 // uint8
	USmallInt  Type = 12 // uint16
	UInt       Type = 13 // uint32
	UBigInt    Type = 14 // uint64
	JSON       Type = 15 // a VARCHAR whose first byte is a subtype tag
	VarBinary  Type = 16 // length-prefixed bytes, unlike VARCHAR not NUL-terminated
	Decimal    Type = 17 // 16 bytes, not yet produced by a query
	Blob       Type = 18 // an off-page value handle
	MediumBlob Type = 19
	Geometry   Type = 20 // length-prefixed WKB
	Decimal64  Type = 21 // an int64 with a scale

	// Binary is the alias TDengine keeps for VARCHAR in taos.h.
	Binary = VarChar
	// Max is TSDB_DATA_TYPE_MAX, the first value the server rejects.
	Max Type = 22
)

var names = [...]string{
	Null:       "NULL",
	Bool:       "BOOL",
	TinyInt:    "TINYINT",
	SmallInt:   "SMALLINT",
	Int:        "INT",
	BigInt:     "BIGINT",
	Float:      "FLOAT",
	Double:     "DOUBLE",
	VarChar:    "VARCHAR",
	Timestamp:  "TIMESTAMP",
	NChar:      "NCHAR",
	UTinyInt:   "TINYINT UNSIGNED",
	USmallInt:  "SMALLINT UNSIGNED",
	UInt:       "INT UNSIGNED",
	UBigInt:    "BIGINT UNSIGNED",
	JSON:       "JSON",
	VarBinary:  "VARBINARY",
	Decimal:    "DECIMAL",
	Blob:       "BLOB",
	MediumBlob: "MEDIUMBLOB",
	Geometry:   "GEOMETRY",
	Decimal64:  "DECIMAL64",
}

// String is the name TDengine prints for the type, or the number for one it does
// not know, which is what a newer server can send a older driver.
func (t Type) String() string {
	if int(t) < len(names) && names[t] != "" {
		return names[t]
	}
	return "TYPE(" + strconv.Itoa(int(t)) + ")"
}

// Valid reports whether the server could have meant this type. Type is uint8, so only
// the upper bound can fail.
func (t Type) Valid() bool { return t < Max }

// Size is the width in bytes of one value in a block's column data for a fixed
// width type, and 0 for the ones with a length array (see IsVarLen).
//
// The widths are the ones taos.h documents next to each #define. DECIMAL is
// 16 bytes because the server stores an int128 mantissa; a driver that read it
// as eight would produce plausible garbage, so it is listed rather than omitted.
func (t Type) Size() int {
	switch t {
	case Null, Bool, TinyInt, UTinyInt:
		return 1
	case SmallInt, USmallInt:
		return 2
	case Int, UInt, Float:
		return 4
	case BigInt, Timestamp, Double, UBigInt, Decimal64:
		return 8
	case Decimal:
		return 16
	default:
		// VARBINARY, VARCHAR, NCHAR, JSON, GEOMETRY and the blobs.
		return 0
	}
}

// IsVarLen reports the types TDengine's IS_VAR_DATA_TYPE macro counts as
// variable: their block column is a length array followed by the concatenated
// values, not a stride of equal cells.
func (t Type) IsVarLen() bool {
	switch t {
	case VarChar, VarBinary, NChar, JSON, Geometry, Blob, MediumBlob:
		return true
	default:
		return false
	}
}

// IsNumeric reports TDengine's IS_NUMERIC_TYPE, which counts the decimals as
// numeric even though they do not arrive as Go numbers.
func (t Type) IsNumeric() bool {
	switch t {
	case TinyInt, SmallInt, Int, BigInt, UTinyInt, USmallInt, UInt, UBigInt, Float, Double, Decimal, Decimal64:
		return true
	default:
		return false
	}
}

// Precision is one of the three timestamp units, reported both by a query
// result's precision field and by a database's own setting.
type Precision int8

// The numbering is TSDB_TIME_PRECISION_MILLI/ MICRO/ NANO in tdef.h.
const (
	Milli Precision = 0
	Micro Precision = 1
	Nano  Precision = 2

	// UnknownPrecision is what a result reports for a column set that holds no
	// timestamps; driver-go exposes the same 255 and treats it as milliseconds.
	UnknownPrecision Precision = -1
)

// Valid reports one of the three units taos.h defines. A zero value is milliseconds,
// so a caller that needs to know whether the server actually said anything checks here
// rather than comparing against 0.
func (p Precision) Valid() bool { return p == Milli || p == Micro || p == Nano }

// Duration is the unit one timestamp value is counted in, so a caller can build
// a time.Time without repeating the switch.
func (p Precision) Duration() time.Duration {
	switch p {
	case Micro:
		return time.Microsecond
	case Nano:
		return time.Nanosecond
	default:
		return time.Millisecond
	}
}

func (p Precision) String() string {
	switch p {
	case Milli:
		return "ms"
	case Micro:
		return "us"
	case Nano:
		return "ns"
	default:
		return "unknown"
	}
}
