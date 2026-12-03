package types

import (
	"testing"
	"time"
)

// TestSize pins the width a fixed-type column strides by. A wrong number here does not
// fail loudly: it misaligns every value after the first row and yields plausible
// garbage, so the widths are stated against taos.h rather than trusted.
func TestSize(t *testing.T) {
	tests := []struct {
		typ  Type
		size int
	}{
		{Null, 1},
		{Bool, 1},
		{TinyInt, 1}, {UTinyInt, 1},
		{SmallInt, 2}, {USmallInt, 2},
		{Int, 4}, {UInt, 4}, {Float, 4},
		{BigInt, 8}, {UBigInt, 8}, {Timestamp, 8}, {Double, 8}, {Decimal64, 8},
		// DECIMAL is an int128 mantissa, which is why it is 16 and not 8.
		{Decimal, 16},
		{VarChar, 0}, {VarBinary, 0}, {NChar, 0},
		{JSON, 0}, {Geometry, 0}, {Blob, 0}, {MediumBlob, 0},
	}
	for _, tc := range tests {
		if got := tc.typ.Size(); got != tc.size {
			t.Errorf("%s.Size() = %d, want %d", tc.typ, got, tc.size)
		}
	}
}

func TestValid(t *testing.T) {
	for typ := Type(0); typ < Max; typ++ {
		if !typ.Valid() {
			t.Errorf("type %d is below TSDB_DATA_TYPE_MAX and so is one the server can send", typ)
		}
	}
	for _, typ := range []Type{Max, Max + 1, 255} {
		if typ.Valid() {
			t.Errorf("type %d reported valid", typ)
		}
	}
}

// TestIsVarLen names the types whose block column is a length array plus concatenated
// values, which is the branch a decoder takes for them and the reason they have no
// fixed Size().
func TestIsVarLen(t *testing.T) {
	for _, typ := range []Type{VarChar, VarBinary, NChar, JSON, Geometry, Blob, MediumBlob} {
		if !typ.IsVarLen() {
			t.Errorf("%s must be decoded as variable length", typ)
		}
		if typ.Size() != 0 {
			t.Errorf("%s has no fixed width, so Size() must be 0", typ)
		}
	}
	for _, typ := range []Type{Bool, Int, BigInt, Double, Timestamp, Decimal, Decimal64, Null} {
		if typ.IsVarLen() {
			t.Errorf("%s is fixed width", typ)
		}
	}
}

func TestIsNumeric(t *testing.T) {
	for _, typ := range []Type{TinyInt, SmallInt, Int, BigInt, UTinyInt, USmallInt, UInt, UBigInt,
		Float, Double, Decimal, Decimal64} {
		if !typ.IsNumeric() {
			t.Errorf("%s is numeric", typ)
		}
	}
	// BOOL is a flag rather than a number in TDengine's own macro, and a timestamp is a
	// point in time, so neither joins an arithmetic expression the way an int does.
	for _, typ := range []Type{Bool, Timestamp, VarChar, NChar, JSON, Geometry, Null} {
		if typ.IsNumeric() {
			t.Errorf("%s is not numeric", typ)
		}
	}
}

func TestString(t *testing.T) {
	tests := []struct {
		typ  Type
		want string
	}{
		{VarChar, "VARCHAR"},
		{VarBinary, "VARBINARY"},
		{NChar, "NCHAR"},
		{UTinyInt, "TINYINT UNSIGNED"},
		{Decimal, "DECIMAL"},
		{Decimal64, "DECIMAL64"},
	}
	for _, tc := range tests {
		if got := tc.typ.String(); got != tc.want {
			t.Errorf("%d.String() = %q, want %q", tc.typ, got, tc.want)
		}
	}
	// A type from a newer server has to print as itself rather than as the empty string,
	// which disappears from an error message.
	if got := Type(200).String(); got != "TYPE(200)" {
		t.Errorf("unknown type printed as %q", got)
	}
}

// TestBinaryAlias documents the rename TDengine kept as an alias: BINARY and VARBINARY
// are the same number, and a schema that says "binary(20)" means the NUL-terminated
// byte string that VARCHAR used to be.
func TestBinaryAlias(t *testing.T) {
	if Binary != VarChar {
		t.Errorf("Binary = %d, VarChar = %d, want the alias taos.h declares", Binary, VarChar)
	}
	if Binary == VarBinary {
		t.Error("BINARY aliases VARCHAR, not the 16-bit VARBINARY type")
	}
}

func TestPrecision(t *testing.T) {
	tests := []struct {
		p     Precision
		unit  time.Duration
		name  string
		valid bool
	}{
		{Milli, time.Millisecond, "ms", true},
		{Micro, time.Microsecond, "us", true},
		{Nano, time.Nanosecond, "ns", true},
		{UnknownPrecision, time.Millisecond, "unknown", false},
	}
	for _, tc := range tests {
		if got := tc.p.Duration(); got != tc.unit {
			t.Errorf("precision %d ticks every %s, want %s", tc.p, got, tc.unit)
		}
		if got := tc.p.String(); got != tc.name {
			t.Errorf("precision %d prints %q, want %q", tc.p, got, tc.name)
		}
		if got := tc.p.Valid(); got != tc.valid {
			t.Errorf("precision %d Valid() = %v, want %v", tc.p, got, tc.valid)
		}
	}
	// Milliseconds is the server's default, so 0 means milliseconds rather than "unset",
	// which is why UnknownPrecision is a separate value a caller has to ask for.
	if Milli != 0 {
		t.Errorf("Milli = %d, want 0 as the default a server reports", Milli)
	}
}
