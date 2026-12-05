// Copyright (c) 2026 Macro Zhang
//
// This file is part of td-go and derives from taosdata/driver-go v3.9.0
// (common/parser/block.go), which is MIT licensed -- see THIRD-PARTY-NOTICES.md.
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package rawblock

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"math"
	"math/big"
	"testing"

	"github.com/maczh/td-go/v2/types"
)

// This file builds blocks byte by byte, which is a maintenance tool rather than a mirror of
// the format: the rules are evidenced by the captures in rawblock_test.go. What it covers is
// the cases no reachable server can be made to send -- DECIMAL's 128-bit form, MEDIUMBLOB, a
// null bitmap that spans two bytes -- and interiors too broken for a server to have produced.
//
// A test that can use a capture must use a capture. If one of these builders disagrees with
// capture_live_test.go's output, the capture is right.

// colSpec is one column of a synthetic block.
type colSpec struct {
	typ types.Type
	// declared is what the schema entry reports: the storage width for a fixed type, the
	// maximum value size including the length prefix for a variable one, and for the decimals
	// the width that rides in the packed descriptor.
	declared int32
	// scale and precision go into the schema entry, which only the decimals have.
	scale     int
	precision int
	values    []any
	// raw replaces a built region with bytes the caller wrote, for the interiors a server
	// would never send. For a variable column it holds the offset array followed by the
	// payload area; for a fixed one, the bitmap followed by the values.
	raw []byte
}

// fx is a fixed-width column whose declared width is the type's own.
func fx(typ types.Type, values ...any) colSpec {
	return colSpec{typ: typ, declared: int32(typ.Size()), values: values}
}

// str is a variable-length column declared to hold n bytes of value; TDengine's schema width
// counts the length prefix too, which is the four bytes difference a BLOB shows.
func str(typ types.Type, n int, values ...any) colSpec {
	return colSpec{typ: typ, declared: int32(n + prefixLen(typ)), values: values}
}

// decimal is one of the DECIMALs, whose schema entry packs width, precision and scale.
func decimal(typ types.Type, width, precision, scale int, values ...any) colSpec {
	return colSpec{typ: typ, declared: int32(width), scale: scale, precision: precision, values: values}
}

// rawCol is a column whose bytes are given, with the length the builder should report. The
// length is deliberately separable from len(data): a block whose column length overstates its
// data is a case a test has to be able to pose.
func rawCol(typ types.Type, declared int32, data []byte) colSpec {
	return colSpec{typ: typ, declared: declared, raw: data}
}

func prefixLen(typ types.Type) int {
	if typ == types.Blob || typ == types.MediumBlob {
		return 4
	}
	return 2
}

// concat joins the pieces of a hand-written column region, which reads better than a chain of
// appends when the point of the test is the byte layout.
func concat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// build frames a block the way the C encoder does: the 28-byte header, five schema bytes per
// column, four length bytes per column, the columns end to end, and the trailing blankFill
// byte that the header's length counts but no value lives in.
func build(t *testing.T, rows int, cols ...colSpec) []byte {
	t.Helper()
	bm := BitmapLen(rows)

	var infos, lengths, data bytes.Buffer
	for i, c := range cols {
		if n := len(c.values); n > rows {
			t.Fatalf("column %d has %d values for %d rows", i, n, rows)
		}
		val := func(row int) any {
			if row < len(c.values) {
				return c.values[row]
			}
			return nil
		}

		region := c.raw
		var length int
		if region == nil {
			switch {
			case c.typ.IsVarLen():
				var offsets, payload bytes.Buffer
				for row := 0; row < rows; row++ {
					v := val(row)
					if v == nil {
						// A variable column has no bitmap: the offset is -1.
						offsets.Write(u32b(0xffffffff))
						continue
					}
					offsets.Write(u32b(uint32(payload.Len())))
					body := encode(t, c.typ, v)
					if prefixLen(c.typ) == 4 {
						payload.Write(u32b(uint32(len(body))))
					} else {
						payload.Write(u16b(uint16(len(body))))
					}
					payload.Write(body)
				}
				length = payload.Len()
				region = append(offsets.Bytes(), payload.Bytes()...)
			default:
				// A fixed column keeps a slot per row even where the bitmap says NULL, so a
				// row count multiplied by the width still finds a value.
				bitmap := make([]byte, bm)
				var vals bytes.Buffer
				for row := 0; row < rows; row++ {
					v := val(row)
					if v == nil {
						bitmap[row>>3] |= 1 << (7 - uint(row&7))
						vals.Write(make([]byte, c.typ.Size()))
						continue
					}
					// A value narrower than the column's declared width is sign-extended,
					// which is how a DECIMAL(38) written from an int64 constant occupies its
					// sixteen bytes.
					raw := encode(t, c.typ, v)
					if w := int(c.declared); w > len(raw) {
						raw = signExtend(raw, w)
					}
					vals.Write(raw)
				}
				length = vals.Len()
				region = append(bitmap, vals.Bytes()...)
			}
		} else if c.typ.IsVarLen() {
			length = len(region) - rows*4
		} else {
			length = len(region) - bm
		}
		if length < 0 {
			t.Fatalf("column %d (%s) region is shorter than its offset array", i, c.typ)
		}

		entry := make([]byte, ColInfoSize)
		entry[0] = byte(c.typ)
		if c.typ == types.Decimal || c.typ == types.Decimal64 {
			// The same packing the C encoder writes, which is why reading this slot as a
			// plain int32 length produces a number that shifts every following column.
			entry[1] = byte(c.scale)
			entry[2] = byte(c.precision)
			entry[4] = byte(c.declared)
		} else {
			binary.LittleEndian.PutUint32(entry[1:], uint32(c.declared))
		}
		infos.Write(entry)
		lengths.Write(u32b(uint32(length)))
		data.Write(region)
	}

	blk := make([]byte, HeaderSize)
	binary.LittleEndian.PutUint32(blk[VersionOffset:], 1)
	binary.LittleEndian.PutUint32(blk[RowsOffset:], uint32(rows))
	binary.LittleEndian.PutUint32(blk[ColsOffset:], uint32(len(cols)))
	binary.LittleEndian.PutUint32(blk[FlagsOffset:], 1<<31)
	blk = append(blk, infos.Bytes()...)
	blk = append(blk, lengths.Bytes()...)
	blk = append(blk, data.Bytes()...)
	binary.LittleEndian.PutUint32(blk[LengthOffset:], uint32(len(blk)+1))
	return append(blk, 0) // blankFill, counted by the length but not by any column
}

func mustParse(t *testing.T, b []byte) *Block {
	t.Helper()
	blk, err := Parse(b)
	if err != nil {
		t.Fatalf("synthetic block: %v\n%s", err, hexDump(b))
	}
	return blk
}

// hexDump keeps a builder mistake legible in the failure output; the captures are checked
// against real bytes, so a wrong block here is the builder's bug.
func hexDump(b []byte) string { return hex.Dump(b) }

// encode writes one value at its storage width, which is where a test states the type rules
// out loud: NCHAR at four bytes per character, the floats as their bit patterns, a DECIMAL as
// a two's-complement mantissa.
func encode(t *testing.T, typ types.Type, v any) []byte {
	t.Helper()
	switch x := v.(type) {
	case int:
		// A bare constant takes the column's width, so a timestamp and an INT can both be
		// written as numbers without the test lying about the type.
		return widen(uint64(x), typ.Size())
	case bool:
		if x {
			return []byte{1}
		}
		return []byte{0}
	case int8:
		return []byte{byte(x)}
	case uint8:
		return []byte{x}
	case int16:
		return u16b(uint16(x))
	case uint16:
		return u16b(x)
	case int32:
		return widen(uint64(x), 4)
	case uint32:
		return u32b(x)
	case int64:
		return u64b(uint64(x))
	case uint64:
		return u64b(x)
	case float32:
		return u32b(math.Float32bits(x))
	case float64:
		return u64b(math.Float64bits(x))
	case *big.Int:
		return u128le(x)
	case string:
		if typ == types.NChar {
			// UTF-32LE: the prefix that counts it is a byte count, which is why NCHAR(n)
			// declares 4n bytes of storage.
			out := make([]byte, 0, 4*len(x))
			for _, r := range x {
				out = append(out, byte(r), byte(r>>8), byte(r>>16), byte(r>>24))
			}
			return out
		}
		return []byte(x)
	case []byte:
		return x
	default:
		t.Fatalf("block builder cannot write a %T as %s", v, typ)
		return nil
	}
}

func widen(v uint64, w int) []byte {
	out := make([]byte, w)
	for i := 0; i < w; i++ {
		out[i] = byte(v >> (8 * i))
	}
	return out
}

// signExtend grows a little-endian value to w bytes, keeping a negative number negative.
func signExtend(b []byte, w int) []byte {
	pad := byte(0)
	if len(b) > 0 && b[len(b)-1]&0x80 != 0 {
		pad = 0xff
	}
	out := make([]byte, w)
	copy(out, b)
	for i := len(b); i < w; i++ {
		out[i] = pad
	}
	return out
}

func u16b(v uint16) []byte { return []byte{byte(v), byte(v >> 8)} }

func u32b(v uint32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, v)
	return b
}

func u64b(v uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, v)
	return b
}

// u128le writes a big.Int as the sixteen little-endian bytes of a two's-complement int128,
// which is what a DECIMAL column holds. FillBytes gives big-endian bytes, so they are reversed.
func u128le(v *big.Int) []byte {
	m := v
	if m.Sign() < 0 {
		m = new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), 128), m)
	}
	be := make([]byte, 16)
	m.FillBytes(be)
	out := make([]byte, 16)
	for i := range be {
		out[i] = be[15-i]
	}
	return out
}
