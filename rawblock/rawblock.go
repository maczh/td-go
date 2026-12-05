// Copyright (c) 2026 Macro Zhang
//
// This file is part of td-go and derives from taosdata/driver-go v3.9.0
// (common/parser/block.go), which is MIT licensed -- see THIRD-PARTY-NOTICES.md.
//
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package rawblock decodes the columnar block TDengine uses to carry rows.
//
// One block is a column-major slice of a result: a header saying how many rows and
// columns it holds, an array saying what each column is, an array saying how many
// bytes each column's values occupy, and then those values laid out end to end. The
// same structure appears in the native protocol's fetch and TMQ replies and in
// taosadapter's fetch_raw_block frames, so this package sits below both transports.
//
// The rules encoded here were measured against 3.3.6.0 and 3.4.4.2 rather than read
// out of a guess; rawblock/testdata holds the captures, and each capture is replayed
// by a test that asserts every value in it:
//
//   - the header is 28 bytes: version, length, rows, cols, flags, group id;
//   - a fixed-width column is a null bitmap of (rows+7)/8 bytes followed by rows
//     values at the type's stride, and the column's declared length counts the
//     values only, not the bitmap;
//   - a variable-length column has no bitmap: it is an int32 offset per row, where
//     -1 means NULL, followed by the payloads it indexes. Each payload is a u16 byte
//     length and then the bytes, except BLOB, which only 3.4.4.2 can send and which
//     prefixes a u32 instead;
//   - NCHAR is four bytes per character, so its length prefix is four times the
//     character count -- the schema's "NCHAR(n) is 4n+2 bytes" rule arriving on the
//     wire as a consequence;
//   - one byte follows the last column's data, the C encoder's blankFill flag, which is
//     why the header's length is one larger than the sum of the regions a caller walks.
//     Parse treats the block as ending where the last column ends, so the extra byte
//     neither confuses it nor reaches a value.
//
// A block carries no column names and no timestamp unit: those live in the result
// metadata the query returned, which is why Time takes a types.Precision instead of
// finding one.
//
// Nothing here uses unsafe: every read is a bounds check against a []byte, so a
// corrupt or truncated block becomes an error rather than a segfault. That is the
// point of retargeting driver-go's decoder, whose unsafe.Pointer indexing assumes the
// C client allocated the memory and validated it.
package rawblock

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/maczh/td-go/v2/types"
)

// Block header layout, the offsets driver-go names the same way.
const (
	VersionOffset = 0  // int32, 1 in every block measured so far
	LengthOffset  = 4  // int32, the whole block including this header
	RowsOffset    = 8  // int32
	ColsOffset    = 12 // int32
	FlagsOffset   = 16 // uint32, inert: see flagColumnSegment's note below
	GroupIDOffset = 20 // uint64, the group a stream or join block belongs to
	HeaderSize    = 28
	ColInfoOffset = HeaderSize
	ColInfoSize   = 5 // int8 type + int32 declared bytes
)

// The word at FlagsOffset is the C encoder's flagSegment, and no bit of it moves a byte.
// Bit 31 says the column metadata follows, which is true of every block td-go reads, and
// bits 29-30 carry a stream's scan phase. It is the field driver-go mislabels
// hasColumnSegment, and the reason a 0x80000000 in a header is ordinary rather than a
// format change: td-go reads nothing here, and a test that sets these bits asserts the
// columns still land where they did.

// Version 1 is what both supported server generations put in the blocks td-go has
// captured; version 2 is the other one the C decoder accepts (BLOCK_VERSION_1 and
// BLOCK_VERSION_2 in include/libs/function/tdatablock.h), which the C client writes when
// it normalises a block it read for its own use. The two differ in tdatablock.c only in
// the byte order of the column-length array, and both orders are what td-go reads here:
// a version 1 block off taosadapter carries the array little-endian, as measured.
//
// The open question is recorded rather than guessed away: blockEncodeImpl in
// source/common/src/tdatablock.c writes that array through htonl, so a version 1 block
// taken straight off the native TCP wire may hold it big-endian. td-go has parsed none
// of those yet -- the native fetch and TMQ paths arrive in later milestones -- and the
// first one must check this against a capture instead of assuming this package is right,
// because a wrong byte order there does not fail: it reports a length that shifts every
// column and yields plausible garbage.
const maxBlockVersion = 2

var (
	// ErrShort reports a buffer that cannot hold the header it claims to.
	ErrShort = errors.New("rawblock: truncated block")
	// ErrBadLength reports a header whose length exceeds the buffer.
	ErrBadLength = errors.New("rawblock: block length exceeds the buffer")
	// ErrBadVersion reports a block whose layout td-go has not seen, which it refuses
	// rather than decoding with the previous version's offsets and returning plausible
	// garbage.
	ErrBadVersion = errors.New("rawblock: unsupported block version")
	// ErrBadType reports a column whose type number no TDengine this package knows
	// sends, which a newer server can do.
	ErrBadType = errors.New("rawblock: unknown column type")
	// ErrTooWide reports header numbers that cannot fit the buffer, i.e. a column
	// array longer than the block.
	ErrTooWide = errors.New("rawblock: column arrays do not fit the block")
	// ErrRowRange reports a row outside the block.
	ErrRowRange = errors.New("rawblock: row out of range")
	// ErrColRange reports a column outside the block.
	ErrColRange = errors.New("rawblock: column out of range")
	// ErrTypeMismatch reports a typed getter used on a column of another type, which
	// is a caller bug rather than a wire fault.
	ErrTypeMismatch = errors.New("rawblock: getter does not match column type")
	// ErrCorrupt reports lengths inside a column that the data cannot hold: an offset
	// past the payload area, a value length past the column, an NCHAR length that is
	// not a whole number of characters.
	ErrCorrupt = errors.New("rawblock: block contents out of range")
)

// Block is one decoded columnar block. It borrows the caller's buffer: Parse does not
// copy, so a block is only good while the bytes it was parsed from are unchanged.
//
// A Block is safe for concurrent reads, including from goroutines that read different
// rows of the same column, because nothing here mutates after Parse returns.
type Block struct {
	version int32
	length  int32
	groupID uint64
	rows    int
	cols    []Column
}

// Column is one column of a Block: its declared type, the widths the server gave it,
// and the byte ranges its values occupy.
type Column struct {
	typ     types.Type
	bytes   int32
	scale   uint8
	precise uint8

	// nulls is the bitmap for a fixed-width column, nil for a variable-length one,
	// which marks NULL with an offset of -1 instead.
	nulls []byte
	// offsets holds the variable-length columns' int32 per-row offsets.
	offsets []byte
	// data holds the values: rows*width bytes for a fixed column, the payload area
	// for a variable one.
	data []byte
}

// BitmapLen is the number of bytes TDengine spends on one null bitmap, and is exported
// because a writer -- the native block encoder, and the tests -- needs the same rule.
func BitmapLen(rows int) int { return (rows + 7) >> 3 }

// Parse decodes one block from b and returns it. b may hold fewer bytes than the
// block declares, which is an error, but may hold more, since a frame reader hands
// over a buffer that still has the next message in it; only the first length bytes are
// examined.
func Parse(b []byte) (*Block, error) {
	if len(b) < HeaderSize {
		return nil, fmt.Errorf("%w: header needs %d bytes, got %d", ErrShort, HeaderSize, len(b))
	}
	blk := &Block{
		version: int32(binary.LittleEndian.Uint32(b[VersionOffset:])),
		length:  int32(binary.LittleEndian.Uint32(b[LengthOffset:])),
		rows:    int(int32(binary.LittleEndian.Uint32(b[RowsOffset:]))),
	}
	blk.groupID = binary.LittleEndian.Uint64(b[GroupIDOffset:])

	if blk.version < 1 || blk.version > maxBlockVersion {
		return nil, fmt.Errorf("%w: got %d, td-go decodes 1..%d", ErrBadVersion, blk.version, maxBlockVersion)
	}
	if blk.length < HeaderSize {
		return nil, fmt.Errorf("%w: length %d", ErrBadLength, blk.length)
	}
	if int(blk.length) > len(b) {
		return nil, fmt.Errorf("%w: length %d, buffer %d", ErrShort, blk.length, len(b))
	}
	if blk.rows < 0 {
		return nil, fmt.Errorf("%w: %d rows", ErrCorrupt, blk.rows)
	}
	cols := int(int32(binary.LittleEndian.Uint32(b[ColsOffset:])))
	if cols < 0 {
		return nil, fmt.Errorf("%w: %d columns", ErrCorrupt, cols)
	}
	// Every column costs an info entry and a length slot before its data does, so a
	// count that cannot fit is not a column count. The division is the bound; cols==0
	// stays legal because the product is then zero.
	if int64(cols)*(ColInfoSize+4) > int64(blk.length-HeaderSize) {
		return nil, fmt.Errorf("%w: %d columns in %d bytes", ErrTooWide, cols, blk.length)
	}

	body := b[:blk.length]
	lengthOff := ColInfoOffset + cols*ColInfoSize
	dataOff := lengthOff + cols*4
	bmLen := BitmapLen(blk.rows)
	// C blockDecodeColumnLength uses network order for version 1 and host
	// little-endian order for version 2. Do not choose based on plausibility:
	// large result blocks can make the wrong order appear to fit.
	var lengthOrder binary.ByteOrder = binary.LittleEndian
	if !columnLengthsFit(body, cols, blk.rows, lengthOff, dataOff, binary.LittleEndian) &&
		columnLengthsFit(body, cols, blk.rows, lengthOff, dataOff, binary.BigEndian) {
		lengthOrder = binary.BigEndian
	}

	blk.cols = make([]Column, cols)
	for i := 0; i < cols; i++ {
		info := body[ColInfoOffset+i*ColInfoSize:]
		t := types.Type(int8(info[0]))
		if !t.Valid() {
			return nil, fmt.Errorf("%w: column %d has type %d", ErrBadType, i, int(info[0]))
		}
		c := &blk.cols[i]
		c.typ = t
		c.bytes = int32(binary.LittleEndian.Uint32(info[1:]))
		if t == types.Decimal || t == types.Decimal64 {
			// A decimal's slot is packed as bytes<<24 | precision<<8 | scale, so the
			// plain int32 is a descriptor rather than a length and the width is the top
			// byte. Every other type leaves scale and precision at zero, which is why
			// this is the only place they are read: an INT whose Scale() reported 4 would
			// look like a fact about the data rather than a stray byte.
			c.scale = info[1]
			c.precise = info[2]
			c.bytes = int32(info[4])
		}

		colLen := int(int32(lengthOrder.Uint32(body[lengthOff+i*4:])))
		if colLen < 0 {
			return nil, fmt.Errorf("%w: column %d length %d", ErrCorrupt, i, colLen)
		}

		need := bmLen + colLen
		if t.IsVarLen() {
			need = blk.rows*4 + colLen
		} else if w := t.Size(); w > 0 && t != types.Null && colLen < blk.rows*w {
			return nil, fmt.Errorf("%w: column %d is %s with %d bytes for %d rows",
				ErrCorrupt, i, t, colLen, blk.rows)
		}
		if dataOff+need > len(body) {
			return nil, fmt.Errorf("%w: column %d (%s) needs %d bytes at %d, block ends at %d",
				ErrShort, i, t, need, dataOff, len(body))
		}

		if t.IsVarLen() {
			c.offsets = body[dataOff : dataOff+blk.rows*4]
			c.data = body[dataOff+blk.rows*4 : dataOff+blk.rows*4+colLen]
		} else {
			c.nulls = body[dataOff : dataOff+bmLen]
			c.data = body[dataOff+bmLen : dataOff+bmLen+colLen]
		}
		dataOff += need
	}
	return blk, nil
}

// NormalizeNativeLengths converts the network-order column lengths emitted by
// native blockEncode into the little-endian representation consumed by Parse.
func NormalizeNativeLengths(b []byte) []byte {
	if len(b) < HeaderSize {
		return b
	}
	cols := int(int32(binary.LittleEndian.Uint32(b[ColsOffset:])))
	lengthOff := ColInfoOffset + cols*ColInfoSize
	if cols < 0 || lengthOff+cols*4 > len(b) {
		return b
	}
	out := append([]byte(nil), b...)
	// Mark the normalized copy as version 2 so Parse's version-specific
	// decoder cannot heuristically select network order again.
	binary.LittleEndian.PutUint32(out[VersionOffset:], 2)
	for i := 0; i < cols; i++ {
		v := binary.BigEndian.Uint32(b[lengthOff+i*4:])
		binary.LittleEndian.PutUint32(out[lengthOff+i*4:], v)
	}
	return out
}

// Native TCP blocks may encode column lengths in network byte order, while adapter
// fetch_raw_block frames use little endian. Select the interpretation that fits the
// declared block, preferring the adapter layout when both are plausible.
func columnLengthsFit(body []byte, cols, rows, lengthOff, dataOff int, order binary.ByteOrder) bool {
	remaining := len(body) - dataOff - 1 // the final C blankFill byte
	if remaining < 0 {
		return false
	}
	for i := 0; i < cols; i++ {
		info := body[ColInfoOffset+i*ColInfoSize:]
		t := types.Type(int8(info[0]))
		if !t.Valid() {
			return false
		}
		length := int64(int32(order.Uint32(body[lengthOff+i*4:])))
		if length < 0 {
			return false
		}
		need := length + int64(BitmapLen(rows))
		if t.IsVarLen() {
			need = length + int64(rows*4)
		} else if width := t.Size(); width > 0 && t != types.Null && length < int64(rows*width) {
			return false
		}
		if need > int64(remaining) {
			return false
		}
		remaining -= int(need)
	}
	return true
}

// Rows is the number of rows in the block, which every column has exactly.
func (b *Block) Rows() int { return b.rows }

// Cols is the number of columns, matching the order the result's fields were reported
// in.
func (b *Block) Cols() int { return len(b.cols) }

// Version is the block layout version from the header.
func (b *Block) Version() int32 { return b.version }

// GroupID is the group a block belongs to, which the query path leaves at 0 and stream
// and join results use to identify a window or partition.
func (b *Block) GroupID() uint64 { return b.groupID }

// Col returns one column. The Block, not a caller, owns its memory.
func (b *Block) Col(i int) (*Column, error) {
	if i < 0 || i >= len(b.cols) {
		return nil, fmt.Errorf("%w: %d of %d", ErrColRange, i, len(b.cols))
	}
	return &b.cols[i], nil
}

// Row returns one row as Go values, in column order, with nil for a NULL. It is the
// shape database/sql and a user scanning a result want; reading a column at a time with
// Column.Value avoids the allocation.
//
// Timestamps arrive as the int64 the server sent. Use Column.Time for the instant.
func (b *Block) Row(row int) ([]any, error) {
	if row < 0 || row >= b.rows {
		return nil, fmt.Errorf("%w: %d of %d", ErrRowRange, row, b.rows)
	}
	v := make([]any, len(b.cols))
	for i := range b.cols {
		x, err := b.cols[i].Value(row)
		if err != nil {
			return nil, fmt.Errorf("rawblock: row %d column %d: %w", row, i, err)
		}
		v[i] = x
	}
	return v, nil
}

// Type is the column's type as the server declared it.
func (c *Column) Type() types.Type { return c.typ }

// Bytes is the declared width from the schema: for VARCHAR and NCHAR and VARBINARY the
// maximum value size, for the rest the storage width.
func (c *Column) Bytes() int32 { return c.bytes }

// Scale is the decimal scale for DECIMAL and DECIMAL64 and zero otherwise, which is
// what a caller needs to turn Value's mantissa into a number.
func (c *Column) Scale() int { return int(c.scale) }

// Precision is the decimal precision for DECIMAL and DECIMAL64, which TDengine counts
// as significant digits.
func (c *Column) Precision() int { return int(c.precise) }

// IsNull reports whether one row of this column is NULL. A row outside the block reads as
// not null and Value reports it as an error, so the block's row count, not this method, is
// the bound a caller respects.
func (c *Column) IsNull(row int) bool {
	if c.offsets != nil {
		o, ok := c.offset(row)
		return ok && o < 0
	}
	if row < 0 || row >= len(c.nulls)*8 {
		return false
	}
	// TDengine numbers bits from the high end of the byte, so row 0 is 0x80.
	return c.nulls[row>>3]&(1<<(7-row&7)) != 0
}

// offset is the variable-length column's read primitive: where a row's payload starts,
// -1 for NULL, and false for an out-of-range row.
func (c *Column) offset(row int) (int, bool) {
	if row < 0 || row*4 > len(c.offsets)-4 {
		return 0, false
	}
	return int(int32(binary.LittleEndian.Uint32(c.offsets[row*4:]))), true
}

// Value decodes one row into the Go type that matches the column's type: bool, the
// sized integers, float32/float64, int64 for a timestamp, []byte for VARBINARY, GEOMETRY
// and the blobs, string for VARCHAR, NCHAR and JSON, and a scaled decimal string for the
// DECIMALs -- a string because a DECIMAL(38) mantissa exceeds int64 and the point is that
// no digit is lost. It returns nil for NULL.
func (c *Column) Value(row int) (any, error) {
	if c.typ == types.Null {
		return nil, nil
	}
	if c.IsNull(row) {
		return nil, nil
	}
	switch c.typ {
	case types.Bool:
		x, err := c.byte(row)
		return x != 0, err
	case types.TinyInt:
		x, err := c.byte(row)
		return int8(x), err
	case types.UTinyInt:
		x, err := c.byte(row)
		return x, err
	case types.SmallInt, types.USmallInt:
		x, err := c.fixed(row, 2)
		if err != nil {
			return nil, err
		}
		if c.typ == types.SmallInt {
			return int16(x), nil
		}
		return uint16(x), nil
	case types.Int, types.UInt:
		x, err := c.fixed(row, 4)
		if err != nil {
			return nil, err
		}
		if c.typ == types.Int {
			return int32(x), nil
		}
		return uint32(x), nil
	case types.BigInt, types.Timestamp:
		x, err := c.fixed(row, 8)
		if err != nil {
			return nil, err
		}
		return int64(x), nil
	case types.UBigInt:
		x, err := c.fixed(row, 8)
		if err != nil {
			return nil, err
		}
		return x, nil
	case types.Float:
		x, err := c.fixed(row, 4)
		if err != nil {
			return nil, err
		}
		return math.Float32frombits(uint32(x)), nil
	case types.Double:
		x, err := c.fixed(row, 8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(x), nil
	case types.VarChar:
		raw, err := c.payload(row, 2)
		if err != nil {
			return nil, err
		}
		return string(raw), nil
	case types.VarBinary, types.Geometry:
		return c.payload(row, 2)
	case types.NChar:
		raw, err := c.payload(row, 2)
		if err != nil {
			return nil, err
		}
		return decodeNChar(raw)
	case types.JSON:
		raw, err := c.payload(row, 2)
		if err != nil {
			return nil, err
		}
		return string(raw), nil
	case types.Blob, types.MediumBlob:
		// Only 3.4.4.2 can produce these, and it widens their length prefix to 32 bits
		// to hold the value.
		return c.payload(row, 4)
	case types.Decimal64:
		x, err := c.fixed(row, 8)
		if err != nil {
			return nil, err
		}
		return formatDecimal(strconv.FormatInt(int64(x), 10), c.Scale()), nil
	case types.Decimal:
		raw, err := c.slice(row*16, 16)
		if err != nil {
			return nil, err
		}
		lo := binary.LittleEndian.Uint64(raw)
		hi := int64(binary.LittleEndian.Uint64(raw[8:]))
		v := new(big.Int).Lsh(big.NewInt(hi), 64)
		v.Add(v, new(big.Int).SetUint64(lo))
		return formatDecimal(v.String(), c.Scale()), nil
	default:
		return nil, fmt.Errorf("%w: %s", ErrCorrupt, c.typ)
	}
}

// Time decodes a TIMESTAMP row as an instant. The block does not say which unit it was
// counted in, so the precision comes from the result metadata; an unknown precision
// reads as milliseconds, which is what TDengine's own client assumes.
//
// The returned time.Time is in the local zone, since the server sends an offset-free
// count and the zone the user sees is a client choice.
//
// A count that does not fit the unit is refused rather than scaled: nanoseconds reach
// year 2262 at the top of int64, so a block whose unit was read wrong would otherwise
// land on an arbitrary date -- one that looks like data, in a column where nothing else
// would disagree with it.
func (c *Column) Time(row int, p types.Precision) (time.Time, error) {
	if c.typ != types.Timestamp {
		return time.Time{}, fmt.Errorf("%w: %s is not TIMESTAMP", ErrTypeMismatch, c.typ)
	}
	if c.IsNull(row) {
		return time.Time{}, nil
	}
	x, err := c.fixed(row, 8)
	if err != nil {
		return time.Time{}, err
	}
	v := int64(x)
	unit := int64(p.Duration())
	// unit is never zero: an unknown precision reads as milliseconds.
	if unit > 1 && (v > math.MaxInt64/unit || v < math.MinInt64/unit) {
		return time.Time{}, fmt.Errorf("%w: %d is beyond the instants a %s timestamp can hold",
			ErrCorrupt, v, p)
	}
	nsec := v * unit
	return time.Unix(nsec/int64(time.Second), nsec%int64(time.Second)), nil
}

func (c *Column) byte(row int) (byte, error) {
	raw, err := c.slice(row, 1)
	if err != nil {
		return 0, err
	}
	return raw[0], nil
}

// fixed reads a little-endian value of w bytes at row stride w.
func (c *Column) fixed(row, w int) (uint64, error) {
	raw, err := c.slice(row*w, w)
	if err != nil {
		return 0, err
	}
	switch w {
	case 1:
		return uint64(raw[0]), nil
	case 2:
		return uint64(binary.LittleEndian.Uint16(raw)), nil
	case 4:
		return uint64(binary.LittleEndian.Uint32(raw)), nil
	case 8:
		return binary.LittleEndian.Uint64(raw), nil
	default:
		return 0, fmt.Errorf("%w: width %d", ErrCorrupt, w)
	}
}

func (c *Column) slice(at, n int) ([]byte, error) {
	if at < 0 || n < 0 || at+n > len(c.data) {
		return nil, fmt.Errorf("%w: %s wants %d bytes at %d of %d", ErrCorrupt, c.typ, n, at, len(c.data))
	}
	return c.data[at : at+n], nil
}

// payload reads one variable-length value: the length prefix, then that many bytes.
func (c *Column) payload(row, prefix int) ([]byte, error) {
	at, ok := c.offset(row)
	if !ok {
		return nil, fmt.Errorf("%w: %d of %d", ErrCorrupt, row, len(c.offsets)/4)
	}
	if at < 0 {
		return nil, nil
	}
	if at+prefix > len(c.data) {
		return nil, fmt.Errorf("%w: %s offset %d leaves no room for its length", ErrCorrupt, c.typ, at)
	}
	var n int
	switch prefix {
	case 2:
		n = int(binary.LittleEndian.Uint16(c.data[at:]))
	case 4:
		n = int(binary.LittleEndian.Uint32(c.data[at:]))
	default:
		return nil, fmt.Errorf("%w: prefix %d", ErrCorrupt, prefix)
	}
	start, end := at+prefix, at+prefix+n
	if n < 0 || end > len(c.data) {
		return nil, fmt.Errorf("%w: %s says %d bytes at %d, %d available", ErrCorrupt, c.typ, n, at, len(c.data)-start)
	}
	// A copy, not a view: a caller keeps a row's value after the block's buffer is
	// recycled by the next fetch.
	out := make([]byte, n)
	copy(out, c.data[start:end])
	return out, nil
}

// decodeNChar turns a block's NCHAR payload, which holds four bytes per character, into
// a Go string. The length the payload carries is the byte count, so the divisor here is
// the reason NCHAR(n) costs 4n bytes of storage.
func decodeNChar(raw []byte) (string, error) {
	if len(raw)%4 != 0 {
		return "", fmt.Errorf("%w: NCHAR payload of %d bytes is not a whole number of characters",
			ErrCorrupt, len(raw))
	}
	out := make([]rune, 0, len(raw)/4)
	for i := 0; i+4 <= len(raw); i += 4 {
		// The unsigned comparison matters: a rune is int32, so 0xffffffff would read as -1,
		// pass a signed upper-bound check, and arrive as U+FFFD.
		u := binary.LittleEndian.Uint32(raw[i:])
		if u > uint32(utf8.MaxRune) || (u >= 0xD800 && u <= 0xDFFF) {
			return "", fmt.Errorf("%w: NCHAR code point %#x", ErrCorrupt, u)
		}
		out = append(out, rune(u))
	}
	return string(out), nil
}

// formatDecimal places the point in an integer mantissa, the way TDengine prints a
// DECIMAL: the scale counts digits from the right, and a mantissa shorter than its own
// scale gets leading zeros.
func formatDecimal(mantissa string, scale int) string {
	if scale <= 0 {
		return mantissa
	}
	neg := strings.HasPrefix(mantissa, "-")
	digits := mantissa
	if neg {
		digits = digits[1:]
	}
	for len(digits) <= scale {
		digits = "0" + digits
	}
	n := len(digits)
	out := digits[:n-scale] + "." + digits[n-scale:]
	if neg {
		return "-" + out
	}
	return out
}

// DecimalMantissa returns the stored little-endian decimal integer without
// converting through text. It borrows the block buffer; NULL returns nil.
func (c *Column) DecimalMantissa(row int) ([]byte, error) {
	if c.typ != types.Decimal && c.typ != types.Decimal64 {
		return nil, ErrTypeMismatch
	}
	width := c.typ.Size()
	if row < 0 || row >= len(c.data)/width {
		return nil, ErrRowRange
	}
	if c.IsNull(row) {
		return nil, nil
	}
	return c.slice(row*width, width)
}
