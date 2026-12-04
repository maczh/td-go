// Package wire implements TDengine's message payload codec, a port of
// TDengine's source/util/src/tencode.c and include/util/tencode.h.
//
// Every tencode message is an int32 little-endian payload length followed by
// that many bytes of fields. Fixed-width integers are native little-endian;
// the *v variants are LEB128 (zigzag for signed). A Binary is a U32v length
// plus that many bytes; a CStr is a Binary whose bytes are NUL-terminated, so
// an encoded CStr costs strlen+1 bytes and U32v(0) means NULL.
//
// The wire format is byte-identical from TDengine 3.0 through 3.4.
package wire

import (
	"encoding/binary"
	"math"
)

const encodeLimit = 0x80

// Encoder appends tencode values to a growable buffer.
//
// Start and End model tStartEncode and tEndEncode: the length written by End
// counts the bytes after the length field, never the field itself.
type Encoder struct {
	buf   []byte
	marks []int
}

// NewEncoder returns an empty encoder.
func NewEncoder() *Encoder { return &Encoder{} }

// NewEncoderOn returns an encoder that appends onto the end of buf and keeps what buf already holds,
// which is how a caller writes a header, then a body after it, then patches the header in place: the whole
// message lives in one buffer the caller may reuse, rather than in an encoding and a copy of it.
func NewEncoderOn(buf []byte) *Encoder { return &Encoder{buf: buf} }

// Bytes returns the encoded message. It is only complete after every Start
// has been matched by an End.
func (e *Encoder) Bytes() []byte { return e.buf }

// Start opens a length-prefixed scope.
func (e *Encoder) Start() {
	e.marks = append(e.marks, len(e.buf))
	e.buf = binary.LittleEndian.AppendUint32(e.buf, 0)
}

// End closes the scope opened by the matching Start and back-patches its length.
func (e *Encoder) End() {
	i := len(e.marks) - 1
	m := e.marks[i]
	e.marks = e.marks[:i]
	binary.LittleEndian.PutUint32(e.buf[m:], uint32(len(e.buf)-m-4))
}

// Raw appends bytes verbatim, without any length prefix.
func (e *Encoder) Raw(p []byte) { e.buf = append(e.buf, p...) }

// U8 appends a single byte.
func (e *Encoder) U8(v uint8) { e.buf = append(e.buf, v) }

// I8 appends a signed byte.
func (e *Encoder) I8(v int8) { e.U8(uint8(v)) }

// U16 appends a little-endian uint16.
func (e *Encoder) U16(v uint16) { e.buf = binary.LittleEndian.AppendUint16(e.buf, v) }

// I16 appends a little-endian int16.
func (e *Encoder) I16(v int16) { e.U16(uint16(v)) }

// U32 appends a little-endian uint32.
func (e *Encoder) U32(v uint32) { e.buf = binary.LittleEndian.AppendUint32(e.buf, v) }

// I32 appends a little-endian int32.
func (e *Encoder) I32(v int32) { e.U32(uint32(v)) }

// U64 appends a little-endian uint64.
func (e *Encoder) U64(v uint64) { e.buf = binary.LittleEndian.AppendUint64(e.buf, v) }

// I64 appends a little-endian int64.
func (e *Encoder) I64(v int64) { e.U64(uint64(v)) }

// Bool appends a one-byte boolean, as tEncodeBool does.
func (e *Encoder) Bool(v bool) {
	if v {
		e.U8(1)
		return
	}
	e.U8(0)
}

// Float32 appends the IEEE-754 bits of v.
func (e *Encoder) Float32(v float32) { e.U32(math.Float32bits(v)) }

// Float64 appends the IEEE-754 bits of v.
func (e *Encoder) Float64(v float64) { e.U64(math.Float64bits(v)) }

// U16v appends a zigzag-free LEB128 uint16.
func (e *Encoder) U16v(v uint16) { e.U32v(uint32(v)) }

// I16v appends a zigzag LEB128 int16.
func (e *Encoder) I16v(v int16) { e.I32v(int32(v)) }

// U32v appends an LEB128 uint32.
func (e *Encoder) U32v(v uint32) {
	for v >= encodeLimit {
		e.U8(byte(v) | encodeLimit)
		v >>= 7
	}
	e.U8(byte(v))
}

// I32v appends a zigzag LEB128 int32.
func (e *Encoder) I32v(v int32) { e.U32v(zigzag32(v)) }

// U64v appends an LEB128 uint64.
func (e *Encoder) U64v(v uint64) {
	for v >= encodeLimit {
		e.U8(byte(v) | encodeLimit)
		v >>= 7
	}
	e.U8(byte(v))
}

// I64v appends a zigzag LEB128 int64.
func (e *Encoder) I64v(v int64) { e.U64v(zigzag64(v)) }

// Binary appends a length-prefixed byte slice.
func (e *Encoder) Binary(p []byte) {
	e.U32v(uint32(len(p)))
	e.Raw(p)
}

// CStr appends a NUL-terminated string, as tEncodeCStr does. Call NilCStr for
// an absent string, which the C encoder writes as a zero length.
func (e *Encoder) CStr(s string) {
	e.U32v(uint32(len(s)) + 1)
	e.Raw(append([]byte(s), 0))
}

// NilCStr appends an absent string.
func (e *Encoder) NilCStr() { e.U32v(0) }

// CStrWithLen appends s padded or truncated to exactly n bytes, followed by a
// NUL, matching tEncodeCStrWithLen over a fixed char array.
func (e *Encoder) CStrWithLen(s string, n int) {
	e.U32v(uint32(n) + 1)
	for i := 0; i < n; i++ {
		if i < len(s) {
			e.U8(s[i])
		} else {
			e.U8(0)
		}
	}
	e.U8(0)
}

func zigzag32(v int32) uint32 { return uint32(v<<1) ^ uint32(v>>31) }

func zigzag64(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) }
