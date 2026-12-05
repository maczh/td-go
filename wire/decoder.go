package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
)

// Errors reported by a Decoder through its sticky error.
var (
	// ErrOutOfRange means a field ran past the end of its encoded scope.
	ErrOutOfRange = errors.New("wire: field exceeds encoded scope")
	// ErrMalformed means a length-prefixed value carries an impossible length.
	ErrMalformed = errors.New("wire: malformed value")
)

// Decoder walks a tencode message.
//
// Read methods do not return errors: the first failure latches and every later
// read becomes a no-op, so callers check Err once after decoding the fields
// they need. This mirrors the TAOS_CHECK_EXIT ladder in the C decoders.
type Decoder struct {
	b     []byte
	pos   int
	end   int
	stack []int
	err   error
}

// NewDecoder returns a decoder over the whole buffer. Call Start first if the
// buffer begins with the int32 payload length, which every tencode message does.
func NewDecoder(b []byte) *Decoder {
	return &Decoder{b: b, end: len(b)}
}

// Err returns the first failure, if any.
func (d *Decoder) Err() error { return d.err }

// IsEnd reports whether the current scope is exhausted, as tDecodeIsEnd does.
// Optional trailing fields are gated on this so one decoder serves every
// server version.
func (d *Decoder) IsEnd() bool { return d.err != nil || d.pos >= d.end }

// Remaining returns the unread bytes of the current scope.
func (d *Decoder) Remaining() int {
	if d.err != nil {
		return 0
	}
	return d.end - d.pos
}

// Start descends into a length-prefixed scope.
func (d *Decoder) Start() {
	if d.err != nil {
		return
	}
	if d.end-d.pos < 4 {
		d.err = ErrOutOfRange
		return
	}
	n := int(binary.LittleEndian.Uint32(d.b[d.pos : d.pos+4]))
	d.pos += 4
	if n < 0 || d.pos+n > d.end {
		d.err = ErrMalformed
		return
	}
	d.stack = append(d.stack, d.end)
	d.end = d.pos + n
}

// End leaves the scope opened by Start, skipping whatever was not read.
func (d *Decoder) End() {
	if d.err != nil {
		return
	}
	i := len(d.stack) - 1
	d.pos = d.end
	d.end = d.stack[i]
	d.stack = d.stack[:i]
}

func (d *Decoder) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || d.end-d.pos < n {
		d.err = ErrOutOfRange
		return nil
	}
	b := d.b[d.pos : d.pos+n]
	d.pos += n
	return b
}

// Raw reads exactly n bytes without a length prefix.
func (d *Decoder) Raw(n int) []byte { return d.take(n) }

// Skip advances past n bytes.
func (d *Decoder) Skip(n int) { d.take(n) }

// U8 reads a byte.
func (d *Decoder) U8() uint8 {
	b := d.take(1)
	if b == nil {
		return 0
	}
	return b[0]
}

// I8 reads a signed byte.
func (d *Decoder) I8() int8 { return int8(d.U8()) }

// Bool reads a one-byte boolean; any non-zero value is true.
func (d *Decoder) Bool() bool { return d.U8() != 0 }

// U16 reads a little-endian uint16.
func (d *Decoder) U16() uint16 {
	b := d.take(2)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint16(b)
}

// I16 reads a little-endian int16.
func (d *Decoder) I16() int16 { return int16(d.U16()) }

// U32 reads a little-endian uint32.
func (d *Decoder) U32() uint32 {
	b := d.take(4)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(b)
}

// I32 reads a little-endian int32.
func (d *Decoder) I32() int32 { return int32(d.U32()) }

// U64 reads a little-endian uint64.
func (d *Decoder) U64() uint64 {
	b := d.take(8)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint64(b)
}

// I64 reads a little-endian int64.
func (d *Decoder) I64() int64 { return int64(d.U64()) }

// Float32 reads an IEEE-754 float32.
func (d *Decoder) Float32() float32 { return math.Float32frombits(d.U32()) }

// Float64 reads an IEEE-754 float64.
func (d *Decoder) Float64() float64 { return math.Float64frombits(d.U64()) }

// U16v reads an LEB128 uint16.
func (d *Decoder) U16v() uint16 { return uint16(d.U32v()) }

// I16v reads a zigzag LEB128 int16.
func (d *Decoder) I16v() int16 { return int16(d.I32v()) }

// U32v reads an LEB128 uint32. The fifth byte may hold at most four bits, which
// is what the C decoder enforces before accepting the value.
func (d *Decoder) U32v() uint32 {
	var v uint32
	for i := 0; ; i++ {
		b := d.U8()
		if d.err != nil {
			return 0
		}
		if i == 4 && b > 0x0f {
			d.err = ErrMalformed
			return 0
		}
		v |= uint32(b&^encodeLimit) << (7 * i)
		if b < encodeLimit {
			return v
		}
	}
}

// I32v reads a zigzag LEB128 int32.
func (d *Decoder) I32v() int32 {
	v := d.U32v()
	return int32(v>>1) ^ -int32(v&1)
}

// U64v reads an LEB128 uint64.
func (d *Decoder) U64v() uint64 {
	var v uint64
	for i := 0; i < 10; i++ {
		b := d.U8()
		if d.err != nil {
			return 0
		}
		if i == 9 && b > 1 {
			d.err = ErrMalformed
			return 0
		}
		v |= uint64(b&^encodeLimit) << (7 * i)
		if b < encodeLimit {
			return v
		}
	}
	d.err = ErrMalformed
	return 0
}

// I64v reads a zigzag LEB128 int64.
func (d *Decoder) I64v() int64 {
	v := d.U64v()
	return int64(v>>1) ^ -int64(v&1)
}

// Binary reads a length-prefixed byte slice. The result borrows from the input
// buffer and must not outlive it; copy it if it must.
func (d *Decoder) Binary() []byte {
	n := int(d.U32v())
	if d.err != nil {
		return nil
	}
	return d.take(n)
}

// CStr reads a NUL-terminated string and reports whether it was present, since
// tEncodeCStr distinguishes NULL from "".
//
// Fixed-size char arrays are encoded with their whole capacity, so the value is
// cut at the first NUL rather than at the end of the field.
func (d *Decoder) CStrPresent() (string, bool) {
	b := d.Binary()
	if d.err != nil {
		return "", false
	}
	if len(b) == 0 {
		return "", false
	}
	if i := bytes.IndexByte(b, 0); i >= 0 {
		return string(b[:i]), true
	}
	return string(b), true
}

// CStr reads a string, yielding the empty string for an absent one.
func (d *Decoder) CStr() string {
	s, _ := d.CStrPresent()
	return s
}

// CStrTo reads a string into a destination of the given capacity, as tDecodeCStrToN does
// (tencode.h:514). It is not the same read as CStr: the last payload byte is dropped as the
// terminator whether or not it is one, so a field whose payload is "abc" without a NUL decodes to
// "ab" here and to "abc" there.
//
// A value longer than the destination is still accepted when a NUL falls inside it, because a
// fixed char array is historically encoded with its whole capacity plus one byte, and the copy
// stops at the terminator rather than at the declared length. A long value with no terminator in
// reach is the case the C rejects, so it latches an error here too.
func (d *Decoder) CStrTo(capacity int) string {
	b := d.Binary()
	if d.err != nil {
		return ""
	}
	n := len(b)
	if n > 0 {
		n--
	}
	if n+1 <= capacity {
		return string(b[:n])
	}
	i := bytes.IndexByte(b[:capacity], 0)
	if i < 0 {
		d.err = ErrMalformed
		return ""
	}
	return string(b[:i])
}
