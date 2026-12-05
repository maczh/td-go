// Package nodesmsg contains the TLV wire primitives used by TDengine's nodesNodeToMsg format.
// It is deliberately separate from wire: nodes messages use network-order TLV headers and values,
// while tencode messages use little-endian fixed fields and varint lengths.
package nodesmsg

import (
	"encoding/binary"
	"errors"
	"math"
)

const HeaderSize = 6 // packed STlv: int16 type followed by int32 value length.

var ErrTLV = errors.New("nodesmsg: invalid TLV")

type Encoder struct{ buf []byte }

func NewEncoder() *Encoder       { return &Encoder{} }
func (e *Encoder) Bytes() []byte { return e.buf }

func (e *Encoder) Field(tag int16, value []byte) error {
	if len(value) > math.MaxInt32 {
		return ErrTLV
	}
	e.buf = binary.BigEndian.AppendUint16(e.buf, uint16(tag))
	e.buf = binary.BigEndian.AppendUint32(e.buf, uint32(len(value)))
	e.buf = append(e.buf, value...)
	return nil
}

func (e *Encoder) Object(tag int16, fn func(*Encoder) error) error {
	child := NewEncoder()
	if err := fn(child); err != nil {
		return err
	}
	return e.Field(tag, child.buf)
}

func (e *Encoder) Node(nodeType int16, fn func(*Encoder) error) error {
	return e.Object(nodeType, fn)
}

func (e *Encoder) I8(tag int16, value int8) error  { return e.Field(tag, []byte{byte(value)}) }
func (e *Encoder) U8(tag int16, value uint8) error { return e.Field(tag, []byte{value}) }

func (e *Encoder) I16(tag int16, value int16) error {
	var b [2]byte
	binary.BigEndian.PutUint16(b[:], uint16(value))
	return e.Field(tag, b[:])
}

func (e *Encoder) I32(tag int16, value int32) error {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(value))
	return e.Field(tag, b[:])
}

func (e *Encoder) U32(tag int16, value uint32) error {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], value)
	return e.Field(tag, b[:])
}

func (e *Encoder) I64(tag int16, value int64) error {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(value))
	return e.Field(tag, b[:])
}

func (e *Encoder) U64(tag int16, value uint64) error {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], value)
	return e.Field(tag, b[:])
}

func (e *Encoder) Double(tag int16, value float64) error {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], math.Float64bits(value))
	return e.Field(tag, b[:])
}

func (e *Encoder) Bool(tag int16, value bool) error {
	if value {
		return e.I8(tag, 1)
	}
	return e.I8(tag, 0)
}

// Value appends an untagged scalar payload, as the C tlvEncodeValue* helpers do inside inline objects.
func (e *Encoder) Value(value []byte) { e.buf = append(e.buf, value...) }

func (e *Encoder) ValueI8(value int8)    { e.buf = append(e.buf, byte(value)) }
func (e *Encoder) ValueU8(value uint8)   { e.buf = append(e.buf, value) }
func (e *Encoder) ValueI16(value int16)  { e.buf = binary.BigEndian.AppendUint16(e.buf, uint16(value)) }
func (e *Encoder) ValueI32(value int32)  { e.buf = binary.BigEndian.AppendUint32(e.buf, uint32(value)) }
func (e *Encoder) ValueU32(value uint32) { e.buf = binary.BigEndian.AppendUint32(e.buf, value) }
func (e *Encoder) ValueI64(value int64)  { e.buf = binary.BigEndian.AppendUint64(e.buf, uint64(value)) }
func (e *Encoder) ValueU64(value uint64) { e.buf = binary.BigEndian.AppendUint64(e.buf, value) }
func (e *Encoder) ValueDouble(value float64) {
	e.buf = binary.BigEndian.AppendUint64(e.buf, math.Float64bits(value))
}

// ValueCStr is the nodes inline-string representation: signed int16 byte length and raw UTF-8 bytes.
func (e *Encoder) ValueCStr(value string) error {
	if len(value) > math.MaxInt16 {
		return ErrTLV
	}
	e.ValueI16(int16(len(value)))
	e.buf = append(e.buf, value...)
	return nil
}

// ValueArray writes an inline array: signed int32 item count followed by each untagged item encoding.
func (e *Encoder) ValueArray(count int, encode func(*Encoder, int) error) error {
	if count < 0 || count > math.MaxInt32 {
		return ErrTLV
	}
	e.ValueI32(int32(count))
	for i := 0; i < count; i++ {
		if err := encode(e, i); err != nil {
			return err
		}
	}
	return nil
}

// CStr writes the nodes format's tagged string: the string bytes without a NUL terminator.
func (e *Encoder) CStr(tag int16, value string) error { return e.Field(tag, []byte(value)) }

type Decoder struct {
	buf []byte
	off int
}

func NewDecoder(buf []byte) *Decoder { return &Decoder{buf: buf} }

func (d *Decoder) Next() (tag int16, value []byte, ok bool, err error) {
	if d.off == len(d.buf) {
		return 0, nil, false, nil
	}
	if d.off > len(d.buf) || len(d.buf)-d.off < HeaderSize {
		return 0, nil, false, ErrTLV
	}
	tag = int16(binary.BigEndian.Uint16(d.buf[d.off:]))
	n := binary.BigEndian.Uint32(d.buf[d.off+2:])
	d.off += HeaderSize
	if uint64(n) > uint64(len(d.buf)-d.off) {
		return 0, nil, false, ErrTLV
	}
	value = d.buf[d.off : d.off+int(n)]
	d.off += int(n)
	return tag, value, true, nil
}
