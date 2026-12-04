// The legacy walker: the encoder TDengine used before SEncoder existed, and the one a handful of
// messages still use today.
//
// tencode (see Encoder) prefixes every message with a scope length and every string with a length that
// counts the NUL. tcoding.h's taosEncode* family does neither: a string is a varint length followed by
// exactly that many bytes, a signed integer is zigzag-encoded and then stored at its full width, and a
// message is just the fields, one after another. That format is not a curiosity -- the TMQ subscribe
// request and the answer to an endpoint ask are still written with it (tmsg.h:6274, tmsg.c:24526), so a
// driver that speaks only tencode to those two messages writes bytes no server reads.
//
// Two of the three differences are invisible to a reader that knows where each field begins. The one that
// is not: a legacy signed integer is zigzag *and* fixed width, so its bytes differ from both I32 and I32v.

package wire

// LegacyI32 appends a legacy fixed-width signed int32 (tcoding.h:107): the zigzag value, four bytes
// little-endian. taosEncodeFixedI16 and I8 have no caller on this path, so they are not ported.
func (e *Encoder) LegacyI32(v int32) { e.U32(zigzag32(v)) }

// LegacyI64 appends a legacy fixed-width signed int64 (tcoding.h:200): the zigzag value, eight bytes
// little-endian.
func (e *Encoder) LegacyI64(v int64) { e.U64(zigzag64(v)) }

// LegacyStr appends a legacy string (tcoding.h:353): the byte count as an unsigned varint, then the bytes.
// No terminator travels, which is what makes an empty string one byte rather than two.
func (e *Encoder) LegacyStr(s string) {
	e.U64v(uint64(len(s)))
	e.buf = append(e.buf, s...)
}

// LegacyI32 reads a legacy fixed-width signed int32, the inverse of Encoder.LegacyI32 (tcoding.h:111).
func (d *Decoder) LegacyI32() int32 {
	v := d.U32()
	return int32(v>>1) ^ -int32(v&1)
}

// LegacyI64 reads a legacy fixed-width signed int64 (tcoding.h:204).
func (d *Decoder) LegacyI64() int64 {
	v := d.U64()
	return int64(v>>1) ^ -int64(v&1)
}

// LegacyStr reads a legacy string of unknown destination size, the shape of taosDecodeString
// (tcoding.h:367): any length the message holds is accepted because the reader allocates room for it.
func (d *Decoder) LegacyStr() string {
	n := int(d.U64v())
	if d.err != nil {
		return ""
	}
	return string(d.take(n))
}

// LegacyStrInto reads a legacy string destined for a char[size] field, which is what
// tDecodeStringToBounded enforces (tmsg.c:24642): the bytes must fit in size-1 so the destination can
// still hold a terminator, and they must fit in the message. A string that fails either test is refused
// with ErrMalformed rather than truncated, because the C client rejects the whole message and a driver
// that quietly accepted a clipped topic name would go looking for a topic the server never sent.
func (d *Decoder) LegacyStrInto(size int) string {
	n := int(d.U64v())
	if d.err != nil || n > size-1 || n > d.Remaining() {
		d.err = ErrMalformed
		return ""
	}
	return string(d.take(n))
}
