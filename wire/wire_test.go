package wire

import (
	"bytes"
	"encoding/hex"
	"math"
	"math/rand"
	"strings"
	"testing"
)

func mustHex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatalf("bad test vector %q: %v", s, err)
	}
	return b
}

func TestEncodeVectors(t *testing.T) {
	tests := []struct {
		name string
		want string
		fn   func(e *Encoder)
	}{
		{"scope", "05 00 00 00 01 78 56 34 12", func(e *Encoder) {
			e.Start()
			e.I8(1)
			e.I32(0x12345678)
			e.End()
		}},
		{"empty scope", "00 00 00 00", func(e *Encoder) {
			e.Start()
			e.End()
		}},
		{"nested scope", "06 00 00 00 01 01 00 00 00 0a", func(e *Encoder) {
			e.Start()
			e.U8(1)
			e.Start()
			e.U8(10)
			e.End()
			e.End()
		}},
		{"u32v", "00 7f 80 01 ac 02 ff ff ff ff 0f", func(e *Encoder) {
			e.U32v(0)
			e.U32v(127)
			e.U32v(128)
			e.U32v(300)
			e.U32v(math.MaxUint32)
		}},
		{"i32v", "00 01 02 03 d8 04", func(e *Encoder) {
			e.I32v(0)
			e.I32v(-1)
			e.I32v(1)
			e.I32v(-2)
			e.I32v(300)
		}},
		{"i64v", "00 01 02 ff 01", func(e *Encoder) {
			e.I64v(0)
			e.I64v(-1)
			e.I64v(1)
			e.I64v(-128)
		}},
		{"cstr", "05 72 6f 6f 74 00", func(e *Encoder) { e.CStr("root") }},
		{"empty cstr", "01 00", func(e *Encoder) { e.CStr("") }},
		{"nil cstr", "00", func(e *Encoder) { e.NilCStr() }},
		{"cstr with len", "06 61 62 63 00 00 00", func(e *Encoder) { e.CStrWithLen("abc", 5) }},
		{"binary", "03 01 02 03", func(e *Encoder) { e.Binary([]byte{1, 2, 3}) }},
		{"empty binary", "00", func(e *Encoder) { e.Binary(nil) }},
		{"fixed ints", "01 02 00 03 00 00 00 01", func(e *Encoder) {
			e.U8(1)
			e.U16(2)
			e.U32(3)
			e.U8(1)
		}},
		{"float", "00 00 60 40 00 00 00 00 00 00 14 40", func(e *Encoder) {
			e.Float32(3.5)
			e.Float64(5.0)
		}},
		{"bool", "01 00", func(e *Encoder) {
			e.Bool(true)
			e.Bool(false)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := NewEncoder()
			tc.fn(e)
			if got := hex.EncodeToString(e.Bytes()); got != strings.ReplaceAll(tc.want, " ", "") {
				t.Errorf("encode:\n got %s\nwant %s", got, strings.ReplaceAll(tc.want, " ", ""))
			}
		})
	}
}

func TestDecodeVectors(t *testing.T) {
	d := NewDecoder(mustHex(t, "05 00 00 00 01 78 56 34 12"))
	d.Start()
	if got := d.I8(); got != 1 {
		t.Errorf("I8 = %d, want 1", got)
	}
	if got := d.I32(); got != 0x12345678 {
		t.Errorf("I32 = %#x, want 0x12345678", got)
	}
	if !d.IsEnd() {
		t.Errorf("IsEnd = false after reading every field")
	}
	d.End()
	if err := d.Err(); err != nil {
		t.Fatalf("Err = %v", err)
	}
}

func TestDecodeOptionalTrailingFields(t *testing.T) {
	// The version-tolerant pattern every 3.4 decoder uses: gate on IsEnd, so one
	// decoder reads a 3.3 message that stops early and a 3.4 message with a tail.
	e := NewEncoder()
	e.Start()
	e.I32(7)
	e.I32(9)
	e.End()
	b := e.Bytes()

	d := NewDecoder(b)
	d.Start()
	if got := d.I32(); got != 7 {
		t.Errorf("first I32 = %d, want 7", got)
	}
	if d.IsEnd() {
		t.Errorf("IsEnd = true, want one trailing field left")
	}
	if got := d.I32(); got != 9 {
		t.Errorf("second I32 = %d, want 9", got)
	}
	if !d.IsEnd() {
		t.Errorf("IsEnd = false, want scope exhausted")
	}
	if err := d.Err(); err != nil {
		t.Fatalf("Err = %v", err)
	}
}

func TestDecodeMissingTrailingFields(t *testing.T) {
	e := NewEncoder()
	e.Start()
	e.I32(7)
	e.End()

	d := NewDecoder(e.Bytes())
	d.Start()
	if got := d.I32(); got != 7 {
		t.Errorf("I32 = %d, want 7", got)
	}
	tail := int32(-1)
	if !d.IsEnd() {
		tail = d.I32()
	}
	if tail != -1 {
		t.Errorf("tail = %d, want the field left untouched", tail)
	}
	if err := d.Err(); err != nil {
		t.Fatalf("Err = %v, want an absent optional field to be clean", err)
	}
}

func TestDecoderErrors(t *testing.T) {
	tests := []struct {
		name string
		in   string
		read func(*Decoder)
	}{
		{"scope length overruns buffer", "08 00 00 00 01", func(d *Decoder) { d.Start() }},
		{"field past scope", "01 00 00 00 01 02 03", func(d *Decoder) {
			d.Start()
			d.U8()
			d.U8()
		}},
		{"u32v too long", "ff ff ff ff ff", func(d *Decoder) { d.U32v() }},
		{"u64v too long", "ff ff ff ff ff ff ff ff ff ff 7f", func(d *Decoder) { d.U64v() }},
		{"binary length overruns", "7f", func(d *Decoder) { d.Binary() }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := NewDecoder(mustHex(t, tc.in))
			tc.read(d)
			if d.Err() == nil {
				t.Errorf("Err = nil, want failure")
			}
		})
	}
}

func TestStickyErrorStopsReads(t *testing.T) {
	d := NewDecoder(mustHex(t, "01 00 00 00"))
	d.Start()
	d.U8()
	if d.U32() != 0 {
		t.Errorf("read after error returned data")
	}
	if d.Err() == nil {
		t.Errorf("Err = nil after over-reading")
	}
}

func TestRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	e := NewEncoder()
	e.Start()
	want := []uint64{rng.Uint64(), uint64(rng.Int63()), 0, 1, 1 << 32}
	for _, v := range want {
		e.U64v(v)
	}
	strs := []string{"root", "taosdata", "", strings.Repeat("x", 200)}
	for _, s := range strs {
		e.CStr(s)
	}
	e.NilCStr()
	i64s := []int64{math.MinInt64, math.MaxInt64, -1, 0, 1}
	for _, v := range i64s {
		e.I64v(v)
	}
	e.Binary([]byte{9, 8, 7})
	e.CStrWithLen("ab", 8)
	e.End()

	d := NewDecoder(e.Bytes())
	d.Start()
	for i, w := range want {
		if got := d.U64v(); got != w {
			t.Fatalf("U64v[%d] = %d, want %d", i, got, w)
		}
	}
	for i, w := range strs {
		got, ok := d.CStrPresent()
		if !ok || got != w {
			t.Fatalf("CStr[%d] = %q,%v want %q", i, got, ok, w)
		}
	}
	if _, ok := d.CStrPresent(); ok {
		t.Errorf("CStrPresent = true for an absent string")
	}
	for i, w := range i64s {
		if got := d.I64v(); got != w {
			t.Fatalf("I64v[%d] = %d, want %d", i, got, w)
		}
	}
	if got := d.Binary(); !bytes.Equal(got, []byte{9, 8, 7}) {
		t.Errorf("Binary = %v", got)
	}
	if got := d.CStr(); got != "ab" {
		t.Errorf("CStrWithLen = %q, want %q", got, "ab")
	}
	d.End()
	if err := d.Err(); err != nil {
		t.Fatalf("Err = %v", err)
	}
}

func TestDecodeCStrToFixedArrayYieldsValue(t *testing.T) {
	// tEncodeCStrWithLen(fqdn, 128) over a short name emits 129 bytes of mostly
	// NUL; the string must stop at the first NUL, as tDecodeCStrTo does.
	e := NewEncoder()
	e.Start()
	buf := make([]byte, 128)
	copy(buf, "dn-node1")
	e.Binary(append(buf, 0))
	e.End()

	d := NewDecoder(e.Bytes())
	d.Start()
	if got := d.CStr(); got != "dn-node1" {
		t.Errorf("CStr = %q, want %q", got, "dn-node1")
	}
	if err := d.Err(); err != nil {
		t.Fatalf("Err = %v", err)
	}
}

func FuzzDecoder(f *testing.F) {
	seeds := [][]byte{
		mustHex(f, "05 00 00 00 01 78 56 34 12"),
		mustHex(f, "06 00 00 00 01 01 00 00 00 0a"),
		mustHex(f, "ff ff ff ff ff"),
		mustHex(f, "01 00 00 00 2a"),
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		d := NewDecoder(b)
		d.Start()
		d.U8()
		d.I32()
		d.U32v()
		d.I64v()
		d.CStr()
		d.Binary()
		d.Raw(3)
		d.End()
		if d.Err() != nil && d.Remaining() != 0 {
			t.Fatalf("error latched but Remaining = %d", d.Remaining())
		}
	})
}
