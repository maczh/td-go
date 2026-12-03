package transport

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"strings"
	"testing"
)

// goldenFrame is a hand-assembled STransMsgHead: every integer big endian,
// msgType little endian, traceId copied raw, and both bitfield bytes set from
// the four flags. If any of those rules drifts, this vector fails.
const goldenFrame = "5355" +
	"0102030405060708" + // timestamp
	"0a0b0c0d" + // compatibilityVer
	"11223344" + // magicNum
	"000102030405060708090a0b0c0d0e0f" + // traceId
	"1112131415161718" + // qid
	"deadbeef" + // code
	"01010000" + // msgType (LE)
	"00000120" + // msgLen (BE, 288)
	"000000000000002a" // seqNum (BE, 42)

func goldenHeader() Header {
	var tid TraceID
	for i := range tid {
		tid[i] = byte(i)
	}
	return Header{
		Version:      Version34,
		Compressed:   true,
		NoResp:       true,
		WithUserInfo: true,
		IsToken:      true,
		SPI:          1,
		HasEpSet:     true,

		Timestamp: 0x0102030405060708,
		CompatVer: 0x0a0b0c0d,
		Magic:     0x11223344,
		TraceID:   tid,
		QID:       0x1112131415161718,
		Code:      0xdeadbeef,
		MsgType:   0x00000101,
		MsgLen:    288,
		Seq:       42,
	}
}

func mustDecodeHex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatalf("bad vector %q: %v", s, err)
	}
	return b
}

func TestHeaderEncodeGolden(t *testing.T) {
	got := hex.EncodeToString(goldenHeader().Encode(nil))
	if got != goldenFrame {
		t.Errorf("encode:\n got %s\nwant %s", got, goldenFrame)
	}
}

func TestHeaderDecodeGolden(t *testing.T) {
	b := mustDecodeHex(t, goldenFrame)
	if len(b) != HeaderLen {
		t.Fatalf("vector is %d bytes, want %d", len(b), HeaderLen)
	}
	want := goldenHeader()
	got, err := DecodeHeader(b)
	if err != nil {
		t.Fatalf("DecodeHeader: %v", err)
	}
	if got != want {
		t.Errorf("decode:\n got %+v\nwant %+v", got, want)
	}
}

func TestHeaderDecodeRejects(t *testing.T) {
	tests := []struct {
		name string
		poke func(b []byte)
		want error
	}{
		{"truncated", func(b []byte) {}, ErrShortHeader},
		{"version 0", func(b []byte) { b[0] &= 0xf0 }, ErrBadVersion},
		{"version 1", func(b []byte) { b[0] = (b[0] & 0xf0) | 1 }, ErrBadVersion},
		{"version 4", func(b []byte) { b[0] = (b[0] & 0xf0) | 4 }, ErrBadVersion},
		{"msgLen below header", func(b []byte) { binary.BigEndian.PutUint32(b[offMsgLen:], HeaderLen-1) }, ErrBadMsgLen},
		{"msgLen negative", func(b []byte) { binary.BigEndian.PutUint32(b[offMsgLen:], math.MaxUint32) }, ErrBadMsgLen},
		{"msgLen over limit", func(b []byte) { binary.BigEndian.PutUint32(b[offMsgLen:], PacketLimit) }, ErrBadMsgLen},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := mustDecodeHex(t, goldenFrame)
			if tc.name == "truncated" {
				b = b[:HeaderLen-1]
			} else {
				tc.poke(b)
			}
			if _, err := DecodeHeader(b); !errors.Is(err, tc.want) {
				t.Errorf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

// TestSealMagicV2 pins the constant 3.3 expects in the field 3.4 reuses for CRC.
func TestSealMagicV2(t *testing.T) {
	h := Header{MsgType: 0x0101, Seq: 1}
	frame := Frame(nil, SealMagicV2, h, []byte("body"))
	if got := binary.BigEndian.Uint32(frame[offMagic:]); got != magicV2 {
		t.Errorf("magicNum = %#08x, want %#08x", got, magicV2)
	}
	if got := frame[0] & 0x0f; got != Version33 {
		t.Errorf("version = %d, want %d", got, Version33)
	}
	if err := SealMagicV2.Verify(frame); err != nil {
		t.Fatalf("Verify: %v", err)
	}

	bad := append([]byte(nil), frame...)
	bad[offMagic] ^= 0xff
	if err := SealMagicV2.Verify(bad); !errors.Is(err, ErrBadMagic) {
		t.Errorf("Verify after corrupting magic = %v, want ErrBadMagic", err)
	}
}

func TestSealCRC(t *testing.T) {
	h := Header{MsgType: 0x0101, Seq: 7, QID: 99}
	frame := Frame(nil, SealCRC, h, []byte(nil), []byte("payload bytes"))

	// Independent of the two-range trick Verify uses: zero the field in a copy
	// and hash the whole frame, which is literally what transDoCrc does.
	naive := append([]byte(nil), frame...)
	binary.BigEndian.PutUint32(naive[offMagic:], 0)
	want := crc32.Checksum(naive, crc32.MakeTable(crc32.Castagnoli))
	if got := binary.BigEndian.Uint32(frame[offMagic:]); got != want {
		t.Errorf("magicNum = %#08x, want %#08x", got, want)
	}
	if err := SealCRC.Verify(frame); err != nil {
		t.Fatalf("Verify: %v", err)
	}

	before := append([]byte(nil), frame...)
	tampered := append([]byte(nil), frame...)
	tampered[len(tampered)-1] ^= 0x01
	if err := SealCRC.Verify(tampered); !errors.Is(err, ErrBadChecksum) {
		t.Errorf("Verify after corrupting payload = %v, want ErrBadChecksum", err)
	}
	if err := SealCRC.Verify(frame); err != nil {
		t.Errorf("Verify on the intact frame = %v, want nil", err)
	}
	if !bytes.Equal(before, frame) {
		t.Errorf("Verify rewrote the frame it checked")
	}
}

func TestSealNoCRC(t *testing.T) {
	frame := Frame(nil, SealNoCRC, Header{MsgType: 0x0101}, []byte("x"))
	if got := binary.BigEndian.Uint32(frame[offMagic:]); got != 0 {
		t.Errorf("magicNum = %#08x, want 0", got)
	}
	if got := frame[0] & 0x0f; got != Version34 {
		t.Errorf("version = %d, want %d", got, Version34)
	}
	// A peer with crc disabled leaves garbage here; the C receiver skips the
	// comparison rather than rejecting the frame.
	binary.BigEndian.PutUint32(frame[offMagic:], 0xdeadbeef)
	if err := SealNoCRC.Verify(frame); err != nil {
		t.Errorf("Verify = %v, want nil", err)
	}
}

func TestSealVersions(t *testing.T) {
	for _, tc := range []struct {
		s    Seal
		want uint8
	}{
		{SealMagicV2, Version33},
		{SealCRC, Version34},
		{SealNoCRC, Version34},
	} {
		if got := tc.s.Version(); got != tc.want {
			t.Errorf("%v.Version() = %d, want %d", tc.s, got, tc.want)
		}
	}
}

func TestFrameSetsLengthAndVersion(t *testing.T) {
	user := bytes.Repeat([]byte{0}, UserLen)
	frame := Frame(nil, SealCRC, Header{MsgType: 0x0201, Seq: 3}, user, []byte("abcd"))

	h, err := DecodeHeader(frame)
	if err != nil {
		t.Fatalf("DecodeHeader: %v", err)
	}
	if want := HeaderLen + len(user) + 4; int(h.MsgLen) != want {
		t.Errorf("MsgLen = %d, want %d", h.MsgLen, want)
	}
	if h.Version != Version34 {
		t.Errorf("Version = %d, want %d", h.Version, Version34)
	}
	if len(frame) != int(h.MsgLen) {
		t.Errorf("frame is %d bytes, header says %d", len(frame), h.MsgLen)
	}
}

func TestReadOneRoundTrip(t *testing.T) {
	cases := []struct {
		name    string
		seal    Seal
		h       Header
		content []byte
	}{
		{"crc", SealCRC, Header{MsgType: 0x0101, Seq: 1}, []byte("hello")},
		{"magic v2 empty body", SealMagicV2, Header{MsgType: 0x0193, Seq: 2, Code: 5}, nil},
		{"no crc", SealNoCRC, Header{MsgType: 0x080D, Seq: math.MaxInt64}, bytes.Repeat([]byte{0xa5}, 1000)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := WriteOne(&buf, tc.seal, tc.h, tc.content); err != nil {
				t.Fatalf("WriteOne: %v", err)
			}
			h, got, err := ReadOne(&buf, tc.seal, MsgLimit)
			if err != nil {
				t.Fatalf("ReadOne: %v", err)
			}
			if h.MsgType != tc.h.MsgType || h.Seq != tc.h.Seq || h.Code != tc.h.Code {
				t.Errorf("header = %+v, want msgType %#x seq %d code %d", h, tc.h.MsgType, tc.h.Seq, tc.h.Code)
			}
			if !bytes.Equal(got, tc.content) && !(len(got) == 0 && len(tc.content) == 0) {
				t.Errorf("content = %q, want %q", got, tc.content)
			}
			if buf.Len() != 0 {
				t.Errorf("ReadOne left %d bytes unconsumed", buf.Len())
			}
		})
	}
}

func TestReadOneRejects(t *testing.T) {
	t.Run("oversized", func(t *testing.T) {
		var buf bytes.Buffer
		if err := WriteOne(&buf, SealCRC, Header{MsgType: 1, Seq: 1}, bytes.Repeat([]byte{1}, 4096)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ReadOne(&buf, SealCRC, 1024); !errors.Is(err, ErrBadMsgLen) {
			t.Errorf("err = %v, want ErrBadMsgLen", err)
		}
	})
	t.Run("bad crc", func(t *testing.T) {
		b := mustEncodeFrame(t, SealCRC, Header{MsgType: 1, Seq: 1}, []byte("data"))
		b[len(b)-1] ^= 0xff
		if _, _, err := ReadOne(bytes.NewReader(b), SealCRC, MsgLimit); !errors.Is(err, ErrBadChecksum) {
			t.Errorf("err = %v, want ErrBadChecksum", err)
		}
	})
	t.Run("truncated body", func(t *testing.T) {
		b := mustEncodeFrame(t, SealCRC, Header{MsgType: 1, Seq: 1}, []byte("data"))
		_, _, err := ReadOne(bytes.NewReader(b[:len(b)-2]), SealCRC, MsgLimit)
		if !errors.Is(err, ErrShortHeader) && err != io.ErrUnexpectedEOF && !errors.Is(err, io.EOF) {
			t.Errorf("err = %v, want a short-read error", err)
		}
	})
	t.Run("truncated header", func(t *testing.T) {
		_, _, err := ReadOne(bytes.NewReader([]byte{1, 2, 3}), SealCRC, MsgLimit)
		if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
			t.Errorf("err = %v, want a short-read error", err)
		}
	})
}

func mustEncodeFrame(t testing.TB, seal Seal, h Header, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := WriteOne(&buf, seal, h, content); err != nil {
		t.Fatalf("WriteOne: %v", err)
	}
	return buf.Bytes()
}

func TestEpSetRoundTrip(t *testing.T) {
	in := EpSet{
		InUse: 1,
		Eps: []Ep{
			{FQDN: "dnode-1.td.svc", Port: 6030},
			{FQDN: "dnode-2.td.svc", Port: 6030},
		},
	}
	b := EncodeEpSet(in)
	// 4-byte scope length + inUse + numOfEps + 5 slots of (u16 + varint(129) + 129).
	if want := 4 + 2 + MaxReplicas*(2+2+129); len(b) != want {
		t.Errorf("encoded size = %d, want %d (all replica slots are always on the wire)", len(b), want)
	}

	got, n, err := DecodeEpSet(b)
	if err != nil {
		t.Fatalf("DecodeEpSet: %v", err)
	}
	if n != len(b) {
		t.Errorf("consumed %d bytes, want %d", n, len(b))
	}
	if got.InUse != in.InUse || len(got.Eps) != len(in.Eps) {
		t.Fatalf("decode = %+v, want %+v", got, in)
	}
	for i := range in.Eps {
		if got.Eps[i] != in.Eps[i] {
			t.Errorf("ep[%d] = %+v, want %+v", i, got.Eps[i], in.Eps[i])
		}
	}
}

func TestEpSetEmptyDecodesToNoEndpoints(t *testing.T) {
	b := EncodeEpSet(EpSet{})
	got, n, err := DecodeEpSet(b)
	if err != nil {
		t.Fatalf("DecodeEpSet: %v", err)
	}
	if len(got.Eps) != 0 || got.InUse != 0 || n != len(b) {
		t.Errorf("decode = %+v consumed %d, want no endpoints", got, n)
	}
}

func TestEpSetLeavesPayloadBehindIt(t *testing.T) {
	// A hasEpSet response is the epset followed by the real message; the
	// consumed count is what splits them.
	body := EncodeEpSet(EpSet{Eps: []Ep{{FQDN: "h1", Port: 6030}}})
	full := append(body, 0xde, 0xad, 0xbe, 0xef)

	_, n, err := DecodeEpSet(full)
	if err != nil {
		t.Fatalf("DecodeEpSet: %v", err)
	}
	if got := full[n:]; !bytes.Equal(got, []byte{0xde, 0xad, 0xbe, 0xef}) {
		t.Errorf("payload after epset = %x", got)
	}
}

func TestEpSetCountValidation(t *testing.T) {
	// Encode a raw scope and mutate the counts, mirroring the checks
	// tDecodeSEpSet performs before touching the slots.
	mk := func(inUse, num int8) []byte {
		var b []byte
		b = append(b, 0, 0, 0, 0)
		b = append(b, byte(inUse), byte(num))
		for i := 0; i < MaxReplicas; i++ {
			b = append(b, 0x35, 0x00)
			b = append(b, 0x81, 0x01)
			b = append(b, make([]byte, 129)...)
		}
		binary.LittleEndian.PutUint32(b, uint32(len(b)-4))
		return b
	}
	for _, tc := range []struct {
		name       string
		inUse, num int8
	}{
		{"num over replica count", 0, MaxReplicas + 1},
		{"negative num", 0, -1},
		{"inUse over replica count", MaxReplicas, MaxReplicas},
		{"inUse past num", 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := DecodeEpSet(mk(tc.inUse, tc.num)); !errors.Is(err, ErrBadEpSet) {
				t.Errorf("err = %v, want ErrBadEpSet", err)
			}
		})
	}
}

func TestEpSetTruncatedScopeFails(t *testing.T) {
	b := EncodeEpSet(EpSet{Eps: []Ep{{FQDN: "h", Port: 1}}})
	if _, _, err := DecodeEpSet(b[:len(b)-10]); err == nil {
		t.Errorf("err = nil, want failure on a short scope")
	}
	if _, _, err := DecodeEpSet(nil); err == nil {
		t.Errorf("err = nil, want failure on an empty buffer")
	}
}

func TestEpSetCurrent(t *testing.T) {
	es := EpSet{InUse: 1, Eps: []Ep{{"a", 1}, {"b", 2}}}
	if got, ok := es.Current(); !ok || got.FQDN != "b" {
		t.Errorf("Current() = %v,%v", got, ok)
	}
	if _, ok := (EpSet{}).Current(); ok {
		t.Errorf("Current() on an empty set returned ok")
	}
}

func TestCompressRoundTrip(t *testing.T) {
	raw := bytes.Repeat([]byte("taosdata"), 2000)
	body, ok := CompressContent(raw)
	if !ok {
		t.Skip("compressor declined this payload")
	}
	got, err := DecompressContent(body)
	if err != nil {
		t.Fatalf("DecompressContent: %v", err)
	}
	if !bytes.Equal(got, raw) {
		t.Errorf("round trip differs: %d bytes back, %d in", len(got), len(raw))
	}
	if len(body) >= len(raw) {
		t.Errorf("compressed body %d >= raw %d", len(body), len(raw))
	}
}

func TestCompressRejectsGarbage(t *testing.T) {
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"shorter than envelope", []byte{0, 0, 0, 0, 0}},
		{"zero original length", []byte{0, 0, 0, 0, 0, 0, 0, 0, 1}},
		{"negative original length", []byte{0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 1}},
		{"over limit", func() []byte {
			b := []byte{0, 0, 0, 0, 0xff, 0xff, 0xff, 0x7f, 1}
			return b
		}()},
		{"unusable block", []byte{0, 0, 0, 0, 10, 0, 0, 0, 0xff, 0xff, 0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := DecompressContent(tc.body); !errors.Is(err, ErrBadCompressed) {
				t.Errorf("err = %v, want ErrBadCompressed", err)
			}
		})
	}
}

func FuzzDecodeFrame(f *testing.F) {
	f.Add(mustDecodeHex(f, goldenFrame))
	f.Add(EncodeEpSet(EpSet{InUse: 0, Eps: []Ep{{"dnode1", 6030}}}))
	f.Add(Frame(nil, SealCRC, Header{MsgType: 0x0101, Seq: 1}, []byte("seed")))
	// comp/noResp/hasEpSet/isToken/withUserInfo are 2-bit fields, and values 2
	// and 3 have no assigned meaning; the C receiver only tests comp == 1 and
	// truthiness elsewhere, so such a frame must not be mis-framed or panic.
	weird := make([]byte, HeaderLen)
	weird[0] = Version34 | 3<<4 | 3<<6
	weird[1] = 3 | 3<<2 | 3<<4 | 3<<6
	binary.BigEndian.PutUint32(weird[offMsgLen:], HeaderLen)
	f.Add(weird)
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, b []byte) {
		h, err := DecodeHeader(b)
		if err != nil {
			return
		}
		// Anything accepted must be re-emittable without losing a field the
		// protocol uses, and readable back off the wire at the promised length.
		frame := Frame(nil, SealCRC, h, []byte("body"))
		got, err := DecodeHeader(frame)
		if err != nil {
			t.Fatalf("re-encoded header rejected: %v", err)
		}
		if got.MsgType != h.MsgType || got.Seq != h.Seq || got.Code != h.Code ||
			got.QID != h.QID || got.CompatVer != h.CompatVer || got.Timestamp != h.Timestamp ||
			got.Compressed != h.Compressed || got.NoResp != h.NoResp ||
			got.WithUserInfo != h.WithUserInfo || got.IsToken != h.IsToken ||
			got.SPI != h.SPI || got.HasEpSet != h.HasEpSet || got.TraceID != h.TraceID {
			t.Fatalf("re-encode lost header fields:\n got %+v\nwant %+v", got, h)
		}
		if int(got.MsgLen) != len(frame) {
			t.Fatalf("MsgLen = %d, frame is %d bytes", got.MsgLen, len(frame))
		}
		_, content, err := ReadOne(bytes.NewReader(frame), SealCRC, MsgLimit)
		if err != nil {
			t.Fatalf("ReadOne of our own frame: %v", err)
		}
		if string(content) != "body" {
			t.Fatalf("content = %q, want %q", content, "body")
		}
	})
}
