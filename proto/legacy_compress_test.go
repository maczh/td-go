package proto

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"testing"

	"github.com/maczh/td-go/v2/transport"
)

// 2.6.0.12 tcpdump goldens captured with server/client compressMsgSize=1024:
// the C client's 7302-byte SUBMIT request and the server's 31253-byte FETCH
// response both travel as SRpcComp envelopes (reserved=0 + BE original length
// + raw LZ4 block) with head.comp=1 (rpcMain.c:1665/1704, rpcHead.h:41).
func TestLegacyRPCCompressGoldens(t *testing.T) {
	for _, tc := range []struct {
		frame string
		plain string
		msg   uint8
	}{
		{"testdata/legacy_comp_submit.bin", "testdata/legacy_comp_submit_plain.bin", 1},
		{"testdata/legacy_comp_fetch.bin", "testdata/legacy_comp_fetch_plain.bin", 6},
	} {
		raw, err := os.ReadFile(tc.frame)
		if err != nil {
			t.Fatal(err)
		}
		h, err := DecodeLegacyRPCHeader(raw)
		if err != nil {
			t.Fatal(err)
		}
		if h.Version != 1 || h.Comp != 1 {
			t.Fatalf("%s: version=%d comp=%d, want 1/1", tc.frame, h.Version, h.Comp)
		}
		if h.MsgType != tc.msg || int(h.MsgLen) != len(raw) {
			t.Fatalf("%s: type=%d msgLen=%d wire=%d", tc.frame, h.MsgType, h.MsgLen, len(raw))
		}
		body := raw[LegacyRPCHeaderLen:]
		if binary.BigEndian.Uint32(body[:4]) != 0 {
			t.Fatalf("%s: SRpcComp.reserved = %x, want 0", tc.frame, body[:4])
		}
		want, err := os.ReadFile(tc.plain)
		if err != nil {
			t.Fatal(err)
		}
		if int32(binary.BigEndian.Uint32(body[4:8])) != int32(len(want)) {
			t.Fatalf("%s: envelope contLen %d, plaintext %d", tc.frame, binary.BigEndian.Uint32(body[4:8]), len(want))
		}
		got, err := transport.DecompressContent(body)
		if err != nil {
			t.Fatalf("%s: %v", tc.frame, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: decompressed %d bytes differ from golden plaintext", tc.frame, len(got))
		}
	}
	// The FETCH plaintext is the very SRetrieveTableRsp the C client hands to the
	// row decoder: 60 rows of (ts, binary(96+5)) completed in one block.
	rsp, err := os.ReadFile("testdata/legacy_comp_fetch_plain.bin")
	if err != nil {
		t.Fatal(err)
	}
	r, err := DecodeLegacyRetrieveRsp(rsp)
	if err != nil {
		t.Fatal(err)
	}
	if r.Rows <= 0 || r.Completed != 1 || r.Precision != 0 {
		t.Fatalf("fetch rsp rows=%d completed=%d precision=%d", r.Rows, r.Completed, r.Precision)
	}
}

// pierrec/lz4 does not guarantee the same bitstream as C LZ4_compress_default,
// so the send path is validated as envelope shape + round trip, and against the
// live server in scripts/td260live.
func TestLegacyConnCompressRoundTrip(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	plain := bytes.Repeat([]byte("0123456789abcdef"), legacyCompressMsgSize/8)
	done := make(chan error, 1)
	go func() {
		c, e := ln.Accept()
		if e != nil {
			done <- e
			return
		}
		defer c.Close()
		h, e := readLegacyHeader(c)
		if e != nil {
			done <- e
			return
		}
		if h.Comp != 1 {
			done <- &LegacyRPCError{Code: -1}
			return
		}
		body := make([]byte, int(h.MsgLen)-LegacyRPCHeaderLen)
		if _, e = io.ReadFull(c, body); e != nil {
			done <- e
			return
		}
		dec, e := transport.DecompressContent(body)
		if e != nil || !bytes.Equal(dec, plain) {
			done <- errors.New("server side: round trip mismatch")
			return
		}
		// Reply with a comp=1 frame of its own.
		h.MsgType++
		h.Comp = 1
		env, ok := transport.CompressContent(bytes.Repeat([]byte("compressed-reply"), 64))
		if !ok {
			done <- errors.New("server side: reply did not compress")
			return
		}
		h.MsgLen = LegacyRPCHeaderLen + int32(len(env))
		_, e = c.Write(append(EncodeLegacyRPCHeader(h), env...))
		done <- e
	}()
	c, err := DialLegacy(context.Background(), ln.Addr().String(), "root")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, body, err := c.Do(context.Background(), LegacyRequest{MsgType: 7, Body: plain})
	if err != nil {
		t.Fatal(err)
	}
	if want := bytes.Repeat([]byte("compressed-reply"), 64); !bytes.Equal(body, want) {
		t.Fatalf("decompressed reply = %d bytes", len(body))
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
