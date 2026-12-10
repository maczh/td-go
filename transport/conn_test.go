package transport

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// captured is one request frame as the peer saw it, before anything is stripped.
type captured struct {
	head    Header
	content []byte
}

// peer is an in-process stand-in for taosd's transport: it reads real frames and
// lets a test decide what to write back.
type peer struct {
	t        *testing.T
	seal     Seal
	ln       net.Listener
	mu       sync.Mutex
	requests []captured
	wmu      sync.Mutex
	conns    int
}

func newPeer(t *testing.T, seal Seal, handler func(p *peer, c net.Conn, h Header, content []byte)) *peer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &peer{t: t, seal: seal, ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			p.conns++
			p.mu.Unlock()
			go func(c net.Conn) {
				defer c.Close()
				for {
					h, content, err := ReadOne(c, seal, MsgLimit)
					if err != nil {
						return
					}
					p.mu.Lock()
					p.requests = append(p.requests, captured{h, content})
					p.mu.Unlock()
					if handler != nil {
						handler(p, c, h, content)
					}
				}
			}(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return p
}

func (p *peer) addr() string { return p.ln.Addr().String() }

// reply writes one response frame, serialized against other writers so
// concurrent handlers cannot interleave bytes.
func (p *peer) reply(c net.Conn, h Header, content []byte) {
	p.wmu.Lock()
	defer p.wmu.Unlock()
	if err := WriteOne(c, p.seal, h, content); err != nil {
		p.t.Errorf("peer write: %v", err)
	}
}

// wroteRaw answers with bytes the framing helpers would never produce, for
// corruption tests.
func (p *peer) wroteRaw(c net.Conn, b []byte) {
	p.wmu.Lock()
	defer p.wmu.Unlock()
	_, _ = c.Write(b)
}

func (p *peer) seen() []captured {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]captured(nil), p.requests...)
}

func (p *peer) waitFrames(t *testing.T, n int) []captured {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if got := p.seen(); len(got) >= n {
			return got
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("peer saw %d frames, want at least %d", len(p.seen()), n)
	return nil
}

// payload returns a request's body the way a server reads it: the user field
// rides in front of the first frame's content and nothing else.
func payload(h Header, content []byte) []byte {
	if !h.WithUserInfo {
		return content
	}
	n := UserLen
	if h.IsToken {
		n = IdentifierLen
	}
	if len(content) < n {
		return nil
	}
	return content[n:]
}

// echoPeer answers every request with reqType+1 and the request body, which is
// enough to exercise the multiplexer.
func echoPeer(t *testing.T, seal Seal) *peer {
	return newPeer(t, seal, func(p *peer, c net.Conn, h Header, content []byte) {
		p.reply(c, Header{
			MsgType: h.MsgType + 1,
			Seq:     h.Seq,
			Code:    0,
		}, payload(h, content))
	})
}

func dial(t *testing.T, ctx context.Context, p *peer, tweak func(*Config)) *Conn {
	t.Helper()
	cfg := Config{
		User: "root",
		Seal: p.seal,
		// Keep a hung test short rather than waiting out the 90s default.
		ReadTimeout: 3 * time.Second,
	}
	if tweak != nil {
		tweak(&cfg)
	}
	c, err := Dial(ctx, p.addr(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestConnPipelineConcurrent(t *testing.T) {
	for _, seal := range []Seal{SealMagicV2, SealCRC, SealNoCRC} {
		t.Run(seal.String(), func(t *testing.T) {
			p := echoPeer(t, seal)
			c := dial(t, context.Background(), p, nil)

			const n = 64
			var wg sync.WaitGroup
			errs := make([]error, n)
			bodies := make([][]byte, n)
			start := make(chan struct{})
			for i := 0; i < n; i++ {
				bodies[i] = bytes.Repeat([]byte{byte(i)}, i+1)
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					req := &Request{Type: 0x0101, Body: bodies[i]}
					resp, err := c.Do(context.Background(), req)
					if err != nil {
						errs[i] = err
						return
					}
					if !bytes.Equal(resp.Body, bodies[i]) {
						errs[i] = errors.New("body mismatch")
						return
					}
					if resp.Type != req.Type+1 || resp.Seq == 0 {
						errs[i] = errors.New("envelope mismatch")
					}
				}(i)
			}
			close(start)
			wg.Wait()
			for i, err := range errs {
				if err != nil {
					t.Fatalf("request %d: %v", i, err)
				}
			}

			frames := p.waitFrames(t, n)
			if len(frames) != n {
				t.Fatalf("peer saw %d frames, want %d", len(frames), n)
			}
			seqs := map[int64]bool{}
			for _, f := range frames {
				if seqs[f.head.Seq] {
					t.Fatalf("seq %d reused on one connection", f.head.Seq)
				}
				seqs[f.head.Seq] = true
			}
		})
	}
}

// TestConnFirstFrameCarriesUser pins the per-connection user field: exactly the
// first frame has it, at the right length, and msgLen accounts for it.
func TestConnFirstFrameCarriesUser(t *testing.T) {
	p := echoPeer(t, SealCRC)
	c := dial(t, context.Background(), p, func(cfg *Config) { cfg.User = "root" })

	for i := 0; i < 3; i++ {
		if _, err := c.Do(context.Background(), &Request{Type: 0x0193, Body: []byte{byte(i)}}); err != nil {
			t.Fatalf("Do %d: %v", i, err)
		}
	}
	frames := p.waitFrames(t, 3)

	for i, f := range frames {
		wantUser := i == 0
		if f.head.WithUserInfo != wantUser {
			t.Errorf("frame %d WithUserInfo = %v, want %v", i, f.head.WithUserInfo, wantUser)
		}
		wantLen := HeaderLen + 1
		if wantUser {
			wantLen += UserLen
		}
		if int(f.head.MsgLen) != wantLen {
			t.Errorf("frame %d MsgLen = %d, want %d", i, f.head.MsgLen, wantLen)
		}
		if wantUser {
			user := f.content[:UserLen]
			if user[0] != 'r' || user[1] != 'o' || user[2] != 'o' || user[3] != 't' {
				t.Errorf("user field starts %q", user[:4])
			}
			for j, b := range user[4:] {
				if b != 0 {
					t.Errorf("user field not NUL padded at %d: %q", j+4, user)
					break
				}
			}
			if got := f.content[UserLen:]; !bytes.Equal(got, []byte{byte(i)}) {
				t.Errorf("frame %d body = %x, want the payload only", i, got)
			}
		} else if !bytes.Equal(f.content, []byte{byte(i)}) {
			t.Errorf("frame %d content = %x, want %d", i, f.content, i)
		}
	}
}

func TestConnFirstFrameCarriesToken(t *testing.T) {
	p := echoPeer(t, SealMagicV2)
	c := dial(t, context.Background(), p, func(cfg *Config) {
		cfg.User = "root"
		cfg.UseToken = true
		cfg.Identifier = "token-abc"
	})
	if _, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}}); err != nil {
		t.Fatalf("Do: %v", err)
	}
	f := p.waitFrames(t, 1)[0]
	if !f.head.IsToken {
		t.Errorf("IsToken = false, want true when the connection authenticates with a token")
	}
	if want := HeaderLen + IdentifierLen + 1; int(f.head.MsgLen) != want {
		t.Errorf("MsgLen = %d, want %d", f.head.MsgLen, want)
	}
	if got := f.content[:IdentifierLen][:9]; string(got) != "token-abc" {
		t.Errorf("identifier field = %q", got)
	}
}

func TestConnResponseEpSetStrippedFromBody(t *testing.T) {
	eps := EpSet{InUse: 1, Eps: []Ep{{"dnode1", 6030}, {"dnode2", 6030}}}
	p := newPeer(t, SealCRC, func(pp *peer, c net.Conn, h Header, content []byte) {
		body := append(EncodeEpSet(eps), 0xde, 0xad)
		pp.reply(c, Header{MsgType: h.MsgType + 1, Seq: h.Seq, HasEpSet: true}, body)
	})
	c := dial(t, context.Background(), p, nil)

	resp, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if resp.EpSet == nil {
		t.Fatalf("EpSet = nil, want the redirect the frame carried")
	}
	if resp.EpSet.InUse != 1 || len(resp.EpSet.Eps) != 2 || resp.EpSet.Eps[1].FQDN != "dnode2" {
		t.Errorf("EpSet = %+v", resp.EpSet)
	}
	if ep, ok := resp.EpSet.Current(); !ok || ep.String() != "dnode2:6030" {
		t.Errorf("Current() = %v", ep)
	}
	if !bytes.Equal(resp.Body, []byte{0xde, 0xad}) {
		t.Errorf("Body = %x, want the payload behind the epset", resp.Body)
	}
}

func TestConnResponseCompressed(t *testing.T) {
	raw := []byte(strings.Repeat("taos", 900))
	body, ok := CompressContent(raw)
	if !ok {
		t.Skip("payload did not shrink")
	}
	p := newPeer(t, SealCRC, func(pp *peer, c net.Conn, h Header, content []byte) {
		pp.reply(c, Header{MsgType: h.MsgType + 1, Seq: h.Seq, Compressed: true}, body)
	})
	c := dial(t, context.Background(), p, nil)

	resp, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if !bytes.Equal(resp.Body, raw) {
		t.Errorf("Body = %d bytes, want the %d decompressed bytes", len(resp.Body), len(raw))
	}
}

// A server may pack both: the epset lives inside the compressed content, so the
// client has to inflate before it can split.
func TestConnResponseCompressedWithEpSet(t *testing.T) {
	eps := EpSet{Eps: []Ep{{"dn1", 6030}}}
	raw := append(EncodeEpSet(eps), 0x11, 0x22)
	body, ok := CompressContent(raw)
	if !ok {
		t.Skip("payload did not shrink")
	}
	p := newPeer(t, SealCRC, func(pp *peer, c net.Conn, h Header, content []byte) {
		pp.reply(c, Header{MsgType: h.MsgType + 1, Seq: h.Seq, Compressed: true, HasEpSet: true}, body)
	})
	c := dial(t, context.Background(), p, nil)

	resp, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if resp.EpSet == nil || resp.EpSet.Eps[0].FQDN != "dn1" {
		t.Fatalf("EpSet = %+v", resp.EpSet)
	}
	if !bytes.Equal(resp.Body, []byte{0x11, 0x22}) {
		t.Errorf("Body = %x, want 1122", resp.Body)
	}
}

func TestConnWrongResponseType(t *testing.T) {
	p := newPeer(t, SealCRC, func(pp *peer, c net.Conn, h Header, content []byte) {
		pp.reply(c, Header{MsgType: h.MsgType + 2, Seq: h.Seq}, payload(h, content))
	})
	c := dial(t, context.Background(), p, nil)

	_, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if !errors.Is(err, ErrWrongType) {
		t.Fatalf("err = %v, want ErrWrongType", err)
	}
	// The seq matched, so framing is intact and the connection stays usable.
	if c.IsClosed() {
		t.Errorf("connection closed after a type mismatch, want it kept")
	}
}

func TestConnBadChecksumFailsConnection(t *testing.T) {
	p := newPeer(t, SealCRC, func(pp *peer, c net.Conn, h Header, content []byte) {
		var buf bytes.Buffer
		if err := WriteOne(&buf, pp.seal, Header{MsgType: h.MsgType + 1, Seq: h.Seq}, payload(h, content)); err != nil {
			t.Fatalf("WriteOne: %v", err)
		}
		b := buf.Bytes()
		b[offMagic] ^= 0xff
		pp.wroteRaw(c, b)
	})
	c := dial(t, context.Background(), p, nil)

	_, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if !errors.Is(err, ErrBadChecksum) {
		t.Fatalf("err = %v, want ErrBadChecksum", err)
	}
	if !c.IsClosed() {
		t.Errorf("connection still open after a crc failure")
	}
	if _, err := c.Do(context.Background(), &Request{Type: 0x0101}); !errors.Is(err, ErrBadChecksum) {
		t.Errorf("err on a dead connection = %v, want the reason it died", err)
	}
}

func TestConnContextCancelKeepsConnection(t *testing.T) {
	release := make(chan struct{})
	gate := sync.OnceFunc(func() { <-release })

	p := newPeer(t, SealCRC, func(pp *peer, c net.Conn, h Header, content []byte) {
		body := payload(h, content)
		if bytes.Equal(body, []byte("slow")) {
			// Hold the answer until the test releases it, so the caller's
			// deadline is what ends the wait.
			gate()
			body = []byte("late")
		}
		pp.reply(c, Header{MsgType: h.MsgType + 1, Seq: h.Seq}, body)
	})
	c := dial(t, context.Background(), p, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if _, err := c.Do(ctx, &Request{Type: 0x0101, Body: []byte("slow")}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	close(release)

	// The abandoned response arrives and is dropped; the next request works.
	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte("fast")})
		if err == nil {
			if !bytes.Equal(resp.Body, []byte("fast")) {
				t.Fatalf("Body = %q, want the second response", resp.Body)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("connection unusable after a cancel: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestConnCloseWakesWaiters(t *testing.T) {
	p := newPeer(t, SealCRC, nil) // accepts, never answers
	c := dial(t, context.Background(), p, nil)

	go func() {
		time.Sleep(60 * time.Millisecond)
		_ = c.Close()
	}()
	start := time.Now()
	_, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Close did not wake the waiter promptly (%v)", time.Since(start))
	}
}

func TestConnReadTimeoutKillsIdleConnection(t *testing.T) {
	p := newPeer(t, SealCRC, nil)
	c := dial(t, context.Background(), p, func(cfg *Config) { cfg.ReadTimeout = 120 * time.Millisecond })

	_, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if err == nil {
		t.Fatal("err = nil, want a timeout")
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Errorf("err = %v, want a net.Error timeout", err)
	}
	if !c.IsClosed() {
		t.Errorf("connection left open after the read deadline")
	}
}

func TestConnNoRespSendsWithoutWaiting(t *testing.T) {
	p := echoPeer(t, SealCRC)
	c := dial(t, context.Background(), p, nil)

	if _, err := c.Do(context.Background(), &Request{Type: 0x0201, Body: []byte("x"), NoResp: true}); err != nil {
		t.Fatalf("NoResp Do: %v", err)
	}
	f := p.waitFrames(t, 1)[0]
	if !f.head.NoResp {
		t.Errorf("NoResp bit = false on the wire")
	}
	if c.SendCount() != 1 {
		t.Errorf("SendCount = %d, want 1", c.SendCount())
	}
	// The echo reply is unmatched but must not poison the connection.
	if _, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte("y")}); err != nil {
		t.Errorf("Do after a noResp send: %v", err)
	}
}

func TestConnResponseCodePassesThrough(t *testing.T) {
	p := newPeer(t, SealMagicV2, func(pp *peer, c net.Conn, h Header, content []byte) {
		pp.reply(c, Header{MsgType: h.MsgType + 1, Seq: h.Seq, Code: 0xffff}, []byte("errtext"))
	})
	c := dial(t, context.Background(), p, nil)

	resp, err := c.Do(context.Background(), &Request{Type: 0x0101, Body: []byte{1}})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if resp.Code != 0xffff {
		t.Errorf("Code = %#x, want 0xffff", resp.Code)
	}
	if string(resp.Body) != "errtext" {
		t.Errorf("Body = %q", resp.Body)
	}
}

func TestConnDialFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := Dial(ctx, addr, Config{User: "root"}); err == nil {
		t.Fatal("Dial to a closed port succeeded")
	}
}

func TestConnEmptyBodyRequest(t *testing.T) {
	p := echoPeer(t, SealCRC)
	c := dial(t, context.Background(), p, nil)
	resp, err := c.Do(context.Background(), &Request{Type: 0x0193})
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	if len(resp.Body) != 0 {
		t.Errorf("Body = %x, want empty", resp.Body)
	}
	if f := p.waitFrames(t, 1)[0]; int(f.head.MsgLen) != HeaderLen+UserLen {
		t.Errorf("MsgLen = %d, want %d", f.head.MsgLen, HeaderLen+UserLen)
	}
}

// TestConnResponseWithUserInfoIsRefused pins the invariant both ends keep: libtaos
// attaches the user field to a connection's first request (transCli.c:1911), and the
// server repeats it only while it has not learned a user (transSvr.c:1487), so a reply
// that carries one means the bodies would be read 24 bytes off.
func TestConnResponseWithUserInfoIsRefused(t *testing.T) {
	p := newPeer(t, SealCRC, func(pr *peer, c net.Conn, h Header, content []byte) {
		pr.reply(c, Header{MsgType: h.MsgType + 1, Seq: h.Seq, WithUserInfo: true}, make([]byte, UserLen))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c := dial(t, ctx, p, nil)
	defer c.Close()

	if _, err := c.Do(ctx, &Request{Type: 100, Body: []byte{1}}); !errors.Is(err, ErrBadUserInfo) {
		t.Fatalf("Do err = %v, want %v", err, ErrBadUserInfo)
	}
	if c.Err() == nil {
		t.Error("a misaligned response should have killed the connection")
	}
}

func TestCanceledWriterUnblocksAndQueuedRequestsDoNotSend(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	conn := newConn("pipe", Config{WriteTimeout: time.Minute}, local)
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := conn.Do(ctx, &Request{Type: 7, Body: []byte("blocked")})
		done <- err
	}()
	deadline := time.After(2 * time.Second)
	for len(conn.writer) == 0 {
		select {
		case <-deadline:
			t.Fatal("request did not acquire the writer")
		case <-time.After(time.Millisecond):
		}
	}
	queued, stop := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer stop()
	if _, err := conn.Do(queued, &Request{Type: 7}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("queued request returned %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked request returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled write remained blocked")
	}
}
