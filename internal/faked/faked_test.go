package faked_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/internal/faked"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/transport"
)

// The fake is the harness every package above proto/ will be tested with, so these
// tests are about two things: that it answers the way a real mnode does, and that it
// survives being driven hard. Where the C source is the spec, the reference is in the
// comment; proto/live_test.go is what pins the same behavior to real servers.

func start(t *testing.T, cfg faked.Config) *faked.Server {
	t.Helper()
	s, err := faked.New(cfg)
	if err != nil {
		t.Fatalf("start fake: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// connect handshakes with the fake and returns a live connection.
func connect(t *testing.T, s *faked.Server, req proto.ConnectReq) (*transport.Conn, *proto.ConnectRsp) {
	t.Helper()
	if req.User == "" {
		req.User = faked.DefaultUser
	}
	if req.Password == "" {
		req.Password = faked.DefaultPassword
	}
	if req.ServerVersion == "" {
		req.ServerVersion = s.Version().Text
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, rsp, err := proto.Dial(ctx, s.Addr(), req)
	if err != nil {
		t.Fatalf("dial fake at %s: %v", s.Addr(), err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn, rsp
}

func TestConnectDefaults(t *testing.T) {
	s := start(t, faked.Config{Databases: []string{"keep"}})
	conn, rsp := connect(t, s, proto.ConnectReq{DB: "keep", App: "td-go-test"})

	if rsp.ConnID != 1 {
		t.Errorf("ConnID = %d, want the first session id", rsp.ConnID)
	}
	if rsp.AcctID != 1 || rsp.ClusterID != 1 || rsp.DnodeNum != 1 {
		t.Errorf("acct/cluster/dnodes = %d/%d/%d, want 1/1/1", rsp.AcctID, rsp.ClusterID, rsp.DnodeNum)
	}
	if !rsp.SuperUser || !rsp.SysInfo {
		t.Errorf("super=%v sys=%v, want both for the default user", rsp.SuperUser, rsp.SysInfo)
	}
	if rsp.Version != faked.DefaultVersion || rsp.DetailVer != faked.DefaultVersion {
		t.Errorf("version = %q detail %q, want %q", rsp.Version, rsp.DetailVer, faked.DefaultVersion)
	}
	if rsp.ConnType != proto.ConnTypeQuery {
		t.Errorf("ConnType = %s, want the query default", rsp.ConnType)
	}
	if rsp.SvrTime == 0 {
		t.Errorf("SvrTime = 0, want the fake's clock in seconds")
	}
	ep, ok := rsp.EpSet.Current()
	if !ok {
		t.Fatalf("EpSet %s has no usable endpoint", rsp.EpSet)
	}
	host, port, err := net.SplitHostPort(s.Addr())
	if err != nil {
		t.Fatalf("fake address %q: %v", s.Addr(), err)
	}
	if ep.FQDN != host || port != strconv.FormatUint(uint64(ep.Port), 10) {
		t.Errorf("advertised %s, want the listener at %s", ep, host+":"+port)
	}
	if conn.Err() != nil {
		t.Fatalf("connection unhealthy after handshake: %v", conn.Err())
	}

	reqs := s.Requests()
	if len(reqs) != 1 {
		t.Fatalf("recorded %d requests, want the handshake alone", len(reqs))
	}
	got := reqs[0]
	if got.Type != uint32(msgtype.MndConnect) {
		t.Errorf("request type = %#04x, want %#04x", got.Type, uint32(msgtype.MndConnect))
	}
	if got.Seq != 1 {
		t.Errorf("request seqNum = %d, want 1", got.Seq)
	}
	if got.User != faked.DefaultUser {
		t.Errorf("frame user field = %q, want %q", got.User, faked.DefaultUser)
	}
	if got.Header.Timestamp == 0 || got.Header.CompatVer != s.Version().CompatVer() {
		t.Errorf("header stamp/compat = %d/%d, want a stamp and %d",
			got.Header.Timestamp, got.Header.CompatVer, s.Version().CompatVer())
	}
	f, err := proto.DecodeConnectReq(got.Body)
	if err != nil {
		t.Fatalf("decode recorded CONNECT payload: %v", err)
	}
	if f.App != "td-go-test" || f.DB != "keep" || f.ServerVer != faked.DefaultVersion {
		t.Errorf("payload app/db/sVer = %q/%q/%q", f.App, f.DB, f.ServerVer)
	}
	// The hash on the wire is the one the C would compare, so a mistake in
	// PassHash or in the 31-character cut is visible here without a server.
	if want := proto.PassHash(faked.DefaultPassword)[:proto.MaxPasswdLen-1]; f.PassHash != want {
		t.Errorf("passwd = %q, want the 31-character MD5 %q", f.PassHash, want)
	}

	// Sessions are numbered, which is how a pool test tells two connections apart.
	_, again := connect(t, s, proto.ConnectReq{})
	if again.ConnID != 2 {
		t.Errorf("second ConnID = %d, want 2", again.ConnID)
	}
}

func TestConnectRefusals(t *testing.T) {
	tests := []struct {
		name string
		cfg  faked.Config
		req  proto.ConnectReq
		want error
	}{
		{
			name: "wrong password",
			req:  proto.ConnectReq{Password: "not-the-password"},
			want: errs.MndAuthFailure,
		},
		{
			name: "unknown user",
			req:  proto.ConnectReq{User: "guest"},
			want: errs.MndUserNotExist,
		},
		{
			name: "other patch",
			// Still 3.4 framing, so the refusal arrives as a code rather than a
			// dropped connection.
			req:  proto.ConnectReq{ServerVersion: "3.4.5.2.community"},
			want: errs.VersionNotCompatible,
		},
		{
			name: "other edition",
			// Same /100 bucket, different word after the last dot, which the C
			// compares unconditionally.
			req:  proto.ConnectReq{ServerVersion: "3.4.4.2.enterprise"},
			want: errs.EditionNotCompatible,
		},
		{
			name: "wrong signature salt",
			cfg:  faked.Config{SignatureSalt: "unit-test-salt"},
			req:  proto.ConnectReq{},
			want: errs.InvalidSignature,
		},
		{
			name: "stale connect time",
			cfg:  faked.Config{},
			req:  proto.ConnectReq{ConnectTime: time.Now().Add(-11 * time.Minute)},
			want: errs.InvalidMsg,
		},
		{
			name: "unknown database",
			cfg:  faked.Config{Databases: []string{"keep"}},
			req:  proto.ConnectReq{DB: "nowhere"},
			want: errs.MndDbNotExist,
		},
		{
			name: "token without a configured secret",
			cfg:  faked.Config{},
			req:  proto.ConnectReq{Token: "tok-1"},
			want: errs.MndTokenNotExist,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := start(t, tc.cfg)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req := tc.req
			if req.User == "" {
				req.User = faked.DefaultUser
			}
			if req.Password == "" && req.Token == "" {
				req.Password = faked.DefaultPassword
			}
			if req.ServerVersion == "" {
				req.ServerVersion = s.Version().Text
			}
			conn, rsp, err := proto.Dial(ctx, s.Addr(), req)
			if conn != nil {
				defer conn.Close()
			}
			if err == nil {
				t.Fatalf("handshake succeeded, want %v: %+v", tc.want, rsp)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want it to be %v", err, tc.want)
			}
			// A refusal on the application level leaves the socket alone, so a test
			// that wants to retry with a corrected request can reuse the connection.
			if s.RequestCount() != 1 {
				t.Errorf("fake recorded %d requests, want the one CONNECT", s.RequestCount())
			}
		})
	}
}

// TestSignatureSaltMatches is the positive control for the salt: without the matching
// config the refusal above could be firing for any reason at all.
func TestSignatureSaltMatches(t *testing.T) {
	salt := "unit-test-salt"
	s := start(t, faked.Config{SignatureSalt: salt})
	_, rsp := connect(t, s, proto.ConnectReq{SignatureSalt: salt})
	if rsp.ConnID == 0 {
		t.Fatalf("handshake with the right salt returned no session: %+v", rsp)
	}
}

// TestTokenConnection covers the isToken frame shape: a 128-byte identifier where the
// user field would be, and no password check.
func TestTokenConnection(t *testing.T) {
	s := start(t, faked.Config{Token: "tok-1"})
	_, rsp := connect(t, s, proto.ConnectReq{Password: "", Token: "tok-1"})
	if rsp.ConnID == 0 {
		t.Fatalf("token handshake returned no session: %+v", rsp)
	}

	reqs := s.Requests()
	if len(reqs) != 1 {
		t.Fatalf("recorded %d requests, want 1", len(reqs))
	}
	if !reqs[0].Header.IsToken || !reqs[0].IsToken {
		t.Errorf("header isToken = %v, want the identifier field", reqs[0].Header.IsToken)
	}
	f, err := proto.DecodeConnectReq(reqs[0].Body)
	if err != nil {
		t.Fatalf("decode CONNECT: %v", err)
	}
	if f.Token != "tok-1" {
		t.Errorf("payload token = %q, want tok-1", f.Token)
	}
	// The identifier, not the name, is what the transport layer hands up.
	if reqs[0].User != "tok-1" {
		t.Errorf("frame user field = %q, want the identifier", reqs[0].User)
	}
}

// TestAuthTestConnection pins mndProfile.c's early return: CONN_TYPE__AUTH_TEST proves
// the credentials and creates no session.
func TestAuthTestConnection(t *testing.T) {
	s := start(t, faked.Config{})
	conn, rsp := connect(t, s, proto.ConnectReq{ConnType: proto.ConnTypeAuthTest})
	if rsp.ConnID != 0 {
		t.Errorf("ConnID = %d, want 0 for a credentials-only connection", rsp.ConnID)
	}
	if rsp.ConnType != proto.ConnTypeAuthTest {
		t.Errorf("ConnType = %s, want the echoed auth-test", rsp.ConnType)
	}
	if conn.Err() != nil {
		t.Errorf("connection should stay usable: %v", conn.Err())
	}
}

// TestRequestBeforeConnect is the RequireConnect gate: without a session the fake
// answers the way a server answers an unknown connection.
func TestRequestBeforeConnect(t *testing.T) {
	s := start(t, faked.Config{RequireConnect: true})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ver := s.Version()
	conn, err := transport.Dial(ctx, s.Addr(), transport.Config{
		User: faked.DefaultUser, Seal: s.Seal(), CompatVer: ver.CompatVer(),
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndUseDb), Body: []byte{0x01, 0x00, 0x00, 0x00}})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if got := errs.FromWire(resp.Code); got != errs.MndAuthFailure {
		t.Errorf("code = %v, want %v", got, errs.MndAuthFailure)
	}

	// After a handshake the same message routes to its handler.
	if _, err := proto.Handshake(ctx, conn, proto.ConnectReq{
		User: faked.DefaultUser, Password: faked.DefaultPassword, ServerVersion: ver.Text,
	}); err != nil {
		t.Fatalf("handshake: %v", err)
	}
	s.SetHandler(msgtype.MndUseDb, func(*faked.Request) faked.Response { return faked.OK([]byte("fine")) })
	resp, err = conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndUseDb)})
	if err != nil {
		t.Fatalf("do after handshake: %v", err)
	}
	if resp.Code != 0 || string(resp.Body) != "fine" {
		t.Errorf("resp code/body = %d/%q, want 0 and the handler's body", resp.Code, resp.Body)
	}
}

// TestHandlersAndPipelining drives the fake the way the driver will: many requests in
// flight on one connection, matched back by seqNum, with both success and error codes.
func TestHandlersAndPipelining(t *testing.T) {
	const n = 64
	s := start(t, faked.Config{})
	s.SetHandler(msgtype.MndCreateDb, func(req *faked.Request) faked.Response {
		return faked.OK(append([]byte("echo:"), req.Body...))
	})
	s.SetHandler(msgtype.MndDropDb, func(req *faked.Request) faked.Response {
		if bytes.Contains(req.Body, []byte("protected")) {
			return faked.Fail(errs.MndDbNotExist)
		}
		return faked.OK(nil)
	})
	conn, _ := connect(t, s, proto.ConnectReq{})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	errsSeen := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			body := []byte{byte(i), 'x', 'y', 'z'}
			resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndCreateDb), Body: body})
			if err != nil {
				errsSeen[i] = err
				return
			}
			want := append([]byte("echo:"), body...)
			if !bytes.Equal(resp.Body, want) {
				errsSeen[i] = errors.New("body mismatch")
				return
			}
			if resp.Type != uint32(msgtype.MndCreateDb)+1 {
				errsSeen[i] = errors.New("response type is not req+1")
			}
		}(i)
	}
	wg.Wait()
	for i, err := range errsSeen {
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}

	for _, want := range []struct {
		body []byte
		code errs.Code
	}{
		{[]byte("protected"), errs.MndDbNotExist},
		{[]byte("temp"), errs.Success},
	} {
		resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndDropDb), Body: want.body})
		if err != nil {
			t.Fatalf("drop %q: %v", want.body, err)
		}
		if got := errs.FromWire(resp.Code); got != want.code {
			t.Errorf("drop %q code = %v, want %v", want.body, got, want.code)
		}
	}

	// One CONNECT plus the 66 requests, and every seqNum unique: the muxer's matching
	// depends on it.
	reqs := s.Requests()
	if len(reqs) != n+3 {
		t.Fatalf("recorded %d requests, want %d", len(reqs), n+3)
	}
	seen := map[int64]int{}
	for _, r := range reqs {
		seen[r.Seq]++
	}
	for seq, count := range seen {
		if count != 1 {
			t.Errorf("seqNum %d used %d times, want one request per sequence number", seq, count)
		}
	}
	if len(seen) != n+3 {
		t.Errorf("%d distinct seqNums for %d requests", len(seen), n+3)
	}
}

// TestUnregisteredType is what the fake answers for a message nobody claimed: the
// server's default branch reports APP_ERROR.
func TestUnregisteredType(t *testing.T) {
	s := start(t, faked.Config{})
	conn, _ := connect(t, s, proto.ConnectReq{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndCreateDb)})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if got := errs.FromWire(resp.Code); got != errs.AppError {
		t.Errorf("code = %v, want %v", got, errs.AppError)
	}

	// A DefaultHandler takes over, which is how a test asserts on traffic the fake
	// was not written for.
	s.SetHandler(msgtype.MndCreateDb, func(*faked.Request) faked.Response { return faked.OK([]byte("claimed")) })
	if resp, err = conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndCreateDb)}); err != nil {
		t.Fatalf("do after handler: %v", err)
	}
	if resp.Code != 0 || string(resp.Body) != "claimed" {
		t.Errorf("resp = %d/%q, want the handler's answer", resp.Code, resp.Body)
	}
}

// TestEpSetRedirect checks the hasEpSet frame shape round-trips: the fake prefixes a
// serialized SEpSet and sets the bit, and the client hands the set back separately.
func TestEpSetRedirect(t *testing.T) {
	eps := transport.EpSet{
		InUse: 1,
		Eps:   []transport.Ep{{FQDN: "dn1", Port: 6030}, {FQDN: "dn2", Port: 6031}},
	}
	s := start(t, faked.Config{})
	s.SetHandler(msgtype.MndCreateDb, func(*faked.Request) faked.Response {
		return faked.Response{EpSet: &eps, Body: []byte{7}}
	})
	conn, _ := connect(t, s, proto.ConnectReq{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndCreateDb)})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if resp.EpSet == nil {
		t.Fatalf("no EpSet on the response, want the redirect")
	}
	if resp.EpSet.InUse != eps.InUse || len(resp.EpSet.Eps) != 2 {
		t.Fatalf("EpSet = %s, want %s", resp.EpSet, eps)
	}
	if resp.EpSet.Eps[1].FQDN != "dn2" || resp.EpSet.Eps[1].Port != 6031 {
		t.Errorf("second ep = %s, want dn2:6031", resp.EpSet.Eps[1])
	}
	if !bytes.Equal(resp.Body, []byte{7}) {
		t.Errorf("body = %v, want the payload after the epset", resp.Body)
	}
}

// TestCompressedReply exercises the LZ4 envelope on the way in to the client, which is
// what a server with compressSize set does to a remote peer.
func TestCompressedReply(t *testing.T) {
	payload := bytes.Repeat([]byte("td-go"), 2048) // 10 KiB, and highly compressible
	s := start(t, faked.Config{CompressOver: 64})
	s.SetHandler(msgtype.MndCreateDb, func(*faked.Request) faked.Response { return faked.OK(payload) })
	conn, _ := connect(t, s, proto.ConnectReq{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndCreateDb)})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	// A client that did not expand the envelope would hand back the STransCompMsg
	// header plus an LZ4 block, which is nowhere near this length.
	if !bytes.Equal(resp.Body, payload) {
		t.Fatalf("body is %d bytes, want the %d-byte payload back intact", len(resp.Body), len(payload))
	}

	// Under the threshold the reply goes out plain, so both shapes are covered.
	small := []byte("no")
	s.SetHandler(msgtype.MndDropDb, func(*faked.Request) faked.Response { return faked.OK(small) })
	resp, err = conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndDropDb)})
	if err != nil {
		t.Fatalf("do small: %v", err)
	}
	if !bytes.Equal(resp.Body, small) {
		t.Errorf("small body = %q, want %q", resp.Body, small)
	}
}

// TestTamperedFrame is the client's checksum gate: a frame that leaves the fake sealed
// and then gets altered must fail in the transport, not silently.
func TestTamperedFrame(t *testing.T) {
	s := start(t, faked.Config{Tamper: func(frame []byte) {
		frame[len(frame)-1] ^= 0xff
	}})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, rsp, err := proto.Dial(ctx, s.Addr(), proto.ConnectReq{
		User: faked.DefaultUser, Password: faked.DefaultPassword, ServerVersion: s.Version().Text,
	})
	if conn != nil {
		defer conn.Close()
	}
	if err == nil {
		t.Fatalf("handshake accepted a corrupted frame: %+v", rsp)
	}
	if !errors.Is(err, transport.ErrBadChecksum) {
		t.Errorf("err = %v, want it to be %v", err, transport.ErrBadChecksum)
	}
}

// TestFramingMismatchIsADropConnection is protocol gate 1 seen from the server side:
// transReadComplete does not answer a frame whose head.version is not its own, it
// closes. That is why a wrong seal looks like EOF and not like a code, and why the
// pool's seal fallback keys on the difference.
func TestFramingMismatchIsADropConnection(t *testing.T) {
	s := start(t, faked.Config{}) // 3.4 framing
	c, err := net.Dial("tcp", s.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	body, err := proto.ConnectReq{
		User: faked.DefaultUser, Password: faked.DefaultPassword, ServerVersion: "3.3.6.0",
	}.Encode()
	if err != nil {
		t.Fatalf("encode CONNECT: %v", err)
	}
	frame := transport.Frame(nil, transport.SealMagicV2, transport.Header{
		WithUserInfo: true,
		Timestamp:    time.Now().UnixMilli(),
		MsgType:      uint32(msgtype.MndConnect),
		Seq:          1,
	}, make([]byte, transport.UserLen), body)
	if _, err := c.Write(frame); err != nil {
		t.Fatalf("write: %v", err)
	}

	if err := c.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	buf := make([]byte, transport.HeaderLen)
	n, err := c.Read(buf)
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("read = %d bytes, err %v, want the fake to hang up without answering", n, err)
	}
	if got := s.RequestCount(); got != 0 {
		t.Errorf("fake recorded %d requests, want the frame dropped unread", got)
	}
}

// TestNoCRCPeer answers with magicNum = 0 and accepts anything, which is the rpcCrcEnable=off
// deployment. The client has to be dialed with the matching seal, so this is also the
// shape the pool will use when it finds a crc-off server.
func TestNoCRCPeer(t *testing.T) {
	s := start(t, faked.Config{NoCRC: true})
	if s.Seal() != transport.SealNoCRC {
		t.Fatalf("seal = %s, want crc-off", s.Seal())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ver := s.Version()
	conn, err := transport.Dial(ctx, s.Addr(), transport.Config{
		User: faked.DefaultUser, Seal: transport.SealNoCRC, CompatVer: ver.CompatVer(),
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	rsp, err := proto.Handshake(ctx, conn, proto.ConnectReq{
		User: faked.DefaultUser, Password: faked.DefaultPassword, ServerVersion: ver.Text,
	})
	if err != nil {
		t.Fatalf("handshake with a crc-off peer: %v", err)
	}
	if rsp.ConnID == 0 {
		t.Errorf("no session from the crc-off fake")
	}
}

// TestNoReplyHangsUp is the fake dropping a connection on purpose, which is how a test
// stands in for a server that closes an idle or redirected socket.
func TestNoReplyHangsUp(t *testing.T) {
	s := start(t, faked.Config{})
	s.SetHandler(msgtype.MndCreateDb, func(*faked.Request) faked.Response {
		return faked.Response{NoReply: true, Body: []byte("bye")}
	})
	conn, _ := connect(t, s, proto.ConnectReq{})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndCreateDb)})
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	if string(resp.Body) != "bye" {
		t.Fatalf("body = %q, want the last words", resp.Body)
	}
	if !waitErr(conn, 2*time.Second) {
		t.Error("the connection stayed alive after the fake hung up")
	}
}

// TestCloseDropsConnections is the cleanup half: after Close an established client
// notices rather than hanging, a second Close is harmless, and the port stops answering.
func TestCloseDropsConnections(t *testing.T) {
	s := start(t, faked.Config{})
	conn, _ := connect(t, s, proto.ConnectReq{})

	if err := s.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Errorf("second close: %v", err)
	}
	if !waitErr(conn, 2*time.Second) {
		t.Error("the client did not notice the server going away")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, _, err := proto.Dial(ctx, s.Addr(), proto.ConnectReq{
		User: faked.DefaultUser, Password: faked.DefaultPassword, ServerVersion: s.Version().Text,
	})
	if err == nil {
		t.Error("dialing a closed fake succeeded")
	}
}

// waitErr waits for the connection to report a failure, which is how these tests
// observe an event on the client's read goroutine without racing it.
func waitErr(conn *transport.Conn, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if conn.Err() != nil {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return conn.Err() != nil
}
