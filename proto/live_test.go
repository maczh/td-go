package proto

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/transport"
)

// These tests talk to real taosd instances. Start them with
//
//	docker compose -f testdata/docker/compose.yaml up -d
//
// and run with TD_LIVE=1. They are the only place the protocol gates are checked
// against the servers themselves rather than against our reading of the C
// source, and each one sits behind a recording proxy so the frame the server
// actually received can be examined byte for byte.

// liveEndpoint is one server generation plus what gate 1 says about it.
type liveEndpoint struct {
	name    string
	addrEnv string
	defAddr string
	verEnv  string
	defVer  string
	// seal and transVer are the assertion: td-go has to pick them from the version
	// string on its own, and the captured frame says whether it did.
	seal     transport.Seal
	transVer uint8
}

var liveEndpoints = []liveEndpoint{
	{
		name: "3.3.6.0", addrEnv: "TD336_ADDR", defAddr: "127.0.0.1:6130",
		verEnv: "TD336_VERSION", defVer: "3.3.6.0",
		seal: transport.SealMagicV2, transVer: transport.Version33,
	},
	{
		name: "3.4.4.2", addrEnv: "TD344_ADDR", defAddr: "127.0.0.1:6230",
		verEnv: "TD344_VERSION", defVer: "3.4.4.2.community",
		seal: transport.SealCRC, transVer: transport.Version34,
	},
}

// liveUser and livePass are the factory defaults of the TDengine images, which the
// compose fixture leaves untouched. TD_USER and TD_PASS point the suite at a server
// with its own credentials.
var (
	liveUser = liveEnv("TD_USER", "root")
	livePass = liveEnv("TD_PASS", "taosdata")
)

func liveEnv(env, def string) string {
	if v := os.Getenv(env); v != "" {
		return v
	}
	return def
}

func TestLiveConnect(t *testing.T) {
	if os.Getenv("TD_LIVE") != "1" {
		t.Skip("set TD_LIVE=1 to run against the taosd containers in testdata/docker")
	}
	for _, ep := range liveEndpoints {
		t.Run(ep.name, func(t *testing.T) {
			testLiveConnect(t, ep)
		})
	}
}

func testLiveConnect(t *testing.T, ep liveEndpoint) {
	addr := liveEnv(ep.addrEnv, ep.defAddr)
	version := liveEnv(ep.verEnv, ep.defVer)

	proxy, rec := startProxy(t, addr)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, rsp, err := Dial(ctx, proxy, ConnectReq{
		User:          liveUser,
		Password:      livePass,
		ServerVersion: version,
		App:           "td-go-live",
	})
	if err != nil {
		t.Fatalf("dial %s (reported version %s): %v", addr, version, err)
	}
	defer conn.Close()

	// Getting this far is itself the payload-level oracle: the server accepted the
	// MD5 password, the 13-field request, and a signature computed with an empty
	// salt, and handed back a session.
	if rsp.ConnID == 0 {
		t.Errorf("ConnID = 0, want a real session id")
	}
	if rsp.ClusterID == 0 {
		t.Errorf("ClusterID = 0")
	}
	if rsp.DnodeNum < 1 {
		t.Errorf("DnodeNum = %d, want at least 1", rsp.DnodeNum)
	}
	if len(rsp.EpSet.Eps) == 0 {
		t.Errorf("EpSet %s has no endpoints", rsp.EpSet)
	}
	if _, ok := rsp.EpSet.Current(); !ok {
		t.Errorf("EpSet %s has no usable endpoint", rsp.EpSet)
	}
	t.Logf("session %d cluster %d dnodes %d super=%v passVer=%d authVer=%d eps=%s",
		rsp.ConnID, rsp.ClusterID, rsp.DnodeNum, rsp.SuperUser, rsp.PassVer, rsp.AuthVer, rsp.EpSet)
	t.Logf("server version %q detail %q", rsp.Version, rsp.DetailVer)
	if conn.Err() != nil {
		t.Fatalf("connection unhealthy after handshake: %v", conn.Err())
	}

	// Gate 1, measured rather than assumed: the reply header carries the server's
	// own TRANS_VER, which must match what the version string predicted.
	down := rec.next(t, &rec.down, "downstream")
	dh, err := transport.DecodeHeader(down)
	if err != nil {
		t.Fatalf("decode reply header: %v", err)
	}
	if dh.Version != ep.transVer {
		t.Errorf("reply header version = %d, want %d (%s)", dh.Version, ep.transVer, ep.seal)
	}
	if dh.Code != 0 {
		t.Fatalf("reply code = %#08x (%v)", dh.Code, errs.FromWire(dh.Code))
	}
	if dh.MsgType != uint32(msgtype.MndConnectRsp) {
		t.Errorf("reply msgType = %#04x, want %#04x", dh.MsgType, uint32(msgtype.MndConnectRsp))
	}
	if dh.Seq != 1 {
		t.Errorf("reply seqNum = %d, want 1 (the first request on a connection)", dh.Seq)
	}

	// The request frame the server saw, checked against the layout the C client
	// produces: 62 header + 24 user + payload, sealed this generation's way.
	up := rec.next(t, &rec.up, "upstream")
	uh, err := transport.DecodeHeader(up)
	if err != nil {
		t.Fatalf("decode request header: %v", err)
	}
	if uh.Version != ep.transVer {
		t.Errorf("request header version = %d, want %d", uh.Version, ep.transVer)
	}
	if !uh.WithUserInfo || uh.IsToken {
		t.Errorf("first frame withUserInfo=%v isToken=%v, want true/false", uh.WithUserInfo, uh.IsToken)
	}
	if uh.Compressed {
		t.Errorf("first frame comp=1, want no transport compression")
	}
	if uh.MsgType != uint32(msgtype.MndConnect) {
		t.Errorf("request msgType = %#04x, want %#04x", uh.MsgType, uint32(msgtype.MndConnect))
	}
	if int(uh.MsgLen) != len(up) {
		t.Errorf("msgLen = %d but %d bytes were sent", uh.MsgLen, len(up))
	}
	if err := ep.seal.Verify(up); err != nil {
		t.Errorf("seal %s over the frame we sent: %v", ep.seal, err)
	}
	// compatibilityVer is what the server compares with its own build, so a wrong
	// value here is exactly the gate 3 rejection the version string exists to
	// satisfy.
	if want := MustParseVersion(version).CompatVer(); uh.CompatVer != want {
		t.Errorf("compatibilityVer = %d, want %d for %q", uh.CompatVer, want, version)
	}
	if uh.Timestamp == 0 {
		t.Errorf("timestamp = 0")
	}
	// libtaos leaves head.traceId zero on this path: the client never calls
	// TRACE_SET_ROOTID/TRACE_SET_MSGID before an SRpcMsg goes out, it only reads
	// the value back off the reply header for logging (clientImpl.c:4540). So an
	// all-zero traceId is what a byte-identical frame requires, not an omission.
	if uh.TraceID != (transport.TraceID{}) {
		t.Errorf("traceId = %x, want all zero to match the C client", uh.TraceID)
	}

	content := up[transport.HeaderLen:]
	if len(content) < transport.UserLen {
		t.Fatalf("content is %d bytes, shorter than the %d-byte user field", len(content), transport.UserLen)
	}
	wantUser := make([]byte, transport.UserLen)
	copy(wantUser, liveUser)
	if !bytes.Equal(content[:transport.UserLen], wantUser) {
		t.Errorf("user field = %q, want %q NUL padded to %d bytes", content[:transport.UserLen], liveUser, transport.UserLen)
	}
	body := content[transport.UserLen:]

	// tStartDecode on the server side rejects a scope length that does not cover
	// exactly the remaining payload, so the prefix has to agree with the frame.
	if n := len(body); n < 4 || int(binary.LittleEndian.Uint32(body)) != n-4 {
		t.Errorf("payload scope length = %d, want %d", binary.LittleEndian.Uint32(body), n-4)
	}

	// Read the payload back the way mndProcessConnectReq does and confirm the
	// identity, the hashed password and the signature still agree with each other.
	f, err := DecodeConnectReq(body)
	if err != nil {
		t.Fatalf("decode captured CONNECT payload: %v", err)
	}
	if f.User != liveUser {
		t.Errorf("decoded user = %q, want %q", f.User, liveUser)
	}
	if f.App != "td-go-live" {
		t.Errorf("decoded app = %q", f.App)
	}
	if f.ServerVer != version {
		t.Errorf("decoded sVer = %q, want %q", f.ServerVer, version)
	}
	if len(f.PassHash) != MaxPasswdLen-1 {
		t.Errorf("decoded passwd = %q (%d chars), want the 31 the C decoder keeps", f.PassHash, len(f.PassHash))
	}
	if len(f.Signature) != SignatureLen {
		t.Errorf("signature is %d bytes, want %d", len(f.Signature), SignatureLen)
	}
	// A non-empty td_edition_signature_salt would have made the server answer
	// INVALID_SIGNATURE before any of this ran; re-signing the decoded fields
	// with the empty salt confirms which one these builds use, and the negative
	// control keeps the check from passing for the wrong reason.
	if !bytes.Equal(f.Signature, f.sign("")) {
		t.Errorf("signature does not match an empty salt: %x", f.Signature)
	}
	if bytes.Equal(f.Signature, f.sign("not-the-salt")) {
		t.Error("signature ignores the salt, so a salt mismatch would go unnoticed")
	}

	// Nothing else should have been written. A driver that pipelines on its own
	// would show up here as extra upstream bytes. next consumes the frame it
	// returns, so the totals are counted where the bytes were recorded.
	if extra := rec.upTotal() - len(up); extra != 0 {
		t.Errorf("%d unexpected bytes of extra traffic upstream", extra)
	}
}

// TestLiveRefusals pins what a real mnode answers when the handshake is wrong,
// which is the only way to know that the success path above is not succeeding by
// accident. It also settles an open question from the plan: a frame sealed for the
// other generation is not necessarily rejected by the transport, because 3.4 stops
// comparing the magic constant and only looks at head.version.
func TestLiveRefusals(t *testing.T) {
	if os.Getenv("TD_LIVE") != "1" {
		t.Skip("set TD_LIVE=1 to run against the taosd containers in testdata/docker")
	}
	otherVersion := func(version string) string {
		for _, e := range liveEndpoints {
			if v := liveEnv(e.verEnv, e.defVer); v != version {
				return v
			}
		}
		return ""
	}

	for _, ep := range liveEndpoints {
		version := liveEnv(ep.verEnv, ep.defVer)
		other := otherVersion(version)

		t.Run(ep.name+"/wrong password", func(t *testing.T) {
			conn, rsp, err := dialLive(t, ep, version, "definitely-not-the-password")
			if conn != nil {
				defer conn.Close()
			}
			if err == nil {
				t.Fatalf("connected with a wrong password: %+v", rsp)
			}
			if !errors.Is(err, errs.MndAuthFailure) {
				t.Fatalf("error = %v, want it to wrap %v", err, errs.MndAuthFailure)
			}
			if conn != nil {
				t.Errorf("connection returned alongside an error, want nil for the caller")
			}
		})

		t.Run(ep.name+"/other generation", func(t *testing.T) {
			// Reporting the other line's version picks the other seal too, so this
			// Reporting the other line's version picks the other seal too, so this
			// exercises gate 1 and gate 3 at once. transReadComplete marks a frame
			// whose head.version is not the server's TRANS_VER invalid, and the
			// connection is dropped without a reply, so the caller sees a dead socket
			// rather than a code. That distinction is what the M1.5 seal fallback keys
			// on, hence the assertion rather than a log line.
			conn, rsp, err := dialLive(t, ep, other, livePass)
			if conn != nil {
				defer conn.Close()
			}
			if err == nil {
				t.Fatalf("server %q accepted a client claiming %q: %+v", version, other, rsp)
			}
			var code errs.Code
			if errors.As(err, &code) {
				t.Errorf("a frame sealed for the other generation came back as a message code (%v), "+
					"not a dropped connection; the seal fallback in M1.5 keys on the difference", code)
			}
			t.Logf("wrong seal is visible only as a dead connection: %v", err)
			if errors.Is(err, errs.MndAuthFailure) {
				t.Errorf("a version mismatch must not be reported as an authentication failure")
			}
		})
	}
}

// TestLiveGateThree probes the exact shape of the server's version check, which
// decides how precise a serverVersion has to be:
//
//	taosCheckVersionCompatibleFromStr(sVer, td_version, 3)
//	    numeric equality after /100, then
//	    strcmp(text from the LAST dot) for both strings.
//
// The edition comparison is unconditional, so on a 3.3 server, whose td_version is
// a bare "3.3.6.0", the fourth numeric segment doubles as the edition word and even
// a build bump is refused. On 3.4, whose td_version is "3.4.4.2.community", the
// build may move as long as the edition word is carried along.
func TestLiveGateThree(t *testing.T) {
	if os.Getenv("TD_LIVE") != "1" {
		t.Skip("set TD_LIVE=1 to run against the taosd containers in testdata/docker")
	}
	for _, ep := range liveEndpoints {
		version := liveEnv(ep.verEnv, ep.defVer)
		v := MustParseVersion(version)
		// On a 3.3 build the edition word is a number, which is the tell.
		numericEdition := isDigits(v.Edition)

		// A build bump stays inside the same /100 bucket. Whether the server takes
		// it depends entirely on whether the last dotted segment is an edition word
		// or the build number itself.
		t.Run(ep.name+"/build bump", func(t *testing.T) {
			claimed := fmt.Sprintf("%d.%d.%d.%d", v.Major, v.Minor, v.Patch, v.Build+1)
			if !numericEdition {
				claimed += "." + v.Edition
			}
			conn, rsp, err := dialLive(t, ep, claimed, livePass)
			if conn != nil {
				defer conn.Close()
			}
			if numericEdition {
				if err == nil {
					t.Fatalf("claiming %q against %q succeeded, but the last dotted segment is the "+
						"edition word there, so it must be refused: %+v", claimed, version, rsp)
				}
				if !errors.Is(err, errs.EditionNotCompatible) {
					t.Errorf("error = %v, want %v", err, errs.EditionNotCompatible)
				}
				return
			}
			if err != nil {
				t.Fatalf("claiming %q against %q failed: %v\n/100 leaves %d and %d equal and the "+
					"edition word matches, so the server has to take it",
					claimed, version, err, v.Num/100, MustParseVersion(claimed).Num/100)
			}
		})

		// A different patch moves the packed int out of the server's bucket while
		// staying inside the same generation, so the frame is still sealed right
		// and the refusal arrives as a code rather than a dropped socket.
		t.Run(ep.name+"/other patch", func(t *testing.T) {
			claimed := fmt.Sprintf("%d.%d.%d.0", v.Major, v.Minor, v.Patch+1)
			if !numericEdition {
				claimed += "." + v.Edition
			}
			conn, rsp, err := dialLive(t, ep, claimed, livePass)
			if conn != nil {
				defer conn.Close()
			}
			if !errors.Is(err, errs.VersionNotCompatible) {
				t.Errorf("claiming %q against %q: err = %v, rsp = %+v, want %v",
					claimed, version, err, rsp, errs.VersionNotCompatible)
			}
		})
	}
}

// dialLive connects with the suite credentials and hands the handshake result
// back untouched; the caller owns the connection.
func dialLive(t *testing.T, ep liveEndpoint, version, password string) (*transport.Conn, *ConnectRsp, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, rsp, err := Dial(ctx, liveEnv(ep.addrEnv, ep.defAddr), ConnectReq{
		User: liveUser, Password: password, ServerVersion: version,
	})
	if err != nil {
		return nil, nil, err
	}
	return conn, rsp, nil
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// recorder tees both directions of a proxied connection into buffers a test can
// pull frames from, and remembers how many bytes each direction carried in total.
type recorder struct {
	mu      sync.Mutex
	up      bytes.Buffer
	down    bytes.Buffer
	upCount int
}

// startProxy listens on a loopback port and forwards whatever arrives to addr.
func startProxy(t *testing.T, addr string) (string, *recorder) {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	rec := &recorder{}
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			go pipePair(t, client, addr, rec)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String(), rec
}

func pipePair(t *testing.T, client net.Conn, addr string, rec *recorder) {
	t.Helper()

	up, err := net.Dial("tcp", addr)
	if err != nil {
		t.Errorf("proxy dial %s: %v", addr, err)
		_ = client.Close()
		return
	}
	go func() {
		_, _ = io.Copy(&tee{w: up, rec: rec, up: true}, client)
		_ = up.Close()
		_ = client.Close()
	}()
	go func() {
		_, _ = io.Copy(&tee{w: client, rec: rec, up: false}, up)
		_ = client.Close()
		_ = up.Close()
	}()
}

// tee records what flows through it before forwarding it.
type tee struct {
	w   io.Writer
	rec *recorder
	up  bool
}

func (t *tee) Write(p []byte) (int, error) {
	t.rec.mu.Lock()
	if t.up {
		t.rec.up.Write(p)
		t.rec.upCount += len(p)
	} else {
		t.rec.down.Write(p)
	}
	t.rec.mu.Unlock()
	return t.w.Write(p)
}

func (r *recorder) upTotal() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.upCount
}

// next waits for one complete frame to have been recorded in dir, and consumes it.
func (r *recorder) next(t *testing.T, buf *bytes.Buffer, dir string) []byte {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		b := buf.Bytes()
		var frame []byte
		if len(b) >= transport.HeaderLen {
			h, err := transport.DecodeHeader(b)
			if err != nil {
				r.mu.Unlock()
				t.Fatalf("%s frame header: %v", dir, err)
			}
			if len(b) >= int(h.MsgLen) {
				frame = append([]byte(nil), b[:h.MsgLen]...)
				buf.Next(int(h.MsgLen))
			}
		}
		r.mu.Unlock()
		if frame != nil {
			return frame
		}
		if time.Now().After(deadline) {
			t.Fatalf("no complete %s frame within 5s", dir)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
