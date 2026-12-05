package proto

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/wire"
)

// fixedReq is a request with every time pinned so the encoding is a constant.
func fixedReq() ConnectReq {
	return ConnectReq{
		ConnType:      ConnTypeQuery,
		PID:           4242,
		App:           "td-go",
		User:          "root",
		Password:      "taosdata",
		StartTime:     time.UnixMilli(1700000000000),
		ConnectTime:   time.UnixMilli(1700000001000),
		ServerVersion: "3.4.4.2.community",
	}
}

func TestPassHash(t *testing.T) {
	// taosEncryptPass_c is lowercase hex MD5, checked against md5sum(1).
	tests := []struct{ in, want string }{
		{"taosdata", "dcc5bed04851fec854c035b2e40263b6"},
		{"", "d41d8cd98f00b204e9800998ecf8427e"},
		{"root", "63a9f0ea7bb98050796b649e85481845"},
	}
	for _, tt := range tests {
		if got := PassHash(tt.in); got != tt.want {
			t.Errorf("PassHash(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

// TestConnectSignature checks tCalculateConnectReqSignature against sha1sum(1)
// digests of the pipe-joined field list, computed outside this code.
func TestConnectSignature(t *testing.T) {
	f := ConnectFields{
		ConnType:    ConnTypeQuery,
		PID:         4242,
		App:         "td-go",
		User:        "root",
		StartTime:   1700000000000,
		ConnectTime: 1700000001000,
		ServerVer:   "3.4.4.2.community",
	}
	const (
		emptySalt = "b2727d33543c5511d71809e69ed1dfd922036e4c"
		withSalt  = "f468c6e0b90d8f49d39a361b238aff2de7d30e15"
	)
	if got := hex.EncodeToString(f.sign("")); got != emptySalt {
		t.Errorf("sign(\"\") = %s, want %s", got, emptySalt)
	}
	if got := hex.EncodeToString(f.sign("salt")); got != withSalt {
		t.Errorf("sign(\"salt\") = %s, want %s", got, withSalt)
	}
	if len(f.sign("")) != SignatureLen {
		t.Errorf("signature length = %d, want %d", len(f.sign("")), SignatureLen)
	}
}

func TestFieldsCutsStrings(t *testing.T) {
	long := string(bytes.Repeat([]byte{'x'}, 200))
	req := fixedReq()
	req.User = long
	req.App = long
	req.DB = long
	req.Token = long
	req.SASLToken = long
	req.ServerVersion = "3.4.4.2." + long

	f, err := req.Fields()
	if err != nil {
		t.Fatalf("Fields: %v", err)
	}
	// tstrncpy leaves size-1 characters plus a NUL, so a value is one short of
	// the array that holds it.
	for _, tt := range []struct {
		name string
		got  string
		max  int
	}{
		{"user", f.User, MaxUserLen},
		{"app", f.App, MaxUserLen},
		{"db", f.DB, MaxDBLen},
		{"token", f.Token, MaxTokenLen},
		{"saslToken", f.SASLToken, MaxTokenLen},
		{"sVer", f.ServerVer, MaxVersionLen},
	} {
		if len(tt.got) != tt.max-1 {
			t.Errorf("%s kept %d bytes, want %d", tt.name, len(tt.got), tt.max-1)
		}
	}
	if f.PassHash != "" {
		t.Error("SASL token must replace the legacy password hash")
	}
	legacy := req
	legacy.SASLToken = ""
	legacyFields, err := legacy.Fields()
	if err != nil || len(legacyFields.PassHash) != MaxPasswdLen-1 {
		t.Errorf("legacy password hash width: %d, %v", len(legacyFields.PassHash), err)
	}
	// The signature covers the cut values, which is what lets the server
	// reproduce it from what it decoded.
	if !bytes.Equal(f.Signature, f.sign(req.SignatureSalt)) {
		t.Error("signature was not taken over the cut fields")
	}
	// A cut version string is no longer parsable as a match, but it must still
	// encode: the server compares the first three segments.
	if _, err := req.Encode(); err != nil {
		t.Errorf("Encode with over-long fields: %v", err)
	}
}

// TestConnectReqLayout checks the encoding against offsets computed by hand from
// tSerializeSConnectReq, so a wrong field width, order or varint shows up here
// rather than only against a live server.
func TestConnectReqLayout(t *testing.T) {
	f, err := fixedReq().Fields()
	if err != nil {
		t.Fatalf("Fields: %v", err)
	}
	body := f.Encode()

	// 4 scope + 1 connType + 4 pid + (1+6) app + (1+1) empty db + (1+5) user +
	// (1+33) passwd + 8 startTime + (1+18) sVer + 4 totpCode + (1+1) empty
	// token + 8 connectTime + (1+20) signature + (1+1) empty saslToken.
	const wantLen = 4 + 1 + 4 + 7 + 2 + 6 + 34 + 8 + 19 + 4 + 2 + 8 + 21 + 2
	if len(body) != wantLen {
		t.Fatalf("payload is %d bytes, want %d", len(body), wantLen)
	}
	if n := int(binary.LittleEndian.Uint32(body)); n != wantLen-4 {
		t.Errorf("scope length prefix = %d, want %d", n, wantLen-4)
	}

	at := 4 // past the scope length
	if body[at] != 1 {
		t.Errorf("connType at %d = %d, want 1 (query)", at, body[at])
	}
	at += 1
	if pid := int32(binary.LittleEndian.Uint32(body[at : at+4])); pid != 4242 {
		t.Errorf("pid = %d, want 4242", pid)
	}
	at += 4
	checkCStr(t, "app", body, &at, "td-go")
	checkCStr(t, "db", body, &at, "")
	checkCStr(t, "user", body, &at, "root")

	// The password field is a 32-byte array encoded as 33 bytes, holding 31 hex
	// characters, because tstrncpy reserves the last byte of the array for NUL.
	const md5 = "dcc5bed04851fec854c035b2e40263b6"
	if body[at] != 33 {
		t.Fatalf("passwd wire length at %d = %d, want 33", at, body[at])
	}
	if got := string(body[at+1 : at+32]); got != md5[:31] {
		t.Errorf("passwd = %q, want %q", got, md5[:31])
	}
	if body[at+32] != 0 || body[at+33] != 0 {
		t.Error("passwd is not NUL terminated inside the field")
	}
	at += 34
	if st := int64(binary.LittleEndian.Uint64(body[at : at+8])); st != 1700000000000 {
		t.Errorf("startTime = %d, want 1700000000000", st)
	}
	at += 8
	checkCStr(t, "sVer", body, &at, "3.4.4.2.community")
	if tc := int32(binary.LittleEndian.Uint32(body[at : at+4])); tc != 0 {
		t.Errorf("totpCode = %d, want 0", tc)
	}
	at += 4
	checkCStr(t, "token", body, &at, "")
	if ct := int64(binary.LittleEndian.Uint64(body[at : at+8])); ct != 1700000001000 {
		t.Errorf("connectTime = %d, want 1700000001000", ct)
	}
	at += 8
	if body[at] != SignatureLen {
		t.Fatalf("signature wire length at %d = %d, want 20", at, body[at])
	}
	if !bytes.Equal(body[at+1:at+1+SignatureLen], f.Signature) {
		t.Errorf("signature = %s, want %s",
			hex.EncodeToString(body[at+1:at+1+SignatureLen]), hex.EncodeToString(f.Signature))
	}
	at += 1 + SignatureLen
	checkCStr(t, "saslToken", body, &at, "")
	if at != len(body) {
		t.Errorf("%d bytes unaccounted for", len(body)-at)
	}
}

// checkCStr verifies one NUL-terminated string field at *at and steps over it.
func checkCStr(t *testing.T, name string, body []byte, at *int, want string) {
	t.Helper()
	n := int(wireLen(body, *at))
	if n != len(want)+1 {
		t.Fatalf("%s at %d: wire length %d, want %d", name, *at, n, len(want)+1)
	}
	if got := string(body[*at+1 : *at+1+len(want)]); got != want {
		t.Errorf("%s at %d = %q, want %q", name, *at, got, want)
	}
	if body[*at+1+len(want)] != 0 {
		t.Errorf("%s at %d is not NUL terminated", name, *at)
	}
	*at += 1 + n
}

// wireLen reads the one-byte LEB128 length the small string fields use.
func wireLen(body []byte, at int) uint32 {
	d := wire.NewDecoder(body[at:])
	return d.U32v()
}

func TestConnectReqRoundTrip(t *testing.T) {
	tests := []struct {
		name string
		req  ConnectReq
	}{
		{"fixed", fixedReq()},
		{"3.3 defaults", ConnectReq{User: "root", Password: "taosdata", ServerVersion: "3.3.6.0"}},
		{"tmq with db, token and totp", ConnectReq{
			ConnType: ConnTypeTMQ, PID: 1, App: "taosx", DB: "logs",
			User: "reader", Password: "secret", Token: "t-123",
			ServerVersion: "3.4.4.2.community", TOTPCode: 654321,
			StartTime: time.UnixMilli(1), ConnectTime: time.UnixMilli(2),
		}},
		{"sasl token", ConnectReq{
			User: "root", Password: "taosdata", ServerVersion: "3.4.4.2.community",
			SASLToken: "one-time", StartTime: time.UnixMilli(1), ConnectTime: time.UnixMilli(2),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			want, err := tt.req.Fields()
			if err != nil {
				t.Fatalf("Fields: %v", err)
			}
			body := want.Encode()
			got, err := DecodeConnectReq(body)
			if err != nil {
				t.Fatalf("DecodeConnectReq: %v", err)
			}
			if got.ConnType != want.ConnType || got.PID != want.PID || got.TOTPCode != want.TOTPCode {
				t.Errorf("scalars: got %+v, want %+v", got, want)
			}
			for _, s := range []struct{ name, got, want string }{
				{"app", got.App, want.App},
				{"db", got.DB, want.DB},
				{"user", got.User, want.User},
				{"passwd", got.PassHash, want.PassHash},
				{"sVer", got.ServerVer, want.ServerVer},
				{"token", got.Token, want.Token},
				{"saslToken", got.SASLToken, want.SASLToken},
			} {
				if s.got != s.want {
					t.Errorf("%s = %q, want %q", s.name, s.got, s.want)
				}
			}
			if got.StartTime != want.StartTime || got.ConnectTime != want.ConnectTime {
				t.Errorf("times: got %d/%d, want %d/%d",
					got.StartTime, got.ConnectTime, want.StartTime, want.ConnectTime)
			}
			if !bytes.Equal(got.Signature, want.Signature) {
				t.Errorf("signature = %s, want %s", hex.EncodeToString(got.Signature), hex.EncodeToString(want.Signature))
			}
			// Re-encoding what the decoder read must give the same bytes, which
			// is the property a captured frame is checked with.
			if !bytes.Equal(got.Encode(), body) {
				t.Error("re-encoding the decoded request changed the bytes")
			}
			// The signature the peer sent is the one these fields produce with
			// an empty salt, which is what community builds use.
			if !bytes.Equal(got.Signature, got.sign("")) {
				t.Error("decoded fields do not reproduce the signature")
			}
		})
	}
}

func TestFieldsRejectsBadInput(t *testing.T) {
	tests := []struct {
		name string
		req  ConnectReq
	}{
		{"no user", ConnectReq{ServerVersion: "3.4.4.2"}},
		{"no version", ConnectReq{User: "root"}},
		{"bad version", ConnectReq{User: "root", ServerVersion: "devel"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := tt.req.Fields(); err == nil {
				t.Error("Fields: want an error")
			}
			if _, err := tt.req.Encode(); err == nil {
				t.Error("Encode: want an error")
			}
		})
	}
}

// TestDecodeConnectRsp walks the response a server sends, including the inline
// SEpSet, and checks that its optional tail really is optional.
func TestDecodeConnectRsp(t *testing.T) {
	epset := transport.EpSet{InUse: 1, Eps: []transport.Ep{
		{FQDN: "mnode1", Port: 6030},
		{FQDN: "mnode2", Port: 6031},
	}}
	const detail = "3.4.4.2.community-21-gdc0b42b7fa9 Linux-x64 2025-01-01"

	build := func(withTail bool) []byte {
		e := wire.NewEncoder()
		e.Start()
		e.I32(7) // acctId
		e.I64(1234567890)
		e.U32(99) // connId
		e.I32(3)  // dnodeNum
		e.I8(1)   // superUser
		e.I8(0)   // sysInfo
		e.I8(int8(ConnTypeQuery))
		transport.EncodeSEpSet(e, epset)
		e.I32(1700000000) // svrTimestamp
		e.CStr("3.4.4.2.community")
		e.CStr(detail)
		if withTail {
			e.I32(4) // passVer
			e.I32(11)
		}
		e.End()
		return e.Bytes()
	}

	for _, body := range []struct {
		name     string
		body     []byte
		wantPass int32
		wantAuth int32
	}{
		{"full", build(true), 4, 11},
		// A 3.0-era server stops after sDetailVer; the versions stay zero.
		{"prefix only", build(false), 0, 0},
	} {
		t.Run(body.name, func(t *testing.T) {
			r, err := DecodeConnectRsp(body.body)
			if err != nil {
				t.Fatalf("DecodeConnectRsp: %v", err)
			}
			if r.AcctID != 7 || r.ClusterID != 1234567890 || r.ConnID != 99 || r.DnodeNum != 3 {
				t.Errorf("identity fields: %+v", r)
			}
			if !r.SuperUser || r.SysInfo || r.ConnType != ConnTypeQuery {
				t.Errorf("flags: super=%v sys=%v type=%v", r.SuperUser, r.SysInfo, r.ConnType)
			}
			if r.EpSet.InUse != 1 || len(r.EpSet.Eps) != 2 || r.EpSet.Eps[1].FQDN != "mnode2" {
				t.Errorf("epset = %s", r.EpSet)
			}
			if ep, ok := r.EpSet.Current(); !ok || ep.Port != 6031 {
				t.Errorf("current ep = %s (ok=%v), want mnode2:6031", ep, ok)
			}
			if r.SvrTime != 1700000000 || r.Version != "3.4.4.2.community" || r.DetailVer != detail {
				t.Errorf("server info: %d %q %q", r.SvrTime, r.Version, r.DetailVer)
			}
			if r.PassVer != body.wantPass || r.AuthVer != body.wantAuth {
				t.Errorf("versions: pass=%d auth=%d, want %d/%d",
					r.PassVer, r.AuthVer, body.wantPass, body.wantAuth)
			}
		})
	}

	if _, err := DecodeConnectRsp(nil); err == nil {
		t.Error("an empty body decoded")
	}
	// Truncating the epset has to be caught, not guessed around.
	if _, err := DecodeConnectRsp(build(true)[:60]); err == nil {
		t.Error("a truncated body decoded")
	}
}

// TestConnectRspEpSetLength pins the inline SEpSet size, which is what makes the
// fixed arrays cheap to step over.
func TestConnectRspEpSetLength(t *testing.T) {
	e := wire.NewEncoder()
	e.Start()
	transport.EncodeSEpSet(e, transport.EpSet{InUse: 0, Eps: []transport.Ep{{FQDN: "h", Port: 1}}})
	e.End()
	if got := len(e.Bytes()) - 4; got != transport.EpSetLen {
		t.Errorf("inline epset is %d bytes, want %d", got, transport.EpSetLen)
	}
}
