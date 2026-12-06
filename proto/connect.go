package proto

import (
	"fmt"
	"time"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wire"
)

// ConnectReq is what a caller wants to say: an identity, a secret, and the
// server's version. Fields turns it into the wire form.
//
// Only User and ServerVersion are required. A zero ConnectTime means "now",
// which is what the C client puts there, and StartTime is the process start,
// used by the server only for SHOW CONNECTIONS uptime.
type ConnectReq struct {
	// SCRAM performs SASL/SCRAM-SHA-256 before CONNECT, without a legacy fallback.
	SCRAM bool

	ConnType ConnType
	PID      int32

	// App is the application name the server reports in SHOW CONNECTIONS.
	// Empty uses "td-go".
	App string
	// DB asks the mnode to check use-privilege on that database as part of
	// connecting; the session's current database is a client-side idea.
	DB   string
	User string
	// Password is clear text. Fields replaces it with the hash the wire carries.
	Password string

	StartTime   time.Time
	ConnectTime time.Time

	// ServerVersion must be the target server's own version string, e.g.
	// "3.4.4.2.community": the mnode refuses a CONNECT whose version differs
	// from its own (protocol gate 3).
	ServerVersion string

	// TOTPCode and Token are TDengine 3.4's multi-factor and token paths, both
	// zero for plain password authentication.
	TOTPCode int32
	Token    string

	// SignatureSalt is td_edition_signature_salt of the target build, empty
	// for community releases, which do not set the CMake variable.
	SignatureSalt string

	// SASLToken is the one-time token a finished SASL handshake mints, which
	// tells the server to skip password verification.
	SASLToken string
}

// DefaultAppName is what a CONNECT with no App set reports, and what a heartbeat's application block has to
// carry to agree with the handshake it belongs to. It is exported so the two cannot drift apart.
const DefaultAppName = "td-go"

// ConnectFields is an SConnectReq in the form it travels in: strings cut to the
// width of the C char arrays that hold them, the password replaced by its hex
// MD5, times in milliseconds, and the signature over those values.
//
// It is exported because internal/faked has to answer a CONNECT and a captured
// frame has to be compared against it, neither of which has the clear password.
type ConnectFields struct {
	ConnType    ConnType
	PID         int32
	TOTPCode    int32
	App         string
	DB          string
	User        string
	PassHash    string
	Token       string
	ServerVer   string
	SASLToken   string
	StartTime   int64
	ConnectTime int64

	// Signature is the 20-byte SHA-1 the wire carries.
	Signature []byte
}

// Fields normalises the request the way filling in a C SConnectReq does, and
// signs it. TDengine 3.4 verifies that signature on every CONNECT, so it is
// computed here rather than left to the caller.
func (r ConnectReq) Fields() (ConnectFields, error) {
	if r.User == "" {
		return ConnectFields{}, fmt.Errorf("proto: connect request has no user: %w", errs.InvalidPara)
	}
	if r.ServerVersion == "" {
		return ConnectFields{}, fmt.Errorf("proto: connect request has no server version, "+
			"which the server must see as its own: %w", ErrBadVersion)
	}
	// Reject an unusable version here rather than taking an opaque
	// VERSION_NOT_COMPATIBLE back from the mnode.
	if _, err := ParseVersion(r.ServerVersion); err != nil {
		return ConnectFields{}, err
	}

	connType := r.ConnType
	if connType == 0 {
		connType = ConnTypeQuery
	}
	app := r.App
	if app == "" {
		app = DefaultAppName
	}
	now := time.Now()
	start, connect := r.StartTime, r.ConnectTime
	if start.IsZero() {
		start = now
	}
	if connect.IsZero() {
		connect = now
	}

	f := ConnectFields{
		ConnType:    connType,
		PID:         r.PID,
		TOTPCode:    r.TOTPCode,
		App:         cut(app, MaxUserLen-1),
		DB:          cut(r.DB, MaxDBLen-1),
		User:        cut(r.User, MaxUserLen-1),
		PassHash:    cut(PassHash(r.Password), MaxPasswdLen-1),
		Token:       cut(r.Token, MaxTokenLen-1),
		ServerVer:   cut(r.ServerVersion, MaxVersionLen-1),
		SASLToken:   cut(r.SASLToken, MaxTokenLen-1),
		StartTime:   msOrZero(start),
		ConnectTime: msOrZero(connect),
	}
	// A verified one-time token replaces the reusable legacy credential entirely,
	// matching buildConnectMsg. Sending both would still expose a replayable hash.
	if f.SASLToken != "" {
		f.PassHash = ""
	}
	f.Signature = f.sign(r.SignatureSalt)
	return f, nil
}

// Encode builds the TDMT_MND_CONNECT payload.
//
// The field order and widths come from tSerializeSConnectReq
// (source/common/src/msg/tmsg.c:13953). All thirteen fields go out even though
// a 3.3 server reads eight and ignores the rest, which is protocol gate 2: one
// encoding serves both generations.
func (r ConnectReq) Encode() ([]byte, error) {
	f, err := r.Fields()
	if err != nil {
		return nil, err
	}
	return f.Encode(), nil
}

// Encode writes the fields as tSerializeSConnectReq lays them out.
func (f ConnectFields) Encode() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I8(int8(f.ConnType))
	e.I32(f.PID)
	e.CStr(f.App)
	e.CStr(f.DB)
	e.CStr(f.User)
	// tEncodeCStrWithLen(passwd, TSDB_PASSWORD_LEN) always emits 33 bytes: the
	// 32-byte array plus the byte that follows it in memory. The NUL the decoder
	// looks for sits at index 31, because tstrncpy cut the 32-character hash by
	// one, and verifyPassword compares only 31 bytes anyway.
	e.CStrWithLen(f.PassHash, MaxPasswdLen)
	e.I64(f.StartTime)
	e.CStr(f.ServerVer)
	e.I32(f.TOTPCode)
	e.CStr(f.Token)
	e.I64(f.ConnectTime)
	e.Binary(f.Signature)
	e.CStr(f.SASLToken)
	e.End()
	return e.Bytes()
}

// DecodeConnectReq reads a CONNECT payload as the server would see it. It serves
// fixtures and internal/faked; the client path never needs it.
func DecodeConnectReq(body []byte) (ConnectFields, error) {
	d := wire.NewDecoder(body)
	d.Start()
	var f ConnectFields
	f.ConnType = ConnType(d.I8())
	f.PID = d.I32()
	f.App = d.CStr()
	f.DB = d.CStr()
	f.User = d.CStr()
	// tDecodeCStrTo(decoder, pReq->passwd) is tDecodeCStrToN with valSize =
	// sizeof(char[32]). The wire carries 33 bytes, so len+1 overflows the array and
	// the decoder falls back to the first NUL inside it, which index 31 holds.
	// d.CStr cuts at that NUL, giving the same 31 characters.
	f.PassHash = d.CStr()
	f.StartTime = d.I64()
	f.ServerVer = d.CStr()
	f.TOTPCode = d.I32()
	f.Token = d.CStr()
	f.ConnectTime = d.I64()
	f.Signature = append([]byte(nil), d.Binary()...)
	// 3.3 peers stop after the signature.
	if !d.IsEnd() {
		f.SASLToken = string(cstr(d.Binary()))
	}
	if err := d.Err(); err != nil {
		return ConnectFields{}, fmt.Errorf("decode connect request: %w", err)
	}
	return f, nil
}

// cstr is the bytes up to the first NUL, which is how a fixed-width char array
// holds a string.
func cstr(b []byte) []byte {
	for i, c := range b {
		if c == 0 {
			return b[:i]
		}
	}
	return b
}

// ConnectRsp is the part of SConnectRsp a client acts on.
//
// Fields past AuthVer are ignored: tDeserializeSConnectRsp gates every one of
// them behind tDecodeIsEnd, so a decoder that stops here works against both 3.3
// and 3.4 whatever else the server was built to send.
type ConnectRsp struct {
	AcctID    int32
	ClusterID int64
	ConnID    uint32
	DnodeNum  int32
	SuperUser bool
	SysInfo   bool
	ConnType  ConnType
	EpSet     transport.EpSet
	// SvrTime is svrTimestamp, the server's clock in seconds, which the C
	// client uses to correct its own clock skew.
	SvrTime   int32
	Version   string
	DetailVer string
	// PassVer and AuthVer move when a password or a privilege set changes;
	// the driver re-authenticates when the value it cached has advanced.
	PassVer int32
	AuthVer int32
}

// EncodeConnectRsp writes r the way tSerializeSConnectRsp lays SConnectRsp out,
// for internal/faked and for turning a captured reply back into bytes.
//
// It stops after authVer. That is a message a real client accepts: every field the
// C encoder puts after authVer (whiteListVer, monitorParas, the audit flags, user,
// tokenName, userId, flags) is read behind an `if (!tDecodeIsEnd(...))` guard and
// defaults to zero (tmsg.c:14243-14295), which is also what a 3.0.6 server sends.
func EncodeConnectRsp(r *ConnectRsp) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I32(r.AcctID)
	e.I64(r.ClusterID)
	e.U32(r.ConnID)
	e.I32(r.DnodeNum)
	e.I8(boolByte(r.SuperUser))
	e.I8(boolByte(r.SysInfo))
	e.I8(int8(r.ConnType))
	transport.EncodeSEpSet(e, r.EpSet)
	e.I32(r.SvrTime)
	e.CStr(r.Version)
	e.CStr(r.DetailVer)
	e.I32(r.PassVer)
	e.I32(r.AuthVer)
	e.End()
	return e.Bytes()
}

func boolByte(b bool) int8 {
	if b {
		return 1
	}
	return 0
}

// DecodeConnectRsp reads a TDMT_MND_CONNECT_RSP payload.
func DecodeConnectRsp(body []byte) (*ConnectRsp, error) {
	d := wire.NewDecoder(body)
	d.Start()
	r := &ConnectRsp{
		AcctID:    d.I32(),
		ClusterID: d.I64(),
		ConnID:    d.U32(),
		DnodeNum:  d.I32(),
		SuperUser: d.I8() != 0,
		SysInfo:   d.I8() != 0,
		ConnType:  ConnType(d.I8()),
	}
	if d.Err() != nil {
		return nil, fmt.Errorf("decode connect response: %w", d.Err())
	}

	ep, err := transport.DecodeSEpSet(d)
	if err != nil {
		return nil, fmt.Errorf("decode connect response epset: %w", err)
	}
	r.EpSet = ep

	r.SvrTime = d.I32()
	r.Version = d.CStr()
	r.DetailVer = d.CStr()
	if d.Err() != nil {
		return nil, fmt.Errorf("decode connect response: %w", d.Err())
	}

	// Optional from here on: an older server simply stops.
	if !d.IsEnd() {
		r.PassVer = d.I32()
	}
	if !d.IsEnd() {
		r.AuthVer = d.I32()
	}
	if err := d.Err(); err != nil {
		return nil, fmt.Errorf("decode connect response tail: %w", err)
	}
	return r, nil
}
