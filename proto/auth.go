package proto

import (
	"crypto/md5"  //nolint:gosec // TDengine's auth scheme, not a choice this driver makes
	"crypto/sha1" //nolint:gosec // ditto: head.signature is defined as SHA-1
	"encoding/hex"
	"fmt"
	"time"

	"github.com/maczh/td-go/v2/errs"
)

// Lengths of the fixed char arrays in SConnectReq (include/util/tdef.h). The C
// client fills each one with tstrncpy, which keeps size-1 characters and a NUL,
// and the encoder then writes whatever the array holds. Cutting the strings the
// same way is what makes a td-go frame byte-identical to a libtaos frame, and
// the signature covers the cut values, so it has to happen before signing.
const (
	MaxUserLen    = 24 // TSDB_USER_LEN == TSDB_APP_NAME_LEN == TSDB_UNI_LEN
	MaxDBLen      = 65 // TSDB_DB_NAME_LEN
	MaxPasswdLen  = 32 // TSDB_PASSWORD_LEN, the length of the hex MD5
	MaxTokenLen   = 64 // TSDB_TOKEN_LEN
	MaxVersionLen = 32 // TSDB_VERSION_LEN

	// SignatureLen is sizeof(SConnectReq.signature): SHA-1 produces 20 bytes.
	SignatureLen = sha1.Size
)

// ConnType is SConnectReq.connType, from the CONN_TYPE__* enum at
// include/common/tmsg.h:156. The zero value is not a server-side constant;
// leave Conn unset to get ConnTypeQuery.
type ConnType int8

const (
	ConnTypeQuery    ConnType = 1 // CONN_TYPE__QUERY
	ConnTypeTMQ      ConnType = 2 // CONN_TYPE__TMQ
	ConnTypeUDF      ConnType = 3 // CONN_TYPE__UDFD
	ConnTypeAuthTest ConnType = 4 // CONN_TYPE__AUTH_TEST, credentials only
)

func (c ConnType) String() string {
	switch c {
	case ConnTypeQuery:
		return "query"
	case ConnTypeTMQ:
		return "tmq"
	case ConnTypeUDF:
		return "udf"
	case ConnTypeAuthTest:
		return "auth-test"
	default:
		return fmt.Sprintf("conntype(%d)", int8(c))
	}
}

// PassHash is taosEncryptPass_c (include/util/tutil.h:206): the lowercase hex
// MD5 of the clear-text password, 32 characters.
//
// The server only ever looks at the first MaxPasswdLen-1 of them. CONNECT
// carries the hash rather than the password, so this is a wire encoding, not a
// protection: a captured hash authenticates just as well as the password.
// TDengine 3.4's SASL/SCRAM rounds (TDMT_MND_AUTH_SASL) are the way to avoid
// that, and td-go supports them separately.
func PassHash(password string) string {
	sum := md5.Sum([]byte(password))
	return hex.EncodeToString(sum[:])
}

// sign is tCalculateConnectReqSignature (source/common/src/msg/tmsg.c:14151):
// SHA-1 over connType, pid, totpCode, app, db, user, token, startTime,
// connectTime, version and a build-time salt, joined with '|'.
//
// The salt is td_edition_signature_salt, baked into libtaos by cmake from
// TD_COMMUNITY_EDITION_SIGNATURE_SALT / TD_ENTERPRISE_EDITION_SIGNATURE_SALT.
// Community releases leave it empty unless the builder set the variable, which
// is why it is a connection option rather than a constant. Only TDengine 3.4
// verifies it; 3.3 computes nothing.
func (f ConnectFields) sign(salt string) []byte {
	src := fmt.Sprintf("%d|%d|%d|%s|%s|%s|%s|%d|%d|%s|%s",
		int8(f.ConnType), f.PID, f.TOTPCode, f.App, f.DB, f.User, f.Token,
		f.StartTime, f.ConnectTime, f.ServerVer, salt)
	sum := sha1.Sum([]byte(src))
	return append([]byte(nil), sum[:SignatureLen]...)
}

// VerifySignature is tVerifyConnectReqSignature (tmsg.c:14164): the connect time
// has to be within ten minutes of the server's clock, which the C reports as
// INVALID_MSG, and the signature has to match what the decoded fields produce with
// this build's salt, which is INVALID_SIGNATURE.
//
// Only TDengine 3.4 calls this on the server; 3.3 signs nothing. It is exported
// because internal/faked, which stands in for a real mnode, has to enforce it the
// same way, and because a deployment with a non-empty td_edition_signature_salt
// needs a way to tell "wrong salt" from "wrong password" without a server to ask.
func (f ConnectFields) VerifySignature(salt string, now time.Time) error {
	if diff := now.UnixMilli() - f.ConnectTime; diff > connectTimeWindowMs || diff < -connectTimeWindowMs {
		return fmt.Errorf("proto: connect time %d is %dms from the server clock: %w",
			f.ConnectTime, diff, errs.InvalidMsg)
	}
	if !sigEqual(f.sign(salt), f.Signature) {
		return errs.InvalidSignature
	}
	return nil
}

// connectTimeWindowMs is the 10 * 60 * 1000 the C check allows.
const connectTimeWindowMs = 10 * 60 * 1000

// sigEqual compares two fixed-length signatures. The C uses memcmp; a connection
// signature is not a secret in the way a MAC over attacker-chosen input would be,
// so this is written to be obvious rather than constant-time.
func sigEqual(want, got []byte) bool {
	if len(got) != len(want) {
		return false
	}
	var v byte
	for i := range want {
		v |= want[i] ^ got[i]
	}
	return v == 0
}

// msOrZero converts a time to the millisecond epoch the protocol uses, keeping
// the zero time as zero the way an unset int64 field would be.
func msOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

// cut truncates s to at most n bytes, the way tstrncpy leaves a fixed array.
// TDengine identifiers are ASCII-safe in practice, and the C code counts bytes
// too, so no rune handling is wanted here.
func cut(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
