package proto

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/transport"
)

// ErrBadVersion reports a version string that taosVersionStrToInt would reject:
// a non-numeric segment among the first four, or a major of zero.
var ErrBadVersion = errors.New("proto: invalid TDengine version string")

// Version is a TDengine version, kept as text as well as number because the
// server compares both: the packed integer of the first three segments, and the
// substring from the last dot.
//
// A port of taosVersionStrToInt and friends from source/util/src/tversion.c.
type Version struct {
	// Text is the string to put on the wire. Community images report
	// "3.3.6.0" (ver-3.3.6.0 builds td_version from the number alone) and
	// "3.4.4.2.community" (3.4 uses "${BUILD_VER_NUMBER}.${TD_EDITION}").
	Text string

	// Num is the packed form: major*1e6 + minor*1e4 + patch*100 + build. The
	// build segment is the fourth field of Text, so "3.4.4.2.community" packs
	// to 3040402 and the word after it is left to Edition.
	Num int32

	Major, Minor, Patch, Build int32

	// Edition is the text after the last dot, "" when Text has none. It is
	// what the server's edition check compares, so on a numeric-only version
	// it is the build number again: "0" for "3.3.6.0".
	Edition string
}

// NativeProtocol identifies the wire family a native session must use.
type NativeProtocol uint8

const (
	// ProtocolLegacyRPC is TDengine 2.x's SRpcHead protocol.
	ProtocolLegacyRPC NativeProtocol = iota + 1
	// ProtocolNative3 is TDengine 3.x's STransMsgHead protocol.
	ProtocolNative3
)

// NativeProtocol returns the protocol family selected by the server version.
func (v Version) NativeProtocol() NativeProtocol {
	if v.IsV2() {
		return ProtocolLegacyRPC
	}
	return ProtocolNative3
}

// ParseVersion reads a version string. Only the first four dot-separated
// fields are numbers and the rest are ignored, which is what the C loop does by
// stopping at vpos == 4; that is how a trailing edition word such as
// ".community" survives the numeric packing.
func ParseVersion(text string) (Version, error) {
	fields := strings.Split(text, ".")

	var seg [4]int32
	for i := range seg {
		if i >= len(fields) {
			break
		}
		f := fields[i]
		// A trailing empty field is never parsed: the C loop only converts
		// what a dot terminates, plus a non-empty remainder after the loop.
		if f == "" && i == len(fields)-1 {
			break
		}
		// The C parser rejects a field of 15 characters or more before it
		// looks at the digits; the bound stops a huge field from packing into
		// a plausible-looking number.
		if len(f) > 14 {
			return Version{}, fmt.Errorf("%w: %q has a too long %d segment", ErrBadVersion, text, i+1)
		}
		v, ok := numField(f)
		if !ok {
			return Version{}, fmt.Errorf("%w: %q has a non-numeric %d segment %q", ErrBadVersion, text, i+1, f)
		}
		seg[i] = v
	}
	if seg[0] <= 0 {
		return Version{}, fmt.Errorf("%w: %q has no major version", ErrBadVersion, text)
	}

	v := Version{
		Text:    text,
		Num:     seg[0]*1000000 + seg[1]*10000 + seg[2]*100 + seg[3],
		Major:   seg[0],
		Minor:   seg[1],
		Patch:   seg[2],
		Build:   seg[3],
		Edition: "",
	}
	if i := strings.LastIndexByte(text, '.'); i >= 0 {
		v.Edition = text[i+1:]
	}
	return v, nil
}

// numField reads the leading integer of a version segment. taosStr2int64 uses
// strtoll, which stops at the first non-digit, so "2-rc1" yields 2 while "" and
// "x" yield nothing. Unlike C, a leading space is not skipped.
func numField(s string) (int32, bool) {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := i
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i == digits {
		return 0, false
	}
	v, err := strconv.ParseInt(s[:i], 10, 32)
	if err != nil {
		return 0, false // out of int32 range, which C answers with ERANGE
	}
	return int32(v), true
}

// MustParseVersion is ParseVersion for constants that are known good.
func MustParseVersion(text string) Version {
	v, err := ParseVersion(text)
	if err != nil {
		panic(err)
	}
	return v
}

// CompatVer is head.compatibilityVer. The C client fills it with
// taosVersionStrToInt(td_version) (source/client/src/clientEnv.c:430), so a
// driver that reports a server's version string sends that version's number.
func (v Version) CompatVer() int32 { return v.Num }

// AtLeast34 is the boundary the protocol moved on: TRANS_VER became 3 and magicNum became a CRC32C of
// the frame (Seal), and 3.4's encoders append reply fields that 3.3.x's stop before -- flags and
// precision on SUseDbRsp (tmsg.c:11044-11045 against tag tmsg.c:5127), and everything from rversion
// on in STableMetaRsp (tmsg.c:12800 against tag tmsg.c:6349).
func (v Version) AtLeast34() bool {
	return v.Major > 3 || (v.Major == 3 && v.Minor >= 4)
}

// IsV2 reports a TDengine 2.x server. The 2.x native transport uses the
// pre-3.4 framing family, so it shares SealMagicV2 with 3.0--3.3. Keeping the
// predicate explicit prevents callers from treating every non-3.4 version as
// interchangeable when a message later needs a 2.x layout branch.
func (v Version) IsV2() bool { return v.Major == 2 }

// AtLeast33 reports whether the server is from the 3.3 protocol family. It is
// useful for feature gates whose wire shape changed after the 2.x client.
func (v Version) AtLeast33() bool {
	return v.Major > 3 || (v.Major == 3 && v.Minor >= 3)
}

// NewRSmaShape is the boundary the roll-up definition moved on: an SRSmaParam was two
// (maxdelay, watermark, qmsg) triples up to 3.3.7.9 and became a name, a uid, an interval and a function
// list in 3.3.8.0 (compare tDecodeSRSmaParam at that tag with tmsg.c:20904). The change is inside the 3.3
// line, so AtLeast34 cannot stand in for it, and nothing in the message says which shape was written.
func (v Version) NewRSmaShape() bool {
	return v.Major > 3 || (v.Major == 3 && (v.Minor > 3 || (v.Minor == 3 && v.Patch >= 8)))
}

// Seal is protocol gate 1: TRANS_VER became 3 in 3.4.0.0, which is also when
// magicNum turned into a CRC32C of the frame. Everything up to 3.3.x is framed
// with version 2 and the constant magic number.
func (v Version) Seal() transport.Seal {
	if v.AtLeast34() {
		return transport.SealCRC
	}
	return transport.SealMagicV2
}

// CompareTo is the gate the mnode runs on every CONNECT
// (taosCheckVersionCompatibleFromStr in mndProcessConnectReq): the packed
// numbers must agree once the build segment is divided out, and the text from
// the last dot must be identical. A mismatch returns errs.VersionNotCompatible
// or errs.EditionNotCompatible, wrapped with both strings, so the message tells
// the user what to set serverVersion to.
func (v Version) CompareTo(server Version) error {
	if v.Num/100 != server.Num/100 {
		return fmt.Errorf("%w: driver reports %s, server is %s (set serverVersion=%s)",
			errs.VersionNotCompatible.Err(), v.Text, server.Text, server.Text)
	}
	// taosCheckEditionCompatible fails when either side has no dot at all.
	if v.Edition != server.Edition || !strings.Contains(v.Text, ".") || !strings.Contains(server.Text, ".") {
		return fmt.Errorf("%w: driver reports %s, server is %s (set serverVersion=%s)",
			errs.EditionNotCompatible.Err(), v.Text, server.Text, server.Text)
	}
	return nil
}
