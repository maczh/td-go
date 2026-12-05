package proto

import (
	"encoding/binary"
	"fmt"
)

const (
	legacyVersionLen = 12
	// TDengine 2.6.0.12's wire SConnectMsg uses the legacy 44-byte DB field.
	legacyDBLen  = 44
	legacyAppLen = 24
)

// LegacyEndpointSet is the fixed SRpcEpSet returned by a 2.x mnode.
type LegacyEndpointSet struct {
	InUse int8
	Ports [5]uint16
	FQDN  [5]string
}

// LegacyConnectRsp is TDengine 2.x's SConnectRsp payload.
type LegacyConnectRsp struct {
	Extend        int8
	AccountID     string
	ServerVersion string
	ClusterID     string
	Tags          string
	WriteAuth     int8
	SuperAuth     int8
	Reserved1     int8
	Reserved2     int8
	ConnID        int32
	Endpoints     LegacyEndpointSet
}

const LegacyConnectRspLen = 1 + 11 + 12 + 40 + 256 + 4 + 4 + 4 + 4 + 652

// DecodeLegacyConnectRsp parses the fixed 2.x SConnectRsp payload.
func DecodeLegacyConnectRsp(b []byte) (LegacyConnectRsp, error) {
	if len(b) < LegacyConnectRspLen {
		return LegacyConnectRsp{}, fmt.Errorf("proto: legacy connect response has %d bytes, want %d", len(b), LegacyConnectRspLen)
	}
	r := LegacyConnectRsp{Extend: int8(b[0]), AccountID: legacyString(b[1:12]), ServerVersion: legacyString(b[12:24]), ClusterID: legacyString(b[24:64]), Tags: legacyString(b[64:320]), WriteAuth: int8(b[320]), SuperAuth: int8(b[321]), Reserved1: int8(b[322]), Reserved2: int8(b[323]), ConnID: int32(binary.BigEndian.Uint32(b[324:]))}
	off := 328
	r.Endpoints.InUse, _ = int8(b[off]), int8(b[off+1])
	off += 2
	for i := range r.Endpoints.Ports {
		r.Endpoints.Ports[i] = binary.BigEndian.Uint16(b[off:])
		off += 2
	}
	for i := range r.Endpoints.FQDN {
		r.Endpoints.FQDN[i] = legacyString(b[off : off+128])
		off += 128
	}
	return r, nil
}

// LegacyConnectReq is TDengine 2.x's SConnectMsg payload. Authentication is
// carried by the surrounding SRpcDigest; this message only identifies the DB,
// client build and process.
type LegacyConnectReq struct {
	Extend        int8
	ClientVersion string
	MsgVersion    string
	DB            string
	AppName       string
	PID           int32
}

const LegacyConnectReqLen = 1 + legacyVersionLen + legacyVersionLen + legacyDBLen + legacyAppLen + 4

// EncodeLegacyConnectReq serializes SConnectMsg using its fixed C arrays.
func EncodeLegacyConnectReq(r LegacyConnectReq) []byte {
	b := make([]byte, LegacyConnectReqLen)
	b[0] = byte(r.Extend)
	putLegacyString(b[1:1+legacyVersionLen], r.ClientVersion)
	putLegacyString(b[13:13+legacyVersionLen], r.MsgVersion)
	dbStart := 1 + legacyVersionLen + legacyVersionLen
	appStart := dbStart + legacyDBLen
	putLegacyString(b[dbStart:appStart], r.DB)
	putLegacyString(b[appStart:appStart+legacyAppLen], r.AppName)
	binary.BigEndian.PutUint32(b[appStart+legacyAppLen:], uint32(r.PID))
	return b
}

// DecodeLegacyConnectReq parses a fixed-size SConnectMsg payload.
func DecodeLegacyConnectReq(b []byte) (LegacyConnectReq, error) {
	if len(b) < LegacyConnectReqLen {
		return LegacyConnectReq{}, fmt.Errorf("proto: legacy connect request has %d bytes, want %d", len(b), LegacyConnectReqLen)
	}
	dbStart := 1 + legacyVersionLen + legacyVersionLen
	appStart := dbStart + legacyDBLen
	return LegacyConnectReq{
		Extend: byteToInt8(b[0]), ClientVersion: legacyString(b[1:13]), MsgVersion: legacyString(b[13:25]),
		DB: legacyString(b[dbStart:appStart]), AppName: legacyString(b[appStart : appStart+legacyAppLen]), PID: int32(binary.BigEndian.Uint32(b[appStart+legacyAppLen:])),
	}, nil
}

func putLegacyString(dst []byte, s string) { copy(dst, s) }

func legacyString(b []byte) string {
	for i, c := range b {
		if c == 0 {
			return string(b[:i])
		}
	}
	return string(b)
}

func byteToInt8(v byte) int8 { return int8(v) }
