package proto

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/maczh/td-go/v2/wire"
)

const HbKeyUserAuth int32 = 1

// HeartbeatUserAuth asks 3.3.6 for the current authentication record for
// this session's username. A version of -1 requests the complete record.
func HeartbeatUserAuth(user string) HbKV {
	raw := make([]byte, MaxUserLen+4)
	copy(raw[:MaxUserLen-1], user)
	binary.BigEndian.PutUint32(raw[MaxUserLen:], math.MaxUint32)
	return HbKV{Key: HbKeyUserAuth, Value: raw}
}

// HeartbeatPasswordVersion decodes the password version in a 3.3.6
// SUserAuthBatchRsp for the single user requested by HeartbeatUserAuth.
func HeartbeatPasswordVersion(body []byte, user string) (int32, error) {
	d := wire.NewDecoder(body)
	d.Start()
	if count := d.I32(); count != 1 {
		return 0, fmt.Errorf("proto: expected one heartbeat auth record, got %d", count)
	}
	if got := d.CStr(); got != user {
		return 0, fmt.Errorf("proto: heartbeat auth record belongs to a different user")
	}
	d.Raw(4) // authorization flags
	d.I32()  // privileges version
	var counts [3]int32
	for i := range counts {
		counts[i] = d.I32()
	}
	for _, count := range counts {
		if count < 0 || int(count) > d.Remaining() {
			return 0, fmt.Errorf("proto: invalid heartbeat database authorization count %d", count)
		}
		for i := int32(0); i < count; i++ {
			d.CStr()
		}
	}
	var objects [7]int32
	for i := range objects {
		objects[i] = d.I32()
	}
	for kind, count := range objects {
		if count < 0 || int(count) > d.Remaining()/5 {
			return 0, fmt.Errorf("proto: invalid heartbeat object authorization count %d", count)
		}
		for i := int32(0); i < count; i++ {
			d.I32() // key length
			d.CStr()
			d.I32() // value length, or reference count for USE DB
			if kind < len(objects)-1 {
				d.CStr()
			}
		}
	}
	version := d.I32()
	d.I64() // IP allowlist version
	d.End()
	return version, d.Err()
}
