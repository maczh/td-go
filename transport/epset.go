package transport

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/maczh/td-go/v3/wire"
)

const (
	// MaxReplicas is TSDB_MAX_REPLICA: an on-wire SEpSet always carries this
	// many endpoint slots, whether or not they are filled in.
	MaxReplicas = 5
	// fqdnLen is TSDB_FQDN_LEN; each ep's host is a 128-byte fixed array.
	fqdnLen = 128
	// EpSetLen is the inline size of a serialized SEpSet: the two counts plus
	// MaxReplicas slots of a port and a 129-byte fixed host.
	EpSetLen = 2 + MaxReplicas*(2+2+fqdnLen+1)
)

// ErrBadEpSet reports an endpoint set whose counts contradict themselves, the
// same way tDecodeSEpSet returns TSDB_CODE_INVALID_MSG.
var ErrBadEpSet = errors.New("transport: invalid epset")

// Ep is one dnode endpoint.
type Ep struct {
	FQDN string
	Port uint16
}

func (e Ep) String() string { return e.FQDN + ":" + strconv.Itoa(int(e.Port)) }

// EpSet is SEpSet: which entry is in use plus the dnodes the client may try.
type EpSet struct {
	InUse int8
	Eps   []Ep
}

// Current returns the endpoint the peer says to use now.
func (s EpSet) Current() (Ep, bool) {
	if s.InUse < 0 || int(s.InUse) >= len(s.Eps) {
		if len(s.Eps) == 0 {
			return Ep{}, false
		}
		return s.Eps[0], true
	}
	return s.Eps[s.InUse], true
}

// Equal is isEpsetEqual (tmisce.c:143): the same endpoint list in the same order, including which entry the
// says is current. A redirect is worth adopting only when it differs from what is already held, which is
// what keeps a client that is being answered with its own address from logging a move every tick.
func (s EpSet) Equal(o EpSet) bool {
	if s.InUse != o.InUse || len(s.Eps) != len(o.Eps) {
		return false
	}
	for i := range s.Eps {
		if s.Eps[i] != o.Eps[i] {
			return false
		}
	}
	return true
}

func (s EpSet) String() string {
	parts := make([]string, 0, len(s.Eps))
	for _, e := range s.Eps {
		parts = append(parts, e.String())
	}
	return "inUse=" + strconv.Itoa(int(s.InUse)) + " [" + strings.Join(parts, ",") + "]"
}

// DecodeSEpSet reads an SEpSet laid out inline by tEncodeSEpSet, which is how a
// message such as SConnectRsp carries one. It consumes from d, which the caller
// has already descended into.
func DecodeSEpSet(d *wire.Decoder) (EpSet, error) {
	inUse := d.I8()
	num := d.I8()
	if d.Err() != nil {
		return EpSet{}, d.Err()
	}
	// The C decoder is strict here: a self-contradictory count is a malformed
	// message rather than something to guess about.
	if num < 0 || num > MaxReplicas || inUse < 0 || inUse >= MaxReplicas ||
		(num > 0 && inUse >= num) {
		return EpSet{}, fmt.Errorf("%w: inUse=%d numOfEps=%d", ErrBadEpSet, inUse, num)
	}

	// All MaxReplicas slots are on the wire; only num of them mean anything,
	// so the fixed 128-byte arrays must still be stepped over.
	eps := make([]Ep, 0, MaxReplicas)
	for i := 0; i < MaxReplicas; i++ {
		port := d.U16()
		fqdn := d.CStr()
		if d.Err() != nil {
			return EpSet{}, d.Err()
		}
		if i < int(num) {
			eps = append(eps, Ep{FQDN: fqdn, Port: port})
		}
	}
	return EpSet{InUse: inUse, Eps: eps}, nil
}

// EncodeSEpSet writes es inline, matching tEncodeSEpSet.
func EncodeSEpSet(e *wire.Encoder, es EpSet) {
	e.I8(es.InUse)
	e.I8(int8(len(es.Eps)))
	for i := 0; i < MaxReplicas; i++ {
		var ep Ep
		if i < len(es.Eps) {
			ep = es.Eps[i]
		}
		e.U16(ep.Port)
		e.CStrWithLen(ep.FQDN, fqdnLen)
	}
}

// EncodeLegacySEpSet writes es in the legacy walker's form (taosEncodeSEpSet, tmsg.c:286): the two counts
// as bytes, then all MaxReplicas slots as a fixed-width port and a length-prefixed host. It differs from
// EncodeSEpSet in the host: tencode carries the whole 128-byte array plus its terminator whether or not the
// name is short, the legacy form carries the name. The TMQ ask-ep answer is written this way.
func EncodeLegacySEpSet(e *wire.Encoder, es EpSet) {
	e.I8(es.InUse)
	e.I8(int8(len(es.Eps)))
	for i := 0; i < MaxReplicas; i++ {
		var ep Ep
		if i < len(es.Eps) {
			ep = es.Eps[i]
		}
		e.U16(ep.Port)
		e.LegacyStr(ep.FQDN)
	}
}

// DecodeLegacySEpSet reads the legacy form, the counterpart of EncodeLegacySEpSet and the field order of
// taosDecodeSEpSet (tmsg.c:296). Like that reader it validates nothing: the checks a client actually needs
// belong to the message being read, since the ask-ep reader rejects a count the payload cannot hold while
// the plain walker would walk straight off the end.
func DecodeLegacySEpSet(d *wire.Decoder) (EpSet, error) {
	inUse := d.I8()
	num := d.I8()
	if d.Err() != nil {
		return EpSet{}, d.Err()
	}
	if num < 0 || num > MaxReplicas {
		return EpSet{}, fmt.Errorf("%w: numOfEps=%d", ErrBadEpSet, num)
	}
	eps := make([]Ep, MaxReplicas)
	for i := 0; i < MaxReplicas; i++ {
		port := d.U16()
		fqdn := d.LegacyStrInto(fqdnLen)
		if d.Err() != nil {
			return EpSet{}, d.Err()
		}
		eps[i] = Ep{FQDN: fqdn, Port: port}
	}
	return EpSet{InUse: inUse, Eps: eps[:num]}, nil
}

// DecodeEpSet reads a standalone SEpSet, the inline fields with a scope length
// prefix around them that tSerializeSEpSet writes, and reports how many bytes it
// spans. That is the form a hasEpSet frame carries.
func DecodeEpSet(b []byte) (EpSet, int, error) {
	d := wire.NewDecoder(b)
	d.Start()
	es, err := DecodeSEpSet(d)
	if err != nil {
		return EpSet{}, 0, err
	}
	d.End()
	if err := d.Err(); err != nil {
		return EpSet{}, 0, err
	}
	return es, len(b) - d.Remaining(), nil
}

// EncodeEpSet serializes es the way tSerializeSEpSet does, scope length prefix
// included, so a fake server can hand one to a real decoder.
func EncodeEpSet(es EpSet) []byte {
	e := wire.NewEncoder()
	e.Start()
	EncodeSEpSet(e, es)
	e.End()
	return e.Bytes()
}
