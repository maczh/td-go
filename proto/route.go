// Routing: the question a write path cannot dodge, which is which vnode a table's rows belong to.
//
// The server answers it by hashing the table's *full* name and looking up the hash range that covers
// it. The full name is "acctId.db.tbname" -- tNameExtractFullName at tname.c:34-51 -- and the vnode
// enforces it: it recomputes the hash over its own configured database name joined to the name in the
// request (vnodeSvr.c:1984-1985) and rejects a mismatch with VND_HASH_MISMATCH (vnodeCfg.c:506-527),
// where the configured name is the mnode's qualified one (mndVgroup.c:391, vmHandle.c:320). A client
// that hashed the bare table name would have its writes refused.
//
// The hash is MurmurHash3_32 with the seed baked into the function, whatever a database's hashMethod
// says: taosGetTbHashVal takes the method argument and never reads it (tutil.h:307), and
// ctgGetHashFunction returns MurmurHash3_32 for every value it is given (ctgUtil.c:1286-1291).
//
// The search side is the catalog's: vgroups sorted by hashBegin (ctgVgInfoComp, ctgUtil.c:1358, applied
// in ctgMakeVgArray at :1341) and a binary search for the entry whose [hashBegin, hashEnd] holds the
// value (ctgHashValueComp, ctgUtil.c:1370, through taosArraySearch with TD_EQ, which is an ordinary
// bsearch -- talgo.c:284).

package proto

import (
	"encoding/binary"
	"errors"
	"slices"
	"strings"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/transport"
)

const (
	// MnodeHandle is MNODE_HANDLE (tdef.h:902), the pseudo vgroup id a system-database table routes to.
	MnodeHandle int32 = 1

	// tableFNameBufLen is TSDB_TABLE_FNAME_LEN (tdef.h:338: TSDB_DB_FNAME_LEN at :316 plus
	// TSDB_TABLE_NAME_LEN at :299 plus the delimiter at :274). The negative-prefix branch of the hash
	// concatenates into a stack buffer of this size, which is what caps the prefix it will take.
	tableFNameBufLen = 371

	// MaxRefreshAttempts is how many times the C client runs one request before it gives up:
	// REQUEST_TOTAL_EXEC_TIMES is 2 (query.h:794) and doAsyncQuery compares the post-incremented count
	// against it (clientMain.c:3336), so the request runs three times.
	MaxRefreshAttempts = 3
)

var (
	// ErrNoVgroup reports that a routing table has no vgroup for a table, which covers both an empty
	// cache and a hash that falls in no range. The catalog treats the second as an internal error
	// (ctgUtil.c:1434-1438) because a database's ranges tile the whole space, so a miss means the reply
	// was not a layout td-go can route with.
	ErrNoVgroup = errors.New("proto: no vgroup for table")
)

// RefreshScope is what a server error makes the client throw away, mirroring clientGetMetaRefreshScope
// (clientMain.c:3201-3212).
type RefreshScope int

const (
	// RefreshNone means the error is not a metadata problem; reporting it is the answer.
	RefreshNone RefreshScope = iota
	// RefreshTable means drop the cached schema -- and the vgroup too, since a split can move a table
	// -- and retry the write against fresh metadata.
	RefreshTable
	// RefreshFull means re-read the database layout itself, because the routing table is what lied.
	RefreshFull
)

// RefreshForCode classifies a reply code. The three sets come from the macros at query.h:712-727, with
// SCH_DATA_SRC_EP_MISS promoted to the full scope and the schema-version codes folded in by the
// function rather than by a macro (clientMain.c:3202-3208).
//
// VTABLE_DATA_SRC_EP_MISS is in NEED_CLIENT_HANDLE_ERROR (query.h:723) but in neither arm of
// clientGetMetaRefreshScope, so it classifies as RefreshNone here, exactly as it does there: the
// scheduler resolves that one when it builds the node's endpoints rather than by refreshing a cache.
func RefreshForCode(code errs.Code) RefreshScope {
	switch code {
	case errs.VndHashMismatch, errs.VndInvalidVgroupId, errs.SchDataSrcEpMiss, errs.SynNotLeader:
		return RefreshFull
	case errs.ParTableNotExist, errs.TdbTableNotExist, errs.ParInvalidColumnsNum, errs.ParInvalidColumn,
		errs.ParTagsNotMatched, errs.ParValueTooLong, errs.ParInvalidDropCol, errs.TdbInvalidTableId,
		errs.TdbInvalidTableSchemaVer, errs.MndInvalidSchemaVer, errs.VtableReferenceVersionConflict:
		return RefreshTable
	default:
		return RefreshNone
	}
}

// MurmurHash3_32 is thashutil.c:76, the function every write path routes with. The seed is the one in
// the code rather than a parameter, the blocks are read little-endian the way the C's memcpy does on
// the platforms TDengine ships, and the tail switch is a fall-through chain (the C relies on it).
func MurmurHash3_32(data []byte) uint32 {
	const (
		c1 = 0xcc9e2d51
		c2 = 0x1b873593
	)

	h1 := uint32(0x12345678)
	nblocks := len(data) / 4

	for i := 0; i < nblocks; i++ {
		k1 := binary.LittleEndian.Uint32(data[i*4:])
		k1 *= c1
		k1 = rotateLeft32(k1, 15)
		k1 *= c2

		h1 ^= k1
		h1 = rotateLeft32(h1, 13)
		h1 = h1*5 + 0xe6546b64
	}

	var k1 uint32
	switch tail := data[nblocks*4:]; len(tail) {
	case 3:
		k1 ^= uint32(tail[2]) << 16
		fallthrough
	case 2:
		k1 ^= uint32(tail[1]) << 8
		fallthrough
	case 1:
		k1 ^= uint32(tail[0])
		k1 *= c1
		k1 = rotateLeft32(k1, 15)
		k1 *= c2
		h1 ^= k1
	}

	h1 ^= uint32(len(data))
	// FMIX32 (thashutil.c:50).
	h1 ^= h1 >> 16
	h1 *= 0x85ebca6b
	h1 ^= h1 >> 13
	h1 *= 0xc2b2ae35
	h1 ^= h1 >> 16
	return h1
}

func rotateLeft32(x uint32, r uint) uint32 { return x<<r | x>>(32-r) }

// TbHashVal is taosGetTbHashVal (tutil.h:307): the routing hash of one name, given the database's
// hashPrefix and hashSuffix. Hash the full table name, "acctId.db.tbname", with the values the USE DB
// reply carries -- mndCreateDb already widened them to count from that string rather than from the
// table name (mndDb.c:1131-1139).
//
// The three branches say what a prefix and a suffix select. Same signs, or both zero, means the pair is
// a window on the name: positive values drop that many characters from each end, negative values take
// that many from each end and concatenate them. Opposite signs, a name too short for the window, or an
// all-zero pair leaves the whole name, which is the case every default database is in.
func TbHashVal(name string, prefix, suffix int16) uint32 {
	p, s := int32(prefix), int32(suffix)
	tblen := int32(len(name))

	switch {
	case p == 0 && s == 0, tblen <= p+s, tblen <= -(p + s), p*s < 0:
		return MurmurHash3_32([]byte(name))
	case p > 0 || s > 0:
		// tblen > p + s and p * s >= 0 hold here, so neither bound is out of range and the window is
		// never empty -- the same guarantee the C relies on when it passes tblen - p - s as the length.
		return MurmurHash3_32([]byte(name[p : tblen-s]))
	default:
		// Both negative. The C copies into a fixed buffer, so each side is capped; under the guards
		// above neither cap binds for a name the server can produce, and no NUL padding is hashed.
		avail := int32(tableFNameBufLen)
		n1 := min(-p, avail-1)
		avail -= n1
		n2 := int32(0)
		if avail > 0 {
			n2 = min(-s, avail-1)
		}
		buf := make([]byte, 0, n1+n2)
		buf = append(buf, name[:n1]...)
		buf = append(buf, name[tblen+s:tblen+s+n2]...)
		return MurmurHash3_32(buf)
	}
}

// TableName is the string the routing hash of a table is taken over, built the way
// tNameExtractFullName does it (tname.c:34-51): the qualified database name, a dot, the table name.
func TableName(dbFName, tbName string) string { return dbFName + "." + tbName }

// BareDBName strips the account id from a qualified database name, which is the form the system
// database check uses: the catalog tests SName.dbname, set from what the user typed (tname.c:24-32).
func BareDBName(dbFName string) string {
	if i := strings.IndexByte(dbFName, '.'); i >= 0 {
		return dbFName[i+1:]
	}
	return dbFName
}

// IsSysDBName is IS_SYS_DBNAME (query.h:799), the two bookkeeping databases whose tables live on the
// mnode rather than in a vgroup. The comparison is case sensitive and the first character is checked
// twice on purpose -- that is what the macro does (query.h:796-798), against the literals at
// systable.h:27 and :104.
func IsSysDBName(db string) bool {
	return db == "information_schema" || db == "performance_schema"
}

// TrimMountPrefix is tTrimMountPrefix (tutil.c:616). A mounted database's tables are named
// "acctId.mount.realdb.tb" in the catalog but are stored, and hashed, under "acctId.realdb.tb", so the
// mount name comes out before the hash is taken (ctgUtil.c:1414). A name without both a dot and an
// underscore after it is left alone, as in C.
func TrimMountPrefix(fullName string) string {
	i := strings.IndexByte(fullName, '.')
	if i < 0 {
		return fullName
	}
	j := strings.IndexByte(fullName[i+1:], '_')
	if j < 0 {
		return fullName
	}
	return fullName[:i+1] + fullName[i+1+j+1:]
}

// sortVgroupsByHash orders a routing table the way ctgVgInfoComp does (ctgUtil.c:1358, applied at :1341),
// which is what makes the binary search in Vgroup valid. Ranges of distinct vgroups never share a start,
// so the order is fully determined even though the C's sort is not stable.
func sortVgroupsByHash(vgs []VgroupInfo) {
	slices.SortFunc(vgs, func(a, b VgroupInfo) int {
		switch {
		case a.HashBegin < b.HashBegin:
			return -1
		case a.HashBegin > b.HashBegin:
			return 1
		default:
			return 0
		}
	})
}

// Vgroup returns the vgroup that owns the hash value, or nil when no range covers it. The comparison
// is ctgHashValueComp's (ctgUtil.c:1370): below the range means look left, above it means look right,
// inside it means this vgroup.
func (rsp *UseDbRsp) Vgroup(hash uint32) *VgroupInfo {
	l, r := 0, len(rsp.Vgroups)-1
	for l <= r {
		m := (l + r) / 2
		vg := &rsp.Vgroups[m]
		switch {
		case hash < vg.HashBegin:
			r = m - 1
		case hash > vg.HashEnd:
			l = m + 1
		default:
			return vg
		}
	}
	return nil
}

// TableHash is the routing hash of one table of this database, with the reply's prefix and suffix and
// with the mount name trimmed when the database is mounted -- the sequence at ctgUtil.c:1408-1416.
func (rsp *UseDbRsp) TableHash(tbName string) uint32 {
	full := TableName(rsp.DBFName, tbName)
	if rsp.Mounted() {
		full = TrimMountPrefix(full)
	}
	return TbHashVal(full, rsp.HashPrefix, rsp.HashSuffix)
}

// Mounted reports whether the database lives in another cluster, which is the only bit the flags
// union defines (tmsg.h:3216-3221). A 3.3.6.0 reply has no flags at all, and no database it describes
// is mounted.
func (rsp *UseDbRsp) Mounted() bool { return rsp.HasTail && rsp.Flags&1 != 0 }

// Route finds the vgroup a table of this database belongs to. mgmt is the mnode's endpoint set, which
// a system-database table is sent to instead of a vgroup (ctgUtil.c:1392-1399); pass the zero EpSet if
// the database is not a system one.
//
// A reply whose ErrCode is set is not routed here -- the caller has to surface why the database could
// not be used. A reply with no vgroups is either a current cache or a database with none: both answer
// ErrNoVgroup, and only the caller knows which it asked for.
func (rsp *UseDbRsp) Route(tbName string, mgmt transport.EpSet) (*VgroupInfo, error) {
	if rsp.ErrCode != 0 {
		// The code is the error: errs.Code implements error, so errors.Is finds the TSDB_CODE it came
		// from and RefreshForCode can classify it.
		return nil, errs.Code(rsp.ErrCode).Err()
	}
	if IsSysDBName(BareDBName(rsp.DBFName)) {
		return &VgroupInfo{VGID: MnodeHandle, EpSet: mgmt}, nil
	}
	if len(rsp.Vgroups) == 0 {
		return nil, ErrNoVgroup
	}
	vg := rsp.Vgroup(rsp.TableHash(tbName))
	if vg == nil {
		return nil, ErrNoVgroup
	}
	return vg, nil
}
