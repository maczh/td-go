package proto

import (
	"encoding/binary"
	"fmt"

	"github.com/pierrec/lz4/v4"
)

// CM_TABLES_META(87/88): the batched table-meta request tscBuildMultiTableMetaMsg
// (getMultiTableMetaFromMnode) issues before a super-table scan. Its response
// carries the full STableMetaMsg for each named table plus, for every super
// table, the SVgroupsMsg list of vnodes that hold its child tables — the input
// for the one-SQueryTableMsg-per-vgroup fan-out.
//
// Wire notes (verified byte-for-byte against tcpdump captures of the
// 2.6.0.12 C client, testdata/legacy_multimeta_*.bin):
//   - the request is SMultiTableInfoMsg (pack(1), 14 B) followed by the table
//     names concatenated with '`' separators and no trailing separator;
//   - in the response, contLen and rawLen are written by the mnode in native
//     little-endian (the C code never htonl's them on this path), while the
//     three counts are big-endian;
//   - the meta payload is one-stage compressed: a 1-byte indicator (1 = LZ4
//     block, 0 = literal copy) followed by the data, per tsCompressString.
const (
	legacyMultiMetaHeaderLen = 23 // SMultiTableMeta pack(1) through metaClone
	legacyMultiInfoHeaderLen = 14 // SMultiTableInfoMsg pack(1)
	legacyVgroupsMsgLen      = 5  // SVgroupsMsg: extend + numOfVgroups(BE)
	legacyStableEntryNameLen = legacyDBLen
)

// LegacyVgroup is one vnode group with its replica endpoints.
type LegacyVgroup struct {
	ID  int32
	Eps []LegacyEp
}

// LegacyStableVgroups is the vgroup section of a multi-table-meta response:
// the super-table full name and every vnode group holding its child tables,
// in the order the mnode iterated its vgHash.
type LegacyStableVgroups struct {
	Name    string
	VGroups []LegacyVgroup
}

// EncodeLegacyMultiTableMetaReq serializes SMultiTableInfoMsg. The vgroup and
// UDF name lists are passed empty for query planning: the mnode always appends
// the vgroup list of every super table in the request, so one table name is
// enough to learn the fan-out layout.
func EncodeLegacyMultiTableMetaReq(tables []string, metaClone bool) ([]byte, error) {
	if len(tables) == 0 {
		return nil, fmt.Errorf("proto: legacy multi-table meta needs at least one table")
	}
	total := legacyMultiInfoHeaderLen
	for _, t := range tables {
		if t == "" {
			return nil, fmt.Errorf("proto: legacy multi-table meta empty name")
		}
		total += len(t) + 1 // name + backtick separator
	}
	b := make([]byte, total)
	b[0] = 0 // extend
	if metaClone {
		b[1] = 1
	}
	binary.BigEndian.PutUint32(b[2:], 0)                   // numOfVgroups
	binary.BigEndian.PutUint32(b[6:], uint32(len(tables))) // numOfTables
	binary.BigEndian.PutUint32(b[10:], 0)                  // numOfUdfs
	cur := b[legacyMultiInfoHeaderLen:]
	for i, t := range tables {
		n := copy(cur, t)
		cur = cur[n:]
		if i < len(tables)-1 {
			cur[0] = '`'
			cur = cur[1:]
		}
	}
	return b[:len(b)-len(cur)], nil
}

// DecodeLegacyMultiTableMetaRsp parses SMultiTableMeta: header, one-stage
// LZ4 decompression, then the numOfTables STableMetaMsg entries followed by
// the numOfVgroup stable-vgroup sections. UDF entries are rejected: the 2.x
// native query subset carries no UDFs.
func DecodeLegacyMultiTableMetaRsp(b []byte) ([]LegacyTableMeta, []LegacyStableVgroups, error) {
	if len(b) < legacyMultiMetaHeaderLen {
		return nil, nil, fmt.Errorf("proto: legacy multi-table meta has %d bytes, want %d", len(b), legacyMultiMetaHeaderLen)
	}
	numTables := int(int32(binary.BigEndian.Uint32(b[1:])))
	numVgroups := int(int32(binary.BigEndian.Uint32(b[5:])))
	numUdf := int(int32(binary.BigEndian.Uint32(b[9:])))
	contLen := int(int32(binary.LittleEndian.Uint32(b[13:]))) // native order on this path
	compressed := b[17]
	rawLen := int(int32(binary.LittleEndian.Uint32(b[18:])))
	if contLen <= legacyMultiMetaHeaderLen || rawLen < contLen || contLen > len(b) {
		return nil, nil, fmt.Errorf("proto: legacy multi-table meta contLen %d rawLen %d file %d", contLen, rawLen, len(b))
	}
	if numUdf > 0 {
		return nil, nil, fmt.Errorf("proto: legacy multi-table meta carries %d udfs, unsupported", numUdf)
	}
	meta := b[legacyMultiMetaHeaderLen:contLen]
	if compressed == 1 {
		indicator := meta[0]
		buf := make([]byte, rawLen-legacyMultiMetaHeaderLen)
		switch indicator {
		case 1: // LZ4 block, tsCompressString ONE_STAGE_COMP
			n, err := lz4.UncompressBlock(meta[1:], buf)
			if err != nil {
				return nil, nil, fmt.Errorf("proto: legacy multi-table meta lz4: %w", err)
			}
			if n != len(buf) {
				return nil, nil, fmt.Errorf("proto: legacy multi-table meta decompressed %d of %d", n, len(buf))
			}
		case 0: // indicator says "not compressed", the payload is a literal copy
			copy(buf, meta[1:])
		default:
			return nil, nil, fmt.Errorf("proto: legacy multi-table meta bad compress indicator %d", indicator)
		}
		meta = buf
	}

	tables := make([]LegacyTableMeta, 0, numTables)
	for i := 0; i < numTables; i++ {
		if len(meta) < 5 {
			return nil, nil, fmt.Errorf("proto: legacy multi-table meta entry %d truncated", i)
		}
		entryLen := int(int32(binary.LittleEndian.Uint32(meta[1:]))) // contLen, native order
		if entryLen <= legacyTableMetaFixed || entryLen > len(meta) {
			return nil, nil, fmt.Errorf("proto: legacy multi-table meta entry %d length %d of %d", i, entryLen, len(meta))
		}
		m, err := DecodeLegacyTableMetaRsp(meta[:entryLen])
		if err != nil {
			return nil, nil, fmt.Errorf("proto: legacy multi-table meta entry %d: %w", i, err)
		}
		tables = append(tables, m)
		meta = meta[entryLen:]
	}

	svs := make([]LegacyStableVgroups, 0, numVgroups)
	for i := 0; i < numVgroups; i++ {
		if len(meta) < legacyStableEntryNameLen+legacyVgroupsMsgLen {
			return nil, nil, fmt.Errorf("proto: legacy multi-table meta vgroup section %d truncated", i)
		}
		name := cutAtNUL(meta[:legacyStableEntryNameLen])
		meta = meta[legacyStableEntryNameLen:]
		n := int(int32(binary.BigEndian.Uint32(meta[1:])))
		if n < 0 || n > 8192 {
			return nil, nil, fmt.Errorf("proto: legacy multi-table meta vgroup count %d for %q", n, name)
		}
		meta = meta[legacyVgroupsMsgLen:]
		if len(meta) < n*legacyVgroupMsgLen {
			return nil, nil, fmt.Errorf("proto: legacy multi-table meta vgroups truncated for %q", name)
		}
		sv := LegacyStableVgroups{Name: name}
		for j := 0; j < n; j++ {
			vg := meta[:legacyVgroupMsgLen]
			meta = meta[legacyVgroupMsgLen:]
			g := LegacyVgroup{ID: int32(binary.BigEndian.Uint32(vg[1:]))}
			eps := int(vg[5])
			if eps < 0 || eps > legacyMaxReplica {
				return nil, nil, fmt.Errorf("proto: legacy vgroup %d has %d eps", g.ID, eps)
			}
			for k := 0; k < eps; k++ {
				ep := vg[6+k*legacyEpLen:]
				g.Eps = append(g.Eps, LegacyEp{FQDN: cutAtNUL(ep[:legacyFQDNLen]), Port: binary.BigEndian.Uint16(ep[legacyFQDNLen:])})
			}
			sv.VGroups = append(sv.VGroups, g)
		}
		svs = append(svs, sv)
	}
	return tables, svs, nil
}
