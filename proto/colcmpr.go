// SPDX-License-Identifier: AGPL-3.0-or-later
// Port of the column-codec vocabulary in include/common/tcol.h, source/common/src/tcol.c and
// include/util/tcompression.h. One uint32 carries three settings, and the metadata JSON has to say
// them back as the words the server's own printer uses.

package proto

import (
	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

// The codec word is laid out by tcompression.h:29-31 -- eight bits of first-level encoder, sixteen
// bits of second-level compressor, eight bits of level:
//
//	|----l1 compAlg----|-----l2 compAlg---|---level--|
//	|------8bit--------|------16bit-------|---8bit---|
const (
	compressL1Shift   = 24
	compressL2Shift   = 8
	compressL2Bits    = 0xffff
	compressLevelBits = 0xff
)

// L1Encoder is the COMPRESS_L1_TYPE_U32 half of a codec word.
func L1Encoder(cmpr uint32) uint8 { return uint8(cmpr >> compressL1Shift) }

// L2Compressor is COMPRESS_L2_TYPE_U32, sixteen bits wide because the compressor ids reach 0xff.
func L2Compressor(cmpr uint32) uint16 { return uint16((cmpr >> compressL2Shift) & compressL2Bits) }

// L2Level is COMPRESS_L2_TYPE_LEVEL_U32.
func L2Level(cmpr uint32) uint8 { return uint8(cmpr & compressLevelBits) }

// setCompress is SET_COMPRESS (tcompression.h:289): the three fields are written one at a time, each
// preserving the others, which is how a CREATE with only a compressor ends up carrying the default
// encoder and level rather than zeroes.
func setCompress(cmpr uint32, l1 uint8, l2 uint16, lvl uint8) uint32 {
	cmpr &= 0x00ffffff
	cmpr |= uint32(l1) << compressL1Shift
	cmpr &= 0xff0000ff
	cmpr |= uint32(l2) << compressL2Shift
	cmpr &= 0xffffff00
	cmpr |= uint32(lvl)
	return cmpr
}

// The ids are TSDB_COLVAL_* in tcol.h:123-146. Only the ones a server can store are named; the
// printer answers "unknown" for the rest, exactly as columnEncodeStr's default arm does.
const (
	encodeNoChange  uint8 = 0x00
	encodeSimple8B  uint8 = 0x01
	encodeXor       uint8 = 0x02
	encodeRLE       uint8 = 0x03
	encodeDeltaD    uint8 = 0x04
	encodeByteSplit uint8 = 0x05
	encodeDisabled  uint8 = 0xff

	compressNoChange uint16 = 0x00
	compressLZ4      uint16 = 0x01
	compressZLIB     uint16 = 0x02
	compressZSTD     uint16 = 0x03
	compressTSZ      uint16 = 0x04
	compressXZ       uint16 = 0x05
	compressDisabled uint16 = 0xff

	levelNoChange uint8 = 0x00
	levelLow      uint8 = 0x01
	levelMedium   uint8 = 0x02
	levelHigh     uint8 = 0x03
	levelDisabled uint8 = 0xff
)

// EncodeName is columnEncodeStr (tcol.c:139). The strings are the ones the SQL syntax uses, which is
// why XOR prints as "delta-i" and RLE as "bit-packing".
func EncodeName(v uint8) string {
	switch v {
	case encodeSimple8B:
		return "simple8b"
	case encodeXor:
		return "delta-i"
	case encodeRLE:
		return "bit-packing"
	case encodeDeltaD:
		return "delta-d"
	case encodeDisabled:
		return "disabled"
	case encodeByteSplit:
		return "bss"
	default:
		return "unknown"
	}
}

// CompressName is columnCompressStr (tcol.c:167).
func CompressName(v uint16) string {
	switch v {
	case compressLZ4:
		return "lz4"
	case compressTSZ:
		return "tsz"
	case compressXZ:
		return "xz"
	case compressZLIB:
		return "zlib"
	case compressZSTD:
		return "zstd"
	case compressDisabled:
		return "disabled"
	default:
		return "unknown"
	}
}

// LevelName is columnLevelStr (tcol.c:252). NOCHANGE and DISABLED both print as "unknown": only
// high, medium and low have a spelling.
func LevelName(v uint8) string {
	switch v {
	case levelHigh:
		return "high"
	case levelMedium:
		return "medium"
	case levelLow:
		return "low"
	default:
		return "unknown"
	}
}

// DefaultColCmpr is createDefaultColCmprByType (tcol.c:463): the codec word a column carries when it
// was created without a COMPRESSION clause. buildCreateTableJson falls back to it for every column
// once the request's own list runs out, so a metadata record cannot be rendered without it.
func DefaultColCmpr(t types.Type) uint32 {
	return setCompress(0, defaultEncode(t), defaultCompress(t), defaultLevel(t))
}

// defaultEncode is getDefaultEncode (tcol.c:37). The unsigned integers share simple8b with the signed
// ones, and every variable-width type is "disabled" because there is no delta to take.
func defaultEncode(t types.Type) uint8 {
	switch t {
	case types.Null, types.Bool:
		return encodeRLE
	case types.TinyInt, types.SmallInt, types.Int, types.BigInt:
		return encodeSimple8B
	case types.Float, types.Double:
		return encodeByteSplit
	case types.VarChar, types.NChar, types.JSON, types.VarBinary, types.Decimal, types.Decimal64,
		types.Blob, types.MediumBlob, types.Geometry:
		return encodeDisabled
	case types.Timestamp:
		return encodeXor
	case types.UTinyInt, types.USmallInt, types.UInt, types.UBigInt:
		return encodeSimple8B
	default:
		return encodeSimple8B
	}
}

// defaultCompress is getDefaultCompress (tcol.c:87).
func defaultCompress(t types.Type) uint16 {
	switch t {
	case types.Null:
		return compressLZ4
	case types.Bool:
		return compressZSTD
	case types.TinyInt, types.SmallInt:
		return compressZLIB
	case types.Int, types.BigInt, types.Float, types.Double, types.Timestamp,
		types.UInt, types.UBigInt, types.JSON, types.Blob, types.MediumBlob, types.Geometry:
		return compressLZ4
	case types.VarChar, types.NChar, types.VarBinary, types.Decimal, types.Decimal64:
		return compressZSTD
	case types.UTinyInt, types.USmallInt:
		return compressZLIB
	default:
		return compressLZ4
	}
}

// defaultLevel is getDefaultLevel (tcol.c:137), which ignores its argument: every type compresses at
// medium unless the DDL said otherwise.
func defaultLevel(t types.Type) uint8 { return levelMedium }

// ColCmpr is one SColCmpr (tmsg.h:6408): a column id and its codec word.
type ColCmpr struct {
	ID  int16
	Alg uint32
}

// ColCmprWrapper is SColCmprWrapper (tmsg.h:6412), the per-column codec settings a create request
// carries. An empty wrapper means "all defaults", which is why the renderer keeps the column index
// rather than looking a setting up by id.
type ColCmprWrapper struct {
	NCols   int32
	Version int32
	Entries []ColCmpr
}

// decodeColCmprWrapper reads the list tDecodeSColCmprWrapperEx walks (tmsg.c:21390): a count, a
// version, then one variant id and one fixed-width word per column. The count is not checked against
// the columns it describes -- the C trusts it and indexes by position -- so a wrapper longer than the
// schema simply has entries the renderer never reaches. A count the bytes cannot fill stops the loop
// on the sticky error rather than spinning to two billion iterations.
func decodeColCmprWrapper(d *wire.Decoder) ColCmprWrapper {
	w := ColCmprWrapper{NCols: d.I32v(), Version: d.I32v()}
	if w.NCols <= 0 {
		return w
	}
	// TSDB_MAX_COLUMNS is the widest schema the server accepts, and it is what proto/tablemeta.go
	// bounds column counts with. A count past it cannot come from a server, so rather than allocate on
	// the word of a corrupt message this reads what the limit allows and leaves the rest for the scope
	// to skip; AlgForColumn then answers defaults for any column whose entry was not read.
	n := min(w.NCols, maxTableColumns)
	w.Entries = make([]ColCmpr, 0, n)
	for i := int32(0); i < n && d.Err() == nil; i++ {
		w.Entries = append(w.Entries, ColCmpr{ID: d.I16v(), Alg: d.U32()})
	}
	return w
}

// AlgForColumn is the word buildCreateTableJson uses for column i (clientRawBlockJson.c:133): the
// request's own setting while it lasts, the type's default otherwise. A wrapper whose count is zero
// or shorter than the schema falls back per column, not wholesale.
func (w *ColCmprWrapper) AlgForColumn(i int, t types.Type) uint32 {
	if w == nil || w.NCols <= 0 || i >= len(w.Entries) {
		return DefaultColCmpr(t)
	}
	return w.Entries[i].Alg
}
