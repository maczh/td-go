package td

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/types"
)

// None is the Row or tag entry that says nothing about a column, as opposed to saying it is NULL.
//
// The difference survives to the server: a NULL is stored, a NONE leaves the row silent so the
// column's default applies, and the two are separate bits in the column's flag byte (proto's
// CellNone, from HAS_NONE and HAS_NULL at tdataformat.h:62). It also decides what a repeated
// timestamp does to a column it already has a value for, because TDengine's own merge step skips a
// NONE and takes everything else (tColDataMerge, tdataformat.c:6296, through the update table at
// :4670 whose NONE column is tColDataUpdateNothing at :4664).
var None any = none{}

type none struct{}

// valueEncoder turns Go values into the bytes a submit column stores for one table.
//
// It carries the database's timestamp unit because that is the one piece of context a value cannot
// carry itself: a TIMESTAMP column holds ticks in the unit the database was created with, so the
// same int64 means a different instant in two databases (types.Timestamp, and tColDataSortMerge's
// assumption that column zero is that unit).
type valueEncoder struct {
	prec types.Precision
	// at is the block the stored bytes go into, shared by the batch being encoded. Nil asks the
	// allocator for each value instead.
	at *arena
}

// arena is the one buffer a batch's stored values share, held by the frameScratch that builds the batch so
// the next batch writes over it instead of allocating another.
//
// A value used to get a slice of its own, so a 1000-row, four-column write handed the collector four
// thousand allocations to find and mark -- which costs more than the encoding does, as the CPU profile of
// that write showed (runtime.scanobject above every function of the driver). Views of a single block are
// one allocation, and the block grows by doubling as the rows come in.
type arena struct {
	buf []byte
}

// put reserves n zeroed bytes for the caller to fill, sealed to that length so that a value which appends
// to what it is handed cannot reach into the next value's space.
func (a *arena) put(n int) []byte {
	if n <= 0 {
		return nil
	}
	if a == nil {
		return make([]byte, n)
	}
	at := len(a.buf)
	if cap(a.buf)-at < n {
		a.grow(n)
	}
	a.buf = a.buf[:at+n]
	return a.buf[at : at+n : at+n]
}

// reset rewinds the block so the next batch writes over this one's bytes, keeping the capacity: that is the
// whole point of an arena a session holds on to rather than one allocated per frame.
func (a *arena) reset() {
	if a != nil {
		a.buf = a.buf[:0]
	}
}

// grow makes room for n more bytes, doubling rather than growing to fit so that a batch of many small
// values pays for the block a logarithmic number of times.
func (a *arena) grow(n int) {
	want := len(a.buf) + n
	if 2*cap(a.buf) > want {
		want = 2 * cap(a.buf)
	}
	grow := make([]byte, len(a.buf), want)
	copy(grow, a.buf)
	a.buf = grow
}

// reserve widens the block for a batch of the given shape before its rows are encoded, so that the growth
// copies happen once instead of between values. A batch whose declared column widths would book more than
// reserveCeiling is left to grow on demand: a VARCHAR(65531) column says nothing about the values coming.
func (a *arena) reserve(rows, width int) {
	if a == nil || rows <= 0 || width <= 0 {
		return
	}
	if want := rows * width; want > 0 && want <= reserveCeiling && want > cap(a.buf)-len(a.buf) {
		a.grow(want)
	}
}

// reserveCeiling is the largest up-front reservation one batch's arena makes.
const reserveCeiling = 1 << 20

// raw copies b into the arena, so that a caller may reuse its buffer for the next row.
func (a *arena) raw(b []byte) []byte {
	out := a.put(len(b))
	copy(out, b)
	return out
}

// str is raw for text.
func (a *arena) str(s string) []byte {
	out := a.put(len(s))
	copy(out, s)
	return out
}

func (a *arena) le16(v uint16) []byte {
	b := a.put(2)
	binary.LittleEndian.PutUint16(b, v)
	return b
}

func (a *arena) le32(v uint32) []byte {
	b := a.put(4)
	binary.LittleEndian.PutUint32(b, v)
	return b
}

func (a *arena) le64(v uint64) []byte {
	b := a.put(8)
	binary.LittleEndian.PutUint64(b, v)
	return b
}

// one reserves a single byte, for BOOL and the one-byte integers.
func (a *arena) one(v byte) []byte {
	b := a.put(1)
	b[0] = v
	return b
}

// cell converts one Go value into one cell of a column.
func (e valueEncoder) cell(s proto.Schema, v any) (proto.Cell, error) {
	switch v.(type) {
	case nil:
		return proto.Cell{Kind: proto.CellNull}, nil
	case none:
		return proto.Cell{Kind: proto.CellNone}, nil
	}
	b, err := e.value(s, v)
	if err != nil {
		return proto.Cell{}, fmt.Errorf("column %s: %w", s.Name, err)
	}
	return proto.Cell{Kind: proto.CellValue, Val: b}, nil
}

// tag converts one Go value into one tag entry, resolved against the super table's schema.
//
// A NULL comes back with no type and no bytes, which is the caller's cue to leave the tag out of the
// blob: STag has no null flag, so a tag the user left unset is absent from it rather than present and
// empty. That is what the C does -- parseTagValue returns before pushing the value (parInsertSql.c:1720)
// and declines the tag's name in the line above it (:1703, `if (!isNull && pTagName)`). Writing a
// NULL-typed entry is not an equivalent way of saying the same thing: the entry occupies the two bytes
// tDataTypes[NULL].bytes reserves and the reader hands back whatever it has, so a NULL INT tag arrives as
// the value 0. Measured against a live 3.3.6.0 vnode.
func (e valueEncoder) tag(s proto.Schema, v any) (proto.TagVal, error) {
	if v == nil {
		return proto.TagVal{}, nil
	}
	if _, isNone := v.(none); isNone {
		return proto.TagVal{}, fmt.Errorf("tag %s: %w: a tag is either a value or NULL", s.Name, ErrValue)
	}
	b, err := e.value(s, v)
	if err != nil {
		return proto.TagVal{}, fmt.Errorf("tag %s: %w", s.Name, err)
	}
	return proto.TagVal{CID: s.CID, Type: s.Type, Val: b}, nil
}

// value is the type-directed half of the conversion: the stored bytes for one non-NULL value.
//
// The widths are the ones the column stores, little-endian, with no length prefix of its own (the
// column's offset array carries those). A variable-width value's length is checked here against the
// schema rather than left for the server to refuse because the server's answer --
// TSDB_CODE_PAR_VALUE_TOO_LONG, raised by exactly this comparison of varDataTLen against bytes at
// tdataformat.c:5224 -- is one of the codes a driver is obliged to treat as a stale schema cache and
// retry against refreshed metadata (proto.RefreshForCode). A 100-byte write into a VARCHAR(16)
// column would otherwise cost a metadata round trip, a re-encode and the same refusal again.
func (e valueEncoder) value(s proto.Schema, v any) ([]byte, error) {
	switch s.Type {
	case types.Null:
		return nil, fmt.Errorf("%w: a NULL column holds no value", ErrValue)
	case types.Bool:
		b, ok := v.(bool)
		if !ok {
			return nil, e.mismatch(s, v)
		}
		return e.at.one(boolByte(b)), nil
	case types.TinyInt:
		return e.signed(s, v, 1)
	case types.SmallInt:
		return e.signed(s, v, 2)
	case types.Int:
		return e.signed(s, v, 4)
	case types.BigInt:
		return e.signed(s, v, 8)
	case types.UTinyInt:
		return e.unsigned(s, v, 1)
	case types.USmallInt:
		return e.unsigned(s, v, 2)
	case types.UInt:
		return e.unsigned(s, v, 4)
	case types.UBigInt:
		return e.unsigned(s, v, 8)
	case types.Float:
		f, err := e.float(v)
		if err != nil {
			return nil, err
		}
		// A magnitude outside float32's range would narrow to an infinity the caller never wrote.
		// NaN and the infinities a float64 already holds survive the narrowing and are TDengine's
		// to store.
		if f > math.MaxFloat32 || f < -math.MaxFloat32 {
			return nil, fmt.Errorf("%w: %v does not fit FLOAT", ErrRange, f)
		}
		return e.at.le32(math.Float32bits(float32(f))), nil
	case types.Double:
		f, err := e.float(v)
		if err != nil {
			return nil, err
		}
		return e.at.le64(math.Float64bits(f)), nil
	case types.Timestamp:
		t, err := e.ticks(v)
		if err != nil {
			return nil, err
		}
		return e.at.le64(uint64(t)), nil
	case types.VarChar, types.VarBinary, types.JSON, types.Geometry:
		b, err := e.bytes(v)
		if err != nil {
			return nil, err
		}
		return e.varLen(s, b)
	case types.NChar:
		str, ok := v.(string)
		if !ok {
			return nil, e.mismatch(s, v)
		}
		b, err := e.ucs4(str)
		if err != nil {
			return nil, fmt.Errorf("%w: %s: %v", ErrValue, s.Name, err)
		}
		return e.varLen(s, b)
	case types.Decimal:
		// The stored form is the int128 mantissa, little-endian, whose scale comes from the column
		// definition (tDataTypes[TSDB_DATA_TYPE_DECIMAL].bytes == DECIMAL128_BYTES at ttypes.c:47).
		// A TABLE META reply carries no scale field for a column, so only the raw bytes are honest
		// here: text is the caller's to convert.
		return e.rawFixed(s, v, types.Decimal.Size())
	case types.Decimal64:
		// DECIMAL64 is an int64 with a scale, same reasoning as DECIMAL.
		if i, ok := signedInt(v); ok {
			return e.at.le64(uint64(i)), nil
		}
		return e.rawFixed(s, v, types.Decimal64.Size())
	case types.Blob, types.MediumBlob:
		return nil, fmt.Errorf("%w: %s is written off-page, which this route does not do yet", ErrValue, s.Type)
	default:
		return nil, fmt.Errorf("%w: %s", ErrValue, s.Type)
	}
}

// varLen applies the schema's own bound: value bytes plus the two-byte length header the server
// measures the value with must fit in the column's declared width (varDataTLen, include/util/types.h:88
// with VARSTR_HEADER_SIZE at :84, against the schema bytes tdataformat.c:5224 compares it to).
func (e valueEncoder) varLen(s proto.Schema, b []byte) ([]byte, error) {
	if len(b)+varStrHeaderBytes > int(s.Bytes) {
		return nil, fmt.Errorf("%w: %s is %d bytes, the column holds %d",
			ErrTooLong, s.Name, len(b), int(s.Bytes)-varStrHeaderBytes)
	}
	return b, nil
}

// varStrHeaderBytes is VARSTR_HEADER_SIZE, sizeof(VarDataLenT) (include/util/types.h:83-84).
const varStrHeaderBytes = 2

func (e valueEncoder) mismatch(s proto.Schema, v any) error {
	return fmt.Errorf("%w: a %s column does not take a Go %T", ErrValue, s.Type, v)
}

// signed writes an integer of width bytes, refusing one that does not fit rather than truncating.
func (e valueEncoder) signed(s proto.Schema, v any, width int) ([]byte, error) {
	i, ok := signedInt(v)
	if !ok {
		return nil, e.mismatch(s, v)
	}
	switch width {
	case 1:
		if i < math.MinInt8 || i > math.MaxInt8 {
			return nil, fmt.Errorf("%w: %d does not fit %s", ErrRange, i, s.Type)
		}
		return e.at.one(byte(i)), nil
	case 2:
		if i < math.MinInt16 || i > math.MaxInt16 {
			return nil, fmt.Errorf("%w: %d does not fit %s", ErrRange, i, s.Type)
		}
		return e.at.le16(uint16(i)), nil
	case 4:
		if i < math.MinInt32 || i > math.MaxInt32 {
			return nil, fmt.Errorf("%w: %d does not fit %s", ErrRange, i, s.Type)
		}
		return e.at.le32(uint32(i)), nil
	default:
		return e.at.le64(uint64(i)), nil
	}
}

func (e valueEncoder) unsigned(s proto.Schema, v any, width int) ([]byte, error) {
	u, ok := unsignedInt(v)
	if !ok {
		if i, isSigned := signedInt(v); isSigned {
			if i < 0 {
				return nil, fmt.Errorf("%w: %d is negative, %s is unsigned", ErrRange, i, s.Type)
			}
			u = uint64(i)
			ok = true
		}
	}
	if !ok {
		return nil, e.mismatch(s, v)
	}
	switch width {
	case 1:
		if u > math.MaxUint8 {
			return nil, fmt.Errorf("%w: %d does not fit %s", ErrRange, u, s.Type)
		}
		return e.at.one(byte(u)), nil
	case 2:
		if u > math.MaxUint16 {
			return nil, fmt.Errorf("%w: %d does not fit %s", ErrRange, u, s.Type)
		}
		return e.at.le16(uint16(u)), nil
	case 4:
		if u > math.MaxUint32 {
			return nil, fmt.Errorf("%w: %d does not fit %s", ErrRange, u, s.Type)
		}
		return e.at.le32(uint32(u)), nil
	default:
		return e.at.le64(u), nil
	}
}

// rawFixed accepts the stored bytes for a fixed-width type, and only those.
func (e valueEncoder) rawFixed(s proto.Schema, v any, width int) ([]byte, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("%w: a %s column takes the %d stored bytes, not a Go %T",
			ErrValue, s.Type, width, v)
	}
	if len(b) != width {
		return nil, fmt.Errorf("%w: %d bytes for a %s column, wants %d", ErrValue, len(b), s.Type, width)
	}
	return e.at.raw(b), nil
}

// bytes is a variable-width value's stored bytes. A []byte is copied rather than taken as given, so that a
// caller may reuse its buffer for the next row.
func (e valueEncoder) bytes(v any) ([]byte, error) {
	switch x := v.(type) {
	case string:
		return e.at.str(x), nil
	case []byte:
		return e.at.raw(x), nil
	case nil:
		return nil, fmt.Errorf("%w: a NULL reaches cell(), not value()", ErrValue)
	default:
		return nil, fmt.Errorf("%w: a variable-width column takes string or []byte, not a %T", ErrValue, x)
	}
}

// ucs4 is TDengine's NCHAR encoding: iconv from UTF-8 to UCS-4 little-endian, four bytes per
// character (taosMbsToUcs4 through taosMbsToUcs4Impl, osString.c:503-591, with TSDB_NCHAR_SIZE at
// include/util/tdef.h:63). Go's runes are the same code points, so one little-endian uint32 each is
// the byte-for-byte answer.
//
// Invalid UTF-8 is refused rather than replaced: the C's iconv fails on it (the `failed` branch at
// osString.c:551), and the server re-validates every NCHAR value it stores (taosValidateUcs4 at
// tdataformat.c:5124), so a U+FFFD substituted by Go would be a difference between what the caller
// wrote and what is stored.
func (e valueEncoder) ucs4(s string) ([]byte, error) {
	if !utf8.ValidString(s) {
		return nil, fmt.Errorf("string is not valid UTF-8")
	}
	out := e.at.put(utf8.RuneCountInString(s) * 4)
	rest := out
	for _, r := range s {
		binary.LittleEndian.PutUint32(rest, uint32(r))
		rest = rest[4:]
	}
	return out, nil
}

// ticks converts a Go timestamp into the database's own unit.
//
// An integer is taken to already be in that unit, which is what libtaos does with an int64 bound to
// a TIMESTAMP column and why the unit has to come from the metadata rather than the value.
func (e valueEncoder) ticks(v any) (int64, error) {
	if t, ok := v.(time.Time); ok {
		// Nanosecond is always in [0, 1e9), so this stays right for an instant before the epoch,
		// which UnixMilli and friends would also do but only for a time inside their range.
		sec := t.Unix()
		ns := int64(t.Nanosecond())
		switch e.prec {
		case types.Micro:
			return sec*1_000_000 + ns/1_000, nil
		case types.Nano:
			return sec*1_000_000_000 + ns, nil
		default:
			return sec*1_000 + ns/1_000_000, nil
		}
	}
	if i, ok := signedInt(v); ok {
		return i, nil
	}
	if u, ok := unsignedInt(v); ok && u <= math.MaxInt64 {
		return int64(u), nil
	}
	return 0, fmt.Errorf("%w: a TIMESTAMP column takes a time.Time or ticks in the database's unit, not a %T",
		ErrValue, v)
}

func (e valueEncoder) float(v any) (float64, error) {
	switch x := v.(type) {
	case float32:
		return float64(x), nil
	case float64:
		return x, nil
	}
	if i, ok := signedInt(v); ok {
		return float64(i), nil
	}
	if u, ok := unsignedInt(v); ok {
		return float64(u), nil
	}
	return 0, fmt.Errorf("%w: a float column takes a Go float or integer, not a %T", ErrValue, v)
}

func signedInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	default:
		return 0, false
	}
}

func unsignedInt(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint:
		return uint64(x), true
	case uint8:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint32:
		return uint64(x), true
	case uint64:
		return x, true
	default:
		return 0, false
	}
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}
