package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/pierrec/lz4/v4"
)

// ErrBadLegacyCompressedFetch marks a malformed 2.x per-column compressed FETCH response.
var ErrBadLegacyCompressedFetch = errors.New("proto: malformed compressed legacy fetch")

// decompressLegacyQueryColumns mirrors tscServer.c:decompressQueryColData.
// The compressed column bodies are followed by one big-endian size per output
// column, then the unchanged table-id section.
func decompressLegacyQueryColumns(rsp LegacyRetrieveRsp, cols []LegacyQueryCol) ([]byte, error) {
	if rsp.Rows < 0 || rsp.CompLen < 0 || rsp.Compressed != 1 {
		return nil, fmt.Errorf("%w: rows=%d compressed=%d compLen=%d", ErrBadLegacyCompressedFetch, rsp.Rows, rsp.Compressed, rsp.CompLen)
	}
	rows := int(rsp.Rows)
	sizesLen := len(cols) * 4
	if len(cols) > math.MaxInt/4 || int64(rsp.CompLen)+int64(sizesLen) > int64(len(rsp.Data)) {
		return nil, fmt.Errorf("%w: column size table truncated", ErrBadLegacyCompressedFetch)
	}
	compLen := int(rsp.CompLen)
	columnsEnd := compLen + sizesLen
	decoded := make([]byte, 0)
	sizeOff := compLen
	dataOff := 0
	for i, col := range cols {
		compSizeU := binary.BigEndian.Uint32(rsp.Data[sizeOff+i*4:])
		if compSizeU > math.MaxInt32 {
			return nil, fmt.Errorf("%w: column %d compressed size %d", ErrBadLegacyCompressedFetch, i, compSizeU)
		}
		compSize := int(compSizeU)
		if compSize > compLen-dataOff {
			return nil, fmt.Errorf("%w: column %d exceeds compressed region", ErrBadLegacyCompressedFetch, i)
		}
		width := col.Bytes
		if interBytes := legacyAggInterBytes(col); interBytes > width {
			width = interBytes
		}
		if width <= 0 || int64(width)*int64(rows) > int64(math.MaxInt-len(decoded)) {
			return nil, fmt.Errorf("%w: column %d output size overflows", ErrBadLegacyCompressedFetch, i)
		}
		want := int(width) * rows
		raw, err := decompressLegacyColumn(rsp.Data[dataOff:dataOff+compSize], uint8(col.Type), rows, want)
		if err != nil {
			return nil, fmt.Errorf("%w: column %d type %d: %v", ErrBadLegacyCompressedFetch, i, col.Type, err)
		}
		decoded = append(decoded, raw...)
		dataOff += compSize
	}
	if dataOff != compLen {
		return nil, fmt.Errorf("%w: column bodies use %d of %d bytes", ErrBadLegacyCompressedFetch, dataOff, compLen)
	}
	return append(decoded, rsp.Data[columnsEnd:]...), nil
}

func decompressLegacyColumn(src []byte, typ uint8, rows, want int) ([]byte, error) {
	if rows == 0 {
		if len(src) != 0 {
			return nil, errors.New("empty result has compressed column bytes")
		}
		return []byte{}, nil
	}
	out := make([]byte, want)
	switch typ {
	case LegacyTypeBool:
		if len(src) != (rows+3)/4 {
			return nil, fmt.Errorf("bool size %d, want %d", len(src), (rows+3)/4)
		}
		for i := 0; i < rows; i++ {
			v := (src[i/4] >> (2 * uint(i%4))) & 3
			if v == 3 {
				return nil, fmt.Errorf("invalid bool value %d at row %d", v, i)
			}
			out[i] = v
		}
	case LegacyTypeTinyInt, LegacyTypeUTinyInt, LegacyTypeSmallInt, LegacyTypeUSmallInt,
		LegacyTypeInt, LegacyTypeUInt, LegacyTypeBigInt, LegacyTypeUBigInt:
		if err := decompressLegacyInteger(src, typ, rows, out); err != nil {
			return nil, err
		}
	case LegacyTypeTime:
		if err := decompressLegacyTimestamp(src, rows, out); err != nil {
			return nil, err
		}
	case LegacyTypeFloat:
		if err := decompressLegacyFloat(src, rows, out, 4); err != nil {
			return nil, err
		}
	case LegacyTypeDouble:
		if err := decompressLegacyFloat(src, rows, out, 8); err != nil {
			return nil, err
		}
	case LegacyTypeBinary, LegacyTypeNChar, LegacyTypeJSON:
		if len(src) == 0 {
			return nil, errors.New("missing string compression indicator")
		}
		switch src[0] {
		case 0:
			if len(src)-1 != want {
				return nil, fmt.Errorf("raw string size %d, want %d", len(src)-1, want)
			}
			copy(out, src[1:])
		case 1:
			n, err := lz4.UncompressBlock(src[1:], out)
			if err != nil || n != want {
				return nil, fmt.Errorf("LZ4 decoded %d/%d bytes: %v", n, want, err)
			}
		default:
			return nil, fmt.Errorf("invalid string compression indicator %d", src[0])
		}
	default:
		return nil, fmt.Errorf("unsupported column type %d", typ)
	}
	return out, nil
}

func decompressLegacyInteger(src []byte, typ uint8, rows int, out []byte) error {
	width := legacyTypeBytes(typ)
	if width == 0 || len(out) != rows*width {
		return fmt.Errorf("invalid integer width %d", width)
	}
	if len(src) == 0 {
		return errors.New("missing integer compression indicator")
	}
	if src[0] == 1 {
		if len(src)-1 != len(out) {
			return fmt.Errorf("raw integer size %d, want %d", len(src)-1, len(out))
		}
		copy(out, src[1:])
		return nil
	}
	if src[0] != 0 {
		return fmt.Errorf("invalid integer compression indicator %d", src[0])
	}
	bitsPerSelector := [...]uint{0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12, 15, 20, 30, 60}
	elemsPerSelector := [...]int{240, 120, 60, 30, 20, 15, 12, 10, 8, 7, 6, 5, 4, 3, 2, 1}
	pos, row := 1, 0
	var prev int64
	for row < rows {
		if len(src)-pos < 8 {
			return errors.New("truncated simple8b word")
		}
		word := binary.LittleEndian.Uint64(src[pos:])
		pos += 8
		selector := int(word & 0xf)
		bits := bitsPerSelector[selector]
		count := min(elemsPerSelector[selector], rows-row)
		for i := 0; i < count; i++ {
			var zigzag uint64
			if selector > 1 {
				zigzag = (word >> (4 + bits*uint(i))) & ((uint64(1) << bits) - 1)
			}
			delta := int64(zigzag>>1) ^ -int64(zigzag&1)
			prev += delta
			p := out[row*width:]
			switch width {
			case 1:
				p[0] = byte(prev)
			case 2:
				binary.LittleEndian.PutUint16(p, uint16(prev))
			case 4:
				binary.LittleEndian.PutUint32(p, uint32(prev))
			case 8:
				binary.LittleEndian.PutUint64(p, uint64(prev))
			}
			row++
		}
	}
	if pos != len(src) {
		return fmt.Errorf("simple8b consumed %d of %d bytes", pos, len(src))
	}
	return nil
}

func decompressLegacyTimestamp(src []byte, rows int, out []byte) error {
	if len(src) == 0 {
		return errors.New("missing timestamp compression indicator")
	}
	if src[0] == 0 {
		if len(src)-1 != len(out) {
			return fmt.Errorf("raw timestamp size %d, want %d", len(src)-1, len(out))
		}
		copy(out, src[1:])
		return nil
	}
	if src[0] != 1 {
		return fmt.Errorf("invalid timestamp compression indicator %d", src[0])
	}
	pos, row := 1, 0
	var prevValue, prevDelta int64
	decodeDelta := func(n int) (int64, error) {
		if n > 8 || n > len(src)-pos {
			return 0, errors.New("truncated timestamp delta")
		}
		var encoded uint64
		for i := 0; i < n; i++ {
			encoded |= uint64(src[pos+i]) << (8 * i)
		}
		pos += n
		return int64(encoded>>1) ^ -int64(encoded&1), nil
	}
	for row < rows {
		if pos >= len(src) {
			return errors.New("truncated timestamp flags")
		}
		flags := src[pos]
		pos++
		n := int(flags & 0xf)
		dd, err := decodeDelta(n)
		if err != nil {
			return err
		}
		if row == 0 {
			prevValue = dd
		} else {
			prevDelta += dd
			prevValue += prevDelta
		}
		binary.LittleEndian.PutUint64(out[row*8:], uint64(prevValue))
		row++
		if row == rows {
			break
		}
		n = int((flags >> 4) & 0xf)
		dd, err = decodeDelta(n)
		if err != nil {
			return err
		}
		prevDelta += dd
		prevValue += prevDelta
		binary.LittleEndian.PutUint64(out[row*8:], uint64(prevValue))
		row++
	}
	if pos != len(src) {
		return fmt.Errorf("timestamp consumed %d of %d bytes", pos, len(src))
	}
	return nil
}

func decompressLegacyFloat(src []byte, rows int, out []byte, width int) error {
	if len(src) == 0 {
		return errors.New("missing float compression indicator")
	}
	if src[0] == 1 {
		if len(src)-1 != len(out) {
			return fmt.Errorf("raw float size %d, want %d", len(src)-1, len(out))
		}
		copy(out, src[1:])
		return nil
	}
	if src[0] != 0 {
		return fmt.Errorf("invalid float compression indicator %d", src[0])
	}
	pos := 1
	var prev uint64
	var flags byte
	for row := 0; row < rows; row++ {
		if row%2 == 0 {
			if pos >= len(src) {
				return errors.New("truncated float flags")
			}
			flags = src[pos]
			pos++
		}
		flag := flags & 0xf
		flags >>= 4
		n := int(flag&7) + 1
		if n > width || n > len(src)-pos {
			return errors.New("truncated float delta")
		}
		var diff uint64
		for i := 0; i < n; i++ {
			diff |= uint64(src[pos+i]) << (8 * i)
		}
		pos += n
		shift := (width*8 - n*8) * int(flag>>3)
		diff <<= uint(shift)
		prev ^= diff
		if width == 4 {
			binary.LittleEndian.PutUint32(out[row*width:], uint32(prev))
		} else {
			binary.LittleEndian.PutUint64(out[row*width:], prev)
		}
	}
	// The 2.6 C compressor emits a dummy second delta for odd row counts so
	// the final pair has the same packed representation as a full pair. The C
	// decompressor ignores it; consume the same padding here.
	if rows%2 != 0 {
		flag := flags & 0xf
		n := int(flag&7) + 1
		if n > width || n > len(src)-pos {
			return errors.New("truncated odd-row float padding")
		}
		for _, b := range src[pos : pos+n] {
			if b != 0 {
				return errors.New("non-zero odd-row float padding")
			}
		}
		pos += n
	}
	if pos != len(src) {
		return fmt.Errorf("float consumed %d of %d bytes", pos, len(src))
	}
	return nil
}
