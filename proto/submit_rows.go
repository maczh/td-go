package proto

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"

	"github.com/maczh/td-go/v2/types"
)

const (
	rowHeaderSize = 16
	submitKeyFlag = 4
)

// SetRowFormat converts the table's bound columns into SRow records using its
// complete schema. Columns omitted from the binding become NONE.
func (t *TableData) SetRowFormat(schema []Schema) error {
	if len(t.Columns) == 0 || len(schema) == 0 || t.SVer < 0 || t.SVer > math.MaxUint16 ||
		schema[0].CID != 1 || schema[0].Type != types.Timestamp {
		return ErrBadColumn
	}
	n := len(t.Columns[0].Cells)
	bound := make(map[int16]Column, len(t.Columns))
	for _, col := range t.Columns {
		if err := col.check(); err != nil {
			return err
		}
		if _, exists := bound[col.CID]; exists || len(col.Cells) != n {
			return ErrBadColumn
		}
		bound[col.CID] = col
	}
	ts, ok := bound[1]
	if !ok || ts.Type != types.Timestamp {
		return ErrBadColumn
	}
	cells := make([]Cell, len(schema)-1)
	columns := make([][]Cell, len(cells))
	fixedSize := 0
	keys := 0
	for i, s := range schema[1:] {
		if !s.Type.Valid() || s.Type == types.Blob || s.Type == types.MediumBlob || s.CID <= schema[i].CID {
			return fmt.Errorf("%w: SRow column %d", ErrBadColumn, s.CID)
		}
		if col, ok := bound[s.CID]; ok {
			if s.Type != col.Type {
				return ErrBadColumn
			}
			columns[i] = col.Cells
			delete(bound, s.CID)
		}
		if s.Flags&submitKeyFlag != 0 {
			keys++
		}
		fixedSize += rowSlotSize(s.Type)
	}
	if len(bound) != 1 || keys > 2 {
		return ErrBadColumn
	}

	var rows []byte
	for r, stamp := range ts.Cells {
		if stamp.Kind != CellValue {
			return fmt.Errorf("%w: SRow timestamp at row %d", ErrBadCell, r)
		}
		for i, col := range columns {
			cells[i] = Cell{Kind: CellNone}
			if col != nil {
				cells[i] = col[r]
			}
			if schema[i+1].Flags&submitKeyFlag != 0 && cells[i].Kind != CellValue {
				return fmt.Errorf("%w: SRow key %d at row %d", ErrBadCell, schema[i+1].CID, r)
			}
		}
		rows = appendSubmitRow(rows, uint16(t.SVer), stamp.Val, schema[1:], cells, fixedSize)
	}
	t.rows, t.rowCount, t.rowFormat = rows, n, true
	t.Columns = nil
	return nil
}

func rowSlotSize(typ types.Type) int {
	if typ.IsVarLen() {
		return 4
	}
	return typ.Size()
}

type rowKeyIndex struct {
	typ                types.Type
	tupleOffset, kvOff int
}

// appendSubmitRow mirrors tRowBuild's size comparison, including the tie in
// favor of the tuple. Offsets in the primary-key directory exclude that directory.
func appendSubmitRow(dst []byte, version uint16, ts []byte, schema []Schema, cells []Cell, fixedSize int) []byte {
	var flag byte
	var keys [2]rowKeyIndex
	var keyCount, varSize, fixedOff, payload, entries, lastOffset int
	for i, s := range schema {
		cell := cells[i]
		width := rowSlotSize(s.Type)
		switch cell.Kind {
		case CellNone:
			flag |= hasNone
		case CellNull:
			flag |= hasNull
			lastOffset = payload
			payload += int16VarSize(s.CID)
			entries++
		case CellValue:
			flag |= hasValue
			lastOffset = payload
			offset := fixedOff
			size := width
			if s.Type.IsVarLen() {
				offset = fixedSize + varSize
				size = uintVarSize(len(cell.Val)) + len(cell.Val)
				varSize += size
			}
			if s.Flags&submitKeyFlag != 0 {
				keys[keyCount] = rowKeyIndex{s.Type, offset, payload}
				keyCount++
			}
			payload += int16VarSize(s.CID) + size
			entries++
		}
		fixedOff += width
	}
	if flag&hasValue == 0 {
		fixedSize = 0
	}
	bitmapSize := 0
	switch bits.OnesCount8(flag) {
	case 2:
		bitmapSize = (len(cells) + 7) / 8
	case 3:
		bitmapSize = (len(cells) + 3) / 4
	}
	indexWidth, kvFlag := 1, byte(0x10)
	switch {
	case lastOffset > math.MaxUint16:
		indexWidth, kvFlag = 4, 0x40
	case lastOffset > math.MaxUint8:
		indexWidth, kvFlag = 2, 0x20
	}
	indexSize := 2 + indexWidth*entries
	tupleSize := rowHeaderSize + bitmapSize + fixedSize + varSize
	kvSize := rowHeaderSize + indexSize + payload
	for _, key := range keys[:keyCount] {
		tupleSize += 1 + uintVarSize(key.tupleOffset+bitmapSize)
		kvSize += 1 + uintVarSize(key.kvOff+indexSize)
	}
	kv := kvSize < tupleSize
	size := tupleSize
	if kv {
		flag |= kvFlag
		size = kvSize
	}
	start := len(dst)
	dst = append(dst, flag, byte(keyCount))
	dst = binary.LittleEndian.AppendUint16(dst, version)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(size))
	dst = append(dst, ts...)
	for _, key := range keys[:keyCount] {
		offset := key.tupleOffset + bitmapSize
		if kv {
			offset = key.kvOff + indexSize
		}
		dst = binary.AppendUvarint(append(dst, byte(key.typ)), uint64(offset))
	}
	if kv {
		return appendSubmitKV(dst, schema, cells, entries, indexWidth)
	}
	body := len(dst)
	dst = append(dst, make([]byte, size-(body-start))...)
	bitmap := dst[body : body+bitmapSize]
	fixed := dst[body+bitmapSize : body+bitmapSize+fixedSize]
	variable := fixed[len(fixed):]
	for i, cell := range cells {
		switch flag {
		case hasNone | hasNull, hasNone | hasValue, hasNull | hasValue:
			if cell.Kind == CellValue || flag == hasNone|hasNull && cell.Kind == CellNull {
				bitmap[i/8] |= 1 << (i % 8)
			}
		case hasNone | hasNull | hasValue:
			value := [...]byte{CellValue: 2, CellNull: 1, CellNone: 0}
			bitmap[i/4] |= value[cell.Kind] << (2 * (i % 4))
		}
		if fixedSize == 0 {
			continue
		}
		typ := schema[i].Type
		if cell.Kind == CellValue {
			if typ.IsVarLen() {
				binary.LittleEndian.PutUint32(fixed, uint32(len(variable)))
				variable = binary.AppendUvarint(variable, uint64(len(cell.Val)))
				variable = append(variable, cell.Val...)
			} else {
				copy(fixed, cell.Val)
			}
		}
		fixed = fixed[rowSlotSize(typ):]
	}
	return dst
}

func appendSubmitKV(dst []byte, schema []Schema, cells []Cell, entries, width int) []byte {
	dst = binary.LittleEndian.AppendUint16(dst, uint16(entries))
	index := len(dst)
	dst = append(dst, make([]byte, entries*width)...)
	base := len(dst)
	for i, cell := range cells {
		if cell.Kind == CellNone {
			continue
		}
		offset := uint32(len(dst) - base)
		switch width {
		case 1:
			dst[index] = byte(offset)
		case 2:
			binary.LittleEndian.PutUint16(dst[index:], uint16(offset))
		case 4:
			binary.LittleEndian.PutUint32(dst[index:], offset)
		}
		index += width
		cid := int64(schema[i].CID)
		if cell.Kind == CellNull {
			dst = binary.AppendVarint(dst, -cid)
			continue
		}
		dst = binary.AppendVarint(dst, cid)
		if schema[i].Type.IsVarLen() {
			dst = binary.AppendUvarint(dst, uint64(len(cell.Val)))
		}
		dst = append(dst, cell.Val...)
	}
	return dst
}

// Positive and negative nonzero column IDs take the same zigzag width.
func int16VarSize(cid int16) int { return uintVarSize(int(cid) * 2) }

func uintVarSize(v int) int { return max(1, (bits.Len(uint(v))+6)/7) }
