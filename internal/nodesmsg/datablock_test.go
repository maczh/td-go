package nodesmsg

import (
	"encoding/binary"
	"testing"
)

func TestDataBlockDescEncode(t *testing.T) {
	b, err := (DataBlockDesc{
		DataBlockID: 7, TotalRowSize: 12, OutputRowSize: 12, Precision: 0,
		Slots: []SlotDesc{{SlotID: 0, DataType: DataType{Type: 9, Bytes: 8}, Output: true}},
	}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	d := NewDecoder(b)
	tag, body, ok, err := d.Next()
	if err != nil || !ok || tag != NodeDataBlockDesc {
		t.Fatalf("node = %d, %v, %v", tag, ok, err)
	}
	fields := NewDecoder(body)
	tag, attrs, ok, err := fields.Next()
	if err != nil || !ok || tag != DataBlockDescCodeInlineAttrs {
		t.Fatalf("attrs tag = %d, %v, %v", tag, ok, err)
	}
	if len(attrs) != 17 || int64(binary.BigEndian.Uint64(attrs)) != 7 || int32(binary.BigEndian.Uint32(attrs[8:])) != 12 {
		t.Fatalf("data-block attrs = %x", attrs)
	}
	tag, slots, ok, err := fields.Next()
	if err != nil || !ok || tag != DataBlockDescCodeSlots {
		t.Fatalf("slots tag = %d, %v, %v", tag, ok, err)
	}
	sd := NewDecoder(slots)
	tag, slotBody, ok, err := sd.Next()
	if err != nil || !ok || tag != NodeSlotDesc {
		t.Fatalf("slot node = %d, %v, %v", tag, ok, err)
	}
	attrsDecoder := NewDecoder(slotBody)
	tag, slotAttrs, ok, err := attrsDecoder.Next()
	if err != nil || !ok || tag != SlotDescCodeInlineAttrs {
		t.Fatalf("slot attrs = %d, %v, %v", tag, ok, err)
	}
	if len(slotAttrs) != 12 || binary.BigEndian.Uint16(slotAttrs) != 0 || slotAttrs[2] != 9 || slotAttrs[10] != 1 {
		t.Fatalf("slot inline attrs = %x", slotAttrs)
	}
}
