package nodesmsg

import (
	"encoding/binary"
	"testing"
)

func TestTableScanEncodeNodeTree(t *testing.T) {
	desc, err := (DataBlockDesc{
		DataBlockID: 99, TotalRowSize: 12, OutputRowSize: 12,
		Slots: []SlotDesc{{SlotID: 0, DataType: DataType{Type: 9, Bytes: 8}, Output: true},
			{SlotID: 1, DataType: DataType{Type: 4, Bytes: 4}, Output: true}},
	}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	columns := []ColumnNode{
		{DataType: DataType{Type: 9, Bytes: 8}, TableID: 88, TableType: 3, ColumnID: 1,
			ColumnType: ColumnTypeColumn, Database: "db", Table: "t", TableAlias: "t", Column: "ts", DataBlockID: 99, SlotID: 0, IsPrimaryTS: true},
		{DataType: DataType{Type: 4, Bytes: 4}, TableID: 88, TableType: 3, ColumnID: 2,
			ColumnType: ColumnTypeColumn, Database: "db", Table: "t", TableAlias: "t", Column: "v", DataBlockID: 99, SlotID: 1},
	}
	targets := make([][]byte, len(columns))
	for i, col := range columns {
		expr, err := col.Encode()
		if err != nil {
			t.Fatal(err)
		}
		targets[i], err = (TargetNode{DataBlockID: 99, SlotID: int16(i), Expr: expr}).Encode()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, err := (TableScan{
		Scan: ScanNode{
			Physi: PhysiNode{OutputDesc: desc, InputTSOrder: 1, OutputTSOrder: 1,
				RequireDataOrder: DataOrderNone, ResultDataOrder: DataOrderNone},
			Columns: targets, UID: 88, TableType: 3, Name: Name{Type: NameTypeTable, AccountID: 1, Database: "db", Table: "t"}, OutputPrecision: 0,
		},
		Attrs:        TableScanAttrs{ScanSeq: [2]uint8{1, 0}, StartKey: -1 << 63, EndKey: 1<<63 - 1, DataRequired: 1},
		LastScanType: 0,
	}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	d := NewDecoder(root)
	tag, tableScan, ok, err := d.Next()
	if err != nil || !ok || tag != NodePhysicalTableScan {
		t.Fatalf("root = %d, %v, %v", tag, ok, err)
	}
	f := NewDecoder(tableScan)
	tag, scan, ok, err := f.Next()
	if err != nil || !ok || tag != TableScanCodeScan {
		t.Fatalf("scan tag = %d, %v, %v", tag, ok, err)
	}
	scanFields := NewDecoder(scan)
	var uid uint64
	var columnCount int
	var value []byte
	for {
		tag, value, ok, err = scanFields.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		switch tag {
		case ScanCodeUID:
			uid = binary.BigEndian.Uint64(value)
		case ScanCodeColumns:
			cd := NewDecoder(value)
			for {
				_, _, exists, err := cd.Next()
				if err != nil {
					t.Fatal(err)
				}
				if !exists {
					break
				}
				columnCount++
			}
		}
	}
	if uid != 88 || columnCount != 2 {
		t.Fatalf("scan uid=%d column nodes=%d", uid, columnCount)
	}
	var sawAttrs, sawLastType, sawRequireOrder, sawDynamic bool
	f = NewDecoder(tableScan)
	for {
		tag, value, ok, err = f.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if tag == TableScanCodeInlineAttrs && len(value) == 77 {
			sawAttrs = true
		}
		if tag == TableScanCodeScan {
			base := NewDecoder(value)
			for {
				baseTag, baseValue, exists, err := base.Next()
				if err != nil {
					t.Fatal(err)
				}
				if !exists {
					break
				}
				if baseTag != ScanCodeBaseNode {
					continue
				}
				physi := NewDecoder(baseValue)
				for {
					physiTag, physiValue, exists, err := physi.Next()
					if err != nil {
						t.Fatal(err)
					}
					if !exists {
						break
					}
					switch physiTag {
					case PhysiNodeCodeRequireDataOrder:
						sawRequireOrder = len(physiValue) == 4 && int32(binary.BigEndian.Uint32(physiValue)) == DataOrderNone
					case PhysiNodeCodeDynamicOp:
						sawDynamic = len(physiValue) == 1 && physiValue[0] == 0
					}
				}
			}
		}
		if tag == TableScanCodeLastScanType && len(value) == 4 && binary.BigEndian.Uint32(value) == 0 {
			sawLastType = true
		}
	}
	if !sawAttrs || !sawLastType || !sawRequireOrder || !sawDynamic {
		t.Fatalf("attrs=%v lastScanType=%v requireOrder=%v dynamic=%v", sawAttrs, sawLastType, sawRequireOrder, sawDynamic)
	}
}
