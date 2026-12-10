package nodesmsg

import "github.com/maczh/td-go/v2/types"

// DeletePlan wraps a primary-timestamp scan in the count/first/last
// aggregate and delete sink used by the vnode, which computes the affected
// rows and the actual first and last timestamps before applying the delete.
func DeletePlan(scan []byte, timestamp ColumnNode, start, end int64) (root, sink []byte, err error) {
	const (
		aggregateNode int16 = 1110
		deleterNode   int16 = 1136
		blockID             = 1
	)
	functions := [...]struct {
		name, alias string
		id, kind    int32
		result      types.Type
	}{
		{"count", "count_ts", 0, 3, types.BigInt},
		{"first", "first_ts", 33, 504, types.Timestamp},
		{"last", "last_ts", 36, 506, types.Timestamp},
	}
	legacy := timestamp.Legacy
	column, err := timestamp.Encode()
	if err != nil {
		return nil, nil, err
	}
	slots := make([]SlotDesc, len(functions))
	targets := make([][]byte, len(functions))
	resultColumns := make([][]byte, len(functions))
	for i, fn := range functions {
		dt := DataType{Type: int8(fn.result), Bytes: 8}
		if fn.result == types.Timestamp {
			dt.Precision = timestamp.DataType.Precision
		}
		slots[i] = SlotDesc{SlotID: int16(i), DataType: dt, Output: true}
		expr, err := deleteFunction(fn.name, fn.alias, fn.id, fn.kind, dt, column, legacy)
		if err != nil {
			return nil, nil, err
		}
		targets[i], err = (TargetNode{DataBlockID: blockID, SlotID: int16(i), Expr: expr, Legacy: legacy}).Encode()
		if err != nil {
			return nil, nil, err
		}
		resultColumns[i], err = (ColumnNode{DataType: dt, DataBlockID: blockID, SlotID: int16(i),
			Column: fn.alias, Legacy: legacy, OldColumn: legacy}).Encode()
		if err != nil {
			return nil, nil, err
		}
	}
	desc, err := (DataBlockDesc{DataBlockID: blockID, Legacy: legacy, TotalRowSize: 24, OutputRowSize: 24,
		Precision: timestamp.DataType.Precision, Slots: slots}).Encode()
	if err != nil {
		return nil, nil, err
	}
	agg := NewEncoder()
	err = agg.Node(aggregateNode, func(node *Encoder) error {
		base := PhysiNode{OutputDesc: desc, Children: [][]byte{scan}, InputTSOrder: 2}
		if err := node.Object(1, base.encode); err != nil {
			return err
		}
		if err := node.Object(4, func(list *Encoder) error {
			for _, target := range targets {
				list.Value(target)
			}
			return nil
		}); err != nil {
			return err
		}
		_ = node.Bool(5, true)  // mergeDataBlock
		_ = node.Bool(6, false) // groupKeyOptimized
		_ = node.Bool(7, true)  // hasCountLikeFunc
		if !legacy {
			_ = node.Bool(8, false)
			_ = node.I32(9, 0)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	del := NewEncoder()
	err = del.Node(deleterNode, func(node *Encoder) error {
		if err := node.Object(1, func(base *Encoder) error { return base.Field(1, desc) }); err != nil {
			return err
		}
		_ = node.U64(2, timestamp.TableID)
		_ = node.I8(3, timestamp.TableType)
		if err := node.CStr(4, timestamp.Table); err != nil {
			return err
		}
		if err := node.CStr(5, timestamp.Column); err != nil {
			return err
		}
		_ = node.Object(6, func(window *Encoder) error {
			_ = window.I64(1, start)
			return window.I64(2, end)
		})
		for i, result := range resultColumns {
			if err := node.Field(int16(7+i), result); err != nil {
				return err
			}
		}
		if !legacy {
			_ = node.I8(10, 0)   // whole-window deletion
			_ = node.I32(11, -1) // no matching-point column
		}
		return nil
	})
	return agg.Bytes(), del.Bytes(), err
}

func deleteFunction(name, alias string, id, kind int32, result DataType, column []byte, legacy bool) ([]byte, error) {
	e := NewEncoder()
	err := e.Node(5, func(fn *Encoder) error { // SFunctionNode
		if err := fn.Object(1, func(expr *Encoder) error {
			_ = expr.Object(1, func(dt *Encoder) error {
				_ = dt.I8(1, result.Type)
				_ = dt.U8(2, result.Precision)
				_ = dt.U8(3, result.Scale)
				return dt.I32(4, result.Bytes)
			})
			if !legacy {
				_ = expr.Bool(4, false)
			}
			_ = expr.I32(2, 0)
			_ = expr.I32(3, 0)
			if !legacy {
				_ = expr.CStr(5, alias)
				_ = expr.CStr(6, "")
			}
			return nil
		}); err != nil {
			return err
		}
		_ = fn.CStr(2, name)
		_ = fn.I32(3, id)
		_ = fn.I32(4, kind)
		if err := fn.Field(5, column); err != nil {
			return err
		}
		_ = fn.I32(6, 0)
		_ = fn.Bool(7, false)
		_ = fn.I32(8, 0)
		_ = fn.Bool(9, false)
		_ = fn.I32(10, 0)
		_ = fn.I32(11, 0)
		_ = fn.Field(12, make([]byte, 7))
		if !legacy {
			_ = fn.Bool(13, false)
			_ = fn.CStr(16, "UTF-8")
		}
		return nil
	})
	return e.Bytes(), err
}
