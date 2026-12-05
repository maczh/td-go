package nodesmsg

// Node IDs are the stable prefix of ENodeType in common/tmsg.h.
const (
	NodeDataBlockDesc            int16 = 19
	NodeSlotDesc                 int16 = 20
	DataBlockDescCodeInlineAttrs int16 = 1
	DataBlockDescCodeSlots       int16 = 2
	SlotDescCodeInlineAttrs      int16 = 1
)

// DataType is SDataType's four-field inline representation from nodesMsgFuncs.c.
type DataType struct {
	Type      int8
	Precision uint8
	Scale     uint8
	Bytes     int32
}

type SlotDesc struct {
	SlotID   int16
	DataType DataType
	Reserve  bool
	Output   bool
	Tag      bool
}

func (s SlotDesc) Encode() ([]byte, error) {
	e := NewEncoder()
	err := e.Node(NodeSlotDesc, func(node *Encoder) error {
		return node.Object(SlotDescCodeInlineAttrs, func(inline *Encoder) error {
			inline.ValueI16(s.SlotID)
			encodeDataType(inline, s.DataType)
			inline.ValueI8(boolI8(s.Reserve))
			inline.ValueI8(boolI8(s.Output))
			inline.ValueI8(boolI8(s.Tag))
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}

type DataBlockDesc struct {
	DataBlockID   int64
	TotalRowSize  int32
	OutputRowSize int32
	Precision     uint8
	Slots         []SlotDesc
	Legacy        bool
}

func (d DataBlockDesc) Encode() ([]byte, error) {
	e := NewEncoder()
	err := e.Node(NodeDataBlockDesc, func(node *Encoder) error {
		if err := node.Object(DataBlockDescCodeInlineAttrs, func(inline *Encoder) error {
			if d.Legacy {
				inline.ValueI16(int16(d.DataBlockID))
			} else {
				inline.ValueI64(d.DataBlockID)
			}
			inline.ValueI32(d.TotalRowSize)
			inline.ValueI32(d.OutputRowSize)
			inline.ValueU8(d.Precision)
			return nil
		}); err != nil {
			return err
		}
		return node.Object(DataBlockDescCodeSlots, func(slots *Encoder) error {
			for _, slot := range d.Slots {
				b, err := slot.Encode()
				if err != nil {
					return err
				}
				slots.Value(b)
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}

func encodeDataType(e *Encoder, d DataType) {
	e.ValueI8(d.Type)
	e.ValueU8(d.Precision)
	e.ValueU8(d.Scale)
	e.ValueI32(d.Bytes)
}
