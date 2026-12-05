package nodesmsg

// NodeColumn is QUERY_NODE_COLUMN, the first ENodeType in common/tmsg.h.
const (
	NodeColumn              int16 = 1
	NodeTarget              int16 = 18
	TargetCodeInlineAttrs   int16 = 1
	TargetCodeExpr          int16 = 2
	ColumnCodeInlineAttrs   int16 = 1
	ColumnCodeAliasName     int16 = 2
	ColumnCodeUserAlias     int16 = 3
	ColumnCodeHasNull       int16 = 4
	ColumnCodeRefSourceName int16 = 5
	ColumnCodeRefSchemaName int16 = 6
	ColumnCodeFlags         int16 = 7
)

// TargetNode couples an expression to the output slot it populates.
type TargetNode struct {
	DataBlockID int64
	SlotID      int16
	Expr        []byte
	Legacy      bool
	OldColumn   bool
}

func (t TargetNode) Encode() ([]byte, error) {
	if len(t.Expr) == 0 {
		return nil, ErrTLV
	}
	e := NewEncoder()
	err := e.Node(NodeTarget, func(node *Encoder) error {
		if err := node.Object(TargetCodeInlineAttrs, func(inline *Encoder) error {
			if t.Legacy {
				inline.ValueI16(int16(t.DataBlockID))
			} else {
				inline.ValueI64(t.DataBlockID)
			}
			inline.ValueI16(t.SlotID)
			return nil
		}); err != nil {
			return err
		}
		if err := node.Field(TargetCodeExpr, t.Expr); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}

// ColumnNode maps the scan/expression fields serialized by columnNodeInlineToMsg.
type ColumnNode struct {
	DataType      DataType
	RelatedTo     int32
	BindExprID    int32
	TableID       uint64
	TableType     int8
	ColumnID      int16
	ColumnType    int32
	Database      string
	Table         string
	TableAlias    string
	Column        string
	DataBlockID   int64
	SlotID        int16
	TableHasPK    bool
	IsPK          bool
	NumPKs        int16
	IsPrimaryTS   bool
	HasDep        bool
	HasRef        bool
	RefDatabase   string
	RefTable      string
	RefColumn     string
	Alias         string
	UserAlias     string
	HasNull       bool
	RefSourceName string
	RefSchemaName string
	Flags         uint8
	Legacy        bool
	OldColumn     bool
}

func (c ColumnNode) Encode() ([]byte, error) {
	e := NewEncoder()
	err := e.Node(NodeColumn, func(node *Encoder) error {
		if err := node.Object(ColumnCodeInlineAttrs, func(inline *Encoder) error {
			encodeDataType(inline, c.DataType)
			inline.ValueI32(c.RelatedTo)
			inline.ValueI32(c.BindExprID)
			inline.ValueU64(c.TableID)
			inline.ValueI8(c.TableType)
			inline.ValueI16(c.ColumnID)
			inline.ValueI32(c.ColumnType)
			for _, value := range []string{c.Database, c.Table, c.TableAlias, c.Column} {
				if err := inline.ValueCStr(value); err != nil {
					return err
				}
			}
			if c.Legacy {
				inline.ValueI16(int16(c.DataBlockID))
			} else {
				inline.ValueI64(c.DataBlockID)
			}
			inline.ValueI16(c.SlotID)
			inline.ValueI8(boolI8(c.TableHasPK))
			inline.ValueI8(boolI8(c.IsPK))
			inline.ValueI16(c.NumPKs)
			inline.ValueI8(boolI8(c.IsPrimaryTS))
			inline.ValueI8(boolI8(c.HasDep))
			inline.ValueI8(boolI8(c.HasRef))
			for _, value := range []string{c.RefDatabase, c.RefTable, c.RefColumn} {
				if err := inline.ValueCStr(value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if c.OldColumn {
			return nil
		}
		if err := node.CStr(ColumnCodeAliasName, c.Alias); err != nil {
			return err
		}
		if err := node.CStr(ColumnCodeUserAlias, c.UserAlias); err != nil {
			return err
		}
		if err := node.Bool(ColumnCodeHasNull, c.HasNull); err != nil {
			return err
		}
		if err := node.CStr(ColumnCodeRefSourceName, c.RefSourceName); err != nil {
			return err
		}
		if err := node.CStr(ColumnCodeRefSchemaName, c.RefSchemaName); err != nil {
			return err
		}
		return node.U8(ColumnCodeFlags, c.Flags)
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}
