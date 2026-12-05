package nodesmsg

const (
	NodePhysicalTableScan         int16 = 1101
	NodePhysicalProject           int16 = 1108
	NodePhysicalTableScanLegacy   int16 = 1101
	NodePhysicalProjectLegacy     int16 = 1108
	ProjectCodeBaseNode           int16 = 1
	ProjectCodeProjections        int16 = 2
	ProjectCodeMergeDataBlock     int16 = 3
	ProjectCodeIgnoreGroupID      int16 = 4
	ProjectCodeInputIgnoreGroup   int16 = 5
	PhysiNodeCodeOutputDesc       int16 = 1
	PhysiNodeCodeInputTSOrder     int16 = 6
	PhysiNodeCodeOutputTSOrder    int16 = 7
	PhysiNodeCodeDynamicOp        int16 = 8
	PhysiNodeCodeForceNonBlocking int16 = 9
	PhysiNodeCodeRequireDataOrder int16 = 10
	PhysiNodeCodeResultDataOrder  int16 = 11
	ScanCodeBaseNode              int16 = 1
	ScanCodeColumns               int16 = 2
	ScanCodePseudoColumns         int16 = 3
	ScanCodeUID                   int16 = 4
	ScanCodeSUID                  int16 = 5
	ScanCodeTableType             int16 = 6
	ScanCodeTableName             int16 = 7
	ScanCodeGroupOrder            int16 = 8
	ScanCodeVirtualStable         int16 = 9
	ScanCodeOutputPrecision       int16 = 10
	TableScanCodeScan             int16 = 1
	TableScanCodeInlineAttrs      int16 = 2
	TableScanCodeInterpMode       int16 = 12
	TableScanCodeTwoPassRescan    int16 = 13
	TableScanCodeLastScanType     int16 = 17
	ColumnTypeColumn              int32 = 1
	ScanTypeTable                 int32 = 2
	DataOrderNone                 int32 = 1
)

type PhysiNode struct {
	OutputDesc       []byte
	Children         [][]byte
	InputTSOrder     int32
	OutputTSOrder    int32
	RequireDataOrder int32
	ResultDataOrder  int32
	Dynamic          bool
	ForceNonBlocking bool
}

func (p PhysiNode) encode(e *Encoder) error {
	if len(p.OutputDesc) == 0 {
		return ErrTLV
	}
	if err := e.Field(PhysiNodeCodeOutputDesc, p.OutputDesc); err != nil {
		return err
	}
	if len(p.Children) > 0 {
		if err := e.Object(3, func(children *Encoder) error {
			for _, child := range p.Children {
				children.Value(child)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if err := e.I32(PhysiNodeCodeInputTSOrder, p.InputTSOrder); err != nil {
		return err
	}
	if err := e.I32(PhysiNodeCodeOutputTSOrder, p.OutputTSOrder); err != nil {
		return err
	}
	if err := e.I32(PhysiNodeCodeRequireDataOrder, p.RequireDataOrder); err != nil {
		return err
	}
	if err := e.I32(PhysiNodeCodeResultDataOrder, p.ResultDataOrder); err != nil {
		return err
	}
	if err := e.Bool(PhysiNodeCodeDynamicOp, p.Dynamic); err != nil {
		return err
	}
	return e.Bool(PhysiNodeCodeForceNonBlocking, p.ForceNonBlocking)
}

type ScanNode struct {
	Physi           PhysiNode
	Columns         [][]byte
	PseudoColumns   [][]byte
	Legacy          bool
	UID             uint64
	SUID            uint64
	TableType       int8
	Name            Name
	GroupOrder      bool
	VirtualStable   bool
	OutputPrecision uint8
}

func (s ScanNode) encode(e *Encoder) error {
	node := e
	if err := node.Object(ScanCodeBaseNode, s.Physi.encode); err != nil {
		return err
	}
	if len(s.Columns) > 0 {
		if err := node.Object(ScanCodeColumns, func(cols *Encoder) error {
			for _, column := range s.Columns {
				cols.Value(column)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if !s.Legacy && s.PseudoColumns != nil {
		if err := node.Object(ScanCodePseudoColumns, func(cols *Encoder) error {
			for _, column := range s.PseudoColumns {
				cols.Value(column)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if err := node.U64(ScanCodeUID, s.UID); err != nil {
		return err
	}
	if err := node.U64(ScanCodeSUID, s.SUID); err != nil {
		return err
	}
	if err := node.I8(ScanCodeTableType, s.TableType); err != nil {
		return err
	}
	name, err := s.Name.Encode()
	if err != nil {
		return err
	}
	if err := node.Field(ScanCodeTableName, name); err != nil {
		return err
	}
	if err := node.Bool(ScanCodeGroupOrder, s.GroupOrder); err != nil {
		return err
	}
	if err := node.Bool(ScanCodeVirtualStable, s.VirtualStable); err != nil {
		return err
	}
	if s.Legacy {
		return nil
	}
	return node.U8(ScanCodeOutputPrecision, s.OutputPrecision)
}

type TableScanAttrs struct {
	ScanSeq                [2]uint8
	StartKey               int64
	EndKey                 int64
	Ratio                  float64
	DataRequired           int32
	GroupSort              bool
	Interval               int64
	Offset                 int64
	Sliding                int64
	IntervalUnit           int8
	SlidingUnit            int8
	TriggerType            int8
	Watermark              int64
	IgnoreExpired          int8
	AssignBlockUID         bool
	IgnoreCheckUpdate      int8
	FilesetDelimited       bool
	NeedCountEmptyTable    bool
	ParallelTablesSort     bool
	SmallDataTimestampSort bool
	FirstDayOfWeek         int8
	InterpFillMode         int8
	FastInterval           bool
	ExtendedInterval       bool
}

type TableScan struct {
	Scan                ScanNode
	Attrs               TableScanAttrs
	InterpMode          int8
	TwoPassRescanSource bool
	LastScanType        int32
}

// Project encodes the root projection above a scan. Scan is a complete child
// physical node; each projection target points into its input block.
type Project struct {
	Physi       PhysiNode
	Scan        []byte
	Projections [][]byte
	Legacy      bool
}

func (p Project) Encode() ([]byte, error) {
	if len(p.Physi.OutputDesc) == 0 || len(p.Scan) == 0 || len(p.Projections) == 0 {
		return nil, ErrTLV
	}
	e := NewEncoder()
	err := e.Node(NodePhysicalProject, func(node *Encoder) error {
		base := p.Physi
		base.Children = [][]byte{p.Scan}
		if err := node.Object(ProjectCodeBaseNode, base.encode); err != nil {
			return err
		}
		if err := node.Object(ProjectCodeProjections, func(list *Encoder) error {
			for _, projection := range p.Projections {
				list.Value(projection)
			}
			return nil
		}); err != nil {
			return err
		}
		if p.Legacy {
			if err := node.Bool(ProjectCodeMergeDataBlock, true); err != nil {
				return err
			}
			if err := node.Bool(ProjectCodeIgnoreGroupID, true); err != nil {
				return err
			}
			return node.Bool(ProjectCodeInputIgnoreGroup, false)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}

func (s TableScan) Encode() ([]byte, error) {
	e := NewEncoder()
	err := e.Node(NodePhysicalTableScan, func(node *Encoder) error {
		if err := node.Object(TableScanCodeScan, s.Scan.encode); err != nil {
			return err
		}
		if err := node.Object(TableScanCodeInlineAttrs, func(inline *Encoder) error {
			a := s.Attrs
			inline.ValueU8(a.ScanSeq[0])
			inline.ValueU8(a.ScanSeq[1])
			inline.ValueI64(a.StartKey)
			inline.ValueI64(a.EndKey)
			inline.ValueDouble(a.Ratio)
			inline.ValueI32(a.DataRequired)
			inline.ValueI8(boolI8(a.GroupSort))
			inline.ValueI64(a.Interval)
			inline.ValueI64(a.Offset)
			inline.ValueI64(a.Sliding)
			inline.ValueI8(a.IntervalUnit)
			inline.ValueI8(a.SlidingUnit)
			inline.ValueI8(a.TriggerType)
			inline.ValueI64(a.Watermark)
			inline.ValueI8(a.IgnoreExpired)
			inline.ValueI8(boolI8(a.AssignBlockUID))
			inline.ValueI8(a.IgnoreCheckUpdate)
			inline.ValueI8(boolI8(a.FilesetDelimited))
			inline.ValueI8(boolI8(a.NeedCountEmptyTable))
			inline.ValueI8(boolI8(a.ParallelTablesSort))
			inline.ValueI8(boolI8(a.SmallDataTimestampSort))
			inline.ValueI8(a.FirstDayOfWeek)
			inline.ValueI8(a.InterpFillMode)
			inline.ValueI8(boolI8(a.FastInterval))
			inline.ValueI8(boolI8(a.ExtendedInterval))
			return nil
		}); err != nil {
			return err
		}
		if err := node.I8(TableScanCodeInterpMode, s.InterpMode); err != nil {
			return err
		}
		if err := node.Bool(TableScanCodeTwoPassRescan, s.TwoPassRescanSource); err != nil {
			return err
		}
		return node.I32(TableScanCodeLastScanType, s.LastScanType)
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}
