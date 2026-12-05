package nodesmsg

import (
	"fmt"
	"math"
)

// Physical node numbers and subplan types are the append-only values from common/tmsg.h and
// libs/nodes/plannodes.h. Keep them here beside their serializer until generation is added.
const (
	NodePhysicalSubplan                int16 = 1137
	NodePhysicalDispatch               int16 = 1133
	SubplanCodeInlineAttrs             int16 = 1
	SubplanCodeRootNode                int16 = 2
	SubplanCodeDataSink                int16 = 3
	SubplanCodeInheritedMultiGroupJoin int16 = 6
	SubplanCodeDelayFreeTask           int16 = 7
	SubplanCodeRequiresAncestorContext int16 = 8
	SubplanCodeExecNodeTableNum        int16 = 9
	SubplanCodeLocalBlockExchange      int16 = 11
	SubplanCodeExecOnChildNode         int16 = 12
	SubplanCodeCharset                 int16 = 15
	SubplanTypeScan                    int32 = 3
)

type Endpoint struct {
	FQDN string
	Port uint16
}

// Subplan is the common physical-subplan wrapper serialized by subplanToMsg.
// RootNode must already be one complete nodes Node TLV (type header plus payload).
type Subplan struct {
	QueryID                 uint64
	GroupID                 int32
	SubplanID               int32
	SubplanType             int32
	MsgType                 int32
	Level                   int32
	Database                string
	User                    string
	NodeID                  int32
	Endpoints               []Endpoint
	InUse                   int8
	ShowRewrite             bool
	RowsThreshold           int32
	DynamicRowThreshold     bool
	IsView                  bool
	IsAudit                 bool
	ProcessOneBlock         bool
	DynamicTableName        bool
	UserAppID               int16
	RootNode                []byte
	DataSink                []byte
	InheritedMultiGroupJoin bool
	DelayFreeTask           bool
	RequiresAncestorContext bool
	ExecNodeTableNum        int32
	LocalBlockExchange      bool
	ExecOnChildNode         bool
	Charset                 string
	Legacy                  bool
}

// Encode writes a QUERY_NODE_PHYSICAL_SUBPLAN using the C subplanInlineToMsg and
// encodeSubplanBody field order. It deliberately leaves child subqueries and data sinks to later
// plan stages; the root must still be a server-valid physical node.
func (p Subplan) Encode() ([]byte, error) {
	if p.QueryID == 0 || len(p.RootNode) == 0 || len(p.Endpoints) > 8 || len(p.Database) > math.MaxInt16 ||
		len(p.User) > math.MaxInt16 || len(p.Charset) > math.MaxInt32 {
		return nil, fmt.Errorf("%w: invalid subplan identity, root, endpoint count, or string length", ErrTLV)
	}
	for _, ep := range p.Endpoints {
		if len(ep.FQDN) > math.MaxInt16 {
			return nil, fmt.Errorf("%w: endpoint name is too long", ErrTLV)
		}
	}
	if p.SubplanType == 0 {
		p.SubplanType = SubplanTypeScan
	}
	e := NewEncoder()
	err := e.Node(NodePhysicalSubplan, func(node *Encoder) error {
		if err := node.Object(SubplanCodeInlineAttrs, func(inline *Encoder) error {
			inline.ValueU64(p.QueryID)
			inline.ValueI32(p.GroupID)
			inline.ValueI32(p.SubplanID)
			inline.ValueI32(p.SubplanType)
			inline.ValueI32(p.MsgType)
			inline.ValueI32(p.Level)
			if err := inline.ValueCStr(p.Database); err != nil {
				return err
			}
			if err := inline.ValueCStr(p.User); err != nil {
				return err
			}
			inline.ValueI32(p.NodeID)
			inline.ValueI8(p.InUse)
			if err := inline.ValueArray(len(p.Endpoints), func(values *Encoder, i int) error {
				if err := values.ValueCStr(p.Endpoints[i].FQDN); err != nil {
					return err
				}
				values.ValueI16(int16(p.Endpoints[i].Port))
				return nil
			}); err != nil {
				return err
			}
			inline.ValueI8(boolI8(p.ShowRewrite))
			rowsThreshold := p.RowsThreshold
			if rowsThreshold == 0 {
				rowsThreshold = 4096
			}
			inline.ValueI32(rowsThreshold)
			inline.ValueI8(boolI8(p.DynamicRowThreshold))
			inline.ValueI8(boolI8(p.IsView))
			inline.ValueI8(boolI8(p.IsAudit))
			inline.ValueI8(boolI8(p.ProcessOneBlock))
			if p.Legacy {
				return nil
			}
			inline.ValueI8(boolI8(p.DynamicTableName))
			inline.ValueI16(p.UserAppID)
			return nil
		}); err != nil {
			return err
		}
		if err := node.Field(SubplanCodeRootNode, p.RootNode); err != nil {
			return err
		}
		if len(p.DataSink) != 0 {
			if err := node.Field(SubplanCodeDataSink, p.DataSink); err != nil {
				return err
			}
		}
		if p.Legacy {
			return nil
		}
		if err := node.Bool(SubplanCodeInheritedMultiGroupJoin, p.InheritedMultiGroupJoin); err != nil {
			return err
		}
		if err := node.Bool(SubplanCodeDelayFreeTask, p.DelayFreeTask); err != nil {
			return err
		}
		if err := node.Bool(SubplanCodeRequiresAncestorContext, p.RequiresAncestorContext); err != nil {
			return err
		}
		if err := node.I32(SubplanCodeExecNodeTableNum, p.ExecNodeTableNum); err != nil {
			return err
		}
		if err := node.Bool(SubplanCodeLocalBlockExchange, p.LocalBlockExchange); err != nil {
			return err
		}
		if err := node.Bool(SubplanCodeExecOnChildNode, p.ExecOnChildNode); err != nil {
			return err
		}
		return node.CStr(SubplanCodeCharset, p.Charset)
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}

func boolI8(v bool) int8 {
	if v {
		return 1
	}
	return 0
}

// DispatchSink encodes the ordinary query result sink. Its input descriptor must
// be the same node used as the physical scan's output descriptor.
func DispatchSink(inputDesc []byte) ([]byte, error) {
	return dispatchSink(inputDesc, false)
}

func DispatchSinkLegacy(inputDesc []byte) ([]byte, error) {
	return dispatchSink(inputDesc, true)
}

func dispatchSink(inputDesc []byte, legacy bool) ([]byte, error) {
	if len(inputDesc) == 0 {
		return nil, ErrTLV
	}
	e := NewEncoder()
	err := e.Node(NodePhysicalDispatch, func(dispatch *Encoder) error {
		if err := dispatch.Object(1, func(sink *Encoder) error {
			return sink.Field(1, inputDesc)
		}); err != nil {
			return err
		}
		if legacy {
			return nil
		}
		if err := dispatch.Bool(2, false); err != nil {
			return err
		}
		return dispatch.Bool(3, false)
	})
	if err != nil {
		return nil, err
	}
	return e.Bytes(), nil
}
