package proto

import (
	"encoding/binary"
	"fmt"
)

// Legacy 2.x WHERE pushdown on stored columns: the C client serializes the
// condition expression tree (exprTreeToBinary, texpr.c:878) into the
// colCondLen-sized blob between the tableCols and expression sections of
// SQueryTableMsg, and the vnode re-evaluates it per row. SBufferWriter is
// host-order, i.e. little-endian.

// Node types of tExprNode (texpr.h).
const (
	legacyExprNodeExpr  uint8 = 0x1
	legacyExprNodeCol   uint8 = 0x2
	legacyExprNodeValue uint8 = 0x4
	legacyExprNodeFunc  uint8 = 0x8
)

// TSDB_RELATION_* operator ids written in an EXPR node's optr byte
// (taosdef.h:162-177).
const (
	LegacyRelLess       uint8 = 1
	LegacyRelGreater    uint8 = 2
	LegacyRelEqual      uint8 = 3
	LegacyRelLessEqual  uint8 = 4
	LegacyRelGreaterEq  uint8 = 5
	LegacyRelNotEqual   uint8 = 6
	LegacyRelLike       uint8 = 7
	LegacyRelationAnd   uint8 = 11
	LegacyRelationOr    uint8 = 12
	LegacyRelationNot   uint8 = 13
	LegacyArithmeticAdd       = 30
	LegacyArithmeticSub       = 31
	LegacyArithmeticMul       = 32
	LegacyArithmeticDiv       = 33
)

// LegacyExprCol is a COL leaf: the stored column the vnode fetches to
// evaluate the condition. Bytes/type/name come from the table schema.
type LegacyExprCol struct {
	ColID int16
	Type  uint8
	Bytes uint16
	Name  string
}

// LegacyExprVal is a VALUE leaf. For BINARY/NCHAR, Text is the raw literal
// written with an i32 length and no NUL; every other type carries its value
// in I64 (integers sign-extended, floats/doubles bit-cast).
type LegacyExprVal struct {
	NType uint32
	I64   int64
	Text  string
}

// LegacyExprNode is one node in a WHERE or scalar expression tree. Exactly
// one of Col, Val, or the Left/Right pair is set. Condition nodes use the
// zero resultType/resultBytes trailer; arithmetic nodes may set HasResult.
type LegacyExprNode struct {
	Op          uint8 // EXPR nodes: a relation or arithmetic operator id
	Col         *LegacyExprCol
	Val         *LegacyExprVal
	Left, Right *LegacyExprNode
	ResultType  uint16 // arithmetic EXPR result type; omitted for condition nodes
	ResultBytes uint16
	HasResult   bool
}

// EncodeLegacyExprTree serializes one tExprNode tree in the exact byte order
// of exprTreeToBinaryImpl: nodeType, node-specific fields (children in
// preorder), then the little-endian resultType/resultBytes trailer.
func EncodeLegacyExprTree(n *LegacyExprNode) ([]byte, error) {
	var b []byte
	if err := appendLegacyExprNode(&b, n); err != nil {
		return nil, err
	}
	return b, nil
}

func appendLegacyExprNode(b *[]byte, n *LegacyExprNode) error {
	if n == nil {
		return fmt.Errorf("proto: nil legacy expr node")
	}
	le := binary.LittleEndian
	switch {
	case n.Col != nil:
		*b = append(*b, legacyExprNodeCol)
		*b = le16(*b, uint16(n.Col.ColID))
		*b = le16(*b, n.Col.Bytes)
		*b = append(*b, n.Col.Type)
		*b = le16(*b, uint16(len(n.Col.Name)))
		*b = append(*b, n.Col.Name...)
		*b = append(*b, 0) // tbufWriteString terminates with NUL
		*b = le16(*b, uint16(n.Col.Type))
		*b = le16(*b, n.Col.Bytes)
	case n.Val != nil:
		*b = append(*b, legacyExprNodeValue)
		*b = append(*b, byte(n.Val.NType), byte(n.Val.NType>>8), byte(n.Val.NType>>16), byte(n.Val.NType>>24))
		if n.Val.NType == uint32(LegacyTypeBinary) || n.Val.NType == uint32(LegacyTypeNChar) {
			*b = append(*b, byte(len(n.Val.Text)), byte(len(n.Val.Text)>>8), byte(len(n.Val.Text)>>16), byte(len(n.Val.Text)>>24))
			*b = append(*b, n.Val.Text...)
		} else {
			var v [8]byte
			le.PutUint64(v[:], uint64(n.Val.I64))
			*b = append(*b, v[:]...)
		}
		*b = le16(*b, uint16(n.Val.NType))
		if sz := legacyValueTypeBytes(n.Val.NType, len(n.Val.Text)); sz > 0 {
			*b = le16(*b, uint16(sz))
		} else {
			return fmt.Errorf("proto: legacy expr value type %d", n.Val.NType)
		}
	case n.Left != nil && n.Right != nil:
		*b = append(*b, legacyExprNodeExpr)
		*b = append(*b, n.Op, 0) // optr, hasPK (ts bounds travel in the message's skey/ekey instead)
		if err := appendLegacyExprNode(b, n.Left); err != nil {
			return err
		}
		if err := appendLegacyExprNode(b, n.Right); err != nil {
			return err
		}
		if n.HasResult {
			*b = le16(*b, n.ResultType)
			*b = le16(*b, n.ResultBytes)
		} else {
			*b = le16(*b, 0)
			*b = le16(*b, 0) // condition nodes carry a zero resultType/resultBytes
		}
	default:
		return fmt.Errorf("proto: legacy expr node needs Col, Val, or both children")
	}
	return nil
}

func le16(b []byte, v uint16) []byte {
	return append(b, byte(v), byte(v>>8))
}

// legacyValueTypeBytes is tDataTypes[nType].bytes for the value node's result
// trailer: fixed widths per type, and the VARSTR length plus the 2-byte
// header for BINARY/NCHAR literals. Zero marks a type this encoder does not
// emit.
func legacyValueTypeBytes(nType uint32, textLen int) int {
	switch uint8(nType) {
	case LegacyTypeBool, LegacyTypeTinyInt:
		return 1
	case LegacyTypeSmallInt:
		return 2
	case LegacyTypeInt, LegacyTypeFloat:
		return 4
	case LegacyTypeBigInt, LegacyTypeDouble, LegacyTypeTime:
		return 8
	case LegacyTypeBinary, LegacyTypeNChar:
		return textLen + 2
	}
	return 0
}
