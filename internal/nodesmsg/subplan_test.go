package nodesmsg

import (
	"encoding/binary"
	"errors"
	"testing"
)

func TestSubplanEncodeStructure(t *testing.T) {
	root, err := func() ([]byte, error) {
		e := NewEncoder()
		err := e.Node(1101, func(n *Encoder) error { return n.U64(3, 0x0102030405060708) })
		return e.Bytes(), err
	}()
	if err != nil {
		t.Fatal(err)
	}
	p := Subplan{
		QueryID: 9, GroupID: 2, SubplanID: 1, SubplanType: SubplanTypeScan,
		MsgType: 0x301, Level: 0, Database: "1.db", User: "root", NodeID: 7,
		InUse: 0, Endpoints: []Endpoint{{FQDN: "qnode", Port: 6030}}, RootNode: root,
		ExecNodeTableNum: 1, Charset: "UTF-8",
	}
	got, err := p.Encode()
	if err != nil {
		t.Fatal(err)
	}
	d := NewDecoder(got)
	tag, body, ok, err := d.Next()
	if err != nil || !ok || tag != NodePhysicalSubplan {
		t.Fatalf("root tag = %d, %v, %v", tag, ok, err)
	}
	fields := NewDecoder(body)
	tag, inline, ok, err := fields.Next()
	if err != nil || !ok || tag != SubplanCodeInlineAttrs {
		t.Fatalf("inline tag = %d, %v, %v", tag, ok, err)
	}
	if len(inline) < 8+4+4+4+4+4+2+4+2+4+1+4+2+5+2+4+1+1+1+1+1+2 {
		t.Fatalf("inline subplan attrs unexpectedly short: %d", len(inline))
	}
	if binary.BigEndian.Uint64(inline) != p.QueryID || int32(binary.BigEndian.Uint32(inline[8:])) != p.GroupID {
		t.Fatalf("inline identity starts with %x", inline[:12])
	}
	tag, rootNode, ok, err := fields.Next()
	if err != nil || !ok || tag != SubplanCodeRootNode {
		t.Fatalf("root-node field = %d, %v, %v", tag, ok, err)
	}
	if string(rootNode) != string(root) {
		t.Fatalf("root node = %x, want %x", rootNode, root)
	}
	seen := map[int16]bool{}
	for {
		tag, _, ok, err = fields.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		seen[tag] = true
	}
	for _, tag := range []int16{6, 7, 8, 9, 11, 12, 15} {
		if !seen[tag] {
			t.Errorf("subplan field %d is missing", tag)
		}
	}
}

func TestSubplanRejectsMissingIdentityOrRoot(t *testing.T) {
	for _, p := range []Subplan{{RootNode: []byte{1}}, {QueryID: 1}} {
		if _, err := p.Encode(); !errors.Is(err, ErrTLV) {
			t.Errorf("Encode(%+v) = %v, want ErrTLV", p, err)
		}
	}
}
