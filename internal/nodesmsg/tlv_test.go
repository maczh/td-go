package nodesmsg

import (
	"encoding/hex"
	"errors"
	"testing"
)

func TestTLVNestedAndNetworkOrder(t *testing.T) {
	e := NewEncoder()
	err := e.Node(0x1234, func(n *Encoder) error {
		if err := n.I32(1, 0x01020304); err != nil {
			return err
		}
		return n.Object(2, func(child *Encoder) error { return child.CStr(3, "t") })
	})
	if err != nil {
		t.Fatal(err)
	}
	const want = "1234000000170001000000040102030400020000000700030000000174"
	if got := hex.EncodeToString(e.Bytes()); got != want {
		t.Fatalf("TLV = %s, want %s", got, want)
	}
	d := NewDecoder(e.Bytes())
	tag, value, ok, err := d.Next()
	if err != nil || !ok || tag != 0x1234 {
		t.Fatalf("root TLV = %x, %v, %v", tag, ok, err)
	}
	child := NewDecoder(value)
	tag, value, ok, err = child.Next()
	if err != nil || !ok || tag != 1 || hex.EncodeToString(value) != "01020304" {
		t.Fatalf("scalar TLV = %x %x, %v, %v", tag, value, ok, err)
	}
	tag, value, ok, err = child.Next()
	if err != nil || !ok || tag != 2 {
		t.Fatalf("object TLV = %x, %v, %v", tag, ok, err)
	}
	grandchild := NewDecoder(value)
	tag, value, ok, err = grandchild.Next()
	if err != nil || !ok || tag != 3 || string(value) != "t" {
		t.Fatalf("string TLV = %x %q, %v, %v", tag, value, ok, err)
	}
}

func TestTLVRejectsTruncatedHeaderAndLength(t *testing.T) {
	for _, data := range [][]byte{{1, 2, 3}, {0, 1, 0, 0, 0, 2, 0}} {
		if _, _, _, err := NewDecoder(data).Next(); !errors.Is(err, ErrTLV) {
			t.Errorf("Next(%x) = %v, want ErrTLV", data, err)
		}
	}
}

func TestInlineValueEncoding(t *testing.T) {
	e := NewEncoder()
	e.ValueU64(1)
	e.ValueI32(-2)
	if err := e.ValueCStr("db"); err != nil {
		t.Fatal(err)
	}
	err := e.ValueArray(1, func(e *Encoder, _ int) error {
		if err := e.ValueCStr("node"); err != nil {
			return err
		}
		e.ValueI16(6030)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	const want = "0000000000000001fffffffe000264620000000100046e6f6465178e"
	if got := hex.EncodeToString(e.Bytes()); got != want {
		t.Fatalf("inline values = %s, want %s", got, want)
	}
}
