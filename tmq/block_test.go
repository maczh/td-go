package tmq

import (
	"encoding/binary"
	"github.com/maczh/td-go/v2/rawblock"
	"os"
	"testing"
)

func retrieveFixture(t *testing.T) []byte {
	t.Helper()
	data, e := os.ReadFile("../rawblock/testdata/capture-344-ms-0.bin")
	if e != nil {
		t.Fatal(e)
	}
	b, e := rawblock.Parse(data)
	if e != nil {
		t.Fatal(e)
	}
	at := rawblock.ColInfoOffset + b.Cols()*rawblock.ColInfoSize
	for j := 0; j < b.Cols(); j++ {
		off := at + j*4
		v := binary.LittleEndian.Uint32(data[off:])
		binary.BigEndian.PutUint32(data[off:], v)
	}
	retrieve := make([]byte, 18)
	binary.LittleEndian.PutUint64(retrieve, 1)
	binary.BigEndian.PutUint64(retrieve[8:], uint64(b.Rows()))
	return append(retrieve, data...)
}
func TestDecodeBlockRejectsInconsistentRetrieve(t *testing.T) {
	good := retrieveFixture(t)
	b, _, e := decodeBlock(good)
	if e != nil || b.Rows() == 0 {
		t.Fatal(e)
	}
	for name, patch := range map[string]func([]byte) []byte{
		"short":       func(b []byte) []byte { return b[:17] },
		"version":     func(b []byte) []byte { b[0] = 9; return b },
		"compression": func(b []byte) []byte { b[16] = 1; return b },
		"precision":   func(b []byte) []byte { b[17] = 9; return b },
		"rows":        func(b []byte) []byte { b[15]++; return b },
		"columns":     func(b []byte) []byte { binary.LittleEndian.PutUint32(b[18+rawblock.ColsOffset:], 0xffffffff); return b },
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, e := decodeBlock(patch(append([]byte(nil), good...))); e == nil {
				t.Fatal("accepted inconsistent response")
			}
		})
	}
}
