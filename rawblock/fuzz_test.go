package rawblock

import (
	"os"
	"path/filepath"
	"testing"
)

func FuzzRawBlockDecode(f *testing.F) {
	files, _ := filepath.Glob("testdata/*")
	for _, p := range files {
		if b, e := os.ReadFile(p); e == nil {
			f.Add(b)
		}
	}
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		block, e := Parse(b)
		if e != nil {
			return
		}
		// Bound work for adversarial empty-width shapes while exercising value access.
		rows := block.Rows()
		if rows > 16 {
			rows = 16
		}
		for i := 0; i < rows; i++ {
			_, _ = block.Row(i)
		}
	})
}
