package cjson

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"testing"
	"unicode/utf8"
)

// FuzzPrint hunts the two properties a golden corpus asserts but cannot enumerate:
// whatever is printed is JSON that a strict reader accepts, and a number, once
// printed, still describes the double it came from. The strings are only checked for
// validity when they are already UTF-8, because cJSON copies invalid bytes through
// and encoding/json refuses to read them back.
func FuzzPrint(f *testing.F) {
	for _, s := range []string{"", "abc", "a\"b", "a\\b", "\x01\x7f", "中文"} {
		f.Add(s, []byte("12345678"))
	}
	f.Fuzz(func(t *testing.T, s string, bits []byte) {
		var raw [8]byte
		copy(raw[:], bits)
		d := math.Float64frombits(binary.LittleEndian.Uint64(raw[:]))
		v := NewObject()
		v.AddString("s", s)
		v.AddNumber("n", d)
		out, ok := v.Print()
		if !ok {
			t.Fatal("Print refused a tree it built")
		}
		if utf8.ValidString(s) {
			var read map[string]any
			if err := json.Unmarshal([]byte(out), &read); err != nil {
				t.Fatalf("%q printed %q: %v", s, out, err)
			}
		}
		if math.IsNaN(d) || math.IsInf(d, 0) {
			return
		}
		nums := appendNumber(nil, d)
		back, err := strconv.ParseFloat(string(nums), 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			t.Fatalf("%v printed %q: %v", d, nums, err)
		}
		if back != d && !compareDouble(back, d) {
			t.Fatalf("%v printed %q, read back %v", d, nums, back)
		}
	})
}
