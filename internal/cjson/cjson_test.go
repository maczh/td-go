package cjson

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"testing"
)

// TestGolden compares this printer against cJSON 1.7.18 itself.
//
// testdata/cjson.golden was produced by linking upstream cJSON and calling
// cJSON_PrintUnformatted on each input, so every line is an assertion about bytes
// rather than about intent: numbers 2000 doubles picked to cover the int32 branch,
// the 15-versus-17-digit fallback, float32-widened values, denormals and the
// exponent thresholds; strings cover the escape table and the pass-through of every
// byte above 0x7f; documents cover member order, separators and nesting.
//
// Regenerate it with the harness in the commit notes when the corpus needs new
// shapes; it needs a C compiler and a copy of cJSON 1.7.18.
func TestGolden(t *testing.T) {
	data, err := os.ReadFile("testdata/cjson.golden")
	if err != nil {
		t.Fatalf("read golden vectors: %v", err)
	}
	var numbers, stringsIn, docs, failures int
	for i, line := range strings.Split(string(data), "\n") {
		if line == "" {
			continue
		}
		tag, rest, ok := strings.Cut(line, " ")
		if !ok {
			t.Fatalf("line %d: malformed %q", i+1, line)
		}
		in, want, ok := strings.Cut(rest, " ")
		if !ok {
			t.Fatalf("line %d: malformed %q", i+1, line)
		}
		raw, err := hex.DecodeString(in)
		if err != nil {
			t.Fatalf("line %d: input: %v", i+1, err)
		}
		expect, err := hex.DecodeString(want)
		if err != nil {
			t.Fatalf("line %d: output: %v", i+1, err)
		}
		var v *Value
		switch tag {
		case "number":
			if len(raw) != 8 {
				t.Fatalf("line %d: number input is %d bytes", i+1, len(raw))
			}
			v = NewNumber(math.Float64frombits(binary.BigEndian.Uint64(raw)))
			numbers++
		case "string":
			v = NewString(string(raw))
			stringsIn++
		case "doc":
			v, err = parseDoc(string(raw))
			if err != nil {
				t.Fatalf("line %d: parse: %v", i+1, err)
			}
			docs++
		default:
			t.Fatalf("line %d: unknown tag %q", i+1, tag)
		}
		got, ok := v.Print()
		if !ok {
			t.Fatalf("line %d: Print refused a tree", i+1)
		}
		if got != string(expect) {
			t.Errorf("line %d (%s %q): got %s, want %s", i+1, tag, raw, got, expect)
			if failures++; failures > 20 {
				t.Fatal("stopping after 20 mismatches")
			}
		}
	}
	if numbers == 0 || stringsIn == 0 || docs == 0 {
		t.Fatalf("golden file covers too little: %d numbers, %d strings, %d docs", numbers, stringsIn, docs)
	}
	t.Logf("compared %d numbers, %d strings, %d documents", numbers, stringsIn, docs)
}

// TestPrintStructure pins the shape rules that do not need a C oracle to state: no
// spaces anywhere, members in the order they were added, and a refused item leaving
// no trace rather than a hole.
func TestPrintStructure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func() *Value
		want  string
	}{
		{"empty object", NewObject, "{}"},
		{"empty array", NewArray, "[]"},
		{"scalars", func() *Value {
			a := NewArray()
			a.Append(NewNull())
			a.Append(NewBool(true))
			a.Append(NewBool(false))
			a.Append(NewString(""))
			a.Append(NewNumber(0))
			return a
		}, `[null,true,false,"",0]`},
		{"order kept", func() *Value {
			o := NewObject()
			o.AddNumber("z", 1)
			o.AddNumber("a", 2)
			o.AddNumber("m", 3)
			return o
		}, `{"z":1,"a":2,"m":3}`},
		{"duplicate keys kept", func() *Value {
			o := NewObject()
			o.AddString("k", "first")
			o.AddString("k", "second")
			return o
		}, `{"k":"first","k":"second"}`},
		{"nested containers", func() *Value {
			o := NewObject()
			cols := o.AddArray("columns")
			for _, name := range []string{"ts", "v"} {
				col := NewObject()
				col.AddString("name", name)
				col.AddNumber("type", 3)
				cols.Append(col)
			}
			o.AddObject("tags").AddBool("isVirtual", true)
			return o
		}, `{"columns":[{"name":"ts","type":3},{"name":"v","type":3}],"tags":{"isVirtual":true}}`},
		{"nil item refused", func() *Value {
			o := NewObject()
			o.AddString("before", "x")
			if o.Add("absent", nil) {
				t.Fatal("Add accepted a nil item")
			}
			o.AddNumber("after", 1)
			return o
		}, `{"before":"x","after":1}`},
		{"array of objects", func() *Value {
			arr := NewArray()
			for _, n := range []string{"a", "b"} {
				item := NewObject()
				item.AddString("tableName", n)
				arr.Append(item)
			}
			return arr
		}, `[{"tableName":"a"},{"tableName":"b"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.build().Print()
			if !ok {
				t.Fatal("Print refused a built tree")
			}
			if got != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}

func TestPrintRefusesNilTree(t *testing.T) {
	var v *Value
	if got, ok := v.Print(); ok || got != "" {
		t.Errorf(`Print(nil) = %q, %v; want "", false`, got, ok)
	}
	if got := append([]byte("x"), v.AppendTo(nil)...); string(got) != "x" {
		t.Errorf("AppendTo(nil) appended %q", got)
	}
	if nilObj := (*Value)(nil).AddObject("k"); nilObj != nil {
		t.Error("AddObject on a nil tree returned a node")
	}
	if (*Value)(nil).Add("k", NewNull()) {
		t.Error("Add on a nil tree reported success")
	}
	if (*Value)(nil).Len() != 0 {
		t.Error("Len on a nil tree is not zero")
	}
	if (*Value)(nil).Kind() != Null {
		t.Error("Kind on a nil tree is not Null")
	}
}

// TestAppendNumberBranches names the three spellings a number can take, so a change
// to one of them fails here before it silently moves bytes in the metadata output.
func TestAppendNumberBranches(t *testing.T) {
	for _, tc := range []struct {
		f    float64
		want string
		why  string
	}{
		{math.NaN(), "null", "NaN has no JSON form"},
		{math.Inf(1), "null", "infinity has no JSON form"},
		{math.Inf(-1), "null", "negative infinity has no JSON form"},
		{3.0, "3", "integral and inside int32"},
		{math.Copysign(0, -1), "0", "negative zero lands on the integer branch"},
		{math.MaxInt32, "2147483647", "saturates onto itself"},
		{math.MinInt32, "-2147483648", "saturates onto itself"},
		{math.MaxInt32 + 0.5, "2147483647.5", "saturation lands on a value it is not equal to"},
		{math.MaxFloat64, "1.79769313486232e+308", "fifteen digits overflow on re-read, which still counts"},
		{1701324000000.0, "1701324000000", "a millisecond timestamp is out of int32"},
		{1e15, "1e+15", "%g switches to exponential at exponent >= precision"},
		{1e14, "100000000000000", "one below that threshold stays fixed"},
		{1e-4, "0.0001", "%g leaves -4 in fixed notation"},
		{1e-5, "1e-05", "and takes exponential below it, with a padded exponent"},
		{1.0 / 3.0, "0.33333333333333331", "fifteen digits do not round-trip"},
		{0.1, "0.1", "fifteen digits do"},
		{float64(float32(0.1)), "0.10000000149011612", "a FLOAT column widened to double"},
	} {
		t.Run(fmt.Sprintf("%v", tc.f), func(t *testing.T) {
			got := string(appendNumber(nil, tc.f))
			if got != tc.want {
				t.Errorf("%v -> %s, want %s (%s)", tc.f, got, tc.want, tc.why)
			}
		})
	}
}

func TestAppendStringEscapes(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"", `""`},
		{"plain", `"plain"`},
		{`a"b`, `"a\"b"`},
		{`a\b`, `"a\\b"`},
		{"a\nb\tc\bd\fe\rf", `"a\nb\tc\bd\fe\rf"`},
		{"a/b", `"a/b"`},
		{"\x00\x01\x1f", `"\u0000\u0001\u001f"`},
		{"\x7f", "\"\x7f\""},
		{"中文", `"中文"`},
		{"é", "\"é\""},
		{"\xc2\x9b", "\"\xc2\x9b\""},
	} {
		if got := string(appendString(nil, tc.in)); got != tc.want {
			t.Errorf("%q -> %s, want %s", tc.in, got, tc.want)
		}
	}
}

// TestAppendNumberRoundTrips checks the fallback on its own terms: whatever
// appendNumber writes must read back as the same double, because that is the only
// property the 17-digit pass is there to guarantee.
func TestAppendNumberRoundTrips(t *testing.T) {
	for i := 0; i < 100000; i++ {
		bits := uint64(i) * 0x9e3779b97f4a7c15
		d := math.Float64frombits(bits)
		if math.IsNaN(d) || math.IsInf(d, 0) {
			continue
		}
		s := string(appendNumber(nil, d))
		back, err := strconv.ParseFloat(s, 64)
		if err != nil {
			t.Fatalf("%v (%x) printed %q: %v", d, bits, s, err)
		}
		if back != d && !compareDouble(back, d) {
			t.Fatalf("%v (%x) printed %q, read back %v", d, bits, s, back)
		}
	}
}
