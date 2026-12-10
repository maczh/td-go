package proto

import (
	"bytes"
	"encoding/binary"
	"os"
	"testing"

	"github.com/maczh/td-go/v2/types"
)

// submit_rows_336.bin uses the 3.3.6.0 libtaos tBuildTSchema, tRowBuild and
// tEncodeSubmitReq symbols. It contains tuple, one- and two-byte sparse
// indexes, a secondary key, empty VARCHAR, NULL and omitted columns.
func TestSubmitRowsMatchLibtaos336(t *testing.T) {
	long := bytes.Repeat([]byte{'x'}, 260)
	fixtures := []struct {
		schema []Schema
		rows   [][]any
	}{
		{
			[]Schema{{CID: 1, Type: types.Timestamp}, {CID: 2, Type: types.Int, Flags: 4},
				{CID: 3, Type: types.VarChar}, {CID: 4, Type: types.BigInt}},
			[][]any{{int32(-2), "abc", int64(7)}, {int32(-1), nil, CellNone}, {int32(0), "", nil}},
		},
		{
			[]Schema{{CID: 1, Type: types.Timestamp}, {CID: 2, Type: types.VarChar}, {CID: 3, Type: types.VarChar}},
			[][]any{{string(long), "end"}, {nil, nil}, {CellNone, CellNone}},
		},
	}
	for cid := int16(4); cid <= 15; cid++ {
		fixtures[1].schema = append(fixtures[1].schema, Schema{CID: cid, Type: types.BigInt})
		fixtures[1].rows[0] = append(fixtures[1].rows[0], CellNone)
		fixtures[1].rows[1] = append(fixtures[1].rows[1], nil)
		fixtures[1].rows[2] = append(fixtures[1].rows[2], CellNone)
	}
	var req SubmitReq
	for i, fixture := range fixtures {
		table := TableData{UID: int64(31 + i), SVer: 3, CTime: 42}
		for j, s := range fixture.schema {
			col := Column{CID: s.CID, Type: s.Type}
			for r, row := range fixture.rows {
				if j == 0 {
					col.Cells = append(col.Cells, Cell{Val: binary.LittleEndian.AppendUint64(nil, 1700000000000+uint64(r))})
					continue
				}
				var cell Cell
				switch v := row[j-1].(type) {
				case int32:
					cell.Val = binary.LittleEndian.AppendUint32(nil, uint32(v))
				case int64:
					cell.Val = binary.LittleEndian.AppendUint64(nil, uint64(v))
				case string:
					cell.Val = []byte(v)
				case CellKind:
					cell.Kind = v
				case nil:
					cell.Kind = CellNull
				}
				col.Cells = append(col.Cells, cell)
			}
			table.Columns = append(table.Columns, col)
		}
		if err := table.SetRowFormat(fixture.schema); err != nil {
			t.Fatal(err)
		}
		req.Tables = append(req.Tables, table)
	}
	got, err := req.Encode(7)
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile("testdata/submit_rows_336.bin")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("submit differs from libtaos\n got %x\nwant %x", got, want)
	}
}
