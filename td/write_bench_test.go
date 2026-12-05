package td

import (
	"testing"
	"time"

	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// The benchmarks here are the client half of a submit, with no socket and no server: what turning 1000 Go
// rows into the bytes a vnode reads costs. bench/ measures the same route end to end, which is the number
// the throughput gate is set from, but a change to the encoder is easier to see -- and to keep honest --
// when the round trip is not in the way.
//
// The schema and the values are the ones bench/ writes, so the row width, the column types and the strictly
// increasing timestamps match the route that is graded, including the merge shortcut those timestamps take.

func writeBenchMeta() *proto.TableMeta {
	return &proto.TableMeta{
		TableName: "meters", Precision: types.Milli, SVer: 1, TUID: 1234, SUID: 1000, VgID: 2,
		Columns: []proto.Schema{
			{Type: types.Timestamp, CID: 1, Name: "ts", Bytes: 8},
			{Type: types.Float, CID: 2, Name: "current", Bytes: 4},
			{Type: types.Int, CID: 3, Name: "voltage", Bytes: 4},
			{Type: types.Float, CID: 4, Name: "phase", Bytes: 4},
		},
	}
}

func writeBenchRows(n int) []Row {
	rows := make([]Row, n)
	began := time.UnixMilli(1_700_000_000_000)
	for i := range rows {
		rows[i] = Row{began.Add(time.Duration(i) * time.Millisecond), float32(i) / 7, int32(i % 300), float32(i) / 1000}
	}
	return rows
}

func writeBenchBatch(n int) Batch {
	return Batch{Table: "d00001", Rows: writeBenchRows(n)}
}

func BenchmarkWriteBuild(b *testing.B) {
	m := writeBenchMeta()
	b.Run("1", func(b *testing.B) { benchBuild(b, m, 1) })
	b.Run("1000", func(b *testing.B) { benchBuild(b, m, 1000) })
}

func benchBuild(b *testing.B, m *proto.TableMeta, rows int) {
	batch := writeBenchBatch(rows)
	// One scratch for the whole run, which is what a session holds: the point of reusing it is that a stream of
	// same-shaped batches allocates nothing past the first frame, and a benchmark that threw one away per
	// iteration would measure the allocator instead.
	var sc frameScratch
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := build(m, m.TUID, m.SUID, m.SVer, batch, sc.encoder(m.Precision), &sc); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkWriteSubmit covers what a submit costs before the socket sees it: the columns built, then encoded
// into a TDMT_VND_SUBMIT payload, since the encoder's own buffer is where most of the bytes end up.
// benchRows is how many rows one submit carries; -benchtime runs the same shape, so it is set with
// -benchtime=10x and changed by hand when comparing batch shapes.
var benchRows = 1000

func BenchmarkWriteSubmit(b *testing.B) {
	m := writeBenchMeta()
	batch := writeBenchBatch(benchRows)
	var sc frameScratch
	// The payload buffer is kept between iterations for the same reason a session keeps one: an encode that
	// appends into a block with room already in it is the steady state of a loader, not the first frame's.
	var buf []byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frame, err := build(m, m.TUID, m.SUID, m.SVer, batch, sc.encoder(m.Precision), &sc)
		if err != nil {
			b.Fatal(err)
		}
		req := proto.SubmitReq{Tables: []proto.TableData{frame}}
		body, err := req.AppendEncode(buf[:0], m.VgID)
		if err != nil {
			b.Fatal(err)
		}
		buf = body
	}
}
