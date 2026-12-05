package proto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

// The create-table goldens come from `./gen/golden_create.py`, a second transcription of
// tEncodeSVCreateTbReq (tmsg.c:21642), tEncodeSVCreateTbBatchReq (tmsg.c:22054), tEncodeSVCreateTbRsp
// (tmsg.c:22102), tEncodeSVCreateTbBatchRsp (tmsg.c:20641) and tEncodeSSubmitRsp2 (tmsg.c:24420),
// written without reading this package. Run `./gen/golden_apply.py` to refresh
// the constants below instead of retyping them: both rounds of hand-copied hex in this file's history
// introduced a nibble error that the test then reported as a decoder bug.
//
// The fixtures name tables without their database prefix, which is what the C client sends: the raw
// block create path feeds pCreateReq->name straight into toName(acctId, currentDb, name)
// (clientRawBlockWrite.c:715), so the name on the wire is the part after the dot.

const goldCreateReq = "620000000003743100000000000000000000000000000000000000000002ffff" +
	"ffff037374000200010000000000001a001a0002000100000000050808027366" +
	"0a052a00000000000000020000000467696400046c6f63000000000000000000" +
	"000000000000" // 102 bytes

const goldCreateReq336 = "590000000003743100000000000000000000000000000000000000000002ffff" +
	"ffff037374000200010000000000001a001a0002000100000000050808027366" +
	"0a052a00000000000000020000000467696400046c6f63000000000000" // 93 bytes

const goldCreateBatch = "ce00000004620000000003743100000000000000000000000000000000000000" +
	"000002ffffffff037374000200010000000000001a001a000200010000000005" +
	"08080273660a052a00000000000000020000000467696400046c6f6300000000" +
	"0000000000000000000000620000000003743100000000000000000000000000" +
	"000000000000000002ffffffff037374000200010000000000001a001a000200" +
	"01000000000508080273660a052a00000000000000020000000467696400046c" +
	"6f6300000000000000000000000000000000" // 210 bytes

const goldCreateRsp336 = "8e00000000000000010000000374310003737400026400640000000000000002" +
	"0000000300000000020500000001000000000100000000000000020000000000" +
	"0007000000090010020374730006000804046375720008002006056e6f746500" +
	"0801100804676964000501100a046c6f63000200010000000000000400010000" +
	"000000000600010000000000000000000000" // 146 bytes

const goldCreateRsp344 = "b100000000000000010000000374310003737400026400640000000000000002" +
	"0000000300000000020500000001000000000100000000000000020000000000" +
	"0007000000090010020374730006000804046375720008002006056e6f746500" +
	"0801100804676964000501100a046c6f63000200010000000000000400010000" +
	"0000000006000100000000000000000000000000000000000000000000000000" +
	"000000000000000000000000000000000003000000" // 181 bytes

const goldCreateRspNoMeta = "0c000000010200000000000000000000" // 16 bytes

// goldCreateRspNoMeta336 is the same refusal from a 3.3.6.0 vnode, which stops at the presence flag and so
// is 12 bytes -- the size createRspMinLen is derived from.
const goldCreateRspNoMeta336 = "080000000102000000000000" // 12 bytes

const goldCreateBatchRsp = "c600000004b10000000000000001000000037431000373740002640064000000" +
	"0000000002000000030000000002050000000100000000010000000000000002" +
	"0000000000000700000009001002037473000600080404637572000800200605" +
	"6e6f7465000801100804676964000501100a046c6f6300020001000000000000" +
	"0400010000000000000600010000000000000000000000000000000000000000" +
	"00000000000000000000000000000000000000000000030000000c0000000102" +
	"00000000000000000000" // 202 bytes

// childTags is the STag blob the fixtures put in the create request: tag column 4 a VARCHAR, tag
// column 5 a BIGINT. Encoding it here rather than pasting it means the golden also proves the two
// encoders compose -- tEncodeTag writes the blob's own length a second time as the field length.
func childTags(t *testing.T) []byte {
	t.Helper()
	blob, err := EncodeTags([]TagVal{
		{CID: 4, Type: types.VarChar, Val: []byte("sf")},
		{CID: 5, Type: types.BigInt, Val: i64(42)},
	})
	if err != nil {
		t.Fatalf("EncodeTags: %v", err)
	}
	return blob
}

// childCreateReq is the request every golden below encodes.
func childCreateReq(tags []byte) CreateTbReq {
	return CreateTbReq{
		Name: "t1", STBName: "st", SUID: 256,
		Tags: tags, TagNum: 2, TagNames: []string{"gid", "loc"},
	}
}

func TestCreateTbReqEncodeGolden(t *testing.T) {
	req := childCreateReq(childTags(t))
	e := wire.NewEncoder()
	req.encode(e)
	got := e.Bytes()
	if want := mustHex(t, goldCreateReq); !bytes.Equal(got, want) {
		t.Errorf("encode()\n got %x\nwant %x", got, want)
	}
	// The scope prefix has to describe the body; leaving it zero is the mistake a port makes when it
	// forgets tEndEncode, and every server-side decoder reads the message as empty.
	if n := int(binary.LittleEndian.Uint32(got)); n != len(got)-4 {
		t.Errorf("scope length = %d, body is %d bytes", n, len(got)-4)
	}
}

// TestCreateTbReqIsATailAwayFrom336 pins the one-directional superset the file header claims: a 3.3.6.0
// request is this request with its last nine bytes removed (the batch-meta transaction id and status),
// and nothing else moved. A 3.3.6.0 decoder stops where its own encoder would have and tEndDecode skips
// the rest, so the same bytes satisfy both releases.
func TestCreateTbReqIsATailAwayFrom336(t *testing.T) {
	got := mustHex(t, goldCreateReq)
	old := mustHex(t, goldCreateReq336)
	const tailLen = 9 // sizeof(int64_t) txnId + sizeof(int8_t) txnStatus

	body, oldBody := got[4:], old[4:]
	if !bytes.HasPrefix(body, oldBody) {
		t.Errorf("the 3.4 body is not the 3.3.6.0 body plus a tail:\n 3.3.6.0 %x\n 3.4     %x", oldBody, body)
	}
	if len(body)-len(oldBody) != tailLen {
		t.Errorf("the 3.4 tail is %d bytes, want %d", len(body)-len(oldBody), tailLen)
	}
	// Both scope lengths have to agree with their own buffer, including the short one.
	if n := int(binary.LittleEndian.Uint32(old)); n != len(old)-4 {
		t.Errorf("3.3.6.0 scope length = %d, body is %d bytes", n, len(old)-4)
	}
	// The tail is two zeros: no transaction, so a server that does read it sees an ordinary write.
	if !bytes.Equal(body[len(oldBody):], make([]byte, tailLen)) {
		t.Errorf("the transaction tail is %x, want zeros", body[len(oldBody):])
	}
}

func TestCreateTbReqCheckRejects(t *testing.T) {
	tags := childTags(t)
	tests := []struct {
		name  string
		req   CreateTbReq
		wants error
		msg   string
	}{
		{
			name:  "no_table_name",
			req:   CreateTbReq{STBName: "st", SUID: 1, Tags: tags},
			wants: ErrBadCreateTb,
			msg:   "no table name",
		},
		{
			name:  "no_super_table",
			req:   CreateTbReq{Name: "t1", SUID: 1, Tags: tags},
			wants: ErrBadCreateTb,
			msg:   "no super table name",
		},
		{
			// SUID 0 is not a usable identity: the vnode falls back to the name only when it does not
			// know the uid yet, and an auto-create write that never fetched metadata would silently
			// target the wrong stable.
			name:  "no_super_table_uid",
			req:   CreateTbReq{Name: "t1", STBName: "st", Tags: tags},
			wants: ErrBadCreateTb,
			msg:   "no super table uid",
		},
		{
			name:  "no_tag_values",
			req:   CreateTbReq{Name: "t1", STBName: "st", SUID: 1, TagNum: 2},
			wants: ErrNoTags,
			msg:   `super table "st" reports 2 tags`,
		},
		{
			// TagNum is the stable's tag count, so it may exceed the names supplied but never fall
			// below them -- more names than columns means the caller counted something else.
			name:  "more_names_than_columns",
			req:   CreateTbReq{Name: "t1", STBName: "st", SUID: 1, Tags: tags, TagNum: 1, TagNames: []string{"gid", "loc"}},
			wants: ErrBadCreateTb,
			msg:   "2 tag names for 1 tag columns",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.req.check()
			if !errors.Is(err, tt.wants) {
				t.Fatalf("check() error = %v, want %v", err, tt.wants)
			}
			if !strings.Contains(err.Error(), tt.msg) {
				t.Errorf("check() error = %q, want it to say %q", err, tt.msg)
			}
		})
	}
}

// TestCreateTbReqAllowsFewerNamesThanColumns covers the legal side of the same arithmetic: a stable
// with five tag columns whose write binds two of them sends tagNum 5 with two names, because tagNum
// comes from the stable (parInsertUtil.c:197) rather than from the blob.
func TestCreateTbReqAllowsFewerNamesThanColumns(t *testing.T) {
	req := childCreateReq(childTags(t))
	req.TagNum = 5
	if err := req.check(); err != nil {
		t.Fatalf("check(): %v", err)
	}
}

func TestCreateTbBatchReqEncodeGolden(t *testing.T) {
	req := childCreateReq(childTags(t))
	got, err := (&CreateTbBatchReq{Reqs: []CreateTbReq{req, req}}).Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if want := mustHex(t, goldCreateBatch); !bytes.Equal(got, want) {
		t.Errorf("Encode()\n got %x\nwant %x", got, want)
	}
	if n := int(binary.LittleEndian.Uint32(got)); n != len(got)-4 {
		t.Errorf("scope length = %d, body is %d bytes", n, len(got)-4)
	}
	// The count is a zigzag varint (tEncodeI32v, tmsg.c:22057), so two requests read as 04 rather than
	// as the byte 02 that a plain varint would write.
	if got[4] != 0x04 {
		t.Errorf("request count is encoded as %#02x, want 04 for two requests", got[4])
	}
	// Each request keeps its own scope inside the batch, which is what lets a server skip one it cannot
	// parse; check the second entry starts with the standalone encoding.
	if !bytes.Contains(got, mustHex(t, goldCreateReq)) {
		t.Errorf("the batch does not embed the standalone request bytes: %x", got)
	}
}

func TestCreateTbBatchReqRejects(t *testing.T) {
	good := childCreateReq(childTags(t))
	bad := childCreateReq(childTags(t))
	bad.SUID = 0

	empty := CreateTbBatchReq{}
	if _, err := empty.Encode(); !errors.Is(err, ErrBadCreateTb) {
		t.Errorf("an empty batch returned %v, want %v", err, ErrBadCreateTb)
	}
	// A bad request among good ones is reported by position, since a batch response will not be able
	// to say which table failed when the request never left the process.
	_, err := (&CreateTbBatchReq{Reqs: []CreateTbReq{good, bad}}).Encode()
	if !errors.Is(err, ErrBadCreateTb) {
		t.Fatalf("Encode error = %v, want %v", err, ErrBadCreateTb)
	}
	if !strings.Contains(err.Error(), "create table 1") {
		t.Errorf("error does not name the offending table: %v", err)
	}
}

func TestDecodeCreateTbRspBothGenerations(t *testing.T) {
	tests := []struct {
		name  string
		hex   string
		tail  bool
		index int32
	}{
		// The 3.3.6.0 reply has no index at all (tmsg.c:11195 at that tag), so the metadata owns every
		// byte left in the scope and the field stays at zero.
		{"3.3.6.0", goldCreateRsp336, false, 0},
		{"3.4.4.2", goldCreateRsp344, true, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := wire.NewDecoder(mustHex(t, tt.hex))
			rsp, err := decodeCreateTbRsp(d, tt.tail)
			if err != nil {
				t.Fatalf("decodeCreateTbRsp: %v", err)
			}
			if rsp.Code != 0 || rsp.Index != tt.index {
				t.Errorf("code, index = %d, %d, want 0, %d", rsp.Code, rsp.Index, tt.index)
			}
			if rsp.Meta == nil {
				t.Fatal("the metadata was not decoded")
			}
			if !reflect.DeepEqual(rsp.Meta, wantMeta()) {
				t.Errorf("Meta =\n%+v\nwant\n%+v", rsp.Meta, wantMeta())
			}
			// The metadata is inline, so the only way index lands is that its four bytes were reserved
			// before the metadata was walked. Nothing should be left over.
			if err := d.Err(); err != nil {
				t.Errorf("decoder error after the response: %v", err)
			}
		})
	}
}

// TestDecodeCreateTbRspRefusesTheOtherGeneration is why the flag is a caller's argument rather than
// something read off the bytes. What the two directions cost is not symmetric, and only one of them is
// loud: a 3.3.6.0 reply decoded as a 3.4 one loses the last four bytes of its metadata and says so, while
// a 3.4 reply decoded as 3.3.6.0 is accepted in silence. A decoder that guessed would therefore answer a
// real 3.4 batch with the metadata of the table and no index at all -- a table the driver knows everything
// about except which slot of the request it answers.
func TestDecodeCreateTbRspRefusesTheOtherGeneration(t *testing.T) {
	short := mustHex(t, goldCreateRsp336)
	if _, err := decodeCreateTbRsp(wire.NewDecoder(short), true); !errors.Is(err, ErrShortTableMeta) {
		t.Errorf("decoding a 3.3.6.0 reply as 3.4: err = %v, want %v", err, ErrShortTableMeta)
	}

	// The metadata's own tail is gated on the end of its scope (tmsg.c:13171 and 13194, where rversion
	// joins the list), so the four bytes this caller refused to reserve disappear into it.
	long := mustHex(t, goldCreateRsp344)
	rsp, err := decodeCreateTbRsp(wire.NewDecoder(long), false)
	if err != nil {
		t.Fatalf("a 3.4 reply read as 3.3.6.0 was refused (%v); the assertion below is that it is not", err)
	}
	if rsp.Meta == nil || rsp.Meta.TableName != "t1" {
		t.Errorf("Meta = %+v, want the table still described", rsp.Meta)
	}
	if rsp.Index != 0 {
		t.Errorf("Index = %d, want the field never read", rsp.Index)
	}
}

func TestDecodeCreateTbRspWithoutMeta(t *testing.T) {
	// A failure answers with no metadata at all (tmsg.c:22106 writes the presence flag as 0), which is
	// the shape a duplicate-key or wrong-vgroup reply has.
	d := wire.NewDecoder(mustHex(t, goldCreateRspNoMeta))
	rsp, err := decodeCreateTbRsp(d, true)
	if err != nil {
		t.Fatalf("decodeCreateTbRsp: %v", err)
	}
	if rsp.Code != 513 || rsp.Index != 0 {
		t.Errorf("code, index = %d, %d, want 513, 0", rsp.Code, rsp.Index)
	}
	if rsp.Meta != nil {
		t.Errorf("Meta = %+v, want nil", rsp.Meta)
	}
}

func TestDecodeCreateTbBatchRsp(t *testing.T) {
	rsps, err := DecodeCreateTbBatchRsp(mustHex(t, goldCreateBatchRsp), true)
	if err != nil {
		t.Fatalf("DecodeCreateTbBatchRsp: %v", err)
	}
	if len(rsps) != 2 {
		t.Fatalf("%d responses, want 2", len(rsps))
	}
	if !reflect.DeepEqual(rsps[0], CreateTableRsp{Code: 0, Index: 3, Meta: wantMeta()}) {
		t.Errorf("first response = %+v", rsps[0])
	}
	if !reflect.DeepEqual(rsps[1], CreateTableRsp{Code: 513, Index: 0}) {
		t.Errorf("second response = %+v", rsps[1])
	}
}

// TestDecodeCreateTbBatchRspRejects covers the arithmetic a reply cannot be trusted to get right: the
// count is the only thing standing between a decoder and an unbounded loop over whatever bytes follow.
func TestDecodeCreateTbBatchRspRejects(t *testing.T) {
	full := mustHex(t, goldCreateBatchRsp)
	tests := []struct {
		name string
		hex  string
	}{
		// Promises nine responses in the bytes of two.
		{"count_over_bytes", "c600000012b1000000000000000100000003743100037374000264006400"},
		// A response whose own scope runs past the reply.
		{"entry_scope_too_long", "0c00000002ff0000000102000000000000"},
		// No scope prefix at all.
		{"no_scope", "0200"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeCreateTbBatchRsp(mustHex(t, tt.hex), true); err == nil {
				t.Errorf("DecodeCreateTbBatchRsp accepted %s", tt.hex)
			}
		})
	}
	// A count the message could not hold even one of. C mallocs nRsps * sizeof(SVCreateTbRsp) before it
	// reads the first response (tmsg.c:20658), so half a billion of them is ~16 GB asked for on trust;
	// the bound has to land before the allocation, which is why this case is not in the table above.
	e := wire.NewEncoder()
	e.Start()
	e.I32v(500_000_000)
	e.Raw(mustHex(t, goldCreateRspNoMeta))
	e.End()
	if _, err := DecodeCreateTbBatchRsp(e.Bytes(), true); !errors.Is(err, ErrBadCreateRsp) {
		t.Errorf("500000000 responses: error = %v, want it to wrap %v", err, ErrBadCreateRsp)
	}

	// Truncated at every length, including inside an embedded metadata reply. The sweep is exhaustive
	// rather than sampled because a cut that shortens a varint can hand the decoder a different -- and
	// self-consistent -- count, which is exactly the truncation a sampled loop walks past.
	for cut := 0; cut < len(full); cut++ {
		if _, err := DecodeCreateTbBatchRsp(full[:cut], true); err == nil {
			t.Errorf("truncating to %d bytes decoded without error", cut)
		}
	}
}

// createReqWire lays out one SVCreateTbReq in tEncodeSVCreateTbReq's field order (tmsg.c:21642). The
// encoder pins six of those fields -- flags, uid, btime, comment, sql and the extended-schema marker --
// so a test that wants a message no driver would send has to write the fields out itself.
// TestCreateReqWireMatchesGolden holds the scaffolding to encode(): scaffolding that drifts would let a
// hostile case be rejected for the wrong reason.
type createReqWire struct {
	name    string
	stype   uint8
	comment int32
	stb     string
	tagNum  uint8
	suid    int64
	tags    []byte
	Names   []string
	// NameCount is the int32 in front of the names, which a message can make disagree with the list
	// under it.
	NameCount int32
	// Terminated says each name carries the NUL tEncodeCStr writes; without it the field is a plain
	// binary, which is what tDecodeSVCreateTbReq stops on (tmsg.c:21830).
	Terminated bool
	// Tail is the 3.4 transaction pair. 3.3.6.0 ends before it (tmsg.c:21849).
	Tail  bool
	Ext   bool
	Extra []byte
}

func goodCreateReqWire(tags []byte) createReqWire {
	return createReqWire{
		name: "t1", stype: childTableType, comment: createCommentUnset,
		stb: "st", tagNum: 2, suid: 256, tags: tags,
		Names: []string{"gid", "loc"}, NameCount: 2, Terminated: true,
		Tail: true,
	}
}

// scope returns the request inside its own int32 length, the way tEncodeSVCreateTbReq leaves it.
func (w createReqWire) scope() []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(0) // flags: only USE_SUID, which this path never sets
	e.CStr(w.name)
	e.I64(0) // uid, assigned by the vnode
	e.I64(0) // btime, inherited
	e.I32(0) // ttl
	e.U8(w.stype)
	e.I32(w.comment)
	e.CStr(w.stb)
	e.U8(w.tagNum)
	e.I64(w.suid)
	e.Binary(w.tags)
	e.I32(w.NameCount)
	for _, n := range w.Names {
		if w.Terminated {
			e.Binary(append([]byte(n), 0))
		} else {
			e.Binary([]byte(n))
		}
	}
	e.I32(0) // sqlLen
	if w.Ext {
		e.I8(1)
	} else {
		e.I8(0)
	}
	if w.Tail {
		e.I64(0)
		e.I8(0)
	}
	e.Raw(w.Extra)
	e.End()
	return e.Bytes()
}

// batchReq wraps requests as SVCreateTbBatchReq does: the zigzag count, each request in its own
// scope, then the source byte a driver writes last (tmsg.c:22069, :22084).
func batchReq(reqs ...[]byte) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(int32(len(reqs)))
	for _, r := range reqs {
		e.Raw(r)
	}
	e.I8(reqFromApp)
	e.End()
	return e.Bytes()
}

func TestCreateReqWireMatchesGolden(t *testing.T) {
	w := goodCreateReqWire(childTags(t))
	if got, want := w.scope(), mustHex(t, goldCreateReq); !bytes.Equal(got, want) {
		t.Errorf("request the test builds\n got %x\nwant %x", got, want)
	}
	old := w
	old.Tail = false
	if got, want := old.scope(), mustHex(t, goldCreateReq336); !bytes.Equal(got, want) {
		t.Errorf("3.3.6.0 request the test builds\n got %x\nwant %x", got, want)
	}
	if got, want := batchReq(w.scope(), w.scope()), mustHex(t, goldCreateBatch); !bytes.Equal(got, want) {
		t.Errorf("batch the test builds\n got %x\nwant %x", got, want)
	}
}

// TestDecodeCreateTbBatchReq is the read side of the write path's auto-create: a fake server applies a
// create from these fields, so a decoded request has to carry what the encoder was handed and
// re-encode to the bytes it arrived as.
func TestDecodeCreateTbBatchReq(t *testing.T) {
	req := childCreateReq(childTags(t))
	got, err := DecodeCreateTbBatchReq(mustHex(t, goldCreateBatch))
	if err != nil {
		t.Fatalf("DecodeCreateTbBatchReq: %v", err)
	}
	if !reflect.DeepEqual(got, []CreateTbReq{req, req}) {
		t.Errorf("decoded\n%+v\nwant\n%+v", got, []CreateTbReq{req, req})
	}
	again, err := (&CreateTbBatchReq{Reqs: got}).Encode()
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if !bytes.Equal(again, mustHex(t, goldCreateBatch)) {
		t.Errorf("round trip\n got %x\nwant %x", again, mustHex(t, goldCreateBatch))
	}
}

// TestDecodeCreateTbReqWithoutThe336Tail covers the generation gap from the other side: the 3.3.6.0
// request is the same fields, and the three the decoder makes optional -- sql, the extended-schema
// marker and the transaction pair -- all decode to their zero values either way.
func TestDecodeCreateTbReqWithoutThe336Tail(t *testing.T) {
	reqs, err := DecodeCreateTbBatchReq(batchReq(mustHex(t, goldCreateReq336)))
	if err != nil {
		t.Fatalf("DecodeCreateTbBatchReq: %v", err)
	}
	want := childCreateReq(childTags(t))
	if !reflect.DeepEqual(reqs, []CreateTbReq{want}) {
		t.Errorf("decoded\n%+v\nwant\n%+v", reqs, want)
	}
}

func TestDecodeCreateTbReqRejects(t *testing.T) {
	tags := childTags(t)
	tests := []struct {
		name  string
		body  func(w createReqWire) []byte
		wants error
		msg   string
	}{
		{
			// A stable or normal table create carries a schema this decoder has no fields for, so it
			// refuses rather than returning a request whose table would come out nameless.
			name:  "not_a_child_table",
			body:  func(w createReqWire) []byte { w.stype = 1; return batchReq(w.scope()) },
			wants: ErrBadCreateTb,
			msg:   "table type 1",
		},
		{
			name:  "tag_name_without_nul",
			body:  func(w createReqWire) []byte { w.Terminated = false; return batchReq(w.scope()) },
			wants: ErrBadCreateTb,
			msg:   "not NUL terminated",
		},
		{
			// The count drives the loop, and it is not also a capacity: C sizes its array from it before
			// reading a name (taosArrayInit(len, TSDB_COL_NAME_LEN), tmsg.c:21822), so a message claiming
			// nine names over the bytes of two has to fail on the third one's payload instead.
			name:  "name_count_past_the_bytes",
			body:  func(w createReqWire) []byte { w.NameCount = 9; return batchReq(w.scope()) },
			wants: ErrBadCreateTb,
			msg:   "tag name 2",
		},
		{
			name:  "extended_schemas",
			body:  func(w createReqWire) []byte { w.Ext = true; return batchReq(w.scope()) },
			wants: ErrBadCreateTb,
			msg:   "no extended schemas",
		},
		{
			// The C's tEndDecode walks past leftovers; td-go cannot re-encode what it skipped, so the
			// bytes have to be accounted for.
			name:  "bytes_past_the_request",
			body:  func(w createReqWire) []byte { w.Extra = []byte{0}; return batchReq(w.scope()) },
			wants: ErrBadCreateTb,
			msg:   "past the request",
		},
		{
			name:  "no_table_name",
			body:  func(w createReqWire) []byte { w.name = ""; return batchReq(w.scope()) },
			wants: ErrBadCreateTb,
			msg:   "no table name",
		},
		{
			name:  "no_super_table_name",
			body:  func(w createReqWire) []byte { w.stb = ""; return batchReq(w.scope()) },
			wants: ErrBadCreateTb,
			msg:   "no super table name",
		},
		{
			name:  "no_tag_values",
			body:  func(w createReqWire) []byte { w.tags = nil; return batchReq(w.scope()) },
			wants: ErrNoTags,
		},
		{
			// A batch of two hundred thousand requests in the bytes of one: the count is the loop bound,
			// so it has to be plausible before anything is allocated for it.
			name: "count_past_the_bytes",
			body: func(w createReqWire) []byte {
				e := wire.NewEncoder()
				e.Start()
				e.I32v(200_000)
				e.Raw(w.scope())
				e.I8(reqFromApp)
				e.End()
				return e.Bytes()
			},
			wants: ErrBadCreateTb,
			msg:   "200000 requests",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := DecodeCreateTbBatchReq(tt.body(goodCreateReqWire(tags)))
			if !errors.Is(err, tt.wants) {
				t.Fatalf("error = %v, want it to wrap %v", err, tt.wants)
			}
			if tt.msg != "" && !strings.Contains(err.Error(), tt.msg) {
				t.Errorf("error = %q, want it to say %q", err, tt.msg)
			}
		})
	}

	// Every cut of a valid batch is an error: a request is a scope inside a scope, so a short message
	// has to be caught by whichever length disagrees.
	full := mustHex(t, goldCreateBatch)
	for cut := 0; cut < len(full); cut++ {
		if _, err := DecodeCreateTbBatchReq(full[:cut]); err == nil {
			t.Errorf("a batch cut to %d of %d bytes decoded without error", cut, len(full))
		}
	}
}

// TestEncodeCreateTbRspBothGenerations writes the reply a vnode gives an auto-create write and checks it
// against the generator's transcription of tEncodeSVCreateTbRsp (tmsg.c:22102). The metadata sits inside
// with no scope of its own, so the only thing keeping index from being read as rversion is that the
// encoder and decoder agree on where the metadata ends -- which is what the tail argument decides.
func TestEncodeCreateTbRspBothGenerations(t *testing.T) {
	tests := []struct {
		name string
		hex  string
		tail bool
	}{
		{"3.3.6.0", goldCreateRsp336, false},
		{"3.4.4.2", goldCreateRsp344, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			full := mustHex(t, tt.hex)
			rsp := CreateTableRsp{Code: 0, Index: 3, Meta: wantMeta()}
			got, err := EncodeCreateTbRsp(&rsp, tt.tail)
			if err != nil {
				t.Fatalf("EncodeCreateTbRsp: %v", err)
			}
			if !bytes.Equal(got, full) {
				t.Errorf("EncodeCreateTbRsp()\n got %x\nwant %x", got, full)
			}

			// The path the fake server takes: read what the driver asked, answer with metadata it
			// already holds in decoded form.
			back, err := decodeCreateTbRsp(wire.NewDecoder(full), tt.tail)
			if err != nil {
				t.Fatalf("decodeCreateTbRsp: %v", err)
			}
			again, err := EncodeCreateTbRsp(&back, tt.tail)
			if err != nil {
				t.Fatalf("EncodeCreateTbRsp after decode: %v", err)
			}
			if !bytes.Equal(again, full) {
				t.Errorf("decode then encode changed the response\n got %x\nwant %x", again, full)
			}
		})
	}

	// A refusal has no metadata, and that is the same shape in either release: the presence flag is 0,
	// so nothing after the code is metadata's business (tmsg.c:22106). 513 is the fixture's stand-in for
	// any refusal code; the value is not what this is about.
	for _, tt := range []struct {
		name string
		hex  string
		tail bool
	}{
		{"3.3.6.0", goldCreateRspNoMeta336, false},
		{"3.4.4.2", goldCreateRspNoMeta, true},
	} {
		got, err := EncodeCreateTbRsp(&CreateTableRsp{Code: 513}, tt.tail)
		if err != nil {
			t.Fatalf("EncodeCreateTbRsp of a refusal: %v", err)
		}
		if want := mustHex(t, tt.hex); !bytes.Equal(got, want) {
			t.Errorf("%s refusal\n got %x\nwant %x", tt.name, got, want)
		}
	}
}

// TestEncodeCreateTbBatchRsp pins the batch envelope: a varint count, then one scope per response
// (tEncodeSVCreateTbBatchRsp, tmsg.c:20641), and the responses keep their own index rather than being
// assumed to arrive in request order.
func TestEncodeCreateTbBatchRsp(t *testing.T) {
	full := mustHex(t, goldCreateBatchRsp)
	rsps, err := DecodeCreateTbBatchRsp(full, true)
	if err != nil {
		t.Fatalf("DecodeCreateTbBatchRsp: %v", err)
	}
	got, err := EncodeCreateTbBatchRsp(rsps, true)
	if err != nil {
		t.Fatalf("EncodeCreateTbBatchRsp: %v", err)
	}
	if !bytes.Equal(got, full) {
		t.Errorf("EncodeCreateTbBatchRsp()\n got %x\nwant %x", got, full)
	}

	// Out of order is legal, and the decoder has to be able to tell which response answers which
	// request from the bytes rather than the position.
	swapped, err := EncodeCreateTbBatchRsp([]CreateTableRsp{
		{Code: 513, Index: 1},
		{Code: 0, Index: 0, Meta: wantMeta()},
	}, true)
	if err != nil {
		t.Fatalf("EncodeCreateTbBatchRsp of a reordered batch: %v", err)
	}
	back, err := DecodeCreateTbBatchRsp(swapped, true)
	if err != nil {
		t.Fatalf("DecodeCreateTbBatchRsp of a reordered batch: %v", err)
	}
	if len(back) != 2 || back[0].Index != 1 || back[1].Index != 0 || back[1].Meta == nil {
		t.Errorf("reordered batch decoded as %+v", back)
	}

	// An empty batch is a message, not an error: the server that created nothing answers with a zero
	// count, and a caller must be able to tell that apart from a transport failure.
	none, err := EncodeCreateTbBatchRsp(nil, true)
	if err != nil {
		t.Fatalf("EncodeCreateTbBatchRsp(nil): %v", err)
	}
	if got, err := DecodeCreateTbBatchRsp(none, true); err != nil || len(got) != 0 {
		t.Errorf("the empty batch decoded as %+v, %v", got, err)
	}
}
