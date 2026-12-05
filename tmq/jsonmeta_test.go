// SPDX-License-Identifier: AGPL-3.0-or-later
// The dispatch of Message.JSONMeta. What each shape renders is proven beside the renderer itself, in
// internal/metajson; what this file proves is that a message reaches the branch its response type names --
// and that a message carrying rows reaches none of them, which is the case a consumer sees whenever the
// topic happens to include a data record.

package tmq

import (
	"errors"
	"testing"

	"github.com/maczh/td-go/v2/internal/metajson"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wire"
)

// msgHeadBytes is sizeof(SMsgHead), the four length bytes plus the vnode id the renderer steps over before
// it hands the rest of the payload to a request decoder.
const msgHeadBytes = 8

func testVersion(t *testing.T) proto.Version {
	t.Helper()
	v, err := proto.ParseVersion("3.4.4.2")
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// frame prepends the head that separates a metadata record from raw request bytes.
func frame(body []byte) []byte {
	e := wire.NewEncoder()
	e.U32(uint32(len(body) + msgHeadBytes))
	e.I32(7)
	e.Raw(body)
	return e.Bytes()
}

// dropStbMeta is the smallest record the renderer has a branch for, so the dispatch tests do not need the
// schema encoders that live with the renderer's own fixtures.
func dropStbMeta(name string) Meta {
	e := wire.NewEncoder()
	e.Start()
	e.CStr(name)
	e.I64(11) // suid
	e.End()
	return Meta{MsgType: msgtype.VndDropStb, Content: frame(e.Bytes())}
}

// normalTbMeta is one element of a data answer's auto-create list: a normal table whose only column is the
// timestamp. Unlike a metadata record, an element carries its own request scope and no head.
func normalTbMeta(name string) []byte {
	e := wire.NewEncoder()
	e.Start()
	e.I32v(0) // flags
	e.CStr(name)
	e.I64(21) // uid
	e.I64(0)  // btime
	e.I32(0)  // ttl
	e.I8(int8(types.Normal))
	e.I32(0) // comment length
	// One SSchema: the type, the primary-key flag, the width, the column id, the name.
	e.I32v(1)
	e.I32v(1)
	e.U8(uint8(types.Timestamp))
	e.I8(proto.ColIsKey)
	e.I32v(8)
	e.I16v(1)
	e.CStr("ts")
	e.I32(0) // the SQL text, which the renderer does not print
	// A codec list of no entries, which is how a table created without a COMPRESSION clause arrives.
	e.I32v(0)
	e.I32v(0)
	e.Bool(false) // no extended schema
	e.I64v(0)     // userId
	e.End()
	return e.Bytes()
}

func TestJSONMetaSingleRecord(t *testing.T) {
	m := &Message{
		resp:  proto.MqPollMeta,
		ver:   testVersion(t),
		Metas: []Meta{dropStbMeta("db.meters")},
	}
	got, err := m.JSONMeta()
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"type":"drop","tableType":"super","tableName":"db.meters"}`; got != want {
		t.Errorf("\n got %s\nwant %s", got, want)
	}
}

func TestJSONMetaBatch(t *testing.T) {
	// A record whose message type has no branch contributes nothing to the list, which is what lets a
	// batched answer mix the DDL a consumer replays with the ones it ignores.
	m := &Message{
		resp: proto.MqPollBatchMeta,
		ver:  testVersion(t),
		Metas: []Meta{
			dropStbMeta("db.a"),
			{MsgType: msgtype.VndCreateRsma, Content: frame([]byte("0123"))},
			dropStbMeta("db.b"),
		},
	}
	got, err := m.JSONMeta()
	if err != nil {
		t.Fatal(err)
	}
	want := `{"tmq_meta_version":"1.0","metas":[` +
		`{"type":"drop","tableType":"super","tableName":"db.a"},` +
		`{"type":"drop","tableType":"super","tableName":"db.b"}]}`
	if got != want {
		t.Errorf("\n got %s\nwant %s", got, want)
	}
}

func TestJSONMetaAutoCreate(t *testing.T) {
	m := &Message{
		resp:         proto.MqPollDataMeta,
		ver:          testVersion(t),
		CreateTables: [][]byte{normalTbMeta("n1")},
	}
	got, err := m.JSONMeta()
	if err != nil {
		t.Fatal(err)
	}
	want := `{"type":"create","tableType":"normal","tableName":"n1","columns":[` +
		`{"name":"ts","type":9,"isPrimarykey":true,"encode":"delta-i","compress":"lz4","level":"medium"}],` +
		`"tags":[]}`
	if got != want {
		t.Errorf("\n got %s\nwant %s", got, want)
	}
}

func TestJSONMetaWithoutMetadata(t *testing.T) {
	v := testVersion(t)
	// A data answer with no create requests has nothing to render even though it is a successful poll, and
	// a metadata answer whose record list came back empty is the same case.
	for _, tc := range []struct {
		name string
		msg  *Message
	}{
		{name: "rows", msg: &Message{resp: proto.MqPollData, ver: v}},
		{name: "meta with no records", msg: &Message{resp: proto.MqPollMeta, ver: v}},
		{name: "auto create with no requests", msg: &Message{resp: proto.MqPollDataMeta, ver: v}},
	} {
		if _, err := tc.msg.JSONMeta(); !errors.Is(err, metajson.ErrNothingToRender) {
			t.Errorf("%s: got %v, want ErrNothingToRender", tc.name, err)
		}
	}
}

func TestJSONMetaBadRecord(t *testing.T) {
	// A payload too short to hold its head is a malformed message rather than an absent branch, and one
	// that parses as a head but not as a request fails the same way.
	m := &Message{
		resp:  proto.MqPollMeta,
		ver:   testVersion(t),
		Metas: []Meta{{MsgType: msgtype.VndDropStb, Content: []byte("0123456")}},
	}
	if _, err := m.JSONMeta(); !errors.Is(err, metajson.ErrShortMeta) {
		t.Errorf("short record: got %v, want ErrShortMeta", err)
	}
	m.Metas = []Meta{{MsgType: msgtype.VndDropStb, Content: frame([]byte("01234567"))}}
	if _, err := m.JSONMeta(); err == nil {
		t.Error("a drop request with no name decoded")
	}
}
