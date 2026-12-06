// SPDX-License-Identifier: AGPL-3.0-or-later
// The mnode-side super-table alter that TMQ hands over inside a create-stable record's alterOriData. The
// fixture is a real 3.3.6.0 frame rather than one this package built: the widths of the tail fields are the
// kind of fact a round-trip test cannot discover, since both sides of it would be wrong together.

package proto

import (
	"encoding/hex"
	"reflect"
	"testing"

	"github.com/maczh/td-go/v3/types"
	"github.com/maczh/td-go/v3/wire"
)

// goldAlterStb is the alterOriData of the TDMT_MND_CREATE_STB record a 3.3.6.0 dnode emitted for
// "alter stable <db>.meters add column ground int", captured off a live topic. It ends with hasTypeMod=1 and
// one modifier written as a fixed int32 (tmsg.c:1284), which is the whole reason it is kept: a reader that
// takes the modifier as SExtSchema takes it (an I32v) lands three bytes short of the end and then reads an
// offset that is not there.
const goldAlterStb = "8f00000021312e7464676f5f6d6574616a736f6e5f3438353932363133342e6d6574657273" +
	"00050100000004040000000767726f756e6400000000000000000000000000000000" +
	"004100000041616c74657220737461626c65207464676f5f6d6574616a736f6e5f3438353932363133" +
	"342e6d65746572732061646420636f6c756d6e2067726f756e6420696e740100000000"

func TestDecodeAlterStbReqLiveAddColumn(t *testing.T) {
	b, err := hex.DecodeString(goldAlterStb)
	if err != nil {
		t.Fatalf("fixture: %v", err)
	}
	r, err := DecodeAlterStbReq(b)
	if err != nil {
		t.Fatalf("DecodeAlterStbReq: %v", err)
	}
	// The name is the full table name the mnode stored, account prefix and all, which the renderer splits.
	if r.Name != "1.tdgo_metajson_485926134.meters" {
		t.Errorf("name %q", r.Name)
	}
	if r.AlterType != AlterAddColumn {
		t.Errorf("alterType %d, want %d", r.AlterType, AlterAddColumn)
	}
	want := []AlterField{{Name: "ground", Type: types.Int, Bytes: 4}}
	if !reflect.DeepEqual(r.Fields, want) {
		t.Errorf("fields %+v, want %+v", r.Fields, want)
	}
	if !reflect.DeepEqual(r.TypeMods, []int32{0}) {
		t.Errorf("type mods %v, want [0] read as the four bytes the encoder wrote", r.TypeMods)
	}
	// Nothing of this generation follows the modifiers: no txn id, no parents. A read past them is the
	// misalignment this fixture exists to catch, and d.End is what turns it into an error.
	if r.NumParents != 0 || len(r.ParentStbFNames) != 0 {
		t.Errorf("parents %d %v, want none", r.NumParents, r.ParentStbFNames)
	}
}

// TestDecodeAlterStbReqTypeModIsFixed states the width difference as its own case, since the live frame
// carries a single zero modifier -- the value where a varint and an int32 differ most legibly in length.
func TestDecodeAlterStbReqTypeModIsFixed(t *testing.T) {
	build := func(fixed bool, mods ...int32) []byte {
		e := wire.NewEncoder()
		e.Start()
		e.CStr("1.db.stb")
		e.I8(AlterAddColumn)
		e.I32(2)
		for _, name := range []string{"a", "b"} {
			e.U8(uint8(types.Int))
			e.I32(4)
			e.CStr(name)
		}
		e.I32(0) // ttl
		e.I32(0) // commentLen
		e.I64(0) // keep
		e.I32(0) // no sql
		e.I8(1)  // hasTypeMod
		for _, m := range mods {
			if fixed {
				e.I32(m)
			} else {
				e.I32v(m)
			}
		}
		e.End()
		return e.Bytes()
	}

	r, err := DecodeAlterStbReq(build(true, 3, 5))
	if err != nil {
		t.Fatalf("fixed modifiers: %v", err)
	}
	if !reflect.DeepEqual(r.TypeMods, []int32{3, 5}) {
		t.Errorf("type mods %v, want [3 5]", r.TypeMods)
	}

	// The same list at the width SExtSchema uses is not simply shorter, it is unreadable: two bytes cannot
	// hold two int32s, and the bound says so instead of consuming the tail of a later field.
	if _, err := DecodeAlterStbReq(build(false, 3, 5)); err == nil {
		t.Error("a varint modifier list was accepted as a fixed one")
	}
}

// TestDecodeAlterStbReqTxnIdTail covers the later generation, where the request continues past the modifiers
// with a transaction id (tmsg.c:1409). The value is not rendered, so what is asserted is only that a frame
// that carries it still decodes -- the tail reads are guarded on IsEnd precisely so that both shapes work.
func TestDecodeAlterStbReqTxnIdTail(t *testing.T) {
	e := wire.NewEncoder()
	e.Start()
	e.CStr("1.db.stb")
	e.I8(AlterAddColumn)
	e.I32(1)
	e.U8(uint8(types.Int))
	e.I32(4)
	e.CStr("c")
	e.I32(0)
	e.I32(0)
	e.I64(0)
	e.I32(0)
	e.I8(1)
	e.I32(7) // the modifier, fixed width
	e.I64(4242)
	e.End()
	r, err := DecodeAlterStbReq(e.Bytes())
	if err != nil {
		t.Fatalf("with a txn id behind it: %v", err)
	}
	if !reflect.DeepEqual(r.TypeMods, []int32{7}) {
		t.Fatalf("type mods %v, want [7]", r.TypeMods)
	}
}
