// SPDX-License-Identifier: AGPL-3.0-or-later
// Package metajson renders a TMQ metadata record as the JSON string tmq_get_json_meta returns.
//
// The C builds these strings with cJSON, so this package reuses the port of that printer in
// internal/cjson rather than encoding with encoding/json: the two differ in ways a consumer can see --
// number formatting, key order, and what a NaN prints as. Everything here is a transcription of
// source/client/src/clientRawBlockJson.c, and the shapes it produces are what the mnode's own DDL
// statements look like replayed: a create record names its columns and tags, an alter record names the
// one field it changes, and a delete record carries the SQL that would reproduce the range.
//
// Three entry points, because a consumer sees three kinds of answer: Meta for one metadata record,
// Batch for the wrapper a batched answer carries, and AutoCreate for the table requests that ride along
// with rows.
package metajson

import (
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/internal/cjson"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// ErrBadMeta reports a record that cannot be rendered. The C answers the same cases by leaving the string
// NULL, which driver-go's user sees as no metadata; this driver reports an error, because a consumer that
// replays DDL cannot tell a refused record apart from a missing one otherwise.
var ErrBadMeta = errors.New("metajson: metadata record cannot be rendered")

// ErrShortMeta reports a payload that does not even carry the message head every record starts with.
var ErrShortMeta = errors.New("metajson: metadata record is shorter than its message head")

// ErrNothingToRender reports a record this renderer has no branch for -- an unknown message type, or a
// create-table batch whose first request is neither a child nor a normal table. The C logs the first case
// and prints nothing for both.
var ErrNothingToRender = errors.New("metajson: no JSON for this metadata record")

// msgHeadBytes is sizeof(SMsgHead), the length and vnode id every vnode request is prefixed with. Each
// process* function in the C skips these eight bytes before it decodes.
const msgHeadBytes = 8

// metaVersion is TMQ_META_VERSION (clientRawBlockJson.c:29), the version key a batched answer carries.
const metaVersion = "1.0"

// Record is one metadata message: which vnode request it holds, and the bytes of that request still
// wearing its message head.
type Record struct {
	MsgType msgtype.Type
	Content []byte
}

// Meta renders one metadata record. v is the server version: the create-stable decoder needs it to pick
// the layout of the roll-up parameters that trail its schema, and the alter-table renderer needs it to
// choose which actions print a body at all -- 3.3 renders the two deprecated set-tag forms flat, 3.4
// dropped those cases.
func Meta(r Record, v proto.Version) (string, error) {
	obj, err := simpleRecord(r, v)
	if err != nil {
		return "", err
	}
	if obj == nil {
		return "", ErrNothingToRender
	}
	return printJSON(obj)
}

// Batch wraps a batched metadata answer in the object the C prints for it: a version key and one entry
// per record that rendered. A record with no branch drops out of the list without failing the batch,
// which is what processBatchMetaToJson does with the NULL it gets back.
func Batch(records []Record, v proto.Version) (string, error) {
	json := cjson.NewObject()
	json.AddString("tmq_meta_version", metaVersion)
	metas := json.AddArray("metas")
	if metas == nil {
		return "", ErrBadMeta
	}
	for _, r := range records {
		obj, err := simpleRecord(r, v)
		if err != nil {
			return "", err
		}
		if obj == nil {
			continue
		}
		if !metas.Append(obj) {
			return "", ErrBadMeta
		}
	}
	return printJSON(json)
}

// AutoCreate renders the table requests that ride along with a data answer, which is the shape a consumer
// sees when a topic was created with auto.create.tbl=1 and rows arrive for a table the stable did not
// know. Only the first request is rendered as the record itself; the rest follow it in createList, and the
// whole call fails if any of them is not a child or a normal table.
func AutoCreate(reqs [][]byte) (string, error) {
	if len(reqs) == 0 {
		return "", fmt.Errorf("%w: a data answer with no create request", ErrNothingToRender)
	}
	parsed := make([]proto.CreateTableMeta, 0, len(reqs))
	for i, b := range reqs {
		m, err := proto.DecodeCreateTableMeta(b)
		if err != nil {
			return "", fmt.Errorf("metajson: auto create %d: %w", i, err)
		}
		// The check runs over every request before any of them is rendered, and it is narrower than the
		// one processCreateTable makes: a virtual table of either kind is refused here.
		if m.Kind != types.Child && m.Kind != types.Normal {
			return "", fmt.Errorf("%w: auto-created table %d is type %d", ErrBadMeta, i, m.Kind)
		}
		parsed = append(parsed, *m)
	}

	var (
		obj *cjson.Value
		err error
	)
	switch parsed[0].Kind {
	case types.Normal:
		obj, err = createTableJSON(parsed[0].Columns, nil, parsed[0].ExtTypeMods, parsed[0].Name,
			types.Normal, false, nil, &parsed[0].ColCmpr)
	case types.Child:
		obj, err = childTableJSON(parsed, len(parsed))
	}
	if err != nil {
		return "", err
	}
	return printJSON(obj)
}

// simpleRecord is processSimpleMeta: the dispatch on the message type the record claims to be. It answers
// a nil object, and no error, for a type with no branch, which is how the C leaves its out-parameter.
func simpleRecord(r Record, v proto.Version) (*cjson.Value, error) {
	if len(r.Content) < msgHeadBytes {
		return nil, fmt.Errorf("%w: %d bytes, the head alone is %d", ErrShortMeta, len(r.Content), msgHeadBytes)
	}
	body := r.Content[msgHeadBytes:]
	switch r.MsgType {
	case msgtype.VndCreateStb:
		req, err := proto.DecodeCreateStbReq(body, v)
		if err != nil {
			return nil, err
		}
		obj, err := createTableJSON(req.Columns, req.Tags, req.ExtTypeMods, req.Name,
			types.Super, req.VirtualStb, nil, &req.ColCmpr)
		if err != nil {
			return nil, err
		}
		if err := addBaseOn(obj, req.NumParents, req.ParentStbFNames, req.OwnColStart, req.OwnTagStart); err != nil {
			return nil, err
		}
		return obj, nil
	case msgtype.VndAlterStb:
		// An alter of a stable is stored as a create-stable record whose alterOriData holds the serialized
		// SMAlterStbReq, so the outer message is decoded to reach the inner one.
		req, err := proto.DecodeCreateStbReq(body, v)
		if err != nil {
			return nil, err
		}
		if len(req.AlterOriData) == 0 {
			return nil, fmt.Errorf("%w: an alter record with no alter data", ErrBadMeta)
		}
		alt, err := proto.DecodeAlterStbReq(req.AlterOriData)
		if err != nil {
			return nil, err
		}
		return alterStableJSON(alt)
	case msgtype.VndDropStb:
		req, err := proto.DecodeDropStbReq(body)
		if err != nil {
			return nil, err
		}
		return dropStableJSON(req), nil
	case msgtype.VndCreateTable:
		reqs, err := proto.DecodeCreateTableMetas(body)
		if err != nil {
			return nil, err
		}
		if len(reqs) == 0 {
			return nil, nil
		}
		switch reqs[0].Kind {
		case types.Child, types.VirtualCh:
			return childTableJSON(reqs, len(reqs))
		case types.Normal, types.Virtual:
			// A virtual normal table is the only case where the renderer's isVirtual flag comes out true,
			// and it is derived from the type rather than stored on the request.
			return createTableJSON(reqs[0].Columns, nil, reqs[0].ExtTypeMods, reqs[0].Name,
				reqs[0].Kind, reqs[0].Kind != types.Normal, &reqs[0].ColRefs, &reqs[0].ColCmpr)
		default:
			// A stable in a create-table batch renders as nothing at all.
			return nil, nil
		}
	case msgtype.VndAlterTable:
		req, err := proto.DecodeAlterTbReq(body)
		if err != nil {
			return nil, err
		}
		return alterTableJSON(req, v)
	case msgtype.VndDropTable:
		req, err := proto.DecodeDropTbBatchReq(body)
		if err != nil {
			return nil, err
		}
		return dropTableJSON(req)
	case msgtype.VndDelete:
		req, err := proto.DecodeDeleteRes(body)
		if err != nil {
			return nil, err
		}
		return deleteJSON(req)
	default:
		return nil, nil
	}
}

// printJSON renders the tree. internal/cjson refuses only what cJSON itself refuses -- a container that
// was never closed -- so a false answer here means the renderer lost an object it had started.
func printJSON(v *cjson.Value) (string, error) {
	if v == nil {
		return "", ErrNothingToRender
	}
	out, ok := v.Print()
	if !ok {
		return "", ErrBadMeta
	}
	return out, nil
}
