// SPDX-License-Identifier: AGPL-3.0-or-later
// The JSON view of a metadata message, which is what a consumer that replays DDL reads.

package tmq

import (
	"github.com/maczh/td-go/v2/internal/metajson"
	"github.com/maczh/td-go/v2/proto"
)

// JSONMeta renders this message's metadata as the JSON string TDengine's own tmq_get_json_meta returns,
// byte for byte with what the C client produces for the same record. Use it to replay the DDL a topic
// carried: a create record names the table's columns and tags, an alter record names the field it changes,
// a drop record names the tables it removed, and a delete record carries the statement that would
// reproduce the range.
//
// The three shapes a consumer can ask about are handled the way the C handles them: a batched metadata
// answer becomes {"tmq_meta_version":"1.0","metas":[...]}, a single metadata record becomes its own
// object, and a data answer that carried auto-create requests becomes the record for the first of them,
// with the rest listed under createList.
//
// Four shapes answer an error instead of the partial string or NULL the C hands back, because a consumer
// that replays DDL cannot tell a record the renderer refused from a record that was never there: an alter
// of a child table's tags that carries a WHERE clause, since this driver decodes poll messages but not
// expression trees; a DECIMAL tag value, since the record gives a tag no type modifier to scale it by; a
// tag typed JSON whose bytes are an ordinary list; and a tag value list that disagrees with the name list.
func (m *Message) JSONMeta() (string, error) {
	switch m.resp {
	case proto.MqPollDataMeta:
		return metajson.AutoCreate(m.CreateTables)
	case proto.MqPollBatchMeta:
		records := make([]metajson.Record, 0, len(m.Metas))
		for _, meta := range m.Metas {
			records = append(records, metajson.Record{MsgType: meta.MsgType, Content: meta.Content})
		}
		return metajson.Batch(records, m.ver)
	case proto.MqPollMeta:
		if len(m.Metas) == 0 {
			return "", metajson.ErrNothingToRender
		}
		meta := m.Metas[0]
		return metajson.Meta(metajson.Record{MsgType: meta.MsgType, Content: meta.Content}, m.ver)
	default:
		// A message of rows has no metadata to render, which is what the C answers by refusing the call
		// outside its three accepted response kinds.
		return "", metajson.ErrNothingToRender
	}
}
