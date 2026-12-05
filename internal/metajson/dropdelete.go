// SPDX-License-Identifier: AGPL-3.0-or-later
// The drop and delete branches. Both are short: a dropped stable prints one name, a dropped table batch
// prints a list of them, and a delete prints the SQL statement the C rebuilds from the range the vnode
// applied. Ported from processDropSTable, processDropTable and processDeleteTable (clientRawBlockJson.c
// :931, :1007, :967).

package metajson

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/maczh/td-go/v2/internal/cjson"
	"github.com/maczh/td-go/v2/proto"
)

// dropStableJSON renders a TDMT_VND_DROP_STB record. The name is the one the request carries, which for
// this message the mnode writes already stripped -- no tNameFromString call, unlike an alter.
func dropStableJSON(req *proto.DropStbReq) *cjson.Value {
	json := cjson.NewObject()
	json.AddString("type", "drop")
	json.AddString("tableType", "super")
	json.AddString("tableName", req.Name)
	return json
}

// dropTableJSON renders a TDMT_VND_DROP_TABLE record, which always travels as a batch even when one table
// is dropped. The key is a list and there is no tableType: a drop of this kind names tables, not a shape.
func dropTableJSON(req *proto.DropTbBatchReq) (*cjson.Value, error) {
	json := cjson.NewObject()
	json.AddString("type", "drop")
	list := json.AddArray("tableNameList")
	if list == nil {
		return nil, ErrBadMeta
	}
	for _, name := range req.Names {
		list.AppendString(name)
	}
	return json, nil
}

// deleteSQLMaxLen is RAW_BLOCK_DELETE_SQL_LEN (clientRawBlockWrite.h:82), the stack buffer the C prints
// the statement into: two full table names, four column names, and room for the keywords around them.
const deleteSQLMaxLen = 2*271 + 4*65 + 128

// deleteJSON renders a TDMT_VND_DELETE record as the statement that would replay it.
func deleteJSON(req *proto.DeleteRes) (*cjson.Value, error) {
	sql, err := deleteSQL(req)
	if err != nil {
		return nil, err
	}
	json := cjson.NewObject()
	json.AddString("type", "delete")
	json.AddString("sql", sql)
	return json, nil
}

// deleteSQL is rawBlockBuildDeleteSql (clientRawBlockWrite.h:101). The bounds print as signed decimals,
// and the table name is the full one the record carries -- this branch does no stripping, so a delete
// against "acct.db.t" replays that way.
func deleteSQL(req *proto.DeleteRes) (string, error) {
	table, err := quoteIdent(req.TableFName, 2*271+3)
	if err != nil {
		return "", fmt.Errorf("metajson: delete table name: %w", err)
	}
	column, err := quoteIdent(req.TsColName, 2*65+3)
	if err != nil {
		return "", fmt.Errorf("metajson: delete timestamp column: %w", err)
	}
	sql := "delete from " + table + " where " + column + " >= " + strconv.FormatInt(req.SKey, 10) +
		" and " + column + " <= " + strconv.FormatInt(req.EKey, 10)
	if len(sql) >= deleteSQLMaxLen {
		// snprintf would have truncated the statement here; the C turns that into OUT_OF_BUFFER.
		return "", fmt.Errorf("%w: statement of %d bytes past the %d byte buffer", ErrBadMeta, len(sql), deleteSQLMaxLen)
	}
	return sql, nil
}

// quoteIdent is rawBlockQuoteIdent (clientRawBlockWrite.h:86): a backtick-quoted name whose own backticks
// are doubled, so server-supplied text cannot close the quote it is inside. An empty name is refused
// rather than printed as a pair of backticks, which would not parse.
func quoteIdent(name string, capacity int) (string, error) {
	if name == "" || capacity < 3 {
		return "", ErrBadName
	}
	var b strings.Builder
	b.WriteByte('`')
	for i := 0; i < len(name); i++ {
		size := 1
		if name[i] == '`' {
			size = 2
		}
		// Two bytes stay reserved for the closing backtick and the terminator.
		if b.Len()+size > capacity-2 {
			return "", ErrBadName
		}
		b.WriteByte(name[i])
		if name[i] == '`' {
			b.WriteByte('`')
		}
	}
	b.WriteByte('`')
	return b.String(), nil
}
