package td

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/nodesmsg"
	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/types"
)

func (c *Client) execNativeDelete(ctx context.Context, sql string) (int64, error) {
	stmt, err := par.ParseTimestampDelete(sql)
	if err != nil {
		return 0, errors.Join(par.ErrOutsideNativeSubset, err)
	}
	db := stmt.Database
	if db == "" {
		db = c.DB()
	}
	if db == "" {
		return 0, errors.New("td: native DELETE needs a database")
	}
	n := c.native
	n.mu.Lock()
	defer n.mu.Unlock()
	for i := 0; ; i++ {
		count, err := n.deleteOnce(ctx, sql, db, *stmt)
		scope := scopeOf(err)
		if scope == proto.RefreshNone || i+1 == proto.MaxRefreshAttempts {
			return count, err
		}
		n.forgetMeta(db, Batch{Table: stmt.Table}, scope)
	}
}

func (n *nativeSession) deleteOnce(ctx context.Context, sql, db string, stmt par.SelectStatement) (int64, error) {
	layout, err := n.layout(ctx, db)
	if err != nil {
		return 0, err
	}
	meta, err := n.metaOf(ctx, layout, stmt.Table)
	if err != nil {
		return 0, err
	}
	if (meta.TableType != types.Normal && meta.TableType != types.Child) || len(meta.Columns) == 0 ||
		meta.Columns[0].Type != types.Timestamp || !strings.EqualFold(meta.Columns[0].Name, "ts") {
		return 0, fmt.Errorf("td: native DELETE requires a table with primary timestamp ts: %w", par.ErrOutsideNativeSubset)
	}
	for _, schema := range meta.Columns[1:] {
		if schema.Flags&4 != 0 {
			return 0, fmt.Errorf("td: native DELETE with a secondary primary key: %w", par.ErrOutsideNativeSubset)
		}
	}
	if err := resolveStmtTsBounds(&stmt, meta.Precision); err != nil {
		return 0, err
	}
	start, end := int64(math.MinInt64), int64(math.MaxInt64)
	if stmt.StartKey != nil {
		start = *stmt.StartKey
	}
	if stmt.EndKey != nil {
		end = *stmt.EndKey
	}
	if start > end {
		return 0, nil
	}
	vg, err := layout.Route(stmt.Table, n.mgmt)
	if err != nil {
		return 0, err
	}
	legacy := !n.version.AtLeast34()
	scan, _, err := makeTableScanPlan(n.acctID, db, stmt.Table, meta, meta.Columns[:1], legacy, &start, &end, false)
	if err != nil {
		return 0, err
	}
	ts := meta.Columns[0]
	root, sink, err := nodesmsg.DeletePlan(scan, nodesmsg.ColumnNode{
		DataType: nodesmsg.DataType{Type: int8(ts.Type), Bytes: ts.Bytes, Precision: uint8(meta.Precision)},
		TableID:  uint64(meta.TUID), TableType: int8(meta.TableType), ColumnID: ts.CID,
		ColumnType: nodesmsg.ColumnTypeColumn, Database: db, Table: stmt.Table, TableAlias: stmt.Table,
		Column: ts.Name, Alias: ts.Name, UserAlias: ts.Name, IsPrimaryTS: true,
		Legacy: legacy, OldColumn: legacy,
	}, start, end)
	if err != nil {
		return 0, err
	}
	qid := nextNativeQueryID()
	plan, err := (nodesmsg.Subplan{
		QueryID: qid, GroupID: 1, SubplanID: 1, SubplanType: 4, MsgType: int32(msgtype.VndDelete),
		Database: layout.DBFName, User: n.tcfg.User, NodeID: vg.VGID, Endpoints: planEndpoints(vg.EpSet),
		InUse: vg.EpSet.InUse, RootNode: root, DataSink: sink, Charset: "UTF-8", Legacy: legacy,
	}).Encode()
	if err != nil {
		return 0, err
	}
	req := proto.DeleteReq{VGroupID: vg.VGID, SID: nextNativeQueryID(), QueryID: qid, TaskID: nextNativeQueryID(),
		ClientID: uint64(n.tscRid), SQL: sql, Plan: plan}
	conn, err := n.connForVgroup(ctx, vg)
	if err != nil {
		return 0, err
	}
	rsp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.VndDelete), Body: req.Encode(!legacy)})
	if err != nil {
		return 0, fmt.Errorf("td: native DELETE response: %w", err)
	}
	if code := errs.FromWire(rsp.Code); code != errs.Success {
		return 0, code
	}
	return proto.DecodeDeleteRsp(rsp.Body)
}
