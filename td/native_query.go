package td

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/nodesmsg"
	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/types"
)

var nativeQueryID atomic.Uint64

func nextNativeQueryID() uint64 { return nativeQueryID.Add(1) }

func (c *Client) queryNative(ctx context.Context, sql string) (*Rows, error) {
	stmt, err := par.ParseSimpleSelect(sql)
	if err != nil {
		return nil, fmt.Errorf("td: native SELECT parse: %w", err)
	}
	if stmt.StateWindowColumn != "" {
		return nil, fmt.Errorf("td: 3.x native planner does not support STATE_WINDOW: %w", par.ErrOutsideNativeSubset)
	}
	n := c.native
	if n == nil {
		return nil, ErrNoNative
	}
	db := stmt.Database
	if db == "" {
		db = c.DB()
	}
	if db == "" {
		return nil, errors.New("td: native SELECT needs a database: qualify the table name, set Config.DB, or Use one")
	}

	n.mu.Lock()
	locked := true
	defer func() {
		if locked {
			n.mu.Unlock()
		}
	}()
	if err := n.ensure(ctx); err != nil {
		return nil, err
	}
	l, err := n.layout(ctx, db)
	if err != nil {
		return nil, err
	}
	meta, err := n.metaOf(ctx, l, stmt.Table)
	if err != nil {
		return nil, err
	}
	selected, err := selectColumns(stmt, meta)
	if err != nil {
		return nil, err
	}
	vg, err := l.Route(stmt.Table, n.mgmt)
	if err != nil {
		return nil, err
	}
	legacyPlan := n.version.Minor < 4
	root, outputDesc, err := makeTableScanPlan(n.acctID, db, stmt.Table, meta, selected, legacyPlan, stmt.StartKey, stmt.EndKey, stmt.OrderDesc)
	if err != nil {
		return nil, err
	}
	var sink []byte
	if legacyPlan {
		sink, err = nodesmsg.DispatchSinkLegacy(outputDesc)
	} else {
		sink, err = nodesmsg.DispatchSink(outputDesc)
	}
	if err != nil {
		return nil, err
	}
	planID := nextNativeQueryID()
	plan, err := (nodesmsg.Subplan{
		QueryID: planID, GroupID: 1, SubplanID: 1, SubplanType: nodesmsg.SubplanTypeScan,
		MsgType: int32(msgtype.SchQuery), Database: l.DBFName, User: n.tcfg.User,
		NodeID: vg.VGID, Endpoints: planEndpoints(vg.EpSet), InUse: vg.EpSet.InUse,
		ExecNodeTableNum: vg.NumOfTable, RootNode: root, DataSink: sink, Charset: "UTF-8",
		Legacy: legacyPlan,
	}).Encode()
	if err != nil {
		return nil, fmt.Errorf("td: encode native SELECT plan: %w", err)
	}
	ids := [4]uint64{nextNativeQueryID(), planID, nextNativeQueryID(), nextNativeQueryID()}
	fetchReq := proto.ResFetchReq{VGroupID: vg.VGID, SID: ids[0], QueryID: ids[1], TaskID: ids[2],
		ExecID: -1, ClientID: uint64(n.tscRid), Reset: true, Legacy: legacyPlan}
	dropReq := proto.TaskDropReq{VGroupID: vg.VGID, SID: ids[0], QueryID: ids[1], TaskID: ids[2],
		RefID: int64(ids[3]), ExecID: -1, ClientID: uint64(n.tscRid)}
	queryReq := proto.SubQueryReq{VGroupID: vg.VGID, SID: ids[0], QueryID: ids[1], TaskID: ids[2],
		RefID: int64(ids[3]), ExecID: -1, MsgMask: 1 << 3, TaskType: 0, NeedFetch: true,
		SQL: sql, Plan: plan, ClientID: uint64(n.tscRid), Legacy: n.version.Minor < 4}
	body, err := queryReq.Encode()
	if err != nil {
		return nil, err
	}
	conn, err := n.connForVgroup(ctx, vg)
	if err != nil {
		return nil, err
	}
	source, err := newNativeFetchSource(conn, fetchReq, dropReq)
	if err != nil {
		return nil, err
	}
	if n.hb != nil {
		activity, cancel := context.WithCancelCause(context.Background())
		source.activity = &nativeQueryActivity{
			ctx: activity, cancel: cancel,
			desc: proto.HbQueryDesc{SQL: sql, QueryID: planID, ReqRid: dropReq.RefID,
				StartTime: time.Now().UnixMilli(), FQDN: conn.Addr()},
			unregister: func() { n.queries.Delete(uint64(dropReq.RefID)) },
		}
		n.queries.Store(uint64(dropReq.RefID), source)
		var stop func()
		ctx, stop = source.activity.operationContext(ctx)
		defer stop()
	}
	n.mu.Unlock()
	locked = false
	rsp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.SchQuery), Body: body})
	if err != nil {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		return nil, errors.Join(fmt.Errorf("td: native SELECT query node: %w", err), source.Close())
	}
	if code := errs.FromWire(rsp.Code); code != errs.Success {
		if source.activity != nil {
			source.activity.unregister()
		}
		return nil, fmt.Errorf("td: native SELECT: %w", code)
	}
	queryRsp, err := proto.DecodeQueryTableRsp(rsp.Body)
	if err != nil {
		return nil, errors.Join(err, source.Close())
	}
	if code := errs.Code(queryRsp.Code); code != errs.Success {
		if source.activity != nil {
			source.activity.unregister()
		}
		if queryRsp.ExtendedError != "" {
			return nil, fmt.Errorf("td: native SELECT: %w: %s", code, queryRsp.ExtendedError)
		}
		return nil, fmt.Errorf("td: native SELECT: %w", code)
	}

	fields := make([]Field, len(selected))
	for i, col := range selected {
		fields[i] = Field{Name: col.Name, Type: col.Type, Bytes: int64(col.Bytes)}
	}
	return &Rows{src: source, fields: fields, precision: meta.Precision, row: -1, limit: stmt.Limit, limitSet: stmt.LimitSet}, nil
}

func selectColumns(stmt *par.SelectStatement, meta *proto.TableMeta) ([]proto.Schema, error) {
	if stmt.AllColumns {
		return append([]proto.Schema(nil), meta.Columns...), nil
	}
	selected := make([]proto.Schema, 0, len(stmt.Columns))
	for _, name := range stmt.Columns {
		found := false
		for _, col := range meta.Columns {
			if strings.EqualFold(col.Name, name) {
				selected = append(selected, col)
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("td: native SELECT column %q: %w", name, ErrColumn)
		}
	}
	return selected, nil
}

func planEndpoints(set transport.EpSet) []nodesmsg.Endpoint {
	out := make([]nodesmsg.Endpoint, len(set.Eps))
	for i, ep := range set.Eps {
		out[i] = nodesmsg.Endpoint{FQDN: ep.FQDN, Port: ep.Port}
	}
	return out
}

func makeTableScanPlan(accountID int32, db, table string, meta *proto.TableMeta, columns []proto.Schema, legacy bool, startKey, endKey *int64, orderDesc bool) ([]byte, []byte, error) {
	if len(columns) == 0 {
		return nil, nil, errors.New("td: native SELECT plan has no output columns")
	}
	tsIndex := -1
	for i, col := range meta.Columns {
		if col.Type == types.Timestamp {
			tsIndex = i
			break
		}
	}
	if tsIndex < 0 {
		return nil, nil, errors.New("td: native SELECT metadata has no primary timestamp")
	}
	// C assigns slots in logical output order, then orders physical targets by
	// column ID. The timestamp is appended when it is not selected; this keeps
	// its physical target available without changing the logical slot map.
	scanColumns := make([]proto.Schema, 0, len(columns)+1)
	scanSlotByCID := make(map[int16]int16, len(columns)+1)
	for _, col := range meta.Columns {
		if col.CID == meta.Columns[tsIndex].CID {
			scanSlotByCID[col.CID] = int16(len(scanColumns))
			scanColumns = append(scanColumns, col)
			continue
		}
		selected := false
		for _, output := range columns {
			if output.CID == col.CID {
				selected = true
				break
			}
		}
		if !selected {
			continue
		}
		if _, exists := scanSlotByCID[col.CID]; exists {
			continue
		}
		scanSlotByCID[col.CID] = int16(len(scanColumns))
		scanColumns = append(scanColumns, col)
	}
	scanBlockID := int64(0) // planPhysiCreater initializes nextDataBlockId to zero.
	scanSlots := make([]nodesmsg.SlotDesc, len(scanColumns))
	scanTargets := make([][]byte, len(scanColumns))
	scanRowSize := int32(0)
	for _, col := range scanColumns {
		i := int(scanSlotByCID[col.CID])
		precision := uint8(0)
		if col.Type == types.Timestamp {
			precision = uint8(meta.Precision)
		}
		dataType := nodesmsg.DataType{Type: int8(col.Type), Precision: precision, Bytes: col.Bytes}
		name := col.Name
		scanSlots[i] = nodesmsg.SlotDesc{SlotID: int16(i), DataType: dataType, Output: true}
		innerBlockID, innerSlotID := int64(-1), int16(-1)
		if legacy {
			// 3.3's parser-created scan ColumnNodes retain the C zero values; the
			// planner wraps them in a Target but does not bind their inner slot.
			innerBlockID, innerSlotID = 0, 0
		}
		isPrimaryTS := col.CID == 1 && col.Type == types.Timestamp
		columnNode := nodesmsg.ColumnNode{DataType: dataType, TableID: uint64(meta.TUID), Legacy: legacy, OldColumn: legacy,
			TableType: int8(meta.TableType), ColumnID: col.CID, ColumnType: nodesmsg.ColumnTypeColumn,
			Database: db, Table: table, TableAlias: table, Column: name,
			DataBlockID: innerBlockID, SlotID: innerSlotID, Alias: name, UserAlias: name,
			// parCreateColumnNode leaves PK metadata zero for a real table scan.
			TableHasPK: false, IsPK: false, IsPrimaryTS: isPrimaryTS, NumPKs: 0}
		// planPhysiCreater.addDataBlockSlots assigns physical scan ColumnNodes a
		// location in the scan output block. In 3.3 this field uses int16 on wire.
		if legacy {
			// Legacy ColumnNode slot IDs are int16, while current plans keep
			// the scan block and slot binding in TargetNode.
			columnNode.DataBlockID, columnNode.SlotID = scanBlockID, int16(i)
		}
		target, err := encodeScanTarget(columnNode, scanBlockID, int16(i), legacy)
		if err != nil {
			return nil, nil, err
		}
		scanTargets[i] = target
		scanRowSize += col.Bytes
	}
	// C sorts physical scan columns by column ID after assigning logical slots.
	for i := 0; i < len(scanColumns); i++ {
		for j := i + 1; j < len(scanColumns); j++ {
			if scanColumns[j].CID < scanColumns[i].CID {
				scanColumns[i], scanColumns[j] = scanColumns[j], scanColumns[i]
				scanTargets[i], scanTargets[j] = scanTargets[j], scanTargets[i]
			}
		}
	}
	scanDesc, err := (nodesmsg.DataBlockDesc{DataBlockID: scanBlockID, Legacy: legacy, TotalRowSize: scanRowSize,
		OutputRowSize: scanRowSize, Precision: uint8(meta.Precision), Slots: scanSlots}).Encode()
	if err != nil {
		return nil, nil, err
	}
	start, end := int64(-1<<63), int64(1<<63-1)
	if startKey != nil {
		start = *startKey
	}
	if endKey != nil {
		end = *endKey
	}
	seq := [2]uint8{1, 0}
	if orderDesc {
		seq = [2]uint8{0, 1}
	}
	scan, err := (nodesmsg.TableScan{Scan: nodesmsg.ScanNode{
		Physi:   nodesmsg.PhysiNode{OutputDesc: scanDesc, RequireDataOrder: nodesmsg.DataOrderNone, ResultDataOrder: 4},
		Columns: scanTargets, UID: uint64(meta.TUID), SUID: uint64(meta.SUID),
		PseudoColumns: [][]byte{}, Legacy: legacy,
		TableType: int8(meta.TableType), Name: nodesmsg.Name{Type: nodesmsg.NameTypeTable,
			AccountID: accountID, Database: db, Table: table}, OutputPrecision: 255,
	}, Attrs: nodesmsg.TableScanAttrs{ScanSeq: seq, StartKey: start,
		EndKey: end, Ratio: 1, DataRequired: 1}, LastScanType: 0}).Encode() // LAST_SCAN_NONE; scan type is the node kind.
	if err != nil {
		return nil, nil, err
	}
	identityScan := len(columns) == len(scanColumns)
	if identityScan {
		for i := range columns {
			if columns[i].CID != scanColumns[i].CID {
				identityScan = false
				break
			}
		}
	}
	if identityScan {
		return scan, scanDesc, nil
	}
	// Always project the scan output. C's logical Project is the layer that maps
	// SQL-visible columns onto the scan block slots; returning the scan directly
	// exposes physical scan ordering (which differs on 3.3).
	outputSlots := make([]nodesmsg.SlotDesc, len(columns))
	projections := make([][]byte, len(columns))
	outputSize := int32(0)
	for i, col := range columns {
		precision := uint8(0)
		if col.Type == types.Timestamp {
			precision = uint8(meta.Precision)
		}
		dt := nodesmsg.DataType{Type: int8(col.Type), Precision: precision, Bytes: col.Bytes}
		outputSlots[i] = nodesmsg.SlotDesc{SlotID: int16(i), DataType: dt, Output: true}
		inputSlot, ok := scanSlotByCID[col.CID]
		if !ok {
			return nil, nil, fmt.Errorf("td: native SELECT omitted scan column %q", col.Name)
		}
		ref := nodesmsg.ColumnNode{DataType: dt, TableID: uint64(meta.TUID), TableType: int8(meta.TableType), Legacy: legacy, OldColumn: legacy,
			ColumnID: col.CID, ColumnType: nodesmsg.ColumnTypeColumn, Database: db, Table: table,
			TableAlias: table, Column: col.Name, DataBlockID: scanBlockID, SlotID: inputSlot,
			Alias: col.Name, UserAlias: col.Name,
			IsPrimaryTS: col.CID == 1 && col.Type == types.Timestamp}
		projections[i], err = encodeScanTarget(ref, 1, int16(i), legacy)
		if err != nil {
			return nil, nil, err
		}
		outputSize += col.Bytes
	}
	outputDesc, err := (nodesmsg.DataBlockDesc{DataBlockID: 1, Legacy: legacy, TotalRowSize: outputSize,
		OutputRowSize: outputSize, Precision: uint8(meta.Precision), Slots: outputSlots}).Encode()
	if err != nil {
		return nil, nil, err
	}
	root, err := (nodesmsg.Project{Physi: nodesmsg.PhysiNode{OutputDesc: outputDesc,
		InputTSOrder: 1, OutputTSOrder: 1, RequireDataOrder: nodesmsg.DataOrderNone, ResultDataOrder: 4},
		Scan: scan, Projections: projections, Legacy: legacy}).Encode()
	return root, outputDesc, err
}

func encodeScanTarget(column nodesmsg.ColumnNode, blockID int64, slotID int16, legacy ...bool) ([]byte, error) {
	expr, err := column.Encode()
	if err != nil {
		return nil, err
	}
	old := len(legacy) > 0 && legacy[0]
	return (nodesmsg.TargetNode{DataBlockID: blockID, SlotID: slotID, Expr: expr, Legacy: old}).Encode()
}
