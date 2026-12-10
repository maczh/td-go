package td

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/rawblock"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/types"
)

func (c *Client) queryNativeShow(ctx context.Context, sql string) (*Rows, error) {
	stmt, err := par.ParseShow(sql)
	if err != nil {
		return nil, err
	}
	tables := map[string]string{
		"databases": "ins_databases", "dnodes": "ins_dnodes", "mnodes": "ins_mnodes",
		"stables": "ins_stables", "vgroups": "ins_vgroups", "users": "ins_users",
		"queries": "perf_queries", "connections": "perf_connections", "streams": "ins_streams",
	}
	table, ok := tables[stmt.Kind]
	if !ok || stmt.HasPattern {
		return nil, fmt.Errorf("td: native SHOW %s: %w", stmt.Kind, par.ErrOutsideNativeSubset)
	}
	systemDB := "information_schema"
	if strings.HasPrefix(table, "perf_") {
		systemDB = "performance_schema"
	}

	n := c.native
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.ensure(ctx); err != nil {
		return nil, err
	}
	metaBody := (&proto.TableInfoReq{DBFName: systemDB, TBName: table}).Encode()
	metaRsp, err := n.mnodeDo(ctx, msgtype.MndTableMeta, metaBody)
	if err != nil {
		return nil, err
	}
	if code := errs.FromWire(metaRsp.Code); code != errs.Success {
		return nil, code
	}
	meta, err := proto.DecodeTableMeta(metaRsp.Body)
	if err != nil {
		return nil, err
	}
	fields := make([]Field, len(meta.Columns))
	for i, col := range meta.Columns {
		fields[i] = Field{Name: col.Name, Type: col.Type, Bytes: int64(col.Bytes)}
	}
	req := proto.SystemRetrieveReq{Table: table, User: n.tcfg.User}
	if stmt.Kind == "stables" || stmt.Kind == "vgroups" {
		db := stmt.Database
		if db == "" {
			db = c.DB()
		}
		if db != "" {
			req.Database = n.qualified(db)
		}
	}
	return &Rows{src: &nativeShowSource{conn: n.mnode, req: req}, fields: fields, precision: types.Milli, row: -1}, nil
}

type nativeShowSource struct {
	conn nativeQueryConn
	req  proto.SystemRetrieveReq
	done bool
}

func (s *nativeShowSource) NextBlock(ctx context.Context) ([]byte, bool, error) {
	for !s.done {
		rsp, err := s.conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndSystableRetrieve), Body: s.req.Encode()})
		if err != nil {
			return nil, false, err
		}
		if code := errs.FromWire(rsp.Code); code != errs.Success {
			return nil, false, code
		}
		page, err := proto.DecodeSystemRetrieveRsp(rsp.Body)
		if err != nil {
			return nil, false, err
		}
		s.req.Handle, s.done = page.Handle, page.Completed
		if page.Block != nil {
			return rawblock.NormalizeNativeLengths(page.Block), false, nil
		}
		if s.req.Handle == 0 && !s.done {
			return nil, false, proto.ErrBadRetrieveRsp
		}
	}
	return nil, true, nil
}

func (s *nativeShowSource) Close() error {
	if s.req.Handle == 0 || s.done {
		s.done = true
		return nil
	}
	// The mnode system-table cursor has only a retrieve operation. Drain
	// the cursor so the server reaches completion even after an early Close.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	defer func() { s.done = true }()
	for !s.done {
		if _, _, err := s.NextBlock(ctx); err != nil {
			return err
		}
	}
	return nil
}
