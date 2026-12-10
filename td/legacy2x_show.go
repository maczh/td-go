package td

import (
	"context"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

type legacyShowConn interface {
	Show(context.Context, uint8, string, string) (proto.LegacyShowRsp, error)
	ShowRows(context.Context, uint64) (proto.LegacyRetrieveRsp, error)
	FreeShow(context.Context, uint64) error
}

type legacyShowRows struct {
	conn    legacyShowConn
	handle  uint64
	columns []proto.LegacyField
}

func (c *Client2x) queryShow(ctx context.Context, sql string) (*Rows2x, error) {
	stmt, err := par.ParseShow(sql)
	if errors.Is(err, par.ErrOutsideNativeSubset) {
		return nil, fmt.Errorf("td: 2.x SHOW: %w", Err2xOutsideSubset)
	}
	if err != nil {
		return nil, err
	}
	kinds := map[string]uint8{
		"users": proto.LegacyShowUsers, "databases": proto.LegacyShowDBs,
		"tables": proto.LegacyShowTables, "dnodes": proto.LegacyShowDNodes,
		"mnodes": proto.LegacyShowMNodes, "vgroups": proto.LegacyShowVGroups,
		"stables": proto.LegacyShowStables, "connections": proto.LegacyShowConns,
		"queries": proto.LegacyShowQueries, "streams": proto.LegacyShowStreams,
	}
	kind := kinds[stmt.Kind]
	db := stmt.Database
	switch kind {
	case proto.LegacyShowTables, proto.LegacyShowStables, proto.LegacyShowVGroups:
		if db == "" {
			db = c.db
		}
		if db == "" {
			return nil, errors.New("td: 2.x SHOW needs a database")
		}
		db = c.qualifyDB(db)
	}
	conn, ok := c.conn.(legacyShowConn)
	if !ok {
		return nil, ErrClosed
	}
	rsp, err := conn.Show(ctx, kind, db, stmt.Pattern)
	if err != nil {
		return nil, err
	}
	fields := make([]Field, len(rsp.Columns))
	for i, col := range rsp.Columns {
		fields[i] = Field{Name: col.Name, Type: legacyTypeOf(col.Type), Bytes: int64(col.Bytes)}
	}
	return &Rows2x{show: &legacyShowRows{conn, rsp.QHandle, rsp.Columns},
		fields: fields, precision: types.Precision(rsp.Precision), row: -1}, nil
}
