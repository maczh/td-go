package td

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// Subscribe polls new timestamps from a normal or child table on this 2.x
// session. The SELECT must project ts first (or use *) and may restrict the
// timestamp range. The handler runs in timestamp order and receives the same
// fields and values as Query. Returning an error stops polling. A caller that
// needs to resume can persist the last handled timestamp and put it in WHERE.
// The subscription occupies the session until ctx or the handler stops it.
func (c *Client2x) Subscribe(ctx context.Context, sql string, interval time.Duration, handle func(context.Context, []Field, []any) error) error {
	if err := c.Err(); err != nil {
		return err
	}
	if interval <= 0 || handle == nil {
		return errors.New("td: subscription needs a positive interval and row handler")
	}
	stmt, err := par.ParseSimpleSelect(sql)
	if err != nil {
		return err
	}
	if stmt.Scalar != nil || len(stmt.Aggs) != 0 || len(stmt.GroupBy) != 0 || len(stmt.PartitionBy) != 0 ||
		stmt.IntervalSet || stmt.SessionGap != "" || stmt.StateWindowColumn != "" || stmt.FillSet ||
		stmt.LimitSet || stmt.OffsetSet || stmt.OrderDesc || stmt.OrderBy && !strings.EqualFold(stmt.OrderColumn, "ts") ||
		!stmt.AllColumns && (len(stmt.Columns) == 0 || !strings.EqualFold(stmt.Columns[0], "ts")) {
		return fmt.Errorf("td: subscription needs an ascending timestamp projection: %w", Err2xOutsideSubset)
	}
	full, err := c.qualifyTable(stmt.Database, stmt.Table)
	if err != nil {
		return err
	}
	meta, err := c.conn.TableMeta(ctx, full, false, nil)
	if err != nil {
		return err
	}
	if meta.TableType == proto.LegacyTableSuper || len(meta.Columns) == 0 ||
		meta.Columns[0].Type != proto.LegacyTypeTime || !strings.EqualFold(meta.Columns[0].Name, "ts") {
		return fmt.Errorf("td: subscription needs a table with primary timestamp ts: %w", Err2xOutsideSubset)
	}
	if err := resolveStmtTsBounds(stmt, types.Precision(meta.Precision)); err != nil {
		return err
	}
	stmt.StartTextSet, stmt.EndTextSet = false, false
	stmt.OrderBy, stmt.OrderColumn = true, "ts"

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		poll := *stmt
		rows, err := c.querySelectRetry(ctx, sql, &poll, full, 0)
		if err != nil {
			return err
		}
		finished, err := handleSubscriptionRows(ctx, stmt, rows, handle)
		if finished || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func handleSubscriptionRows(ctx context.Context, stmt *par.SelectStatement, rows *Rows2x, handle func(context.Context, []Field, []any) error) (done bool, retErr error) {
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for rows.Next(ctx) {
		values := rows.Values()
		if len(values) == 0 {
			return false, Err2xWireFormat
		}
		ts, ok := values[0].(int64)
		if !ok {
			return false, fmt.Errorf("td: invalid subscription timestamp: %w", Err2xWireFormat)
		}
		if err := handle(ctx, rows.Fields(), values); err != nil {
			return false, err
		}
		if ts == math.MaxInt64 || stmt.EndKey != nil && ts >= *stmt.EndKey {
			return true, nil
		}
		next := ts + 1
		stmt.StartKey = &next
	}
	return false, rows.Err()
}
