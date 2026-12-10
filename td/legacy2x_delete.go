package td

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

func (c *Client2x) execDelete(ctx context.Context, sql string) (int64, error) {
	stmt, err := par.ParseTimestampDelete(sql)
	if errors.Is(err, par.ErrOutsideNativeSubset) {
		return 0, fmt.Errorf("td: 2.x DELETE requires a primary timestamp predicate: %w", Err2xOutsideSubset)
	}
	if err != nil {
		return 0, err
	}
	full, err := c.qualifyTable(stmt.Database, stmt.Table)
	if err != nil {
		return 0, err
	}
	meta, err := c.conn.TableMeta(ctx, full, false, nil)
	if err != nil {
		return 0, err
	}
	if len(meta.Columns) == 0 || meta.Columns[0].Type != proto.LegacyTypeTime || !strings.EqualFold(meta.Columns[0].Name, "ts") {
		return 0, fmt.Errorf("td: 2.x DELETE expects the primary timestamp named ts: %w", Err2xOutsideSubset)
	}
	if err := resolveStmtTsBounds(stmt, types.Precision(meta.Precision)); err != nil {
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
	stable := meta.TableType == proto.LegacyTableSuper
	groups := []proto.LegacyVgroup{{ID: meta.VGroupID}}
	if stable {
		groups, err = c.legacySelectVgroups(ctx, full)
		if err != nil {
			return 0, err
		}
	}
	block := proto.EncodeLegacyDeleteBlk(meta.Uid, meta.Tid, meta.SVersion, start, end, stable)
	var total int64
	for _, vg := range groups {
		rsp, err := c.conn.Submit(ctx, vg.ID, [][]byte{block})
		if err != nil {
			return total, err
		}
		if rsp.Code != 0 {
			return total, &proto.LegacyRPCError{Code: rsp.Code}
		}
		total += int64(rsp.AffectedRows)
	}
	return total, nil
}
