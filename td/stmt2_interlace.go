package td

import (
	"context"
	"fmt"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/proto"
)

func (n *nativeSession) writeInterlaced(ctx context.Context, db string, batches []Batch) (int64, error) {
	const maxTables = 128
	var total int64
	for len(batches) != 0 {
		// Flush before a second bind to the same child. This preserves
		// last-write order and avoids submitting competing auto-creates.
		seen := make(map[string]bool)
		count := 0
		for _, batch := range batches[:min(len(batches), maxTables)] {
			if seen[batch.Table] {
				break
			}
			seen[batch.Table] = true
			count++
		}
		rows, err := n.writeInterlaceGroup(ctx, db, batches[:count])
		total += rows
		if err != nil {
			return total, err
		}
		batches = batches[count:]
	}
	return total, nil
}

func (n *nativeSession) writeInterlaceGroup(ctx context.Context, db string, batches []Batch) (int64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	l, err := n.layout(ctx, db)
	if err != nil {
		return 0, err
	}

	type group struct {
		vg      *proto.VgroupInfo
		batches []Batch
	}
	var groups []*group
	byID := make(map[int32]*group)
	for _, batch := range batches {
		vg, err := l.Route(batch.Table, n.mgmt)
		if err != nil {
			return 0, err
		}
		g := byID[vg.VGID]
		if g == nil {
			g = &group{vg: vg}
			byID[vg.VGID] = g
			groups = append(groups, g)
		}
		g.batches = append(g.batches, batch)
	}

	var total int64
	for _, g := range groups {
		frames := make([]proto.TableData, 0, len(g.batches))
		stables := make([]*proto.TableMeta, 0, len(g.batches))
		for _, batch := range g.batches {
			if err := ctx.Err(); err != nil {
				return total, err
			}
			frame, stable, _, err := n.frame(ctx, l, batch, false, true)
			if err != nil {
				return total, err
			}
			frames = append(frames, frame)
			stables = append(stables, stable)
		}
		rsp, scope, err := n.submitTables(ctx, g.vg, frames)
		if err != nil {
			// Invalidate the rejected routing or schema before the next Exec.
			// A multi-table response carries only an aggregate affected count.
			if scope != proto.RefreshNone {
				for _, batch := range g.batches {
					n.forgetMeta(db, batch, scope)
				}
			}
			return total, fmt.Errorf("td: interlaced submit to vgroup %d: %w", g.vg.VGID, err)
		}
		total += int64(rsp.AffectedRows)
		for _, created := range rsp.CreatedTables {
			if code := errs.FromWire(uint32(created.Code)); code != errs.Success {
				return total, fmt.Errorf("td: interlaced auto-create in vgroup %d: %w", g.vg.VGID, code)
			}
			for i, batch := range g.batches {
				if created.Meta != nil && created.Meta.TableName == batch.Table {
					n.cacheCreated(l, batch, &proto.SubmitRsp{CreatedTables: []proto.CreateTableRsp{created}}, stables[i])
					break
				}
			}
		}
	}
	return total, nil
}
