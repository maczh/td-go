package td

import (
	"context"
	"github.com/maczh/td-go/v3/internal/live"
	"github.com/maczh/td-go/v3/types"
	"os"
	"testing"
	"time"
)

func TestLiveNativeStructuredDDL(t *testing.T) {
	if os.Getenv("TD_LIVE") == "" {
		t.Skip("set TD_LIVE=1")
	}
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "vgroups 1")
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			s := Stable{Name: "meters", Columns: []DDLField{{Name: "ts", Type: types.Timestamp, Bytes: 8}, {Name: "v", Type: types.Int, Bytes: 4}}, Tags: []DDLField{{Name: "site", Type: types.Int, Bytes: 4}, {Name: "region", Type: types.Int, Bytes: 4}}}
			if e := c.CreateStable(ctx, db, s); e != nil {
				t.Fatal("create stable", e)
			}
			if e := c.CreateTagIndex(ctx, db, s.Name, "region", "region_idx"); e != nil {
				t.Fatal("create index", e)
			}
			if _, e := c.WriteRows(ctx, db, Batch{Table: "d1", Stable: s.Name, Tags: []any{1, 2}, Rows: []Row{{time.Now(), 42}}}); e != nil {
				t.Fatal("write", e)
			}
			rows, e := sql.Query(ctx, "select v from "+db+".d1")
			if e != nil {
				t.Fatal(e)
			}
			defer rows.Close()
			if !rows.Next(ctx) {
				t.Fatal("no written row", rows.Err())
			}
			v, e := rows.Int(0)
			if e != nil || v != 42 {
				t.Fatal(v, e)
			}
			if e = c.DropTable(ctx, db, "d1", false); e != nil {
				t.Fatal("drop child", e)
			}
			if e = c.DropTable(ctx, db, s.Name, false); e != nil {
				t.Fatal("drop stable", e)
			}
		})
	}
}
