package td

import (
	"context"
	"github.com/maczh/td-go/v3/internal/live"
	"os"
	"testing"
	"time"
)

func TestLiveNativeRawBlock(t *testing.T) {
	if os.Getenv("TD_LIVE") == "" {
		t.Skip("set TD_LIVE=1")
	}
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, sql, db := liveNative(t, ep, "vgroups 1")
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for _, s := range []string{"create table " + db + ".src (ts timestamp, v int, s varchar(20), n nchar(10))", "create table " + db + ".dst (ts timestamp, v int, s varchar(20), n nchar(10))", "insert into " + db + ".src values(now,42,'abc','你好')(now+1s,NULL,NULL,NULL)"} {
				if _, e := sql.Exec(ctx, s); e != nil {
					t.Fatal(e)
				}
			}
			rows, e := sql.Query(ctx, "select * from "+db+".src")
			if e != nil {
				t.Fatal(e)
			}
			defer rows.Close()
			block, done, e := rows.src.NextBlock(ctx)
			if e != nil || done {
				t.Fatal("block", done, e)
			}
			n, e := c.WriteRawBlock(ctx, db, "dst", nil, block)
			if e != nil || n != 2 {
				t.Fatal("write raw block", n, e)
			}
			result, e := sql.Query(ctx, "select v,s,n from "+db+".dst order by ts")
			if e != nil {
				t.Fatal(e)
			}
			defer result.Close()
			if !result.Next(ctx) {
				t.Fatal(result.Err())
			}
			v, _ := result.Int(0)
			s, _ := result.Str(1)
			text, _ := result.Str(2)
			if v != 42 || s != "abc" || text != "你好" {
				t.Fatal(v, s, text)
			}
			if !result.Next(ctx) || !result.IsNull(0) || !result.IsNull(1) || !result.IsNull(2) {
				t.Fatal("lost NULLs")
			}
		})
	}
}
