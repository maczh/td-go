package tmq_test

import (
	"context"
	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/td"
	"github.com/maczh/td-go/v2/tmq"
	"os"
	"testing"
	"time"
)

func TestLiveNativeConsumer(t *testing.T) {
	if os.Getenv("TD_LIVE") == "" {
		t.Skip("set TD_LIVE=1")
	}
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			sql, e := td.Open(ctx, td.Config{Endpoints: []string{live.Addr(t, ep)}, User: live.User(), Password: live.Pass()})
			if e != nil {
				t.Fatal(e)
			}
			defer sql.Close()
			db := live.DBName("tmq")
			topic := db + "_topic"
			exec := func(s string) {
				t.Helper()
				if _, e := sql.Exec(ctx, s); e != nil {
					t.Fatal(s, e)
				}
			}
			exec("create database " + db + " vgroups 1 wal_retention_period 3600")
			defer sql.Exec(context.Background(), "drop database "+db)
			exec("create table " + db + ".t (ts timestamp, v int)")
			exec("create topic " + topic + " as select * from " + db + ".t")
			defer sql.Exec(context.Background(), "drop topic "+topic)
			exec("insert into " + db + ".t values (now,42)")
			c, e := tmq.Open(ctx, tmq.Config{Endpoints: []string{live.NativeAddr(t, ep)}, ServerVersion: sql.ServerVersion(), User: live.User(), Password: live.Pass(), GroupID: db, ResetOffset: proto.ResetEarliest})
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			if e = c.Subscribe(ctx, topic); e != nil {
				t.Fatal("subscribe", e)
			}
			m, e := c.Poll(ctx)
			if e != nil {
				t.Fatal("poll", e)
			}
			if len(m.Blocks) == 0 {
				t.Fatal("no blocks")
			}
			v, e := m.Blocks[0].Row(0)
			if e != nil || v[1] != int32(42) {
				t.Fatalf("row=%v err=%v", v, e)
			}
			if e = c.Commit(ctx, m); e != nil {
				t.Fatal("commit", e)
			}
			if e = c.Seek(ctx, m.Topic, m.VGroup, m.Offset.Version); e != nil {
				t.Fatal("seek", e)
			}
		})
	}
}
