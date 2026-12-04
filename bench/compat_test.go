//go:build cgo && cgo_compat

package main

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/maczh/td-go/proto"
	"github.com/maczh/td-go/td"
	"github.com/maczh/td-go/tmq"
	aftmq "github.com/taosdata/driver-go/v3/af/tmq"
	ctmq "github.com/taosdata/driver-go/v3/common/tmq"
	_ "github.com/taosdata/driver-go/v3/taosSql"
	"os"
	"testing"
	"time"
)

// One body compares the native, WS and official C driver against actual storage.
// This nested module keeps libtaos out of the root dependency graph.
func TestThreeBackendCompatibility(t *testing.T) {
	if os.Getenv("TD_COMPAT") == "" {
		t.Skip("set TD_COMPAT=1 with libtaos available")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	native := os.Getenv("TD_COMPAT_NATIVE")
	if native == "" {
		native = "127.0.0.1:6030"
	}
	ws := os.Getenv("TD_COMPAT_WS")
	if ws == "" {
		ws = "127.0.0.1:6041"
	}
	c, e := td.Open(ctx, td.Config{Endpoints: []string{ws}, Native: []string{native}, User: "root", Password: "taosdata", NativeCompressThreshold: 1})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	host, port, e := splitAddr(native)
	if e != nil {
		t.Fatal(e)
	}
	ref, e := sql.Open("taosSql", fmt.Sprintf("root:taosdata@tcp(%s:%d)/", host, port))
	if e != nil {
		t.Fatal(e)
	}
	defer ref.Close()
	db := fmt.Sprintf("tdgo_compat_%d", time.Now().UnixNano()%1000000000)
	if _, e = c.Exec(ctx, "create database "+db+" vgroups 1"); e != nil {
		t.Fatal(e)
	}
	defer c.Exec(context.Background(), "drop database "+db)
	ts := time.Now().UnixMilli()
	for _, backend := range []string{"native", "ws", "cgo"} {
		t.Run(backend, func(t *testing.T) {
			table := db + "." + backend
			if _, e = c.Exec(ctx, "create table "+table+" (ts timestamp,v int,s varchar(20),n nchar(10),b bool)"); e != nil {
				t.Fatal(e)
			}
			text := fmt.Sprintf("insert into %s values(%d,42,'abc','你好',true)(%d,NULL,NULL,NULL,NULL)", table, ts, ts+1)
			switch backend {
			case "native":
				_, e = c.WriteRows(ctx, db, td.Batch{Table: backend, Rows: []td.Row{{ts, 42, "abc", "你好", true}, {ts + 1, nil, nil, nil, nil}}})
			case "ws":
				_, e = c.Exec(ctx, text)
			case "cgo":
				_, e = ref.ExecContext(ctx, text)
			}
			if e != nil {
				t.Fatal("write", e)
			}
			rows, e := c.Query(ctx, "select v,s,n,b from "+table+" order by ts")
			if e != nil {
				t.Fatal(e)
			}
			defer rows.Close()
			if !rows.Next(ctx) {
				t.Fatal(rows.Err())
			}
			v, _ := rows.Int(0)
			s, _ := rows.Str(1)
			n, _ := rows.Str(2)
			b, _ := rows.Bool(3)
			if v != 42 || s != "abc" || n != "你好" || !b {
				t.Fatal(v, s, n, b)
			}
			if !rows.Next(ctx) || !rows.IsNull(0) || !rows.IsNull(1) || !rows.IsNull(2) || !rows.IsNull(3) {
				t.Fatal("NULL round trip")
			}
			var count int
			if e = ref.QueryRowContext(ctx, "select count(*) from "+table).Scan(&count); e != nil || count != 2 {
				t.Fatal("CGO read", count, e)
			}
		})
	}
}

func TestTMQMatchesCGO(t *testing.T) {
	if os.Getenv("TD_COMPAT") == "" {
		t.Skip("set TD_COMPAT=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c, e := td.Open(ctx, td.Config{Endpoints: []string{"127.0.0.1:6041"}, User: "root", Password: "taosdata"})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	db := fmt.Sprintf("tdgo_tmqcmp_%d", time.Now().UnixNano()%1000000000)
	topic := db + "_topic"
	exec := func(s string) {
		t.Helper()
		if _, e := c.Exec(ctx, s); e != nil {
			t.Fatal(s, e)
		}
	}
	exec("create database " + db + " vgroups 1 wal_retention_period 3600")
	defer c.Exec(context.Background(), "drop database "+db)
	exec("create table " + db + ".t (ts timestamp,v int)")
	exec("create topic " + topic + " as select * from " + db + ".t")
	defer c.Exec(context.Background(), "drop topic "+topic)
	exec("insert into " + db + ".t values (now,42)")
	pure, e := tmq.Open(ctx, tmq.Config{Endpoints: []string{"127.0.0.1:6030"}, ServerVersion: c.ServerVersion(), User: "root", Password: "taosdata", GroupID: db + "_go", ResetOffset: proto.ResetEarliest})
	if e != nil {
		t.Fatal(e)
	}
	defer pure.Close()
	if e = pure.Subscribe(ctx, topic); e != nil {
		t.Fatal(e)
	}
	m, e := pure.Poll(ctx)
	if e != nil {
		t.Fatal(e)
	}
	got, e := m.Blocks[0].Row(0)
	if e != nil {
		t.Fatal(e)
	}
	ref, e := aftmq.NewConsumer(&ctmq.ConfigMap{"group.id": db + "_c", "auto.offset.reset": "earliest", "td.connect.ip": "127.0.0.1", "td.connect.user": "root", "td.connect.pass": "taosdata", "td.connect.port": "6030", "enable.auto.commit": "false"})
	if e != nil {
		t.Fatal(e)
	}
	defer ref.Close()
	if e = ref.Subscribe(topic, nil); e != nil {
		t.Fatal(e)
	}
	for ctx.Err() == nil {
		event := ref.Poll(500)
		if event == nil {
			continue
		}
		if data, ok := event.(*ctmq.DataMessage); ok {
			want := data.Value().([]*ctmq.Data)[0].Data[0]
			if got[0].(int64) != want[0].(time.Time).UnixMilli() || got[1] != want[1] {
				t.Fatalf("Go=%v CGO=%v", got, want)
			}
			return
		}
		if e, ok := event.(error); ok {
			t.Fatal(e)
		}
	}
	t.Fatal(ctx.Err())
}
