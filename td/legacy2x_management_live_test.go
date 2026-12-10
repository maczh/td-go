package td

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/proto"
)

func TestLiveLegacy2xShowAndDelete(t *testing.T) {
	addr := os.Getenv("TD260_MANAGEMENT_ADDR")
	if addr == "" {
		t.Skip("set TD260_MANAGEMENT_ADDR to a TDengine 2.6.0.12 test server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := Open2x(ctx, Config2x{Addr: addr, User: live.User(), Password: live.Pass()})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	db := live.DBName("manage2x")
	exec := func(sql string) int64 {
		t.Helper()
		n, err := c.Exec(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return n
	}
	exec("create database " + db)
	defer func() {
		if _, err := c.Exec(ctx, "drop database "+db); err != nil {
			t.Error(err)
		}
	}()
	if err := c.Use(ctx, db); err != nil {
		t.Fatal(err)
	}
	cols := []proto.LegacyField{{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8}, {Name: "val", Type: proto.LegacyTypeInt, Bytes: 4}}
	if err := c.CreateTable(ctx, "samples", cols); err != nil {
		t.Fatal(err)
	}
	tags := []proto.LegacyField{{Name: "site", Type: proto.LegacyTypeInt, Bytes: 4}}
	full, err := c.qualifyTable(db, "sensors")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.conn.CreateTable(ctx, full, cols, tags, false, ""); err != nil {
		t.Fatal(err)
	}
	ts := time.Now().Add(-time.Minute).UnixMilli()
	for _, dest := range []string{"samples", "one using sensors tags (1)", "two using sensors tags (2)"} {
		exec(fmt.Sprintf("insert into %s values (%d, 1) (%d, 2) (%d, 3)", dest, ts, ts+1, ts+2))
	}
	for _, query := range []string{"show databases", "show " + db + ".tables like 's%'", "show stables", "show vgroups",
		"show dnodes", "show mnodes", "show connections", "show queries", "show streams"} {
		rows, err := c.Query(ctx, query)
		if err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		for rows.Next(ctx) {
			if len(rows.Values()) != len(rows.Fields()) {
				t.Fatalf("%s: mismatched schema", query)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := c.Query(ctx, "show tables")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := rows.Close(); err != nil {
			t.Fatalf("close SHOW %d: %v", i, err)
		}
	}
	for _, target := range []string{"samples", "sensors"} {
		got := exec(fmt.Sprintf("delete from %s.%s where ts > %d and ts <= %d", db, target, ts, ts+1))
		want := int64(1)
		if target == "sensors" {
			want = 2
		}
		if got != want {
			t.Errorf("DELETE FROM %s: affected %d, want %d", target, got, want)
		}
	}
	for _, target := range []string{"samples", "one", "two"} {
		rows, err := c.Query(ctx, "select val from "+target+" order by ts")
		if err != nil {
			t.Fatal(err)
		}
		var vals []any
		for rows.Next(ctx) {
			vals = append(vals, rows.Values()[0])
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if want := []any{int32(1), int32(3)}; !reflect.DeepEqual(vals, want) {
			t.Errorf("%s: selected %#v, want %#v", target, vals, want)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLiveLegacy2xSubscriptionCancellation(t *testing.T) {
	addr := os.Getenv("TD260_MANAGEMENT_ADDR")
	if addr == "" {
		t.Skip("set TD260_MANAGEMENT_ADDR to a TDengine 2.6.0.12 test server")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg := Config2x{Addr: addr, User: live.User(), Password: live.Pass()}
	writer, err := Open2x(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	db := live.DBName("subscribe2x")
	if _, err := writer.Exec(ctx, "create database "+db); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := writer.Exec(ctx, "drop database "+db); err != nil {
			t.Error(err)
		}
	}()
	if err := writer.Use(ctx, db); err != nil {
		t.Fatal(err)
	}
	if err := writer.CreateTable(ctx, "feed", []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8}, {Name: "val", Type: proto.LegacyTypeInt, Bytes: 4},
	}); err != nil {
		t.Fatal(err)
	}
	cfg.DB = db
	reader, err := Open2x(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ts := time.Now().Add(-time.Minute).UnixMilli()
	insert := func(stamp int64, val int) error {
		_, err := writer.Exec(ctx, fmt.Sprintf("insert into feed values (%d, %d)", stamp, val))
		return err
	}
	if err := insert(ts, 1); err != nil {
		t.Fatal(err)
	}
	subctx, stop := context.WithCancel(ctx)
	defer stop()
	var seen []any
	err = reader.Subscribe(subctx, "select ts, val from feed", 20*time.Millisecond, func(_ context.Context, fields []Field, vals []any) error {
		if len(fields) != 2 || len(vals) != 2 {
			return fmt.Errorf("subscription schema mismatch: %v %v", fields, vals)
		}
		seen = append(seen, vals[1])
		switch len(seen) {
		case 1:
			return insert(ts+1, 2)
		case 2:
			stop()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(seen, []any{int32(1), int32(2)}) {
		t.Fatalf("subscription delivered %v and returned %v", seen, err)
	}
	if err := reader.Ping(ctx); err != nil {
		t.Fatalf("after canceled callback: %v", err)
	}
}
