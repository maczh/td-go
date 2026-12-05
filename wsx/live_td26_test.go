package wsx

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestLiveTDengine26RestWSHandshake(t *testing.T) {
	if os.Getenv("TD_LIVE") != "1" {
		t.Skip("set TD_LIVE=1 to run against TDengine 2.6")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := Dial(ctx, Config{Addr: env26("TD260_WS", "127.0.0.1:6341"), Path: "/rest/ws", User: "root", Password: "taosdata", DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	queryCtx, queryCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer queryCancel()
	r, err := c.Query(queryCtx, "select server_version()")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	name := "tdgo_ws26_probe"
	if _, err := c.Exec(queryCtx, "create database if not exists "+name); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(queryCtx, "create table "+name+".m (ts timestamp, v int)"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(queryCtx, "insert into "+name+".m values (now, 1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(queryCtx, "drop database "+name); err != nil {
		t.Fatal(err)
	}
}

func env26(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
