package rest

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestLiveTDengine26REST(t *testing.T) {
	if os.Getenv("TD_LIVE") != "1" {
		t.Skip("set TD_LIVE=1 to run against TDengine 2.6")
	}
	c := &Client{BaseURL: env("TD260_REST", "http://127.0.0.1:6341"), User: env("TD_USER", "root"), Password: env("TD_PASS", "taosdata")}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	r, err := c.Query(ctx, "select server_version()")
	if err != nil {
		t.Fatal(err)
	}
	if r.Rows != 1 || len(r.Data) != 1 {
		t.Fatalf("response=%+v", r)
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
