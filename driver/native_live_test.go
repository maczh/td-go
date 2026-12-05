package driver

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/td"
)

// TestLiveNativeDatabaseSQL exercises the public database/sql surface against taosd directly.
// It is opt-in because the native endpoint is normally only present in the repository's Docker setup.
func TestLiveNativeDatabaseSQL(t *testing.T) {
	if os.Getenv("TD_NATIVE_LIVE") == "" {
		t.Skip("set TD_NATIVE_LIVE=1 to run against a native TDengine endpoint")
	}
	addr := os.Getenv("TD_NATIVE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6230"
	}
	version := os.Getenv("TD_NATIVE_VERSION")
	if version == "" {
		version = "3.4.4.2.community"
	}
	dsn := fmt.Sprintf("root:taosdata@tcp(%s)/?serverVersion=%s", addr, version)
	db, err := sql.Open(DriverName, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("tdgo_sql_native_%d", time.Now().UnixNano())
	if _, err := db.ExecContext(ctx, "create database `"+name+"`"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "drop database `"+name+"`"); err != nil {
		t.Fatal(err)
	}
}

func TestLiveNativeDatabaseSQLQuery(t *testing.T) {
	if os.Getenv("TD_NATIVE_QUERY_LIVE") == "" {
		t.Skip("set TD_NATIVE_QUERY_LIVE=1; native query requires routable vnode addresses")
	}
	addr := os.Getenv("TD_NATIVE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6230"
	}
	version := os.Getenv("TD_NATIVE_VERSION")
	if version == "" {
		version = "3.4.4.2.community"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	name := fmt.Sprintf("tdgo_sql_native_q_%d", time.Now().UnixNano())
	ws, err := td.Open(ctx, td.Config{Endpoints: []string{"127.0.0.1:6241"}, User: "root", Password: "taosdata"})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	defer ws.Exec(ctx, "drop database `"+name+"`")
	for _, q := range []string{"create database `" + name + "`", "create table `" + name + "`.t (ts timestamp, v int)", "insert into `" + name + "`.t values ('2024-01-01 00:00:00', 7)"} {
		if _, err := ws.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open(DriverName, fmt.Sprintf("root:taosdata@tcp(%s)/%s?serverVersion=%s", addr, name, version))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	row := db.QueryRowContext(ctx, "select v from t")
	var got int64
	if err := row.Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != 7 {
		t.Fatalf("value=%d, want 7", got)
	}
}
