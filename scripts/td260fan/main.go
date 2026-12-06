// Command td260fan verifies the TDengine 2.x super-table projection fan-out:
// Open2x -> CM_TABLE_META (stable) -> CM_TABLES_META vgroup list -> one
// CM_QUERY per vnode group -> sequential CM_FETCH legs over one session.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/td"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	c, err := td.Open2x(ctx, td.Config2x{
		Addr: env("TD260FAN_NATIVE", "127.0.0.1:6430"), User: "root", Password: "taosdata",
		DB: env("TD260FAN_DB", "tdgo_fan6"), App: "td260fan",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer c.Close()
	fmt.Printf("connected %s server=%s acct=%s\n", c.ServerVersion(), c.ServerVersion(), c.AccountID())

	if err := run(ctx, c, "select tbname, ts, cur from m6", 9); err != nil {
		fmt.Fprintln(os.Stderr, "fan-out failed:", err)
		os.Exit(1)
	}
	if err := run(ctx, c, "select ts, vol from m6", 9); err != nil {
		fmt.Fprintln(os.Stderr, "fan-out without tbname failed:", err)
		os.Exit(1)
	}
	// The subset refuses forms that need the C client's global merge.
	for _, sql := range []string{"select tbname, ts from m6 limit 3", "select ts from m6 order by ts desc"} {
		if _, err := c.Query(ctx, sql); !errors.Is(err, td.Err2xOutsideSubset) {
			fmt.Fprintf(os.Stderr, "%q: got %v, want Err2xOutsideSubset\n", sql, err)
			os.Exit(1)
		}
		fmt.Printf("%-45s rejected outside subset OK\n", sql)
	}
	fmt.Println("FAN-OUT OK")
}

func run(ctx context.Context, c *td.Client2x, sql string, want int) error {
	rows, err := c.Query(ctx, sql)
	if err != nil {
		return fmt.Errorf("%q: query: %w", sql, err)
	}
	fmt.Printf("fields: %v\n", rows.Fields())
	n := 0
	for rows.Next(ctx) {
		fmt.Printf("  %v\n", rows.Values())
		n++
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%q: iterate: %w", sql, err)
	}
	if n != want {
		return fmt.Errorf("%q: got %d rows, want %d", sql, n, want)
	}
	fmt.Printf("%q -> %d rows, %d fetches\n\n", sql, n, rows.Fetches())
	return nil
}
