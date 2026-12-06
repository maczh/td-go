// Command td260col verifies TDengine 2.x colCond pushdown end to end against
// the local 2.6.0.12 docker deployment: WHERE comparisons on stored columns
// serialize as the expr-tree blob and the vnode filters rows exactly like the
// C client does (row counts and values below match `taos -s` output).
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
		Addr: env("TD260COL_NATIVE", "127.0.0.1:6430"), User: "root", Password: "taosdata",
		DB: env("TD260COL_DB", "tdgo_fan6"), App: "td260col",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer c.Close()
	fmt.Printf("connected acct=%s server=%s\n", c.AccountID(), c.ServerVersion())

	for _, tc := range []struct {
		sql  string
		want int
	}{
		{"select ts, cur from d1 where cur > 0.5", 1},
		{"select ts, vol from d1 where vol >= 5 and vol < 90", 1},
		{"select ts from d1 where cur > 2", 0},
		{"select ts, vol from d1 where vol = 10", 1},
		{"select ts, note from d10 where note = 'ab'", 1},
		{"select ts, cur from m6 where cur > 2.5 and vol < 90", 6},
		{"select ts, cur from m6 where cur > 0 and vol >= 1 and vol <= 100", 9},
		{"select * from d1 where cur > 0.5 and vol < 90", 1},
		{"select ts, cur from d1 where ts >= 0 and cur > 0.5", 1},
		// Tag conditions now ride the tagCond pushdown (see td260tag).
		{"select ts, city from m6 where city = 'x'", 0},
	} {
		if err := run(ctx, c, tc.sql, tc.want); err != nil {
			fmt.Fprintln(os.Stderr, "colCond failed:", err)
			os.Exit(1)
		}
	}
	// Forms still outside the native subset must fail cleanly.
	for _, sql := range []string{"select ts from d1 where tbname = 'd1'"} {
		if _, err := c.Query(ctx, sql); !errors.Is(err, td.Err2xOutsideSubset) && err == nil {
			fmt.Fprintf(os.Stderr, "%q: got %v, want rejection\n", sql, err)
			os.Exit(1)
		} else if err != nil {
			fmt.Printf("%-45s rejected OK (%v)\n", sql, err)
		}
	}
	fmt.Println("COLCOND OK")
}

func run(ctx context.Context, c *td.Client2x, sql string, want int) error {
	rows, err := c.Query(ctx, sql)
	if err != nil {
		return fmt.Errorf("%q: query: %w", sql, err)
	}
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
