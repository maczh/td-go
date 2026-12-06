// Command td260tag verifies the TDengine 2.x tag projection and tagCond
// pushdown end to end against the live server: child-table tag projection,
// super-table tag fan-out with tbname, tag-only filters, and mixed
// colCond+tagCond chains — every result compared row-for-row with the taos
// CLI baseline.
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
		Addr: env("TD260TAG_NATIVE", "127.0.0.1:6430"), User: "root", Password: "taosdata",
		DB: env("TD260TAG_DB", "tdgo_fan6"), App: "td260tag",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer c.Close()
	fmt.Printf("connected %s\n", c.ServerVersion())

	// Expected values are the live taos CLI baselines for tdgo_fan6
	// (d1..d9 in m6, tag city = 'a'..'i', d1 cur row 3.5 only above 0.5).
	type want struct {
		sql  string
		rows []string // rendered "ts|v" per row, exact order
	}
	cases := []want{
		{"select ts, city from tdgo_fan6.d1", []string{"<ts>|a"}},
		{"select tbname, ts, city from tdgo_fan6.m6", []string{
			"d1|<ts>|a", "d2|<ts>|b", "d3|<ts>|c", "d4|<ts>|d", "d5|<ts>|e",
			"d6|<ts>|f", "d7|<ts>|g", "d8|<ts>|h", "d9|<ts>|i"}},
		{"select ts from tdgo_fan6.m6 where city = 'b'", []string{"<ts>"}},
		{"select ts, cur from tdgo_fan6.m6 where cur > 2.5 and city = 'e'", []string{"<ts>|5.5"}},
	}
	// Row counts plus the city column are checked exactly; timestamps are
	// created at run-verification time so only non-ts fields are compared.
	for _, w := range cases {
		if err := check(ctx, c, w.sql, w.rows); err != nil {
			fmt.Fprintln(os.Stderr, "tag check failed:", err)
			os.Exit(1)
		}
	}
	// The 2.6 C client refuses tag filters on child tables and unknown columns;
	// both must fail cleanly instead of executing.
	for _, sql := range []string{"select ts from tdgo_fan6.m6 where nope = 'x'", "select ts, city from tdgo_fan6.d1 where city = 'a'"} {
		if _, err := c.Query(ctx, sql); !errors.Is(err, td.Err2xOutsideSubset) {
			fmt.Fprintf(os.Stderr, "%q: got %v, want Err2xOutsideSubset\n", sql, err)
			os.Exit(1)
		}
		fmt.Printf("%-52s rejected outside subset OK\n", sql)
	}
	fmt.Println("TAGCOND OK")
}

func check(ctx context.Context, c *td.Client2x, sql string, want []string) error {
	rows, err := c.Query(ctx, sql)
	if err != nil {
		return fmt.Errorf("%q: query: %w", sql, err)
	}
	fmt.Printf("fields: %v\n", rows.Fields())
	var got []string
	for rows.Next(ctx) {
		vals := rows.Values()
		s := ""
		for i, v := range vals {
			if i > 0 {
				s += "|"
			}
			if _, isTS := v.(int64); isTS && i == tsIndex(rows.Fields()) {
				s += "<ts>"
			} else {
				s += fmt.Sprint(v)
			}
		}
		got = append(got, s)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%q: iterate: %w", sql, err)
	}
	if len(got) != len(want) {
		return fmt.Errorf("%q: got %d rows %v, want %d", sql, len(got), got, len(want))
	}
	for i := range got {
		if got[i] != want[i] {
			return fmt.Errorf("%q: row %d: got %q, want %q", sql, i, got[i], want[i])
		}
	}
	fmt.Printf("%q -> %d rows OK (%d fetches)\n\n", sql, len(got), rows.Fetches())
	return nil
}

func tsIndex(fs []td.Field) int {
	for i, f := range fs {
		if f.Type.String() == "timestamp" || f.Name == "ts" {
			return i
		}
	}
	return -1
}
