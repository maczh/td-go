// Command td260agg verifies TDengine 2.x count/sum aggregates and NCHAR tag
// queries end to end against the local 2.6.0.12 docker deployment. Expected
// values match the `taos -s` baselines captured in the same session (count m6
// fans out over 3 vgroups and the client merges the partials).
package main

import (
	"context"
	"errors"
	"fmt"
	"math"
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
		Addr: env("TD260AGG_NATIVE", "127.0.0.1:6430"), User: "root", Password: "taosdata",
		DB: env("TD260AGG_DB", "tdgo_fan6"), App: "td260agg",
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
		{"select count(*) from d1", 1},
		{"select count(*) from m6", 1},
		{"select sum(cur), count(*) from d1", 1},
		// 2.6 emits no partial row at all when the colCond filters out every
		// row (the CLI baseline says "Query OK, 0 row(s)" for this count too).
		{"select count(*) from d1 where cur > 2", 0},
		{"select ts, note from ms where note = '北京'", 1},
		{"select note, cur from ms", 1},
	} {
		if err := run(ctx, c, tc.sql, tc.want); err != nil {
			fmt.Fprintln(os.Stderr, "agg failed:", err)
			os.Exit(1)
		}
	}
	// Forms the 2.6 C client rejects client-side must fail the same way.
	for _, sql := range []string{
		"select cur, count(*) from d1",           // mixed selectivity + plain column
		"select min(cur) from d1",                // not planned natively
		"select count(*) from ms where note='x'", // agg + tagCond two-stage merge
	} {
		if _, err := c.Query(ctx, sql); !errors.Is(err, td.Err2xOutsideSubset) && err == nil {
			fmt.Fprintf(os.Stderr, "%q: got no error, want rejection\n", sql)
			os.Exit(1)
		} else if err != nil && !errors.Is(err, td.Err2xOutsideSubset) {
			fmt.Fprintf(os.Stderr, "%q: got %v, want Err2xOutsideSubset\n", sql, err)
			os.Exit(1)
		} else {
			fmt.Printf("%-45s rejected OK\n", sql)
		}
	}
	fmt.Println("AGG OK")
}

func run(ctx context.Context, c *td.Client2x, sql string, want int) error {
	rows, err := c.Query(ctx, sql)
	if err != nil {
		return fmt.Errorf("%q: query: %w", sql, err)
	}
	defer rows.Close()
	var names []string
	for _, f := range rows.Fields() {
		names = append(names, f.Name)
	}
	n := 0
	var got [][]any
	for rows.Next(ctx) {
		got = append(got, append([]any(nil), rows.Values()...))
		n++
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%q: iterate: %w", sql, err)
	}
	if n != want {
		return fmt.Errorf("%q: got %d rows, want %d", sql, n, want)
	}
	fmt.Printf("%q -> %v %v, %d fetches\n", sql, names, got, rows.Fetches())
	switch sql {
	case "select count(*) from d1":
		return wantCount(got, 0, 1)
	case "select count(*) from m6":
		return wantCount(got, 0, 9) // merged over 3 vgroups
	case "select sum(cur), count(*) from d1":
		if err := wantFloat(got, 0, float64(float32(1.1))); err != nil {
			return err
		}
		return wantCount(got, 1, 1)
	case "select count(*) from d1 where cur > 2":
		if len(got) == 0 {
			return nil
		}
		return wantCount(got, 0, 0)
	case "select ts, note from ms where note = '北京'":
		return wantNote(got, 1)
	case "select note, cur from ms":
		if err := wantNote(got, 0); err != nil {
			return err
		}
		return wantFloat(got, 1, 1.5)
	}
	return nil
}

func wantCount(got [][]any, idx int, want int64) error {
	v, ok := got[0][idx].(int64)
	if !ok || v != want {
		return fmt.Errorf("cell %d = %v (%T), want %d", idx, got[0][idx], got[0][idx], want)
	}
	return nil
}

func wantFloat(got [][]any, idx int, want float64) error {
	var v float64
	switch x := got[0][idx].(type) {
	case float64:
		v = x
	case float32:
		v = float64(x)
	default:
		return fmt.Errorf("cell %d = %v (%T), want %v", idx, got[0][idx], got[0][idx], want)
	}
	if math.Abs(v-want) > 1e-9 {
		return fmt.Errorf("cell %d = %v, want %v", idx, v, want)
	}
	return nil
}

func wantNote(got [][]any, idx int) error {
	if s, ok := got[0][idx].(string); !ok || s != "北京" {
		return fmt.Errorf("cell %d = %v (%T), want 北京", idx, got[0][idx], got[0][idx])
	}
	return nil
}
