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
	// The ordered fan-out merges the vgroup legs client-side like the C
	// client's tscMergeSubqueryRes; expected sequences match the taos CLI
	// baselines captured in the same session (m6 spans 3 vgroups).
	const t985 int64 = 1796544938985
	const t950 int64 = 1796544950000
	for _, tc := range []struct {
		sql     string
		wantTss []int64
	}{
		{"select ts, cur from m6 order by ts asc limit 2", []int64{t985, t985 + 2}},
		{"select ts, cur from m6 order by ts desc limit 2", []int64{t985 + 23, t985 + 17}},
		{"select ts, cur from m6 order by ts desc limit 2 offset 3", []int64{t985 + 13, t985 + 11}},
		{"select ts, vol from m6 order by ts", []int64{t985, t985 + 2, t985 + 4, t985 + 6, t985 + 11, t985 + 13, t985 + 15, t985 + 17, t985 + 23}},
		{"select ts, cur from m6 where ts >= 1796544938996 order by ts desc limit 3", []int64{t985 + 23, t985 + 17, t985 + 15}},
		// LIMIT+OFFSET on one table passes both through verbatim (golden
		// captured from child d20, replayed here on the normal table off10).
		{"select ts, cur from off10 order by ts asc limit 3 offset 4", []int64{t950 + 4, t950 + 5, t950 + 6}},
		// Super-table LIMIT without ORDER BY walks vgroups sequentially with
		// the remaining limit (offg q1, off2g q0/q1 goldens): vgroup 6 holds
		// d1..d4, so limit 3 stops after one leg and limit 7 adds rows from
		// vgroup 7.
		{"select ts, cur from m6 limit 3", []int64{t985, t985 + 2, t985 + 4}},
		{"select ts, cur from m6 limit 7", []int64{t985, t985 + 2, t985 + 4, t985 + 6, t985 + 11, t985 + 13, t985 + 15}},
		// First leg applies limit+offset at the vnode (vg6 keeps d1..d4, so
		// only d4 survives); the second leg takes the remaining rows.
		{"select ts, cur from m6 limit 2 offset 3", []int64{t985 + 6, t985 + 11}},
		{"select ts, cur from m6 limit 4 offset 3", []int64{t985 + 6, t985 + 11, t985 + 13, t985 + 15}},
	} {
		if err := runTs(ctx, c, tc.sql, tc.wantTss); err != nil {
			fmt.Fprintln(os.Stderr, "ordered fan-out failed:", err)
			os.Exit(1)
		}
	}
	// Fan-out carrying tbname (tbname order/limit and tblog goldens): the
	// merge interleaves the tag-side pseudo-column with the ts sort, and the
	// sequential LIMIT legs keep the tbname column without wire deltas.
	for _, tc := range []struct {
		sql     string
		wantTbs []string
	}{
		{"select tbname, ts, cur from m6 order by ts", []string{"d1", "d2", "d3", "d4", "d5", "d6", "d7", "d8", "d9"}},
		{"select tbname, ts, cur from m6 order by ts limit 4", []string{"d1", "d2", "d3", "d4"}},
		{"select tbname, ts, vol from m6 order by ts desc limit 3", []string{"d9", "d8", "d7"}},
		{"select tbname, ts, cur from m6 limit 3", []string{"d1", "d2", "d3"}},
		{"select tbname, ts, cur from m6 limit 7", []string{"d1", "d2", "d3", "d4", "d5", "d6", "d7"}},
		{"select tbname, ts, cur from m6 limit 4 offset 3", []string{"d4", "d5", "d6", "d7"}},
	} {
		if err := runTb(ctx, c, tc.sql, tc.wantTbs); err != nil {
			fmt.Fprintln(os.Stderr, "tbname-ordered fan-out failed:", err)
			os.Exit(1)
		}
	}
	// Forms without a captured 2.6 wire plan stay refused.
	for _, sql := range []string{
		"select cur from m6 order by ts", // merge sort column absent from the projection
	} {
		if _, err := c.Query(ctx, sql); !errors.Is(err, td.Err2xOutsideSubset) {
			fmt.Fprintf(os.Stderr, "%q: got %v, want Err2xOutsideSubset\n", sql, err)
			os.Exit(1)
		}
		fmt.Printf("%-55s rejected outside subset OK\n", sql)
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

func runTb(ctx context.Context, c *td.Client2x, sql string, wantTbs []string) error {
	rows, err := c.Query(ctx, sql)
	if err != nil {
		return fmt.Errorf("%q: query: %w", sql, err)
	}
	defer rows.Close()
	var tbs []string
	for rows.Next(ctx) {
		v := rows.Values()[0]
		tb, ok := v.(string)
		if !ok {
			return fmt.Errorf("%q: first column is not tbname: %v", sql, v)
		}
		tbs = append(tbs, tb)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%q: iterate: %w", sql, err)
	}
	if len(tbs) != len(wantTbs) {
		return fmt.Errorf("%q: got %v, want %v", sql, tbs, wantTbs)
	}
	for i, v := range tbs {
		if v != wantTbs[i] {
			return fmt.Errorf("%q: row %d tbname = %q, want %q", sql, i, v, wantTbs[i])
		}
	}
	fmt.Printf("%q -> %v, %d fetches\n", sql, tbs, rows.Fetches())
	return nil
}

func runTs(ctx context.Context, c *td.Client2x, sql string, wantTss []int64) error {
	rows, err := c.Query(ctx, sql)
	if err != nil {
		return fmt.Errorf("%q: query: %w", sql, err)
	}
	defer rows.Close()
	var tss []int64
	for rows.Next(ctx) {
		ts, ok := rows.Values()[0].(int64)
		if !ok {
			return fmt.Errorf("%q: first column is not an int64 ts: %v", sql, rows.Values()[0])
		}
		tss = append(tss, ts)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%q: iterate: %w", sql, err)
	}
	if len(tss) != len(wantTss) {
		return fmt.Errorf("%q: got %v, want %v", sql, tss, wantTss)
	}
	for i, v := range tss {
		if v != wantTss[i] {
			return fmt.Errorf("%q: row %d ts = %d, want %d", sql, i, v, wantTss[i])
		}
	}
	fmt.Printf("%q -> %v, %d fetches\n", sql, tss, rows.Fetches())
	return nil
}
