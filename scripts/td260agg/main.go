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
	"strings"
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

	switch os.Getenv("TD260AGG_CASE") {
	case "state-window":
		for _, tc := range []struct {
			sql  string
			rows int
		}{{stateWindowSQL, 3}, {stateWindowEndsSQL, 1}, {stateWindowEmptySQL, 0},
			{stateWindowMinMaxSQL, 3}, {stateWindowSelectivitySQL, 3},
			{stateWindowStddevSQL, 3}, {stateWindowSpreadSQL, 3}} {
			if err := run(ctx, c, tc.sql, tc.rows); err != nil {
				fmt.Fprintln(os.Stderr, "agg failed:", err)
				os.Exit(1)
			}
		}
		if _, err := c.Query(ctx, "select last_row(v) from samples state_window(st)"); !errors.Is(err, td.Err2xOutsideSubset) {
			fmt.Fprintf(os.Stderr, "STATE_WINDOW LAST_ROW error = %v, want Err2xOutsideSubset (2.6 C CLI rejects it)\n", err)
			os.Exit(1)
		}
		fmt.Println("STATE_WINDOW LAST_ROW -> rejected with Err2xOutsideSubset (matches 2.6 C client)")
		return
	case "stddev-mixed":
		for _, sql := range []string{stddevMixedSQL, stddevExtremaSQL, stddevAliasSQL} {
			if err := run(ctx, c, sql, 1); err != nil {
				fmt.Fprintln(os.Stderr, "agg failed:", err)
				os.Exit(1)
			}
		}
		return
	case "stddev-window":
		for _, tc := range []struct {
			sql  string
			rows int
		}{
			{stddevWindowSQL, 2},
			{stddevWindowSQL + " limit 1", 1},
			{stddevWindowSQL + " limit 0", 0},
			{stddevWindowSQL + " limit 1 offset 1", 1},
			{stddevWindowSQL + " limit 1 offset 9", 0},
		} {
			if err := run(ctx, c, tc.sql, tc.rows); err != nil {
				fmt.Fprintln(os.Stderr, "agg failed:", err)
				os.Exit(1)
			}
		}
		return
	case "stable-fill":
		for _, tc := range []struct {
			sql  string
			rows int
		}{
			{stableFillNullSQL, 5},
			{stableFillNullSQL + " limit 2 offset 1", 2},
			{stableFillValueSQL, 5},
			{stableFillPrevSQL, 5},
			{stableFillNextSQL, 6},
		} {
			if err := run(ctx, c, tc.sql, tc.rows); err != nil {
				fmt.Fprintln(os.Stderr, "agg failed:", err)
				os.Exit(1)
			}
		}
		return
	case "stable-hll":
		if err := run(ctx, c, "select hyperloglog(current) from meters", 1); err != nil {
			fmt.Fprintln(os.Stderr, "agg failed:", err)
			os.Exit(1)
		}
		return
	case "stable-rate":
		if err := run(ctx, c, stableRateSQL, 1); err != nil {
			fmt.Fprintln(os.Stderr, "agg failed:", err)
			os.Exit(1)
		}
		return
	case "stable-empty":
		if err := run(ctx, c, stableEmptySQL, 0); err != nil {
			fmt.Fprintln(os.Stderr, "agg failed:", err)
			os.Exit(1)
		}
		return
	case "stable-group-by":
		if err := run(ctx, c, stableGroupBySQL, 6); err != nil {
			fmt.Fprintln(os.Stderr, "agg failed:", err)
			os.Exit(1)
		}
		return
	case "stable-group-order":
		if err := run(ctx, c, stableGroupOrderSQL, 6); err != nil {
			fmt.Fprintln(os.Stderr, "agg failed:", err)
			os.Exit(1)
		}
		return
	case "group-normal":
		for _, tc := range []struct {
			sql  string
			rows int
		}{
			{"select voltage, count(*) from f1 group by voltage", 2},
			{"select voltage, count(*) from f1 group by voltage order by voltage desc", 2},
			{"select count(*) from f1 group by voltage", 2},
		} {
			if err := run(ctx, c, tc.sql, tc.rows); err != nil {
				fmt.Fprintln(os.Stderr, "agg failed:", err)
				os.Exit(1)
			}
		}
		return
	case "group-vgroup":
		for _, sql := range []string{
			"select voltage, count(*) from meters group by voltage order by voltage",
			"select bucket, count(*) from meters group by bucket order by bucket",
			"select count(*) from meters group by bucket order by bucket",
		} {
			if err := run(ctx, c, sql, 2); err != nil {
				fmt.Fprintln(os.Stderr, "multi-vgroup GROUP BY failed:", err)
				os.Exit(1)
			}
		}
		return
	case "group-vgroup-fill":
		for _, sql := range []string{
			"select count(*) from meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(null)",
			"select sum(voltage) from meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(value,7)",
		} {
			if err := run(ctx, c, sql, 3); err != nil {
				fmt.Fprintln(os.Stderr, "multi-vgroup FILL failed:", err)
				os.Exit(1)
			}
		}
		return
	case "stable-fill-vgroup":
		for _, tc := range []struct {
			sql  string
			rows int
		}{
			{"select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(null)", 3},
			{"select sum(current) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(value,7)", 3},
			{"select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(prev)", 3},
			{"select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(next)", 3},
			{"select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(none)", 2},
			{"select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(null) limit 1 offset 1", 1},
		} {
			if err := run(ctx, c, tc.sql, tc.rows); err != nil {
				fmt.Fprintln(os.Stderr, "multi-vgroup stable FILL failed:", err)
				os.Exit(1)
			}
		}
		return
	case "stable-agg-vgroup":
		for _, tc := range []struct {
			sql  string
			rows int
		}{
			{"select hyperloglog(current) from p3meters", 1},
			{"select rate(current) from p3meters", 1},
			{"select stddev(current) from p3meters", 1},
			{"select stddev(current),count(*) from p3meters interval(1s)", 2},
			{"select stddev(current),count(*) from p3meters interval(1s) limit 1", 1},
			{"select stddev(current),count(*) from p3meters interval(1s) limit 0", 0},
			{"select stddev(current),count(*) from p3meters interval(1s) limit 1 offset 1", 1},
			{"select stddev(current),count(*) from p3meters interval(1s) limit 1 offset 9", 0},
			{"select mode(current) from p3meters", 1},
			{"select first(current),last(current) from p3meters", 1},
			{"select first(current),last(current) from p3meters interval(1s)", 2},
			{"select top(current,2) from p3meters", 2},
			{"select bottom(current,2) from p3meters", 2},
			{"select ts,current from p3meters order by ts asc limit 5", 5},
		} {
			if err := run(ctx, c, tc.sql, tc.rows); err != nil {
				fmt.Fprintln(os.Stderr, "multi-vgroup stable aggregate failed:", err)
				os.Exit(1)
			}
		}
		if _, err := c.Query(ctx, "select irate(current) from p3meters"); !errors.Is(err, td.Err2xOutsideSubset) {
			fmt.Fprintf(os.Stderr, "multi-vgroup stable IRATE error = %v, want Err2xOutsideSubset (2.6 C CLI rejects it)\n", err)
			os.Exit(1)
		}
		fmt.Println("multi-vgroup stable IRATE -> rejected with Err2xOutsideSubset (matches 2.6 C client)")
		return
	case "scalar-arithmetic":
		for _, sql := range []string{"select voltage+1 from f1", "select voltage-1 as adjusted from f1", "select voltage + -1 from f1", "select voltage*2 from f1", "select voltage/2.0 from f1", "select voltage+voltage from f1", "select current+1 from f1", "select voltage+current from f1", "select (voltage + 2.5) * current as ratio from f1", "select voltage+1 from f1 where voltage > 221", "select voltage+1 from f1 order by ts desc limit 1", "select voltage+1 from f1 order by ts asc limit 1 offset 1", "select voltage+1 from f1 limit 0"} {
			want := 2
			if strings.Contains(sql, " limit 0") {
				want = 0
			} else if strings.Contains(sql, " where ") || strings.Contains(sql, " limit 1") {
				want = 1
			}
			if err := run(ctx, c, sql, want); err != nil {
				fmt.Fprintln(os.Stderr, "scalar arithmetic failed:", err)
				os.Exit(1)
			}
		}
		return
	case "where-or":
		if err := run(ctx, c, "select voltage from f1 where voltage < 222 or voltage > 230 and voltage > 230", 2); err != nil {
			fmt.Fprintln(os.Stderr, "WHERE OR failed:", err)
			os.Exit(1)
		}
		return
	case "where-in":
		if err := run(ctx, c, "select voltage from f1 where voltage in (221,231)", 2); err != nil {
			fmt.Fprintln(os.Stderr, "WHERE IN failed:", err)
			os.Exit(1)
		}
		return
	case "stable-like":
		if err := run(ctx, c, "select voltage from meters where location like 'city1'", 2); err != nil {
			fmt.Fprintln(os.Stderr, "stable LIKE failed:", err)
			os.Exit(1)
		}
		return
	case "where-between":
		if err := run(ctx, c, "select voltage from f1 where voltage between 220 and 230", 1); err != nil {
			fmt.Fprintln(os.Stderr, "WHERE BETWEEN failed:", err)
			os.Exit(1)
		}
		return
	}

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
		{"select avg(cur) from d1", 1},
		{"select avg(cur) from m6", 1},
		{"select min(cur), max(cur) from d1", 1},
		{"select min(vol), max(vol) from m6", 1},
		{"select first(cur), last(cur) from d1", 1},
		{"select first(vol) from m6", 1},
		{"select last(vol) from m6", 1},
		{"select first(note), last(note) from d10", 1},
		{"select avg(cur), min(cur), max(cur) from m6", 1},
		{"select twa(cur) from off10", 1},
		{"select diff(cur) from off10", 9},
		{"select csum(vol) from off10", 10},
		{"select mavg(cur,3) from off10", 8},
		{"select elapsed(ts) from off10", 1},
		{"select twa(cur), count(*) from off10", 1},
		{"select percentile(cur,50) from off10", 1},
		{"select percentile(vol,50) from off10", 1},
		{"select apercentile(cur,50) from off10", 1},
		{"select percentile(cur,50), count(*) from off10", 1},
		{"select hyperloglog(cur) from off10", 1},
		{"select hyperloglog(vol) from off10", 1},
		{"select hyperloglog(cur), count(*) from off10", 1},
		{"select hyperloglog(ts) from off10", 1},
		{"select hyperloglog(note) from d10", 1},
		{"select mode(cur) from d1", 1},
		{"select mode(note) from d10", 1},
		{"select mode(vol) from off10", 1},
		{"select leastsquares(cur,0,1) from off10", 1},
		{"select leastsquares(vol,1,2) from off10", 1},
		{"select leastsquares(cur,0,1) from d1", 1},
		{"select rate(cur) from off10", 1},
		{"select irate(cur) from off10", 1},
		{"select rate(cur), count(*) from off10", 1},
		{"select derivative(cur,1000000000,1) from off10", 9},
		{"select derivative(vol,2000000000,0) from off10", 9},
		{"select statecount(cur,ge,0.5) from off10", 10},
		{"select stateduration(cur,ge,0.5) from off10", 10},
		{"select statecount(vol,ge,5) from off10", 10},
		{"select stateduration(vol,ge,5) from off10", 10},
		{"select spread(ts) from off10", 1},
		{"select spread(cur) from off10", 1},
		{"select spread(ts) from m6", 1},
		{"select spread(cur), count(*) from off10", 1},
		{"select stddev(cur) from off10", 1},
		{"select stddev(cur), count(*) from off10", 1},
		{"select stddev(cur) from off10 where ts >= 1796544950003 and ts < 1796544950008", 1},
		{"select last_row(cur) from d1", 1},
		{"select last_row(vol) from m6", 1},
		{"select last_row(cur), last_row(vol) from m6", 1},
		{"select last_row(note) from d10", 1},
		{"select top(vol,2) from m6", 2},
		{"select bottom(vol,2) from m6", 2},
		{"select bottom(vol,1) from m6", 1},
		{"select top(cur,2) from d1", 1},
		{"select top(vol,2) from m6 where city='h'", 1},
		{"select ts, note from ms where note = '北京'", 1},
		{"select note, cur from ms", 1},
		// INTERVAL/SESSION window plans on win10 (ts 08:15:50.000+1s x10,
		// v = 1..10); expected rows match the taos CLI baselines.
		{"select count(*) from win10 interval(2s)", 5},
		{"select count(*) from win10 interval(3s,1s)", 4},
		{"select count(*) from win10 interval(2s) sliding(1s)", 11},
		{"select count(*) from win10 where v > 3 interval(2s)", 4},
		{"select first(v), last(v) from win10 interval(3s)", 4},
		{"select first(v), last(v) from win10 interval(3s) sliding(1s)", 12},
		{"select count(v), sum(v), avg(v), min(v), max(v), twa(v) from win10 interval(2s)", 5},
		{"select count(*) from win10 session(ts,2s)", 1},
		{"select count(*) from win10 session(ts,500a)", 10},
	} {
		if err := run(ctx, c, tc.sql, tc.want); err != nil {
			fmt.Fprintln(os.Stderr, "agg failed:", err)
			os.Exit(1)
		}
	}
	// Forms outside the current Go subset must fail explicitly rather than
	// returning a partial result. Some are also rejected by the 2.6 C client;
	// others are accepted by C but still need their stable partial merge ported.
	for _, sql := range []string{
		"select cur, count(*) from d1",               // mixed selectivity + plain column
		"select count(*) from ms where note='x'",     // agg + tagCond two-stage merge
		"select min(note) from d10",                  // min/max numeric-only (2.6 rejects non-numeric)
		"select last_row(cur) from d1 where cur > 1", // 2.6 rewrites windowed last_row into last
		"select last_row(cur), count(*) from m6",     // mixed last_row plan not captured
		"select max(vol) from m6 where note='x'",     // agg + tagCond two-stage merge
		"select top(note,2) from d10",                // top/bottom numeric-only (2.6 rejects non-numeric)
		"select top(vol,2), bottom(vol,2) from m6",   // 2.6 cannot mix up selectivity functions
		"select count(*), top(vol,2) from m6",        // same
		"select top(vol,2) from m6 order by ts desc", // top/bottom global merge outside this subset
		"select twa(cur) from m6",                    // 2.6 bars twa on a super table
		"select diff(cur) from m6",                   // 2.6 bars row functions on a super table
		"select csum(cur) from m6",
		"select mavg(note,2) from d10",                             // non-numeric operand
		"select spread(note) from d10",                             // spread bars var/bool operands (2.6 rejects)
		"select stddev(cur), first(cur) from m6",                   // selectivity mixes are outside the stable stddev subset
		"select stddev(note) from d10",                             // stddev numeric-only
		"select percentile(cur,50) from m6",                        // 2.6 bars percentile on super table queries
		"select apercentile(cur,50) from m6",                       // same for apercentile
		"select mode(vol) from m6",                                 // stable result semantics differ from the captured 2.6 C baseline
		"select mode(ts) from off10",                               // 2.6 bars mode over the primary timestamp
		"select leastsquares(cur,0,1) from m6",                     // 2.6 bars leastsquares on super table queries
		"select rate(cur) from m6",                                 // Go stable rate partial merge is not implemented (C CLI accepts it)
		"select irate(cur) from m6",                                // the 2.6 C CLI rejects irate on super tables; Go support is unimplemented
		"select derivative(cur,1000000000,1) from m6",              // 2.6 bars derivative on a super table directly
		"select rate(note) from d10",                               // rate/irate/derivative are numeric-only
		"select derivative(cur,1000000,1) from off10",              // under one second of ticks (tscSQLParser msg10)
		"select statecount(cur,ge,0.5) from m6",                    // 2.6 bars state functions on a super table
		"select statecount(note,ge,5) from d10",                    // state functions are numeric-only
		"select statecount(cur,ge,0.5), count(*) from off10",       // row functions have no mixed-aggregate plan
		"select count(*) from win10 interval(2s,3s)",               // offset not shorter than interval (parseIntervalOffset msg2)
		"select count(*) from win10 interval(100b)",                // nano gap converts to zero ms ticks
		"select count(*) from win10 interval(2n)",                  // natural month interval has no captured plan
		"select count(*) from win10 interval(2y) sliding(1s)",      // sliding bars natural months
		"select count(*) from m6 session(ts,2s)",                   // SESSION on a super table is rejected by the 2.6 server
		"select count(*) from m6 interval(2s) limit 2 offset 1",    // stable window fan-out is captured without an offset
		"select count(*) from win10 interval(2s) limit 2",          // window + limit operator sequence has no captured plan
		"select count(*) from win10 interval(2s) order by ts desc", // window + order has no captured plan
		"select count(*) from win10 interval(2s,2s)",               // window + offset >= interval is a td-layer subset reject
		"select ts, v from win10 interval(2s)",                     // window over projected columns keeps the tsBuf plan
		"select top(v,2) from win10 interval(2s)",                  // window + top has no captured plan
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

// stddevMixedSQL uses the tdgo_fan2.meters fixture and the 2.6.0.12 CLI baseline.
const stddevMixedSQL = "select stddev(current), count(*), stddev(voltage), stddev(current) from meters"
const stddevExtremaSQL = "select min(current), stddev(current), max(current), spread(voltage) from meters"
const stddevAliasSQL = "select min(current), stddev(current) as sigma, max(current), spread(voltage) as width from meters"
const stddevWindowSQL = "select stddev(v), count(*) from samples interval(1s)"
const stableGroupBySQL = "select group_id, count(*) from meters group by group_id"
const stableGroupOrderSQL = "select group_id, count(*) from meters group by group_id order by group_id desc"
const stableRateSQL = "select rate(current) from meters"
const stableEmptySQL = "select count(*) from meters where current > 1000000000"
const stableFillNullSQL = "select count(*) from meters where ts >= '2026-12-06 23:33:20.000' and ts < '2026-12-06 23:33:21.000' interval(200a) fill(null)"
const stableFillValueSQL = "select sum(current) from meters where ts >= '2026-12-06 23:33:20.000' and ts < '2026-12-06 23:33:21.000' interval(200a) fill(value,7)"
const stableFillPrevSQL = "select count(*) from meters where ts >= '2026-12-06 23:33:20.000' and ts < '2026-12-06 23:33:21.000' interval(200a) fill(prev)"
const stableFillNextSQL = "select count(*) from meters where ts >= '2026-12-06 23:33:19.800' and ts < '2026-12-06 23:33:21.000' interval(200a) fill(next)"
const stateWindowSQL = "select count(*), sum(v), avg(v) from samples state_window(st)"
const stateWindowEndsSQL = "select first(v) as head, last(v) as tail from state_child state_window(st) limit 1 offset 1"
const stateWindowEmptySQL = "select first(v) as head, last(v) as tail from state_child state_window(st) limit 0"
const stateWindowMinMaxSQL = "select min(v), max(v) from samples state_window(st)"
const stateWindowSelectivitySQL = "select first(v), last(v) from samples state_window(st)"
const stateWindowStddevSQL = "select stddev(v) from samples state_window(st)"
const stateWindowSpreadSQL = "select spread(v) from samples state_window(st)"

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
	case stableGroupBySQL:
		for i, row := range got {
			if len(row) != 3 {
				return fmt.Errorf("stable GROUP BY row %d has %d columns, want 3 (including the 2.6 tag-results field)", i, len(row))
			}
			if err := wantCellInt(got, i, 0, int64(i+1)); err != nil {
				return fmt.Errorf("stable GROUP BY key: %w", err)
			}
			if err := wantCellInt(got, i, 1, 2); err != nil {
				return fmt.Errorf("stable GROUP BY count: %w", err)
			}
			if err := wantCellInt(got, i, 2, int64(i+1)); err != nil {
				return fmt.Errorf("stable GROUP BY tag result: %w", err)
			}
		}
	case stableGroupOrderSQL:
		for i, groupID := range []int64{6, 5, 4, 3, 2, 1} {
			if len(got[i]) != 3 {
				return fmt.Errorf("stable GROUP BY row %d has %d columns, want 3 (including the 2.6 tag-results field)", i, len(got[i]))
			}
			if err := wantCellInt(got, i, 0, groupID); err != nil {
				return fmt.Errorf("stable GROUP BY key order: %w", err)
			}
			if err := wantCellInt(got, i, 1, 2); err != nil {
				return fmt.Errorf("stable GROUP BY count: %w", err)
			}
			if err := wantCellInt(got, i, 2, groupID); err != nil {
				return fmt.Errorf("stable GROUP BY tag result: %w", err)
			}
		}
	case "select voltage, count(*) from f1 group by voltage":
		for i, voltage := range []int64{221, 231} {
			if err := wantCellInt(got, i, 0, voltage); err != nil {
				return err
			}
			if err := wantCellInt(got, i, 1, 1); err != nil {
				return err
			}
		}
	case "select voltage, count(*) from f1 group by voltage order by voltage desc":
		for i, voltage := range []int64{231, 221} {
			if err := wantCellInt(got, i, 0, voltage); err != nil {
				return err
			}
			if err := wantCellInt(got, i, 1, 1); err != nil {
				return err
			}
		}
	case "select count(*) from f1 group by voltage":
		for i := range got {
			if err := wantCellInt(got, i, 0, 1); err != nil {
				return err
			}
		}
	case "select voltage, count(*) from meters group by voltage order by voltage":
		for i, tc := range []struct{ value, count int64 }{{221, 1006}, {231, 1004}} {
			if err := wantCellInt(got, i, 0, tc.value); err != nil {
				return err
			}
			if err := wantCellInt(got, i, 1, tc.count); err != nil {
				return err
			}
		}
	case "select bucket, count(*) from meters group by bucket order by bucket":
		for i, tc := range []struct{ value, count int64 }{{0, 1006}, {1, 1004}} {
			if err := wantCellInt(got, i, 0, tc.value); err != nil {
				return err
			}
			if err := wantCellInt(got, i, 1, tc.count); err != nil {
				return err
			}
		}
	case "select count(*) from meters group by bucket order by bucket":
		for i, count := range []int64{1006, 1004} {
			if err := wantCellInt(got, i, 0, count); err != nil {
				return err
			}
		}
	case "select hyperloglog(current) from p3meters":
		return wantUint(got, 0, 1006)
	case "select rate(current) from p3meters":
		return wantCellFloat(got, 0, 0, 1011, 1e-9)
	case "select stddev(current) from p3meters":
		return wantCellFloat(got, 0, 0, 290.118366648, 1e-6)
	case "select stddev(current),count(*) from p3meters interval(1s)":
		for row := range got {
			if err := wantCellFloat(got, row, 1, 290.118366648, 1e-6); err != nil {
				return fmt.Errorf("multi-vgroup window STDDEV row %d: %w", row, err)
			}
			if err := wantCellInt(got, row, 2, 1005); err != nil {
				return fmt.Errorf("multi-vgroup window COUNT row %d: %w", row, err)
			}
		}
	case "select stddev(current),count(*) from p3meters interval(1s) limit 1",
		"select stddev(current),count(*) from p3meters interval(1s) limit 1 offset 1":
		if err := wantCellFloat(got, 0, 1, 290.118366648, 1e-6); err != nil {
			return fmt.Errorf("multi-vgroup window STDDEV page: %w", err)
		}
		if err := wantCellInt(got, 0, 2, 1005); err != nil {
			return fmt.Errorf("multi-vgroup window COUNT page: %w", err)
		}
		if strings.HasSuffix(sql, "offset 1") {
			if err := wantCellInt(got, 0, 0, 1796600001000); err != nil {
				return fmt.Errorf("multi-vgroup window OFFSET timestamp: %w", err)
			}
		}
	case "select stddev(current),count(*) from p3meters interval(1s) limit 0":
		if rows.Fetches() != 0 {
			return fmt.Errorf("multi-vgroup window STDDEV LIMIT 0 made %d FETCH calls, want none", rows.Fetches())
		}
	case "select stddev(current),count(*) from p3meters interval(1s) limit 1 offset 9":
		if len(got) != 0 {
			return fmt.Errorf("multi-vgroup window STDDEV beyond end returned %d rows, want 0", len(got))
		}
	case "select mode(current) from p3meters":
		if got[0][0] != nil {
			return fmt.Errorf("multi-vgroup stable MODE = %v, want NULL (2.6 C CLI baseline)", got[0][0])
		}
	case "select first(current),last(current) from p3meters":
		for col, value := range []int64{0, 0} {
			if err := wantCellInt(got, 0, col, value); err != nil {
				return fmt.Errorf("multi-vgroup FIRST/LAST column %d: %w", col, err)
			}
		}
	case "select first(current),last(current) from p3meters interval(1s)":
		for row, value := range []int64{0, 996} {
			for col := 1; col <= 2; col++ {
				if err := wantCellInt(got, row, col, value); err != nil {
					return fmt.Errorf("multi-vgroup window FIRST/LAST row %d column %d: %w", row, col, err)
				}
			}
		}
	case "select top(current,2) from p3meters":
		for i := range got {
			if err := wantCellInt(got, i, 1, 1004); err != nil {
				return err
			}
		}
	case "select bottom(current,2) from p3meters":
		for i := range got {
			if err := wantCellInt(got, i, 1, 0); err != nil {
				return err
			}
		}
	case "select ts,current from p3meters order by ts asc limit 5":
		for i, value := range []int64{0, 2, 4, 6, 8} {
			if err := wantCellInt(got, i, 1, value); err != nil {
				return err
			}
		}
	case "select count(*) from meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(null)":
		for i, count := range []any{int64(1005), int64(1005), nil} {
			if got[i][1] != count {
				return fmt.Errorf("multi-vgroup FILL NULL row %d = %v, want %v", i, got[i][1], count)
			}
		}
	case "select sum(voltage) from meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(value,7)":
		for i, sum := range []int64{227125, 227125, 7} {
			if err := wantCellInt(got, i, 1, sum); err != nil {
				return fmt.Errorf("multi-vgroup FILL VALUE row %d: %w", i, err)
			}
		}
	case "select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(null)":
		for i, count := range []any{int64(1005), int64(1005), nil} {
			if got[i][1] != count {
				return fmt.Errorf("multi-vgroup stable FILL NULL row %d = %v, want %v", i, got[i][1], count)
			}
		}
	case "select sum(current) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(value,7)":
		for i, sum := range []int64{504510, 504510, 7} {
			if err := wantCellInt(got, i, 1, sum); err != nil {
				return fmt.Errorf("multi-vgroup stable FILL VALUE row %d: %w", i, err)
			}
		}
	case "select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(prev)":
		for i, count := range []int64{1005, 1005, 1005} {
			if err := wantCellInt(got, i, 1, count); err != nil {
				return fmt.Errorf("multi-vgroup stable FILL PREV row %d: %w", i, err)
			}
		}
	case "select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(next)":
		for i, count := range []any{int64(1005), int64(1005), nil} {
			if got[i][1] != count {
				return fmt.Errorf("multi-vgroup stable FILL NEXT row %d = %v, want %v", i, got[i][1], count)
			}
		}
	case "select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(none)":
		if len(got) != 2 {
			return fmt.Errorf("multi-vgroup stable FILL NONE produced %d rows, want 2", len(got))
		}
		for i, count := range []int64{1005, 1005} {
			if err := wantCellInt(got, i, 1, count); err != nil {
				return fmt.Errorf("multi-vgroup stable FILL NONE row %d: %w", i, err)
			}
		}
	case "select count(*) from p3meters where ts >= 1796600000000 and ts < 1796600003000 interval(1s) fill(null) limit 1 offset 1":
		if got[0][0] != int64(1796600001000) || got[0][1] != int64(1005) {
			return fmt.Errorf("multi-vgroup stable FILL NULL LIMIT/OFFSET row = %v, want [1796600001000 1005]", got[0])
		}
	case "select voltage+1 from f1":
		for i, value := range []float64{222, 232} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select voltage+1 from f1 where voltage > 221":
		if len(names) != 1 || names[0] != "voltage+1" {
			return fmt.Errorf("scalar filtered fields = %v, want [voltage+1]", names)
		}
		if err := wantCellFloat(got, 0, 0, 232, 1e-12); err != nil {
			return err
		}
	case "select voltage+1 from f1 order by ts desc limit 1", "select voltage+1 from f1 order by ts asc limit 1 offset 1":
		if err := wantCellFloat(got, 0, 0, 232, 1e-12); err != nil {
			return err
		}
	case "select voltage+1 from f1 limit 0":
		if len(got) != 0 || rows.Fetches() != 0 {
			return fmt.Errorf("LIMIT 0 returned rows=%v fetches=%d, want no rows and no FETCH", len(got), rows.Fetches())
		}
	case "select voltage+voltage from f1":
		for i, value := range []float64{442, 462} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select current+1 from f1":
		for i, value := range []float64{12, 22} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select voltage+current from f1":
		for i, value := range []float64{232, 252} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select (voltage + 2.5) * current as ratio from f1":
		if len(names) != 1 || names[0] != "ratio" {
			return fmt.Errorf("nested scalar fields = %v, want [ratio]", names)
		}
		for i, value := range []float64{2458.5, 4903.5} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select voltage-1 as adjusted from f1":
		if len(names) != 1 || names[0] != "adjusted" {
			return fmt.Errorf("scalar alias fields = %v, want [adjusted]", names)
		}
		for i, value := range []float64{220, 230} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select voltage + -1 from f1":
		for i, value := range []float64{220, 230} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select voltage*2 from f1":
		for i, value := range []float64{442, 462} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select voltage/2.0 from f1":
		for i, value := range []float64{110.5, 115.5} {
			if err := wantCellFloat(got, i, 0, value, 1e-12); err != nil {
				return err
			}
		}
	case "select voltage from f1 where voltage < 222 or voltage > 230 and voltage > 230":
		for i, value := range []int64{221, 231} {
			if err := wantCellInt(got, i, 0, value); err != nil {
				return err
			}
		}
	case "select voltage from f1 where voltage in (221,231)":
		for i, value := range []int64{221, 231} {
			if err := wantCellInt(got, i, 0, value); err != nil {
				return err
			}
		}
	case "select voltage from meters where location like 'city1'":
		for i, value := range []int64{221, 231} {
			if err := wantCellInt(got, i, 0, value); err != nil {
				return err
			}
		}
	case "select voltage from f1 where voltage between 220 and 230":
		return wantCellInt(got, 0, 0, 221)
	case "select hyperloglog(current) from meters":
		return wantUint(got, 0, 12)
	case stableRateSQL:
		return wantCellFloat(got, 0, 0, 1238.095238095, 1e-9)
	case stableEmptySQL:
		if len(got) != 0 {
			return fmt.Errorf("empty stable aggregate returned %v rows, want none", len(got))
		}
	case "select mode(current) from meters":
		if got[0][0] != nil {
			return fmt.Errorf("stable MODE = %v, want NULL (2.6 C CLI baseline)", got[0][0])
		}
	case stableFillNullSQL:
		if len(names) != 2 || len(got) != 5 || got[0][1] != int64(12) {
			return fmt.Errorf("stable FILL NULL: fields=%v rows=%v", names, got)
		}
		for i := 1; i < len(got); i++ {
			if got[i][1] != nil {
				return fmt.Errorf("stable FILL NULL row %d = %v, want NULL", i, got[i][1])
			}
		}
	case stableFillNullSQL + " limit 2 offset 1":
		if len(got) != 2 || got[0][1] != nil || got[1][1] != nil {
			return fmt.Errorf("stable FILL NULL LIMIT/OFFSET rows = %v", got)
		}
	case stableFillValueSQL:
		if len(got) != 5 {
			return fmt.Errorf("stable FILL VALUE rows = %v", got)
		}
		if err := wantCellFloat(got, 0, 1, 222, 1e-9); err != nil {
			return fmt.Errorf("stable FILL VALUE first window: %w", err)
		}
		for i := 1; i < len(got); i++ {
			if err := wantCellFloat(got, i, 1, 7, 1e-9); err != nil {
				return fmt.Errorf("stable FILL VALUE row %d: %w", i, err)
			}
		}
	case stableFillPrevSQL:
		if len(got) != 5 || got[0][1] != int64(12) {
			return fmt.Errorf("stable FILL PREV rows = %v", got)
		}
		for i := 1; i < len(got); i++ {
			if got[i][1] != int64(12) {
				return fmt.Errorf("stable FILL PREV row %d = %v, want 12", i, got[i][1])
			}
		}
	case stableFillNextSQL:
		if len(got) != 6 || got[0][1] != int64(12) || got[1][1] != int64(12) {
			return fmt.Errorf("stable FILL NEXT leading rows = %v", got)
		}
		for i := 2; i < len(got); i++ {
			if got[i][1] != nil {
				return fmt.Errorf("stable FILL NEXT trailing row %d = %v, want NULL", i, got[i][1])
			}
		}
	case stateWindowEndsSQL:
		if len(names) != 2 || names[0] != "head" || names[1] != "tail" || len(got[0]) != 2 {
			return fmt.Errorf("state window FIRST/LAST: fields = %v, row = %v", names, got[0])
		}
		if err := wantCellInt(got, 0, 0, 8); err != nil {
			return err
		}
		return wantCellInt(got, 0, 1, 10)
	case stateWindowEmptySQL:
		if rows.Fetches() != 0 || len(names) != 2 {
			return fmt.Errorf("state window LIMIT 0: fields = %v, FETCH requests = %d", names, rows.Fetches())
		}
		return nil
	case stateWindowSQL:
		for i, row := range got {
			if len(row) != 3 {
				return fmt.Errorf("state window %d: got %d columns, want 3", i, len(row))
			}
			count := []int64{2, 2, 1}[i]
			sum := []int64{6, 18, 15}[i]
			if err := wantCellInt(got, i, 0, count); err != nil {
				return err
			}
			if err := wantCellInt(got, i, 1, sum); err != nil {
				return err
			}
			if err := wantCellFloat(got, i, 2, float64(sum)/float64(count), 1e-9); err != nil {
				return err
			}
		}
		return nil
	case stateWindowMinMaxSQL:
		for i, pair := range [][2]int64{{2, 4}, {8, 10}, {15, 15}} {
			for col, value := range pair {
				if err := wantCellInt(got, i, col, value); err != nil {
					return fmt.Errorf("state-window min/max row %d: %w", i, err)
				}
			}
		}
		return nil
	case stateWindowSelectivitySQL:
		for i, pair := range [][2]int64{{2, 4}, {8, 10}, {15, 15}} {
			for col, value := range pair {
				if err := wantCellInt(got, i, col, value); err != nil {
					return fmt.Errorf("state-window first/last row %d: %w", i, err)
				}
			}
		}
		return nil
	case stateWindowStddevSQL:
		for i, value := range []float64{1, 1, 0} {
			if err := wantCellFloat(got, i, 0, value, 1e-9); err != nil {
				return fmt.Errorf("state-window stddev row %d: %w", i, err)
			}
		}
		return nil
	case stateWindowSpreadSQL:
		for i, value := range []float64{2, 2, 0} {
			if err := wantCellFloat(got, i, 0, value, 1e-9); err != nil {
				return fmt.Errorf("state-window spread row %d: %w", i, err)
			}
		}
		return nil
	case stddevWindowSQL + " limit 0":
		if rows.Fetches() != 0 {
			return fmt.Errorf("stddev window LIMIT 0: got %d FETCH requests, want 0", rows.Fetches())
		}
		if len(names) != 3 {
			return fmt.Errorf("stddev window LIMIT 0: fields = %v, want window timestamp and two aggregates", names)
		}
		return nil
	case stddevWindowSQL, stddevWindowSQL + " limit 1",
		stddevWindowSQL + " limit 1 offset 1", stddevWindowSQL + " limit 1 offset 9":
		var offset int64
		if sql == stddevWindowSQL+" limit 1 offset 1" {
			offset = 1
		}
		for i, row := range got {
			if len(row) != 3 {
				return fmt.Errorf("stddev window %d: got %d columns, want 3", i, len(row))
			}
			window := offset + int64(i)
			if err := wantCellInt(got, i, 0, 1796600000000+window*1000); err != nil {
				return err
			}
			if err := wantCellFloat(got, i, 1, math.Sqrt(8)*float64(window+1), 1e-9); err != nil {
				return err
			}
			if err := wantCellInt(got, i, 2, 6); err != nil {
				return err
			}
		}
		return nil
	case stddevExtremaSQL, stddevAliasSQL:
		if len(got[0]) != 4 {
			return fmt.Errorf("stddev with extrema: got %d columns, want 4", len(got[0]))
		}
		wantStddev, wantSpread := "stddev(current)", "voltage"
		if sql == stddevAliasSQL {
			wantStddev, wantSpread = "sigma", "width"
		}
		if len(names) != 4 || names[1] != wantStddev || names[3] != wantSpread {
			return fmt.Errorf("stddev with extrema: fields = %v, want %q and %q for STDDEV and SPREAD", names, wantStddev, wantSpread)
		}
		for col, want := range []float64{11, 5.283622495, 26, 15} {
			if err := wantFloat(got, col, want, 1e-9); err != nil {
				return err
			}
		}
		return nil
	case stddevMixedSQL:
		if len(got[0]) != 4 {
			return fmt.Errorf("mixed stddev: got %d columns, want 4", len(got[0]))
		}
		if err := wantCount(got, 1, 12); err != nil {
			return err
		}
		for _, col := range []int{0, 2, 3} {
			if err := wantFloat(got, col, 5.283622495, 1e-9); err != nil {
				return err
			}
		}
		return nil
	case "select count(*) from d1":
		return wantCount(got, 0, 1)
	case "select count(*) from m6":
		return wantCount(got, 0, 9) // merged over 3 vgroups
	case "select sum(cur), count(*) from d1":
		if err := wantFloat(got, 0, float64(float32(1.1)), 1e-9); err != nil {
			return err
		}
		return wantCount(got, 1, 1)
	case "select diff(cur) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			if err := wantCellFloat(got, r, 1, 0.1, 1e-6); err != nil {
				return err
			}
		}
		return nil
	case "select csum(vol) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 1, int64((r+1)*(r+2)/2)); err != nil {
				return err
			}
		}
		return nil
	case "select mavg(cur,3) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			if err := wantCellFloat(got, r, 1, 0.1*float64(r+2), 1e-6); err != nil {
				return err
			}
		}
		return nil
	case "select elapsed(ts) from off10":
		return wantFloat(got, 0, 9, 1e-9)
	case "select mode(cur) from d1":
		return wantFloat(got, 0, 1.1, 1e-6)
	case "select mode(note) from d10":
		v, ok := got[0][0].(string)
		if !ok || v != "ab" {
			return fmt.Errorf("mode(note) = %v (%T), want ab", got[0][0], got[0][0])
		}
		return nil
	case "select mode(vol) from off10":
		if got[0][0] != nil {
			return fmt.Errorf("mode(vol) = %v, want NULL", got[0][0])
		}
		return nil
	case "select leastsquares(cur,0,1) from off10":
		return wantStrPrefix(got, 0, "{slop:0.100000, intercept:")
	case "select leastsquares(vol,1,2) from off10":
		return wantStrPrefix(got, 0, "{slop:0.500000, intercept:")
	case "select leastsquares(cur,0,1) from d1":
		return wantStrPrefix(got, 0, "{slop:-nan, intercept:-nan}")
	case "select rate(cur) from off10":
		return wantFloat(got, 0, 99.999999834, 1e-5)
	case "select irate(cur) from off10":
		return wantFloat(got, 0, 100.000023842, 1e-5)
	case "select rate(cur), count(*) from off10":
		if err := wantFloat(got, 0, 99.999999834, 1e-5); err != nil {
			return err
		}
		return wantCount(got, 1, 10)
	case "select derivative(cur,1000000000,1) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			if err := wantCellFloat(got, r, 1, 100.0, 1e-3); err != nil {
				return err
			}
		}
		return nil
	case "select derivative(vol,2000000000,0) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			if err := wantCellFloat(got, r, 1, 2000.0, 1e-3); err != nil {
				return err
			}
		}
		return nil
	// CLI baseline: the state column counts from the first row meeting the
	// condition (-1 while no qualified row has been seen); duration reports
	// 0 for qualified rows inside one run. cur >= 0.5 and vol >= 5 both first
	// hold at row index 4 of off10.
	case "select statecount(cur,ge,0.5) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			if err := wantCellFloat(got, r, 1, 0.1*float64(r+1), 1e-6); err != nil {
				return err
			}
			want := int64(r - 3)
			if r < 4 {
				want = -1
			}
			if err := wantCellInt(got, r, 2, want); err != nil {
				return err
			}
		}
		return nil
	case "select stateduration(cur,ge,0.5) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			want := int64(0)
			if r < 4 {
				want = -1
			}
			if err := wantCellInt(got, r, 2, want); err != nil {
				return err
			}
		}
		return nil
	case "select statecount(vol,ge,5) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 1, int64(r+1)); err != nil {
				return err
			}
			want := int64(r - 3)
			if r < 4 {
				want = -1
			}
			if err := wantCellInt(got, r, 2, want); err != nil {
				return err
			}
		}
		return nil
	case "select stateduration(vol,ge,5) from off10":
		for r := range got {
			if err := wantCellTS(got, r); err != nil {
				return err
			}
			want := int64(0)
			if r < 4 {
				want = -1
			}
			if err := wantCellInt(got, r, 2, want); err != nil {
				return err
			}
		}
		return nil
	case "select hyperloglog(cur) from off10":
		return wantUint(got, 0, 10)
	case "select hyperloglog(vol) from off10":
		return wantUint(got, 0, 10)
	case "select hyperloglog(cur), count(*) from off10":
		if err := wantUint(got, 0, 10); err != nil {
			return err
		}
		return wantCount(got, 1, 10)
	case "select hyperloglog(ts) from off10":
		return wantUint(got, 0, 10)
	case "select hyperloglog(note) from d10":
		return wantUint(got, 0, 1)
	case "select percentile(cur,50) from off10":
		return wantFloat(got, 0, 0.550000012, 1e-6)
	case "select percentile(vol,50) from off10":
		return wantFloat(got, 0, 5.5, 1e-9)
	case "select apercentile(cur,50) from off10":
		return wantFloat(got, 0, 0.5, 1e-9)
	case "select percentile(cur,50), count(*) from off10":
		if err := wantFloat(got, 0, 0.550000012, 1e-6); err != nil {
			return err
		}
		return wantCount(got, 1, 10)
	case "select twa(cur) from off10":
		return wantFloat(got, 0, 0.5500000024007426, 1e-9)
	case "select twa(cur), count(*) from off10":
		if err := wantFloat(got, 0, 0.5500000024007426, 1e-9); err != nil {
			return err
		}
		return wantCount(got, 1, 10)
	case "select spread(ts) from off10":
		return wantFloat(got, 0, 9, 1e-9)
	case "select spread(cur) from off10":
		return wantFloat(got, 0, 0.8999999985098839, 1e-9)
	case "select spread(ts) from m6":
		return wantFloat(got, 0, 23, 1e-9) // merged over the three vgroups
	case "select spread(cur), count(*) from off10":
		if err := wantFloat(got, 0, 0.8999999985098839, 1e-9); err != nil {
			return err
		}
		return wantCount(got, 1, 10)
	case "select stddev(cur) from off10":
		return wantFloat(got, 0, 0.2872281283062649, 1e-9)
	case "select stddev(cur), count(*) from off10":
		if err := wantFloat(got, 0, 0.2872281283062649, 1e-9); err != nil {
			return err
		}
		return wantCount(got, 1, 10)
	case "select stddev(cur) from off10 where ts >= 1796544950003 and ts < 1796544950008":
		return wantFloat(got, 0, 0.14142135623731, 1e-9)
	case "select avg(cur) from d1":
		return wantFloat(got, 0, 1.100000024, 1e-8)
	case "select avg(cur) from m6":
		return wantFloat(got, 0, 5.49999996, 1e-8)
	case "select min(cur), max(cur) from d1":
		if err := wantFloat(got, 0, float64(float32(1.1)), 1e-9); err != nil {
			return err
		}
		return wantFloat(got, 1, float64(float32(1.1)), 1e-9)
	case "select min(vol), max(vol) from m6":
		if err := wantInt(got, 0, 10); err != nil {
			return err
		}
		return wantInt(got, 1, 90)
	case "select first(cur), last(cur) from d1":
		if err := wantFloat(got, 0, float64(float32(1.1)), 1e-9); err != nil {
			return err
		}
		return wantFloat(got, 1, float64(float32(1.1)), 1e-9)
	case "select first(vol) from m6":
		return wantInt(got, 0, 10)
	case "select last(vol) from m6":
		return wantInt(got, 0, 90)
	case "select first(note), last(note) from d10":
		if err := wantStr(got, 0, "ab"); err != nil {
			return err
		}
		return wantStr(got, 1, "ab")
	case "select avg(cur), min(cur), max(cur) from m6":
		if err := wantFloat(got, 0, 5.49999996, 1e-8); err != nil {
			return err
		}
		if err := wantFloat(got, 1, float64(float32(1.1)), 1e-9); err != nil {
			return err
		}
		return wantFloat(got, 2, float64(float32(9.9)), 1e-9)
	case "select last_row(cur) from d1":
		return wantFloat(got, 0, float64(float32(1.1)), 1e-9)
	case "select last_row(vol) from m6":
		return wantInt(got, 0, 90)
	case "select last_row(cur), last_row(vol) from m6":
		if err := wantFloat(got, 0, float64(float32(9.9)), 1e-9); err != nil {
			return err
		}
		return wantInt(got, 1, 90)
	case "select last_row(note) from d10":
		return wantStr(got, 0, "ab")
	case "select top(vol,2) from m6":
		if err := wantCellTS(got, 0); err != nil {
			return err
		}
		if err := wantCellInt(got, 0, 1, 80); err != nil {
			return err
		}
		if err := wantCellTS(got, 1); err != nil {
			return err
		}
		return wantCellInt(got, 1, 1, 90)
	case "select bottom(vol,2) from m6":
		if err := wantCellInt(got, 0, 1, 10); err != nil {
			return err
		}
		return wantCellInt(got, 1, 1, 20)
	case "select bottom(vol,1) from m6":
		return wantCellInt(got, 0, 1, 10)
	case "select top(cur,2) from d1":
		if err := wantCellTS(got, 0); err != nil {
			return err
		}
		return wantFloat(got, 1, float64(float32(1.1)), 1e-9)
	case "select top(vol,2) from m6 where city='h'":
		if err := wantCellTS(got, 0); err != nil {
			return err
		}
		return wantCellInt(got, 0, 1, 80)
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
		return wantFloat(got, 1, 1.5, 1e-9)
	}
	// Window plan value checks against the CLI baselines. win10 starts at
	// 1796544950000 ms (08:15:50.000) with v = 1..10 one row per second.
	const win0 = int64(1796544950000)
	wantRow := func(r int, ts int64) error {
		if v, ok := got[r][0].(int64); !ok || v != ts {
			return fmt.Errorf("row %d ts = %v, want %d", r, got[r][0], ts)
		}
		return nil
	}
	switch sql {
	case "select count(*) from win10 interval(2s)":
		for r := range got {
			if err := wantRow(r, win0+int64(2000*r)); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 1, 2); err != nil {
				return err
			}
		}
		return nil
	case "select count(*) from win10 interval(3s,1s)":
		wantC := []int64{2, 3, 3, 2}
		for r := range got {
			if err := wantRow(r, win0-1000+int64(3000*r)); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 1, wantC[r]); err != nil {
				return err
			}
		}
		return nil
	case "select count(*) from win10 interval(2s) sliding(1s)":
		for r := range got {
			if err := wantRow(r, win0-1000+int64(1000*r)); err != nil {
				return err
			}
			want := int64(2)
			if r == 0 || r == 10 {
				want = 1
			}
			if err := wantCellInt(got, r, 1, want); err != nil {
				return err
			}
		}
		return nil
	case "select count(*) from win10 where v > 3 interval(2s)":
		wantC := []int64{1, 2, 2, 2}
		for r := range got {
			if err := wantRow(r, win0+2000+int64(2000*r)); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 1, wantC[r]); err != nil {
				return err
			}
		}
		return nil
	case "select first(v), last(v) from win10 interval(3s)":
		for r := range got {
			if err := wantRow(r, win0-2000+int64(3000*r)); err != nil {
				return err
			}
			// 窗口 [48+3r, 51+3r) 内 ts 50..59：首行 r=0 落在 50(v1)，其余落在 48+3r(v=3r-1)
			f := int64(3*r - 1)
			if r == 0 {
				f = 1
			}
			if err := wantCellInt(got, r, 1, f); err != nil {
				return err
			}
			l := int64(3*r + 1)
			if l > 10 {
				l = 10
			}
			if err := wantCellInt(got, r, 2, l); err != nil {
				return err
			}
		}
		return nil
	case "select first(v), last(v) from win10 interval(3s) sliding(1s)":
		for r := range got {
			if err := wantRow(r, win0-2000+int64(1000*r)); err != nil {
				return err
			}
			f := int64(r - 1)
			if f < 1 {
				f = 1
			}
			l := int64(r + 1)
			if l > 10 {
				l = 10
			}
			if err := wantCellInt(got, r, 1, f); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 2, l); err != nil {
				return err
			}
		}
		return nil
	case "select count(v), sum(v), avg(v), min(v), max(v), twa(v) from win10 interval(2s)":
		// 与 taos CLI 基线一致：末窗 [58,60) 的 twa 恰为 (9+10)/2，其余窗因积分止于 2s-0.5ms 而略偏移
		wantTwa := []float64{1.9995, 3.9995, 5.9995, 7.9995, 9.5}
		for r := range got {
			if err := wantRow(r, win0+int64(2000*r)); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 1, 2); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 2, int64(4*r+3)); err != nil {
				return err
			}
			if err := wantCellFloat(got, r, 3, float64(4*r+3)/2, 1e-9); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 4, int64(2*r+1)); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 5, int64(2*r+2)); err != nil {
				return err
			}
			if err := wantCellFloat(got, r, 6, wantTwa[r], 1e-4); err != nil {
				return err
			}
		}
		return nil
	case "select count(*) from win10 session(ts,2s)":
		if err := wantRow(0, win0); err != nil {
			return err
		}
		return wantCellInt(got, 0, 1, 10)
	case "select count(*) from win10 session(ts,500a)":
		for r := range got {
			if err := wantRow(r, win0+int64(1000*r)); err != nil {
				return err
			}
			if err := wantCellInt(got, r, 1, 1); err != nil {
				return err
			}
		}
		return nil
	}
	return nil
}

func wantUint(got [][]any, idx int, want uint64) error {
	v, ok := got[0][idx].(uint64)
	if !ok || v != want {
		return fmt.Errorf("cell %d = %v (%T), want %d", idx, got[0][idx], got[0][idx], want)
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

func wantFloat(got [][]any, idx int, want float64, tol float64) error {
	var v float64
	switch x := got[0][idx].(type) {
	case float64:
		v = x
	case float32:
		v = float64(x)
	default:
		return fmt.Errorf("cell %d = %v (%T), want %v", idx, got[0][idx], got[0][idx], want)
	}
	if math.Abs(v-want) > tol {
		return fmt.Errorf("cell %d = %v, want %v", idx, v, want)
	}
	return nil
}

func wantInt(got [][]any, idx int, want int64) error {
	switch x := got[0][idx].(type) {
	case int32:
		if int64(x) != want {
			return fmt.Errorf("cell %d = %v, want %d", idx, x, want)
		}
	case int64:
		if x != want {
			return fmt.Errorf("cell %d = %v, want %d", idx, x, want)
		}
	default:
		return fmt.Errorf("cell %d = %v (%T), want %d", idx, got[0][idx], got[0][idx], want)
	}
	return nil
}

func wantStr(got [][]any, idx int, want string) error {
	if s, ok := got[0][idx].(string); !ok || s != want {
		return fmt.Errorf("cell %d = %v (%T), want %q", idx, got[0][idx], got[0][idx], want)
	}
	return nil
}

// wantStrPrefix checks a string cell against a prefix: the taos CLI truncates
// the leastsquares result to its display width, so only the leading part of
// the "{slop:%f, intercept:%f}" VARSTR is a shared baseline.
func wantStrPrefix(got [][]any, idx int, want string) error {
	if s, ok := got[0][idx].(string); !ok || !strings.HasPrefix(s, want) {
		return fmt.Errorf("cell %d = %v (%T), want prefix %q", idx, got[0][idx], got[0][idx], want)
	}
	return nil
}

func wantNote(got [][]any, idx int) error {
	if s, ok := got[0][idx].(string); !ok || s != "北京" {
		return fmt.Errorf("cell %d = %v (%T), want 北京", idx, got[0][idx], got[0][idx])
	}
	return nil
}

// wantCellFloat checks a float cell of any row (row-function results are
// multi-row, unlike the merged selectivity rows).
func wantCellFloat(got [][]any, r, idx int, want float64, tol float64) error {
	var v float64
	switch x := got[r][idx].(type) {
	case float64:
		v = x
	case float32:
		v = float64(x)
	default:
		return fmt.Errorf("row %d cell %d = %v (%T), want %v", r, idx, got[r][idx], got[r][idx], want)
	}
	if math.Abs(v-want) > tol {
		return fmt.Errorf("row %d cell %d = %v, want %v", r, idx, v, want)
	}
	return nil
}

// wantCellInt checks an integer cell of any row (top/bottom fan-out results
// are multi-row, unlike the single merged selectivity row).
func wantCellInt(got [][]any, r, idx int, want int64) error {
	switch x := got[r][idx].(type) {
	case int32:
		if int64(x) != want {
			return fmt.Errorf("row %d cell %d = %v, want %d", r, idx, x, want)
		}
	case int64:
		if x != want {
			return fmt.Errorf("row %d cell %d = %v, want %d", r, idx, x, want)
		}
	default:
		return fmt.Errorf("row %d cell %d = %v (%T), want %d", r, idx, got[r][idx], got[r][idx], want)
	}
	return nil
}

func wantCellTS(got [][]any, r int) error {
	if v, ok := got[r][0].(int64); !ok || v == 0 {
		return fmt.Errorf("row %d ts cell = %v (%T), want an int64 timestamp", r, got[r][0], got[r][0])
	}
	return nil
}
