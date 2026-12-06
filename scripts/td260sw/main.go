// Command td260sw verifies the super-table INTERVAL window fan-out against
// the local 2.6.0.12 docker deployment. Every expected row matches the
// `taos -s` CLI baseline captured for the same query on the tdgo_sw stable
// (sw(ts, cur float, vol int) tags(city binary(8), gid int), children s1..s5,
// 24 rows spread over vgroups 11/12).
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
		Addr: env("TD260SW_NATIVE", "127.0.0.1:6430"), User: "root", Password: "taosdata",
		DB: "tdgo_sw", App: "td260sw",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer c.Close()
	fmt.Printf("connected acct=%s server=%s\n", c.AccountID(), c.ServerVersion())

	fail := 0
	check := func(sql string, want [][]any) {
		got, err := query(ctx, c, sql)
		if err != nil {
			fmt.Fprintf(os.Stderr, "FAIL %q: %v\n", sql, err)
			fail++
			return
		}
		if len(got) != len(want) {
			fmt.Fprintf(os.Stderr, "FAIL %q: %d rows, want %d (%v)\n", sql, len(got), len(want), got)
			fail++
			return
		}
		for r := range want {
			if len(want[r]) != len(got[r]) {
				fmt.Fprintf(os.Stderr, "FAIL %q row %d: %d cells, want %d\n", sql, r, len(got[r]), len(want[r]))
				fail++
				return
			}
			for i := 1; i < len(want[r]); i++ { // col 0 is the window ts: ordering checked below
				if !same(want[r][i], got[r][i]) {
					fmt.Fprintf(os.Stderr, "FAIL %q row %d col %d: got %v (%T), want %v\n", sql, r, i, got[r][i], got[r][i], want[r][i])
					fmt.Fprintf(os.Stderr, "     grid: %v\n", got)
					fail++
					return
				}
			}
		}
		// Window start ts must be strictly ascending (the merge sorts groups).
		for r := 1; r < len(got); r++ {
			if ts0, ok0 := got[r-1][0].(int64); ok0 {
				if ts1, ok1 := got[r][0].(int64); ok1 && ts1 <= ts0 {
					fmt.Fprintf(os.Stderr, "FAIL %q: window ts not ascending at row %d\n", sql, r)
					fail++
					return
				}
			}
		}
		fmt.Printf("OK   %q -> %d rows\n", sql, len(got))
	}
	mustReject := func(sql string) {
		if _, err := c.Query(ctx, sql); err == nil {
			fmt.Fprintf(os.Stderr, "FAIL %q: no rejection\n", sql)
			fail++
			return
		} else if !errors.Is(err, td.Err2xOutsideSubset) {
			fmt.Fprintf(os.Stderr, "FAIL %q: %v, want Err2xOutsideSubset\n", sql, err)
			fail++
			return
		}
		fmt.Printf("OK   %q rejected\n", sql)
	}

	// CLI baselines (docker exec td-go-td260c1 taos -s). ts cells: the window
	// start of each row, checked for ordering only; the value cells carry the
	// exact CLI numbers.
	check("select count(*) from sw interval(2s)", [][]any{
		{int64(0), int64(2)}, {int64(0), int64(5)}, {int64(0), int64(6)},
		{int64(0), int64(6)}, {int64(0), int64(4)}, {int64(0), int64(1)},
	})
	check("select first(cur),last(cur),sum(vol),count(*) from sw interval(3s)", [][]any{
		{int64(0), 3.1, 1.1, int64(103), int64(4)},
		{int64(0), 1.2, 1.4, int64(201), int64(9)},
		{int64(0), 1.5, 5.1, int64(232), int64(8)},
		{int64(0), 2.7, 5.3, int64(129), int64(3)},
	})
	check("select count(*) from sw where vol>25 interval(2s)", [][]any{
		{int64(0), int64(2)}, {int64(0), int64(2)}, {int64(0), int64(2)},
		{int64(0), int64(2)}, {int64(0), int64(3)}, {int64(0), int64(1)},
	})
	check("select count(*) from sw where city='a' interval(2s)", [][]any{
		{int64(0), int64(3)}, {int64(0), int64(4)}, {int64(0), int64(4)}, {int64(0), int64(2)},
	})
	check("select count(*) from sw interval(2s,1s)", [][]any{
		{int64(0), int64(1)}, {int64(0), int64(3)}, {int64(0), int64(6)},
		{int64(0), int64(6)}, {int64(0), int64(5)}, {int64(0), int64(3)},
	})
	check("select count(*) from sw interval(4s) sliding(2s)", [][]any{
		{int64(0), int64(2)}, {int64(0), int64(7)}, {int64(0), int64(11)}, {int64(0), int64(12)},
		{int64(0), int64(10)}, {int64(0), int64(5)}, {int64(0), int64(1)},
	})
	check("select count(*) from sw interval(2s) limit 3", [][]any{
		{int64(0), int64(2)}, {int64(0), int64(5)}, {int64(0), int64(6)},
	})
	check("select min(vol),max(vol),avg(vol) from sw interval(3s)", [][]any{
		{int64(0), int64(10), int64(32), 25.75},
		{int64(0), int64(11), int64(35), 67.0 / 3.0},
		{int64(0), int64(14), int64(50), 29.0},
		{int64(0), int64(26), int64(52), 43.0},
	})
	check("select spread(vol) from sw interval(2s)", [][]any{
		{int64(0), 1.0}, {int64(0), 23.0}, {int64(0), 23.0},
		{int64(0), 27.0}, {int64(0), 26.0}, {int64(0), 0.0},
	})
	check("select tbname,first(cur) from sw interval(2s)", [][]any{
		{int64(0), "s3", 3.1}, {int64(0), "s1", 1.1}, {int64(0), "s1", 1.3},
		{int64(0), "s1", 1.5}, {int64(0), "s2", 2.6}, {int64(0), "s5", 5.3},
	})

	mustReject("select count(*) from sw session(ts,2s)")
	mustReject("select count(*) from sw interval(2s) limit 2 offset 1")
	mustReject("select count(*) from sw interval(2s) order by ts desc")
	mustReject("select last_row(vol) from sw interval(2s)")
	mustReject("select percentile(vol,50) from sw interval(2s)")

	if fail > 0 {
		fmt.Fprintf(os.Stderr, "SW-WINDOW: %d FAILURES\n", fail)
		os.Exit(1)
	}
	fmt.Println("SW-WINDOW OK")
}

func query(ctx context.Context, c *td.Client2x, sql string) ([][]any, error) {
	rows, err := c.Query(ctx, sql)
	if err != nil {
		return nil, fmt.Errorf("%q: query: %w", sql, err)
	}
	defer rows.Close()
	var got [][]any
	for rows.Next(ctx) {
		got = append(got, append([]any(nil), rows.Values()...))
	}
	return got, rows.Err()
}

// same compares a baseline cell against a result cell; numeric baselines are
// placeholders: column 0 only pins ordering, so its absolute value (the
// session-dependent window start) is not compared. int64 compares exactly,
// floats within 1e-6, strings exactly.
func same(want, got any) bool {
	if got == nil {
		return want == nil
	}
	switch w := want.(type) {
	case int64:
		switch g := got.(type) {
		case int64:
			return g == w
		case float64:
			return math.Abs(g-float64(w)) < 1e-6
		case float32:
			return math.Abs(float64(g)-float64(w)) < 1e-6
		}
	case float64:
		switch g := got.(type) {
		case float64:
			return math.Abs(g-w) < 1e-6
		case float32:
			return math.Abs(float64(g)-w) < 1e-6
		case int64:
			return math.Abs(float64(g)-w) < 1e-6
		}
	case string:
		s, ok := got.(string)
		return ok && s == w
	}
	return fmt.Sprint(got) == fmt.Sprint(want)
}
