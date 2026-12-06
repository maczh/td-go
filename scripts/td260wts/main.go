// Command td260wts verifies the single-table INTERVAL/SESSION window queries
// with pushed-down ts conditions and FILL against the local 2.6.0.12 docker
// deployment. Every expected row matches the `taos -s` CLI baseline captured
// for the same query on tdgo_fan6.win10 (child table, ts
// 2026-12-06 08:15:50.000 +1s x10, v 1..10, millisecond precision), which is
// also the fixture behind the wts/01..12 wire goldens.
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

// ts of 2026-12-06 08:15:44.000 +08:00 in milliseconds (the golden anchors).
const t44 = int64(1796544944000)

func at(sec int) int64 { return t44 + int64(sec)*1000 }

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	c, err := td.Open2x(ctx, td.Config2x{
		Addr: env("TD260WTS_NATIVE", "127.0.0.1:6430"), User: "root", Password: "taosdata",
		DB: "tdgo_fan6", App: "td260wts",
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
			for i := range want[r] {
				if !same(want[r][i], got[r][i]) {
					fmt.Fprintf(os.Stderr, "FAIL %q row %d col %d: got %v (%T), want %v\n", sql, r, i, got[r][i], got[r][i], want[r][i])
					fmt.Fprintf(os.Stderr, "     grid: %v\n", got)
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
	// Client-side CLI-mirroring errors (validateFillNode /
	// checkQueryRangeForFill): any error is fine, a success is not.
	mustFail := func(sql string) {
		if _, err := c.Query(ctx, sql); err == nil {
			fmt.Fprintf(os.Stderr, "FAIL %q: accepted, want the 2.6 client to refuse\n", sql)
			fail++
			return
		}
		fmt.Printf("OK   %q refused: client-side\n", sql)
	}

	// ts-condition pushdown into the window (wts/01..07 + colcond).
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:53.000' interval(2s)", [][]any{
		{at(8), int64(1)}, {at(10), int64(2)}, {at(12), int64(2)}, {at(14), int64(2)},
	})
	check("select count(*) from win10 where ts < '2026-12-06 08:15:56.000' interval(2s)", [][]any{
		{at(6), int64(2)}, {at(8), int64(2)}, {at(10), int64(2)},
	})
	check("select count(*),sum(v) from win10 where ts >= '2026-12-06 08:15:52.000' and ts < '2026-12-06 08:15:58.000' interval(3s)", [][]any{
		{at(7), int64(2), int64(7)}, {at(10), int64(3), int64(18)}, {at(13), int64(1), int64(8)},
	})
	check("select first(v),last(v) from win10 where ts > '2026-12-06 08:15:52.500' interval(3s)", [][]any{
		{at(7), int64(4), int64(4)}, {at(10), int64(5), int64(7)}, {at(13), int64(8), int64(10)},
	})
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:51.000' session(ts,2s)", [][]any{
		{at(7), int64(9)},
	})
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:53.000' interval(2s,1s)", [][]any{
		{at(9), int64(2)}, {at(11), int64(2)}, {at(13), int64(2)}, {at(15), int64(1)},
	})
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:53.000' and v > 3 interval(2s)", [][]any{
		{at(8), int64(1)}, {at(10), int64(2)}, {at(12), int64(2)}, {at(14), int64(2)},
	})

	// FILL over ts in [44,53]: three empty leading windows make each fill
	// mode observable (wts/08..12).
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(null)", [][]any{
		{at(0), nil}, {at(2), nil}, {at(4), nil}, {at(6), int64(2)}, {at(8), int64(2)},
	})
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(value, 7)", [][]any{
		{at(0), int64(7)}, {at(2), int64(7)}, {at(4), int64(7)}, {at(6), int64(2)}, {at(8), int64(2)},
	})
	check("select count(*),avg(v) from win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(prev)", [][]any{
		{at(0), nil, nil}, {at(2), nil, nil}, {at(4), nil, nil},
		{at(6), int64(2), 1.5}, {at(8), int64(2), 3.5},
	})
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(none)", [][]any{
		{at(6), int64(2)}, {at(8), int64(2)},
	})
	check("select count(*) from win10 where ts >= '2026-12-06 08:15:44.000' and ts <= '2026-12-06 08:15:53.000' interval(2s) fill(next)", [][]any{
		{at(0), int64(2)}, {at(2), int64(2)}, {at(4), int64(2)}, {at(6), int64(2)}, {at(8), int64(2)},
	})

	// Forms without a captured golden stay rejected; the fill range rule is
	// a client-side error mirroring the CLI message.
	mustReject("select count(*) from tdgo_sw.sw interval(2s) fill(null)")
	mustReject("select count(*) from win10 session(ts,2s) fill(null)")
	mustReject("select count(*) from win10 interval(2s) fill(linear)")
	mustFail("select count(*) from win10 interval(2s) fill(null)")
	mustFail("select count(*) from win10 where ts >= '2026-12-06 08:15:53.000' interval(2s) fill(null)")

	if fail > 0 {
		fmt.Fprintf(os.Stderr, "WTS-WINDOW: %d FAILURES\n", fail)
		os.Exit(1)
	}
	fmt.Println("WTS-WINDOW OK")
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

// same compares one baseline cell against one result cell exactly for
// int64/string/nil and within 1e-6 for floats.
func same(want, got any) bool {
	if got == nil || want == nil {
		return got == want
	}
	switch w := want.(type) {
	case int64:
		switch g := got.(type) {
		case int64:
			return g == w
		case int32:
			return int64(g) == w
		case int16:
			return int64(g) == w
		case int8:
			return int64(g) == w
		}
	case float64:
		switch g := got.(type) {
		case float64:
			return math.Abs(g-w) < 1e-6
		case float32:
			return math.Abs(float64(g)-w) < 1e-6
		}
	case string:
		s, ok := got.(string)
		return ok && s == w
	}
	return fmt.Sprint(got) == fmt.Sprint(want)
}
