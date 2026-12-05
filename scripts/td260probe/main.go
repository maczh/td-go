// Command td260probe exercises a TDengine 2.6 server through this driver:
// it attempts the adapter (WebSocket) route and the native (taosd) route,
// then, over whichever route answers, runs a DDL / DML / query pass.
//
// Environment:
//
//	TD260_WS      adapter address, default 127.0.0.1:6341
//	TD260_NATIVE  taosd address, default 127.0.0.1:6330
//	TD260_DB      database name, default td260probe
//
// The pass prints one line per statement; the exit code is 0 whenever the
// WebSocket route completed its suite, which is how the Makefile-style
// wrapper decides the server is usable.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/td"
)

var (
	wsAddr     = env("TD260_WS", "127.0.0.1:6341")
	nativeAddr = env("TD260_NATIVE", "127.0.0.1:6330")
	db         = env("TD260_DB", "td260probe")
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	// The native session is created on Open but only dialled on the first
	// write, so its verdict comes from WriteRows further down.
	c, wsErr := td.Open(ctx, td.Config{
		Endpoints: []string{wsAddr},
		User:      "root",
		Password:  "taosdata",
		DB:        db,
		App:       "td260probe",
		Native:    []string{nativeAddr},
	})
	if wsErr != nil {
		fmt.Printf("WS  connect %s FAILED: %v\n", wsAddr, wsErr)
		os.Exit(2)
	}
	defer c.Close()

	ver, err := c.Query(ctx, "select server_version()")
	if err != nil {
		fmt.Printf("WS  query server_version FAILED: %v\n", err)
		os.Exit(2)
	}
	var version string
	for ver.Next(ctx) {
		if v, err := ver.Str(0); err == nil {
			version = v
		}
	}
	ver.Close()
	fmt.Printf("WS  connect %s OK, server_version = %s\n", wsAddr, version)

	fmt.Printf("NAT route configured at %s (dialled on first write)\n", nativeAddr)

	if err := wsSuite(ctx, c); err != nil {
		fmt.Printf("WS  suite FAILED: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("WS  suite OK\n")

	if err := nativeSuite(ctx, c); err != nil {
		fmt.Printf("NAT suite FAILED: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("NAT suite OK\n")
}

// wsSuite runs DDL, DML and queries over the adapter route, echoing each
// statement's outcome. It fails fast on the first unexpected result so the
// log shows exactly where 2.6 diverges.
func wsSuite(ctx context.Context, c *td.Client) error {
	ddl := []string{
		"create database if not exists " + db + " keep 365 days 10 blocks 4 update 1",
		"use " + db,
		"create stable if not exists meters (ts timestamp, cur float, volt int, phase float) " +
			"tags (loc binary 32, groupid int)",
		"create table if not exists d1 using meters tags (\"beijing\", 1)",
		"create table if not exists d2 using meters tags (\"shanghai\", 2)",
		"alter stable meters add tag region binary 16",
		"alter table d1 set tag region = \"north\"",
	}
	for _, sql := range ddl {
		if _, err := c.Exec(ctx, sql); err != nil {
			return fmt.Errorf("DDL %q: %w", sql, err)
		}
		fmt.Printf("DDL ok: %s\n", sql)
	}

	dml := []string{
		"insert into d1 values (now-10m, 10.3, 220, 0.31) (now-9m, 11.4, 221, 0.32)",
		"insert into d1 (ts, cur, volt, phase) values (now-8m, 12.1, 222, 0.33)",
		"insert into d2 values (now-10m, 20.1, 230, 0.41) (now-9m, 21.2, 231, 0.42)",
		"insert into d1 values (now-10m, 10.5, 220, 0.31)", // duplicate ts, update=1 overwrite
	}
	for _, sql := range dml {
		n, err := c.Exec(ctx, sql)
		if err != nil {
			return fmt.Errorf("DML %q: %w", sql, err)
		}
		fmt.Printf("DML ok (affected %d): %s\n", n, sql)
	}

	queries := []string{
		"select count(*) from meters",
		"select * from d1 order by ts desc limit 2",
		"select loc, groupid, region from d1",
		"select avg(cur), max(volt) from meters",
		"select _wstart, _wend, avg(cur) from meters interval(2m) fill(prev)",
		"select _wstart, last_row(cur) from meters partition by tbname interval(2m)",
		"select first(cur), last(cur), min(cur), max(cur), sum(volt) from meters",
		"select count(*) from meters where loc = 'beijing'",
		"select groupid, count(*) from meters group by groupid",
		"select tbname, count(*) from meters group by tbname",
	}
	for _, sql := range queries {
		r, err := c.Query(ctx, sql)
		if err != nil {
			return fmt.Errorf("QUERY %q: %w", sql, err)
		}
		rows := 0
		for r.Next(ctx) {
			if rows == 0 {
				names := make([]string, len(r.Fields()))
				for i, f := range r.Fields() {
					names[i] = f.Name
				}
				vals, _ := r.Values()
				fmt.Printf("QUERY first row %v cols %v: %s\n", vals, names, sql)
			}
			rows++
		}
		if err := r.Err(); err != nil {
			r.Close()
			return fmt.Errorf("QUERY walk %q: %w", sql, err)
		}
		if err := r.Close(); err != nil {
			return fmt.Errorf("QUERY close %q: %w", sql, err)
		}
		fmt.Printf("QUERY rows=%d: %s\n", rows, sql)
	}

	drop := []string{
		"drop table if exists d1",
		"drop table if exists d2",
		"drop stable if exists meters",
		"drop database if exists " + db,
	}
	for _, sql := range drop {
		if _, err := c.Exec(ctx, sql); err != nil {
			return fmt.Errorf("DROP %q: %w", sql, err)
		}
		fmt.Printf("DROP ok: %s\n", sql)
	}
	return nil
}

// nativeSuite drives the raw rows path, the whole point of the native route:
// a submit goes straight to the vnode with no SQL parsed.
func nativeSuite(ctx context.Context, c *td.Client) error {
	base := time.Now().Add(-5 * time.Minute).Truncate(time.Second)

	// Auto-create the child table on the write itself: Stable and Tags make
	// the submit carry an inline create request.
	n, err := c.WriteRows(ctx, db, td.Batch{
		Table:  "n1",
		Stable: "nmeters",
		Tags:   []any{"factory-a", int32(7)},
		Rows: []td.Row{
			{base, 1.0},
			{base.Add(time.Second), 2.0},
			{base.Add(2 * time.Second), 3.0},
		},
	})
	if err != nil {
		return fmt.Errorf("WriteRows (auto-create stable+table): %w", err)
	}
	fmt.Printf("NAT WriteRows auto-create wrote %d rows\n", n)

	// Plain write into the table that now exists.
	n, err = c.WriteRows(ctx, db, td.Batch{
		Table: "n1",
		Rows: []td.Row{
			{base.Add(3 * time.Second), 4.0},
			{base.Add(4 * time.Second), nil},
		},
	})
	if err != nil {
		return fmt.Errorf("WriteRows plain: %w", err)
	}
	fmt.Printf("NAT WriteRows plain wrote %d rows\n", n)

	r, err := c.Query(ctx, "select count(*), last(val) from "+db+".n1")
	if err != nil {
		return fmt.Errorf("NAT verify query: %w", err)
	}
	for r.Next(ctx) {
		vals, _ := r.Values()
		fmt.Printf("NAT verify: count=%v last=%v\n", vals[0], vals[1])
	}
	err = r.Err()
	r.Close()
	if err != nil {
		return fmt.Errorf("NAT verify walk: %w", err)
	}

	if _, err := c.Exec(ctx, "drop stable if exists "+db+".nmeters cascade"); err != nil {
		return fmt.Errorf("NAT drop: %w", err)
	}
	if _, err := c.Exec(ctx, "drop database if exists "+db); err != nil {
		return fmt.Errorf("NAT drop db: %w", err)
	}
	return nil
}
