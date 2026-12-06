// Command td260all is the QA acceptance probe for TDengine 2.6.0.12 across all
// three protocol families against the live servers:
//
//	native  td.Client2x    -> taosd RPC (127.0.0.1:6330)
//	rest    rest.Client    -> taosAdapter /rest/sql (http://127.0.0.1:6341)
//	ws      wsx.Dial       -> taosAdapter WebSocket endpoints (127.0.0.1:6341)
//
// Every step prints PASS / FAIL / REFUSED (expected rejection) with the values
// read back. The time-series function matrix runs over a known 12-point linear
// series so every result can be asserted exactly. All objects use timestamped
// temporary names and are dropped at the end.
//
// Measured 2.6 adapter conventions this probe asserts against:
//
//   - a write statement answers head=["affected_rows"], rows=1 and the real
//     affected count in data[0][0]; the `rows` field is NOT the affected count;
//   - window/time functions answer the primary ts column first: interval adds
//     [ts, _wstart, agg], diff/csum/mavg/derivative/top/bottom/unique answer
//     [ts, value], plain aggregates answer [value];
//   - timestamps render as "2006-01-02 15:04:05.000" strings in adapter UTC;
//   - fill(value,v) renders v into the _wstart cell of empty leading/trailing
//     windows as a timestamp (a 2.x quirk), the filled agg cell stays numeric.
package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/rest"
	"github.com/maczh/td-go/v2/td"
	"github.com/maczh/td-go/v2/wsx"
)

const (
	nativeAddr = "127.0.0.1:6330"
	restBase   = "http://127.0.0.1:6341"
	wsAddr     = "127.0.0.1:6341"
	ws33Addr   = "127.0.0.1:6141" // 3.3 adapter: positive control
	user       = "root"
	pass       = "taosdata"
)

var (
	ctx      context.Context
	passed   int
	failed   int
	refusedC int
	rc       *rest.Client
	failures []string
)

func emit(status, sec, name, detail string) {
	line := fmt.Sprintf("%-8s [%s] %s%s", status, sec, name, tail(detail))
	fmt.Println(line)
	switch status {
	case "PASS":
		passed++
	case "REFUSED":
		refusedC++
	case "FAIL":
		failed++
		failures = append(failures, line)
	}
}

func tail(detail string) string {
	if detail == "" {
		return ""
	}
	return ": " + detail
}

func p(sec, name, detail string) { emit("PASS", sec, name, detail) }
func f(sec, name, detail string) { emit("FAIL", sec, name, detail) }
func rf(sec, name, detail string) {
	emit("REFUSED", sec, name, detail)
}
func info(sec, name, detail string) { emit("INFO", sec, name, detail) }

// ---------- REST helpers ----------

// rExec asserts a write statement's affected count, which the 2.6 adapter
// reports as data[0][0] under an affected_rows head, not the rows field.
func rExec(sec, name, sql string, want int64) {
	resp, err := rc.Query(ctx, sql)
	if err != nil {
		f(sec, name, err.Error())
		return
	}
	if len(resp.Data) == 0 || len(resp.Data[0]) == 0 {
		f(sec, name, fmt.Sprintf("no affected_rows cell: rows=%d data=%v", resp.Rows, resp.Data))
		return
	}
	got := int64(fval(sec, name, resp.Data[0][0]))
	if got != want {
		f(sec, name, fmt.Sprintf("affected %d, want %d", got, want))
		return
	}
	p(sec, name, fmt.Sprintf("affected=%d", got))
}

func rQuery(sec, name, sql string, verify func(r rest.Response) string) {
	resp, err := rc.Query(ctx, sql)
	if err != nil {
		f(sec, name, err.Error())
		return
	}
	if d := verify(resp); d != "" {
		f(sec, name, d)
		return
	}
	p(sec, name, fmt.Sprintf("rows=%d", resp.Rows))
}

// rExpectFail runs SQL that the 2.6 server must reject; the error code is the
// evidence.
func rExpectFail(sec, name, sql string) {
	resp, err := rc.Query(ctx, sql)
	if err == nil {
		f(sec, name, fmt.Sprintf("expected server rejection, got code=0 rows=%d", resp.Rows))
		return
	}
	rf(sec, name, fmt.Sprintf("code=%d desc=%s", resp.Code, resp.Desc))
}

// fval pulls a JSON number out of a data cell.
func fval(sec, name string, v any) float64 {
	x, ok := v.(float64)
	if !ok {
		f(sec, name, fmt.Sprintf("expected a number, got %#v", v))
		return math.NaN()
	}
	return x
}

func sval(sec, name string, v any) string {
	x, ok := v.(string)
	if !ok {
		f(sec, name, fmt.Sprintf("expected a string, got %#v", v))
		return ""
	}
	return x
}

func wantf(sec, name string, got, want, tol float64) string {
	if math.IsNaN(got) {
		return "cell not a number"
	}
	if math.Abs(got-want) > tol {
		return fmt.Sprintf("got %g, want %g (tol %g)", got, want, tol)
	}
	return ""
}

func wantnil(sec, name string, v any) string {
	if v != nil {
		return fmt.Sprintf("expected NULL, got %#v", v)
	}
	return ""
}

func main() {
	var cancel context.CancelFunc
	ctx, cancel = context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	rc = td.RESTClient(restBase, user, pass)

	suffix := time.Now().UnixNano() % 100000
	dbNat := fmt.Sprintf("qa260a_%d", suffix)
	dbRest := fmt.Sprintf("qa260b_%d", suffix)
	dbWS := fmt.Sprintf("qa260c_%d", suffix)

	// Pre-cleanup in case an earlier run left the names behind.
	for _, db := range []string{dbNat, dbRest, dbWS, "dbgnd"} {
		_, _ = rc.Exec(ctx, "drop database if exists "+db)
	}

	sectionNative(dbNat)
	sectionRest(dbRest)
	sectionWS(dbWS)

	// Final cleanup: leave nothing behind.
	for _, db := range []string{dbNat, dbRest, dbWS} {
		resp, err := rc.Query(ctx, "drop database if exists "+db)
		if err != nil {
			info("cleanup", "drop database "+db, err.Error())
		} else {
			info("cleanup", "drop database "+db, fmt.Sprintf("affected=%v", resp.Data[0][0]))
		}
	}

	fmt.Println()
	fmt.Printf("========== SUMMARY: PASS=%d REFUSED(expected)=%d FAIL=%d ==========\n", passed, refusedC, failed)
	for _, l := range failures {
		fmt.Println("  " + l)
	}
	if failed > 0 {
		os.Exit(1)
	}
}

// =====================================================================
// Section 1: native (td.Client2x -> taosd 127.0.0.1:6330)
// =====================================================================

func sectionNative(db string) {
	const secName = "native"
	base := (time.Now().UnixMilli()/10000)*10000 - 60000

	// -- DDL: CREATE/DROP DATABASE through Exec.
	c0, err := td.Open2x(ctx, td.Config2x{Addr: nativeAddr, User: user, Password: pass, App: "td260all"})
	if err != nil {
		f(secName, "open2x (no DB)", err.Error())
		return
	}
	n, err := c0.Exec(ctx, "create database if not exists "+db)
	if err != nil {
		f(secName, "create database if not exists", err.Error())
		return
	}
	p(secName, "create database if not exists", fmt.Sprintf("affected=%d", n))
	if _, err := c0.Exec(ctx, "drop database "+db); err != nil {
		f(secName, "drop database", err.Error())
		return
	}
	p(secName, "drop database", "")
	if _, err := c0.Exec(ctx, "create database "+db); err != nil {
		f(secName, "create database", err.Error())
		return
	}
	p(secName, "create database", "")
	c0.Close()

	// -- Connection with DB.
	c, err := td.Open2x(ctx, td.Config2x{Addr: nativeAddr, User: user, Password: pass, DB: db, App: "td260all"})
	if err != nil {
		f(secName, "open2x (with DB)", err.Error())
		return
	}
	defer c.Close()
	if v := c.ServerVersion(); v != "2.6.0.12" {
		f(secName, "server version", fmt.Sprintf("got %q, want 2.6.0.12", v))
	} else {
		p(secName, "server version", v)
	}
	// The 2.6 mnode sends a numeric account id ("0" for the default account) in
	// SConnectRsp.acct, not the user name; verified on the wire (raw byte dump).
	if a := c.AccountID(); a == "" {
		f(secName, "account id from CONNECT", "empty")
	} else {
		p(secName, "account id from CONNECT (wire acct field)", a)
	}
	if c.DB() != db {
		f(secName, "session db", fmt.Sprintf("got %q, want %q", c.DB(), db))
	} else {
		p(secName, "session db", db)
	}
	if err := c.Ping(ctx); err != nil {
		f(secName, "ping (CM_HEARTBEAT)", err.Error())
	} else {
		p(secName, "ping (CM_HEARTBEAT)", "")
	}

	// -- DDL: structured CreateTable / DROP TABLE.
	name := "nt1"
	cols := []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8},
		{Name: "v", Type: proto.LegacyTypeInt, Bytes: 4},
		{Name: "s", Type: proto.LegacyTypeBinary, Bytes: 16},
	}
	if err := c.CreateTable(ctx, name, cols); err != nil {
		f(secName, "create table (structured)", err.Error())
		return
	}
	p(secName, "create table (structured)", name)

	// -- DML.
	if n, err := c.Exec(ctx, fmt.Sprintf("insert into %s values (%d, 1, 'a')", name, base)); err != nil || n != 1 {
		f(secName, "insert positioned values", fmt.Sprintf("affected=%d err=%v", n, err))
	} else {
		p(secName, "insert positioned values", "affected=1")
	}
	if n, err := c.Exec(ctx, fmt.Sprintf("insert into %s (s, v, ts) values ('b', 2, %d)", name, base+1)); err != nil || n != 1 {
		f(secName, "insert explicit columns out of order", fmt.Sprintf("affected=%d err=%v", n, err))
	} else {
		p(secName, "insert explicit columns out of order", "affected=1")
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "insert into %s values", name)
	for i := 0; i < 10; i++ {
		fmt.Fprintf(&sb, " (%d, %d, 'm%d')", base+100+int64(i), i, i)
	}
	if n, err := c.Exec(ctx, sb.String()); err != nil || n != 10 {
		f(secName, "insert multi-row values batch", fmt.Sprintf("affected=%d err=%v", n, err))
	} else {
		p(secName, "insert multi-row values batch", "affected=10")
	}
	if n, err := c.Exec(ctx, fmt.Sprintf("insert into %s (ts, v) values (now, 99)", name)); err != nil || n != 1 {
		f(secName, "insert with now", fmt.Sprintf("affected=%d err=%v", n, err))
	} else {
		p(secName, "insert with now", "affected=1")
	}

	// The super table for the auto-create path is created over REST (the 2.x
	// native Exec subset has no CREATE STABLE); the child insert itself is pure
	// native wire traffic.
	stable := "smq"
	if _, err := rc.Exec(ctx, fmt.Sprintf(
		"create table %s.%s (ts timestamp, val double, s binary(16)) tags (loc binary(16), grp int)", db, stable)); err != nil {
		f(secName, "create stable via REST (fixture)", err.Error())
		return
	}
	child := "nt1c"
	if n, err := c.Exec(ctx, fmt.Sprintf(
		"insert into %s using %s tags ('native', 7) values (%d, 3.5, 'c')", child, stable, base+2000)); err != nil || n != 1 {
		f(secName, "insert using stable tags (auto-create child)", fmt.Sprintf("affected=%d err=%v", n, err))
	} else {
		p(secName, "insert using stable tags (auto-create child)", "affected=1")
	}

	// -- Queries.
	rQuery := func(name2, sql string, verify func(r *td.Rows2x) string) {
		rows, err := c.Query(ctx, sql)
		if err != nil {
			f(secName, name2, err.Error())
			return
		}
		defer rows.Close()
		if d := verify(rows); d != "" {
			f(secName, name2, d)
			return
		}
		p(secName, name2, "")
	}
	collect := func(rows *td.Rows2x) ([][]any, string) {
		var all [][]any
		for rows.Next(ctx) {
			all = append(all, append([]any(nil), rows.Values()...))
		}
		if err := rows.Err(); err != nil {
			return nil, err.Error()
		}
		return all, ""
	}

	rQuery("select * (row count)", "select * from "+name, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 13 {
			return fmt.Sprintf("got %d rows, want 13", len(all))
		}
		return ""
	})
	rQuery("column projection", fmt.Sprintf("select v from %s where ts >= %d and ts <= %d", name, base+100, base+100),
		func(rows *td.Rows2x) string {
			all, d := collect(rows)
			if d != "" {
				return d
			}
			if len(all) != 1 {
				return fmt.Sprintf("got %d rows, want 1", len(all))
			}
			if all[0][0] != int32(0) {
				return fmt.Sprintf("got %#v, want int32(0)", all[0][0])
			}
			return ""
		})
	rQuery("order by ts desc limit 2", "select v, s from "+name+" order by ts desc limit 2", func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 2 {
			return fmt.Sprintf("got %d rows, want 2", len(all))
		}
		if all[0][0] != int32(99) {
			return fmt.Sprintf("first got %#v, want v=99 (the now row)", all[0][0])
		}
		if all[1][0] != int32(9) || all[1][1] != "m9" {
			return fmt.Sprintf("second got %#v, want v=9 s=m9", all[1])
		}
		return ""
	})
	rQuery("ts range (skey/ekey)", fmt.Sprintf("select * from %s where ts >= %d and ts <= %d", name, base+100, base+105),
		func(rows *td.Rows2x) string {
			all, d := collect(rows)
			if d != "" {
				return d
			}
			if len(all) != 6 {
				return fmt.Sprintf("got %d rows, want 6", len(all))
			}
			for i, r := range all {
				if r[1] != int32(i) {
					return fmt.Sprintf("row %d got %#v, want v=%d", i, r[1], i)
				}
			}
			return ""
		})

	// Column-condition pushdown (colCond): one case per relational operator,
	// plus a string condition.
	for _, tc := range []struct {
		sql  string
		want []int32
	}{
		{fmt.Sprintf("select v from %s where v > 8", name), []int32{9, 99}},
		{fmt.Sprintf("select v from %s where v < 1", name), []int32{0}},
		{fmt.Sprintf("select v from %s where v = 2", name), []int32{2, 2}},
		{fmt.Sprintf("select v from %s where v >= 9", name), []int32{9, 99}},
		{fmt.Sprintf("select v from %s where v <= 0", name), []int32{0}},
		{fmt.Sprintf("select v from %s where s = 'a'", name), []int32{1}},
	} {
		sql, want := tc.sql, tc.want
		rQuery("where values "+strings.TrimSpace(strings.SplitN(sql, "where ", 2)[1]),
			sql, func(rows *td.Rows2x) string {
				all, d := collect(rows)
				if d != "" {
					return d
				}
				var got []int32
				for _, r := range all {
					got = append(got, r[0].(int32))
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					return fmt.Sprintf("got %v, want %v", got, want)
				}
				return ""
			})
	}

	rQuery("super table fan-out select *", "select * from "+stable, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][1] != 3.5 {
			return fmt.Sprintf("got %#v, want 1 row val=3.5", all)
		}
		return ""
	})
	rQuery("super table tbname first-column projection", "select tbname, ts, val from "+stable, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if rows.Fields()[0].Name != "tbname" {
			return fmt.Sprintf("first field %q, want tbname", rows.Fields()[0].Name)
		}
		if len(all) != 1 || all[0][0] != child {
			return fmt.Sprintf("got %#v, want tbname=%s", all, child)
		}
		return ""
	})
	rQuery("child table read back", "select * from "+child, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][1] != 3.5 || all[0][2] != "c" {
			return fmt.Sprintf("got %#v, want 1 row (3.5, c)", all)
		}
		return ""
	})

	// -- Tag-condition pushdown on the super table (server-side tagCond).
	rQuery("stable tag cond filters server-side", "select * from "+stable+" where grp = 7", func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][1] != 3.5 {
			return fmt.Sprintf("got %#v, want the grp=7 child row only", all)
		}
		return ""
	})
	rQuery("stable tag cond excludes non-matching", "select * from "+stable+" where grp = 9", func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 0 {
			return fmt.Sprintf("got %#v, want 0 rows", all)
		}
		return ""
	})
	rQuery("stable tag cond + column cond", "select * from "+stable+" where grp = 7 and val > 3", func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 {
			return fmt.Sprintf("got %#v, want 1 row", all)
		}
		return ""
	})

	// -- Native aggregates (count/sum; additive client-side merge on stables).
	rQuery("aggregate count(*) on table", "select count(*) from "+name, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][0] != int64(13) {
			return fmt.Sprintf("got %#v, want [13]", all)
		}
		return ""
	})
	rQuery("aggregate sum(v) on table", "select sum(v) from "+name, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][0] != int64(147) {
			return fmt.Sprintf("got %#v, want [147]", all)
		}
		return ""
	})
	rQuery("aggregate avg(v) on table", "select avg(v) from "+name, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 {
			return fmt.Sprintf("got %d rows, want 1", len(all))
		}
		x, ok := nativeNum(all[0][0])
		if !ok {
			return fmt.Sprintf("avg = %#v, want a number", all[0][0])
		}
		if d := wantf(secName, "avg", x, 147.0/13, 1e-9); d != "" {
			return d
		}
		return ""
	})
	rQuery("aggregate min(v) on table", "select min(v) from "+name, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		x, ok := nativeNum(all[0][0])
		if !ok {
			return fmt.Sprintf("min = %#v, want a number", all[0][0])
		}
		return wantf(secName, "min", x, 0, 0)
	})
	rQuery("aggregate max(v) on table", "select max(v) from "+name, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		x, ok := nativeNum(all[0][0])
		if !ok {
			return fmt.Sprintf("max = %#v, want a number", all[0][0])
		}
		return wantf(secName, "max", x, 99, 0)
	})
	rQuery("aggregate count(*) fan-out on stable", "select count(*) from "+stable, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][0] != int64(1) {
			return fmt.Sprintf("got %#v, want [1]", all)
		}
		return ""
	})
	rQuery("aggregate sum(val) fan-out on stable", "select sum(val) from "+stable, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][0] != 3.5 {
			return fmt.Sprintf("got %#v, want [3.5]", all)
		}
		return ""
	})

	// -- Multi-block streaming: 2000 rows then watch Fetches().
	bulk := "nt2"
	if err := c.CreateTable(ctx, bulk, cols); err != nil {
		f(secName, "create bulk table", err.Error())
		return
	}
	p(secName, "create bulk table", bulk)
	for start := 0; start < 2000; start += 500 {
		var bb strings.Builder
		fmt.Fprintf(&bb, "insert into %s values", bulk)
		for i := start; i < start+500; i++ {
			fmt.Fprintf(&bb, " (%d, %d, 'b%d')", base+10000+int64(i), i%1000, i)
		}
		if n, err := c.Exec(ctx, bb.String()); err != nil || n != 500 {
			f(secName, "bulk insert 500-row batch", fmt.Sprintf("affected=%d err=%v", n, err))
		}
	}
	p(secName, "bulk insert 4x500 rows", "affected=2000")
	rows, err := c.Query(ctx, "select * from "+bulk)
	if err != nil {
		f(secName, "bulk query select *", err.Error())
		return
	}
	got, mismatch := 0, 0
	for rows.Next(ctx) {
		v := rows.Values()
		if v[1] != int32(got%1000) || v[2] != fmt.Sprintf("b%d", got) {
			mismatch++
		}
		got++
	}
	if err := rows.Err(); err != nil {
		f(secName, "bulk iterate", err.Error())
		return
	}
	fetches := rows.Fetches()
	rows.Close()
	if got != 2000 || mismatch != 0 {
		f(secName, "bulk verify", fmt.Sprintf("got %d rows (%d mismatched), want 2000 clean", got, mismatch))
	} else if fetches < 2 {
		f(secName, "multi-block Fetches()", fmt.Sprintf("fetches=%d, want >=2 for 2000 rows", fetches))
	} else {
		p(secName, "multi-block streaming Fetches()", fmt.Sprintf("2000 rows over %d fetch blocks", fetches))
	}
	rQuery("aggregate count(*) on bulk table", "select count(*) from "+bulk, func(rows *td.Rows2x) string {
		all, d := collect(rows)
		if d != "" {
			return d
		}
		if len(all) != 1 || all[0][0] != int64(2000) {
			return fmt.Sprintf("got %#v, want [2000]", all)
		}
		return ""
	})

	// -- Expected client-side refusals (outside the 2.x SELECT subset).
	refusals := []string{
		"select _wstart, sum(v) from " + name + " interval(1m)",
		"select v from " + name + " group by v",
		"select count(*) from " + stable + " where grp = 7", // needs the two-stage merge
		"select * from " + stable + " order by ts desc limit 2",
	}
	for _, sql := range refusals {
		_, err := c.Query(ctx, sql)
		if err == nil {
			f(secName, "expected refusal: "+firstWords(sql, 6), "query unexpectedly succeeded")
			continue
		}
		label := "parse/plan rejection"
		if errors.Is(err, td.Err2xOutsideSubset) {
			label = "Err2xOutsideSubset"
		}
		rf(secName, "expected refusal: "+firstWords(sql, 6), label)
	}

	// -- DDL cleanup on the native path.
	if _, err := c.Exec(ctx, "drop table "+name); err != nil {
		f(secName, "drop table", err.Error())
	} else {
		p(secName, "drop table", name)
	}
	if _, err := c.Exec(ctx, "drop table "+bulk); err != nil {
		f(secName, "drop table bulk", err.Error())
	} else {
		p(secName, "drop table bulk", bulk)
	}
}

func firstWords(s string, n int) string {
	w := strings.Fields(s)
	if len(w) > n {
		w = w[:n]
	}
	return strings.Join(w, " ")
}

// =====================================================================
// Section 2: REST (rest.Client -> taosAdapter http://127.0.0.1:6341)
// =====================================================================

func sectionRest(db string) {
	sec := "rest"
	base := (time.Now().UnixMilli()/10000)*10000 - 120000 // 12 rows: base .. base+110s

	// -- Connection + version.
	rQuery(sec, "connect: select server_version()", "select server_version()", func(r rest.Response) string {
		if r.Rows != 1 {
			return fmt.Sprintf("got %d rows, want 1", r.Rows)
		}
		return wantstr(sec, "server_version", sval(sec, "server_version", r.Data[0][0]), "2.6.0.12")
	})
	rExpectFail(sec, "error propagation: select from missing table", "select * from "+db+".qa_missing_x9")

	// -- DDL.
	rExec(sec, "create database", "create database "+db, 0)
	rExec(sec, "create stable (binary with parens)",
		fmt.Sprintf("create table %s.sm (ts timestamp, val double, num bigint, s binary(20)) tags (loc binary(16), grp int)", db), 0)
	rExec(sec, "create normal table", fmt.Sprintf("create table %s.rd (ts timestamp, v int)", db), 0)
	rExec(sec, "create second table for join", fmt.Sprintf("create table %s.re (ts timestamp, w int)", db), 0)

	// -- DML.
	rExec(sec, "insert single row", fmt.Sprintf("insert into %s.rd values (%d, 1)", db, base), 1)
	var sb strings.Builder
	fmt.Fprintf(&sb, "insert into %s.rd values", db)
	for i := 0; i < 5; i++ {
		fmt.Fprintf(&sb, " (%d, %d)", base+10+int64(i), i+2)
	}
	rExec(sec, "insert multi-row values batch", sb.String(), 5)
	rExec(sec, "insert explicit column list", fmt.Sprintf("insert into %s.rd (ts, v) values (%d, 7)", db, base+100), 1)
	rExec(sec, "insert using stable tags (12 rows, auto-create child)",
		fmt.Sprintf("insert into %s.s1 using %s.sm tags ('bj', 1) values", db, db)+
			rowsSQL(base, 12, "1s"), 12)
	rExec(sec, "insert second child (tag filter fixture)",
		fmt.Sprintf("insert into %s.s2 using %s.sm tags ('sh', 2) values", db, db)+
			rowsSQL(base, 3, "10x"), 3)
	rExec(sec, "insert third child (duplicate values for mode)",
		fmt.Sprintf("insert into %s.s3 using %s.sm tags ('sz', 3) values (%d, 5, 5, 'd0') (%d, 5, 6, 'd1') (%d, 7, 7, 'd2')",
			db, db, base+30000, base+30010, base+30020), 3)
	rExec(sec, "insert join counterpart rows",
		fmt.Sprintf("insert into %s.re values (%d, 10)", db, base)+
			fmt.Sprintf(" (%d, 11)", base+10)+
			fmt.Sprintf(" (%d, 12)", base+11)+
			fmt.Sprintf(" (%d, 13)", base+12)+
			fmt.Sprintf(" (%d, 14)", base+13)+
			fmt.Sprintf(" (%d, 15)", base+14)+
			fmt.Sprintf(" (%d, 16)", base+100), 7)
	rExec(sec, "create simple stable for session fixture",
		fmt.Sprintf("create table %s.ssm (ts timestamp, v int) tags (g int)", db), 0)
	rExec(sec, "insert session fixture child (12 rows)",
		fmt.Sprintf("insert into %s.s4 using %s.ssm tags (1) values", db, db)+
			rowsSQL2(base, 12), 12)
	rExec(sec, "insert gap fixture child (30s point missing)",
		fmt.Sprintf("insert into %s.s5 using %s.ssm tags (2) values", db, db)+
			rowsSQL2(base, 3)+fmt.Sprintf(" (%d, 4) (%d, 5)", base+40000, base+50000), 5)

	// -- Queries.
	rQuery(sec, "select * row count", fmt.Sprintf("select * from %s.rd", db), func(r rest.Response) string {
		if r.Rows != 7 {
			return fmt.Sprintf("got %d rows, want 7", r.Rows)
		}
		return ""
	})
	rQuery(sec, "order by ts desc limit 3", fmt.Sprintf("select v from %s.rd order by ts desc limit 3", db), func(r rest.Response) string {
		if r.Rows != 3 {
			return fmt.Sprintf("got %d rows, want 3", r.Rows)
		}
		for i, want := range []float64{7, 6, 5} {
			if d := wantf(sec, "v", fval(sec, "v", r.Data[i][0]), want, 0); d != "" {
				return d
			}
		}
		return ""
	})
	rQuery(sec, "join (two tables on ts)", fmt.Sprintf("select count(*) from %s.rd a, %s.re b where a.ts = b.ts", db, db),
		func(r rest.Response) string {
			return wantf(sec, "count", fval(sec, "count", r.Data[0][0]), 7, 0)
		})
	rQuery(sec, "subquery", fmt.Sprintf("select * from (select ts, v from %s.rd where v > 4)", db), func(r rest.Response) string {
		if r.Rows != 3 {
			return fmt.Sprintf("got %d rows, want 3", r.Rows)
		}
		return ""
	})
	rQuery(sec, "stable tag filter loc", fmt.Sprintf("select count(*) from %s.sm where loc = 'bj'", db), func(r rest.Response) string {
		return wantf(sec, "count", fval(sec, "count", r.Data[0][0]), 12, 0)
	})
	rQuery(sec, "stable tag filter grp", fmt.Sprintf("select count(*) from %s.sm where grp = 2", db), func(r rest.Response) string {
		return wantf(sec, "count", fval(sec, "count", r.Data[0][0]), 3, 0)
	})

	// -- Time-series function matrix over s1: 12 points, val = i, 10s apart.
	funcMatrix(sec, db, base)

	// -- 2.6 SQL surface checks.
	rQuery(sec, "INTERVAL(1n) accepted", fmt.Sprintf("select _wstart, count(*) from %s.s1 interval(1n)", db), func(r rest.Response) string {
		if r.Rows != 1 || len(r.ColumnMeta) != 3 {
			return fmt.Sprintf("rows=%d cols=%d, want 1 row of [ts,_wstart,count]", r.Rows, len(r.ColumnMeta))
		}
		return wantf(sec, "count", fval(sec, "count", r.Data[0][2]), 12, 0)
	})
	rQuery(sec, "INTERVAL(1y) accepted", fmt.Sprintf("select _wstart, count(*) from %s.s1 interval(1y)", db), func(r rest.Response) string {
		if r.Rows != 1 {
			return fmt.Sprintf("got %d rows, want 1", r.Rows)
		}
		return wantf(sec, "count", fval(sec, "count", r.Data[0][2]), 12, 0)
	})
	rQuery(sec, "session(ts,6s) on simple child table", fmt.Sprintf("select count(*) from %s.s4 session(ts, 6s)", db), func(r rest.Response) string {
		// 10s gaps exceed the 6s tolerance: one session per point, [ts,count].
		if r.Rows != 12 || len(r.ColumnMeta) != 2 {
			return fmt.Sprintf("rows=%d cols=%d, want 12 rows of [ts,count]", r.Rows, len(r.ColumnMeta))
		}
		for i := range r.Data {
			if d := wantf(sec, "count", fval(sec, "count", r.Data[i][1]), 1, 0); d != "" {
				return fmt.Sprintf("session %d: %s", i, d)
			}
		}
		return ""
	})
	rExpectFail(sec, "session window on wide-stable child (measured rejection)",
		fmt.Sprintf("select _wstart, _wend, count(*) from %s.s1 session(ts, 6s)", db))

	rExpectFail(sec, "no median()", fmt.Sprintf("select median(val) from %s.s1", db))
	rExpectFail(sec, "no _wend", fmt.Sprintf("select _wend from %s.s1", db))
	rExpectFail(sec, "no PARTITION BY", fmt.Sprintf("select _wstart, sum(val) from %s.s1 partition by tbname interval(10s)", db))
	rExpectFail(sec, "no CREATE INDEX", fmt.Sprintf("create index qa_idx on %s.s1 (val)", db))
	rExpectFail(sec, "no state_count", fmt.Sprintf("select state_count(val) from %s.s1", db))
	rExpectFail(sec, "no state_duration", fmt.Sprintf("select state_duration(val) from %s.s1", db))
	rExpectFail(sec, "derivative needs 3 params", fmt.Sprintf("select derivative(val, 1s) from %s.s1", db))
	rExpectFail(sec, "top/bottom cannot mix", fmt.Sprintf("select top(val, 2), bottom(val, 2) from %s.s1", db))
	rExpectFail(sec, "WHERE must precede INTERVAL", fmt.Sprintf("select _wstart, sum(val) from %s.s1 interval(10s) where ts >= %d", db, base))
	rExpectFail(sec, "fill needs explicit time range", fmt.Sprintf("select _wstart, sum(val) from %s.s1 interval(10s) fill(prev)", db))
	rExpectFail(sec, "VALUES without arithmetic", fmt.Sprintf("insert into %s.s1 values (now, 1+1, 1, 'x')", db))
	rExpectFail(sec, "no DROP STABLE CASCADE", fmt.Sprintf("drop stable %s.sm cascade", db))
	rExpectFail(sec, "no INTERPOLATE", fmt.Sprintf("select interpolate(val) from %s.s1", db))
	rExpectFail(sec, "no event_window", fmt.Sprintf("select _wstart, _wend from %s.s1 event_window(start with val > 5)", db))

	// -- DDL cleanup.
	rExec(sec, "drop table", fmt.Sprintf("drop table %s.rd", db), 0)
	rExec(sec, "drop stable", fmt.Sprintf("drop stable %s.sm", db), 0)
}

// rowsSQL builds " (ts, val, num, s)" rows: n points, val = 0..n-1.
// shape "1s": 10s apart from base, s = r<i>; shape "10x": val = i*10, 3 points.
func rowsSQL(base int64, n int, shape string) string {
	var sb strings.Builder
	for i := 0; i < n; i++ {
		switch shape {
		case "10x":
			fmt.Fprintf(&sb, " (%d, %d, %d, 'q%d')", base+10000*int64(i), i*10, i*10, i)
		default:
			fmt.Fprintf(&sb, " (%d, %d, %d, 'r%d')", base+10000*int64(i), i, i, i)
		}
	}
	return sb.String()
}

// rowsSQL2 builds " (ts, v)" rows: n points 10s apart from base, v = 0..n-1.
func rowsSQL2(base int64, n int) string {
	var sb strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&sb, " (%d, %d)", base+10000*int64(i), i)
	}
	return sb.String()
}

func funcMatrix(sec, db string, base int64) {
	s1 := db + ".s1"
	lo, hi := base-20000, base+130000 // fill scan window: 16 ten-second slots

	type fcase struct {
		name   string
		sql    string
		verify func(r rest.Response) string
	}
	cases := []fcase{
		{"count(val)", "select count(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "count", fval(sec, "count", r.Data[0][0]), 12, 0)
		}},
		{"sum(val)", "select sum(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "sum", fval(sec, "sum", r.Data[0][0]), 66, 1e-9)
		}},
		{"min(val)", "select min(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "min", fval(sec, "min", r.Data[0][0]), 0, 0)
		}},
		{"max(val)", "select max(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "max", fval(sec, "max", r.Data[0][0]), 11, 0)
		}},
		{"avg(val)", "select avg(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "avg", fval(sec, "avg", r.Data[0][0]), 5.5, 1e-9)
		}},
		{"first(val)", "select first(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "first", fval(sec, "first", r.Data[0][0]), 0, 0)
		}},
		{"last(val)", "select last(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "last", fval(sec, "last", r.Data[0][0]), 11, 0)
		}},
		{"last_row(val)", "select last_row(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "last_row", fval(sec, "last_row", r.Data[0][0]), 11, 0)
		}},
		{"interval(10s)", fmt.Sprintf("select _wstart, sum(val) from %s interval(10s)", s1), func(r rest.Response) string {
			// 2.6 answers [ts, _wstart, sum]; the sum rides the last column.
			if r.Rows != 12 || len(r.ColumnMeta) != 3 {
				return fmt.Sprintf("rows=%d cols=%d, want 12 rows of [ts,_wstart,sum]", r.Rows, len(r.ColumnMeta))
			}
			for i := 0; i < 12; i++ {
				if d := wantf(sec, "sum", fval(sec, "sum", r.Data[i][2]), float64(i), 1e-9); d != "" {
					return fmt.Sprintf("window %d: %s", i, d)
				}
			}
			return ""
		}},
		{"interval(10s) sliding(5s)", fmt.Sprintf("select _wstart, avg(val) from %s interval(10s) sliding(5s)", s1), func(r rest.Response) string {
			// Windows are half-open [S, S+10) labeled every 5s from base-5s:
			// 24 rows whose averages repeat 0,0,1,1,...,11,11.
			if r.Rows != 24 {
				return fmt.Sprintf("got %d rows, want 24", r.Rows)
			}
			for i, want := range []float64{0, 0, 1, 1, 2, 2, 11, 11} {
				idx := i
				if i >= 6 {
					idx = 22 + i - 6 // last four windows
				}
				if d := wantf(sec, "avg", fval(sec, "avg", r.Data[idx][2]), want, 1e-9); d != "" {
					return fmt.Sprintf("window %d: %s", idx, d)
				}
			}
			return ""
		}},
		{"fill(value,-1)", fmt.Sprintf("select _wstart, sum(val) from %s where ts >= %d and ts <= %d interval(10s) fill(value, -1)", s1, lo, hi), func(r rest.Response) string {
			if r.Rows != 16 {
				return fmt.Sprintf("got %d rows, want 16", r.Rows)
			}
			if d := wantf(sec, "fill", fval(sec, "fill", r.Data[0][2]), -1, 0); d != "" {
				return "leading window: " + d
			}
			if d := wantf(sec, "fill", fval(sec, "fill", r.Data[2][2]), 0, 0); d != "" {
				return "first data window: " + d
			}
			if d := wantf(sec, "fill", fval(sec, "fill", r.Data[15][2]), -1, 0); d != "" {
				return "trailing window: " + d
			}
			return ""
		}},
		{"fill(prev)", fmt.Sprintf("select _wstart, sum(val) from %s where ts >= %d and ts <= %d interval(10s) fill(prev)", s1, lo, hi), func(r rest.Response) string {
			if r.Rows != 16 {
				return fmt.Sprintf("got %d rows, want 16", r.Rows)
			}
			if d := wantnil(sec, "fill", r.Data[0][2]); d != "" {
				return "leading (no previous): " + d
			}
			if d := wantf(sec, "fill", fval(sec, "fill", r.Data[2][2]), 0, 0); d != "" {
				return "first data window: " + d
			}
			return wantf(sec, "fill", fval(sec, "fill", r.Data[15][2]), 11, 0)
		}},
		{"fill(next)", fmt.Sprintf("select _wstart, sum(val) from %s where ts >= %d and ts <= %d interval(10s) fill(next)", s1, lo, hi), func(r rest.Response) string {
			if r.Rows != 16 {
				return fmt.Sprintf("got %d rows, want 16", r.Rows)
			}
			if d := wantf(sec, "fill", fval(sec, "fill", r.Data[0][2]), 0, 0); d != "" {
				return "leading (next known): " + d
			}
			return wantnil(sec, "fill", r.Data[15][2])
		}},
		{"fill(linear)", fmt.Sprintf("select _wstart, sum(val) from %s where ts >= %d and ts <= %d interval(10s) fill(linear)", s1, lo, hi), func(r rest.Response) string {
			// 2.6 linear fill does not extrapolate: windows before the first and
			// after the last data point stay NULL.
			if r.Rows != 16 {
				return fmt.Sprintf("got %d rows, want 16", r.Rows)
			}
			if d := wantnil(sec, "fill", r.Data[0][2]); d != "" {
				return "leading window: " + d
			}
			return wantnil(sec, "fill", r.Data[1][2])
		}},
		{"fill(linear) interior gap", fmt.Sprintf("select _wstart, sum(v) from %s.s5 where ts >= %d and ts <= %d interval(10s) fill(linear)", db, lo, hi), func(r rest.Response) string {
			// s5 holds points 0,1,2,4,5 (the 30s point is missing): the empty
			// window at base+30s (row 5) interpolates to (2+4)/2 = 3.
			if r.Rows != 16 {
				return fmt.Sprintf("got %d rows, want 16", r.Rows)
			}
			return wantf(sec, "fill", fval(sec, "fill", r.Data[5][2]), 3, 1e-9)
		}},
		{"fill(null)", fmt.Sprintf("select _wstart, sum(val) from %s where ts >= %d and ts <= %d interval(10s) fill(null)", s1, lo, hi), func(r rest.Response) string {
			if r.Rows != 16 {
				return fmt.Sprintf("got %d rows, want 16", r.Rows)
			}
			if d := wantnil(sec, "fill", r.Data[0][2]); d != "" {
				return d
			}
			return wantf(sec, "fill", fval(sec, "fill", r.Data[2][2]), 0, 0)
		}},
		{"fill(none)", fmt.Sprintf("select _wstart, sum(val) from %s where ts >= %d and ts <= %d interval(10s) fill(none)", s1, lo, hi), func(r rest.Response) string {
			if r.Rows != 12 {
				return fmt.Sprintf("got %d rows, want 12 (only real data windows)", r.Rows)
			}
			return ""
		}},
		{"diff(val)", "select diff(val) from " + s1, func(r rest.Response) string {
			// 2.6 answers [ts, diff] and drops the first row: n-1 deltas.
			if r.Rows != 11 || len(r.ColumnMeta) != 2 {
				return fmt.Sprintf("rows=%d cols=%d, want 11 rows of [ts,diff]", r.Rows, len(r.ColumnMeta))
			}
			return wantf(sec, "diff", fval(sec, "diff", r.Data[10][1]), 1, 1e-9)
		}},
		{"csum(val)", "select csum(val) from " + s1, func(r rest.Response) string {
			if r.Rows != 12 || len(r.ColumnMeta) != 2 {
				return fmt.Sprintf("rows=%d cols=%d, want 12 rows of [ts,csum]", r.Rows, len(r.ColumnMeta))
			}
			if d := wantf(sec, "csum", fval(sec, "csum", r.Data[0][1]), 0, 1e-9); d != "" {
				return "first: " + d
			}
			return wantf(sec, "csum", fval(sec, "csum", r.Data[11][1]), 66, 1e-9)
		}},
		{"mavg(val,3)", "select mavg(val, 3) from " + s1, func(r rest.Response) string {
			if r.Rows != 10 || len(r.ColumnMeta) != 2 {
				return fmt.Sprintf("rows=%d cols=%d, want 10 rows of [ts,mavg]", r.Rows, len(r.ColumnMeta))
			}
			if d := wantf(sec, "mavg", fval(sec, "mavg", r.Data[0][1]), 1, 1e-9); d != "" {
				return "first: " + d
			}
			return wantf(sec, "mavg", fval(sec, "mavg", r.Data[9][1]), 10, 1e-9)
		}},
		{"irate(val)", "select irate(val) from " + s1, func(r rest.Response) string {
			// last two points: +1 per 10s = 0.1 per second.
			return wantf(sec, "irate", fval(sec, "irate", r.Data[0][0]), 0.1, 1e-6)
		}},
		{"twa(val)", fmt.Sprintf("select twa(val) from %s where ts >= %d and ts <= %d", s1, base, base+110000), func(r rest.Response) string {
			return wantf(sec, "twa", fval(sec, "twa", r.Data[0][0]), 5.5, 1e-9)
		}},
		{"elapsed(ts)", "select elapsed(ts) from " + s1, func(r rest.Response) string {
			return wantf(sec, "elapsed", fval(sec, "elapsed", r.Data[0][0]), 110000, 0)
		}},
		{"top(val,3)", "select top(val, 3) from " + s1, func(r rest.Response) string {
			// measured: 2.6 returns the top values ordered by their ts (not by
			// rank), so the rows come out 9,10,11 ascending.
			if r.Rows != 3 || len(r.ColumnMeta) != 2 {
				return fmt.Sprintf("rows=%d cols=%d, want 3 rows of [ts,val]", r.Rows, len(r.ColumnMeta))
			}
			for i, want := range []float64{9, 10, 11} {
				if d := wantf(sec, "top", fval(sec, "top", r.Data[i][1]), want, 0); d != "" {
					return fmt.Sprintf("row %d: %s", i, d)
				}
			}
			return ""
		}},
		{"bottom(val,3)", "select bottom(val, 3) from " + s1, func(r rest.Response) string {
			if r.Rows != 3 || len(r.ColumnMeta) != 2 {
				return fmt.Sprintf("rows=%d cols=%d, want 3 rows of [ts,val]", r.Rows, len(r.ColumnMeta))
			}
			for i, want := range []float64{0, 1, 2} {
				if d := wantf(sec, "bottom", fval(sec, "bottom", r.Data[i][1]), want, 0); d != "" {
					return fmt.Sprintf("row %d: %s", i, d)
				}
			}
			return ""
		}},
		{"percentile(val,50)", "select percentile(val, 50) from " + s1, func(r rest.Response) string {
			return wantf(sec, "percentile", fval(sec, "percentile", r.Data[0][0]), 5.5, 1e-9)
		}},
		{"apercentile(val,50)", "select apercentile(val, 50) from " + s1, func(r rest.Response) string {
			return wantf(sec, "apercentile", fval(sec, "apercentile", r.Data[0][0]), 5.5, 0.5)
		}},
		{"stddev(val)", "select stddev(val) from " + s1, func(r rest.Response) string {
			// measured: population standard deviation of 0..11 = 3.452053.
			return wantf(sec, "stddev", fval(sec, "stddev", r.Data[0][0]), 3.452053, 0.01)
		}},
		{"derivative(val,1s,0)", "select derivative(val, 1s, 0) from " + s1, func(r rest.Response) string {
			// slope per second: 1 per 10s = 0.1; 2.6 answers [ts, slope], n-1 rows.
			if r.Rows != 11 || len(r.ColumnMeta) != 2 {
				return fmt.Sprintf("rows=%d cols=%d, want 11 rows of [ts,slope]", r.Rows, len(r.ColumnMeta))
			}
			return wantf(sec, "derivative", fval(sec, "derivative", r.Data[0][1]), 0.1, 1e-6)
		}},
		{"leastsquares(val,0,1)", "select leastsquares(val, 0, 1) from " + s1, func(r rest.Response) string {
			// x = 0..11 maps to y = i: slope 1, intercept 0.
			if r.Rows != 1 {
				return fmt.Sprintf("got %d rows, want 1", r.Rows)
			}
			return wantstr(sec, "leastsquares", sval(sec, "leastsquares", r.Data[0][0]), "{slop:1.000000, intercept:0.000000}")
		}},
		{"mode(val) all-unique -> NULL", "select mode(val) from " + s1, func(r rest.Response) string {
			if r.Rows != 1 {
				return fmt.Sprintf("got %d rows, want 1", r.Rows)
			}
			return wantnil(sec, "mode", r.Data[0][0])
		}},
		{"mode(val) with duplicates", fmt.Sprintf("select mode(val) from %s.s3", db), func(r rest.Response) string {
			return wantf(sec, "mode", fval(sec, "mode", r.Data[0][0]), 5, 0)
		}},
		{"sample(val,4)", "select sample(val, 4) from " + s1, func(r rest.Response) string {
			if r.Rows != 4 {
				return fmt.Sprintf("got %d rows, want 4", r.Rows)
			}
			return ""
		}},
		{"unique(val)", "select unique(val) from " + s1, func(r rest.Response) string {
			// 2.6 unique answers [ts, value]: one row per distinct value.
			if r.Rows != 12 || len(r.ColumnMeta) != 2 {
				return fmt.Sprintf("rows=%d cols=%d, want 12 rows of [ts,unique]", r.Rows, len(r.ColumnMeta))
			}
			if d := wantf(sec, "unique", fval(sec, "unique", r.Data[0][1]), 0, 0); d != "" {
				return "first: " + d
			}
			return wantf(sec, "unique", fval(sec, "unique", r.Data[11][1]), 11, 0)
		}},
		{"hyperloglog(val)", "select hyperloglog(val) from " + s1, func(r rest.Response) string {
			return wantf(sec, "hyperloglog", fval(sec, "hyperloglog", r.Data[0][0]), 12, 0)
		}},
	}

	for _, fc := range cases {
		rQuery(sec, "fn: "+fc.name, fc.sql, fc.verify)
	}
}

// =====================================================================
// Section 3: WebSocket (wsx -> taosAdapter 127.0.0.1:6341, control 3.3 @6141)
// =====================================================================

func sectionWS(db string) {
	sec := "ws"

	// -- Negative: 2.6 adapter has no /ws endpoint (upgrade must fail).
	_, err := wsx.Dial(ctx, wsx.Config{Addr: wsAddr, User: user, Password: pass, DialTimeout: 5 * time.Second, App: "td260all"})
	if err == nil {
		f(sec, "dial default /ws on 2.6", "upgrade unexpectedly succeeded")
	} else if !strings.Contains(err.Error(), "404") && !strings.Contains(err.Error(), "upgrade") {
		f(sec, "dial default /ws on 2.6", fmt.Sprintf("unexpected failure shape: %v", err))
	} else {
		rf(sec, "dial default /ws on 2.6 (no WebSocket endpoint)", sanitize(err.Error()))
	}

	// -- 2.6 legacy WebSocket: upgrade succeeds at /rest/ws only.
	ws, err := wsx.Dial(ctx, wsx.Config{Addr: wsAddr, Path: "/rest/ws", User: user, Password: pass, DialTimeout: 5 * time.Second, App: "td260all"})
	if err != nil {
		f(sec, "dial /rest/ws on 2.6", err.Error())
		return
	}
	defer ws.Close()
	p(sec, "dial /rest/ws on 2.6", "handshake+conn OK")

	// -- DDL through the legacy WS query action.
	if n, err := ws.Exec(ctx, "create database "+db); err != nil {
		f(sec, "create database", err.Error())
		return
	} else {
		p(sec, "create database", fmt.Sprintf("affected=%d", n))
	}
	if n, err := ws.Exec(ctx, fmt.Sprintf("create table %s.w (ts timestamp, v int)", db)); err != nil {
		f(sec, "create table", err.Error())
		return
	} else {
		p(sec, "create table", fmt.Sprintf("affected=%d", n))
	}

	// -- DML.
	if n, err := ws.Exec(ctx, fmt.Sprintf("insert into %s.w values (%d, 1) (%d, 2) (%d, 3)",
		db, time.Now().UnixMilli()-30000, time.Now().UnixMilli()-20000, time.Now().UnixMilli()-10000)); err != nil || n != 3 {
		f(sec, "insert 3 rows", fmt.Sprintf("affected=%d err=%v", n, err))
	} else {
		p(sec, "insert 3 rows", "affected=3")
	}

	// -- Query: metadata comes back through the same Result API.
	res, err := ws.Query(ctx, "select * from "+db+".w")
	if err != nil {
		f(sec, "query select *", err.Error())
		return
	}
	if len(res.Fields) != 2 || !strings.EqualFold(res.Fields[0].Name, "ts") || !strings.EqualFold(res.Fields[1].Name, "v") {
		f(sec, "query select *", fmt.Sprintf("fields=%+v, want ts,v", res.Fields))
	} else {
		p(sec, "query select * (metadata)", "fields=ts,v")
	}
	res.Close()

	if v := ws.ServerVersion(); v != "" {
		info(sec, "server version action on /rest/ws", v)
	} else {
		rf(sec, "version action on /rest/ws", "2.6 adapter does not implement it (expected; handshake stays usable)")
	}

	// -- Positive control: the same wsx code speaks to a 3.3 adapter.
	ws3, err := wsx.Dial(ctx, wsx.Config{Addr: ws33Addr, User: user, Password: pass, DialTimeout: 5 * time.Second, App: "td260all"})
	if err != nil {
		f(sec, "positive control: dial 3.3 @6141", err.Error())
		return
	}
	defer ws3.Close()
	r3, err := ws3.Query(ctx, "select server_version()")
	if err != nil {
		f(sec, "positive control: binary query on 3.3", err.Error())
		return
	}
	if len(r3.Fields) != 1 {
		f(sec, "positive control: binary query on 3.3", fmt.Sprintf("fields=%+v, want 1", r3.Fields))
	} else {
		p(sec, "positive control: WS on 3.3 @6141", "binary_query OK (wsx code path is healthy)")
	}
	r3.Close()
}

func wantstr(sec, name string, got, want string) string {
	if got != want {
		return fmt.Sprintf("got %q, want %q", got, want)
	}
	return ""
}

// nativeNum converts a native Rows2x result cell (int32/int64/float64) into
// a float64 for the numeric assertions above.
func nativeNum(v any) (float64, bool) {
	switch x := v.(type) {
	case int32:
		return float64(x), true
	case int64:
		return float64(x), true
	case float64:
		return x, true
	case float32:
		return float64(x), true
	}
	return 0, false
}

func sanitize(s string) string {
	return strings.ReplaceAll(s, "\n", " ")
}
