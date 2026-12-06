// Command td260api exercises the public td.Client2x surface end to end
// against a live TDengine 2.6.0.12: connect, heartbeat, structured create,
// INSERT through Exec, and streaming SELECT through Query.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/td"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6330", "taosd rpc address")
	user := flag.String("user", "root", "user")
	pass := flag.String("pass", "taosdata", "password")
	bulk := flag.Bool("bulk", false, "also run the 10k-row multi-block fetch case")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	c, err := td.Open2x(ctx, td.Config2x{Addr: *addr, User: *user, Password: *pass, DB: "tdgo_ins", App: "td260api"})
	if err != nil {
		fail("open", err)
	}
	defer c.Close()
	fmt.Printf("OPEN OK: acct=%q server=%q db=%q\n", c.AccountID(), c.ServerVersion(), c.DB())

	if err := c.Ping(ctx); err != nil {
		fail("ping", err)
	}
	fmt.Println("PING (heartbeat) OK")

	name := fmt.Sprintf("api%d", time.Now().UnixNano()%100000)
	cols := []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8},
		{Name: "v", Type: proto.LegacyTypeInt, Bytes: 4},
		{Name: "s", Type: proto.LegacyTypeBinary, Bytes: 16},
	}
	if err := c.CreateTable(ctx, name, cols); err != nil {
		fail("create table", err)
	}
	fmt.Printf("CREATE TABLE %s OK\n", name)

	base := time.Now().UnixMilli() - 5000
	for i := 0; i < 3; i++ {
		sql := fmt.Sprintf("insert into %s values (%d, %d, 'row-%d')", name, base+int64(i), 10+i, i)
		n, err := c.Exec(ctx, sql)
		if err != nil {
			fail("insert", err)
		}
		if n != 1 {
			fail("insert count", fmt.Errorf("affected %d, want 1", n))
		}
	}
	fmt.Println("INSERT x3 OK")

	rows, err := c.Query(ctx, "select ts, v, s from "+name+" order by ts desc limit 2")
	if err != nil {
		fail("query desc", err)
	}
	defer rows.Close()
	fmt.Print("QUERY DESC: ")
	for rows.Next(ctx) {
		fmt.Printf("%v ", rows.Values())
	}
	if err := rows.Err(); err != nil {
		fail("query iterate", err)
	}
	fmt.Println()

	rows2, err := c.Query(ctx, "select * from "+name)
	if err != nil {
		fail("query all", err)
	}
	defer rows2.Close()
	n := 0
	for rows2.Next(ctx) {
		v := rows2.Values()
		fmt.Printf("ROW %v\n", v)
		n++
	}
	if err := rows2.Err(); err != nil {
		fail("query all iterate", err)
	}
	if n != 3 {
		fail("row count", fmt.Errorf("got %d, want 3", n))
	}

	if _, err := c.Exec(ctx, "drop table "+name); err != nil {
		fail("drop table", err)
	}
	fmt.Println("DROP TABLE OK")

	child := fmt.Sprintf("apic%d", time.Now().UnixNano()%100000)
	csql := fmt.Sprintf("insert into %s using meters tags ('api.city', 7) values (now, 9.5, 230)", child)
	if n, err := c.Exec(ctx, csql); err != nil {
		fail("auto-create insert", err)
	} else if n != 1 {
		fail("auto-create count", fmt.Errorf("affected %d, want 1", n))
	}
	crows, err := c.Query(ctx, "select ts, current, voltage from "+child)
	if err != nil {
		fail("child query", err)
	}
	defer crows.Close()
	for crows.Next(ctx) {
		fmt.Printf("CHILD ROW %v\n", crows.Values())
	}
	if err := crows.Err(); err != nil {
		fail("child iterate", err)
	}
	if _, err := c.Exec(ctx, "drop table "+child); err != nil {
		fail("drop child", err)
	}
	fmt.Println("STABLE AUTO-CREATE INSERT OK")

	if *bulk {
		bulkName := fmt.Sprintf("bulk%d", time.Now().UnixNano()%100000)
		if err := c.CreateTable(ctx, bulkName, cols); err != nil {
			fail("bulk create", err)
		}
		const total = 10000
		for start := 0; start < total; start += 500 {
			var sb strings.Builder
			fmt.Fprintf(&sb, "insert into %s values", bulkName)
			for i := start; i < start+500; i++ {
				fmt.Fprintf(&sb, " (%d, %d, 'r%d')", base+int64(i), i%1000, i)
			}
			if n, err := c.Exec(ctx, sb.String()); err != nil {
				fail("bulk insert", err)
			} else if n != 500 {
				fail("bulk count", fmt.Errorf("affected %d, want 500", n))
			}
		}
		brows, err := c.Query(ctx, "select * from "+bulkName)
		if err != nil {
			fail("bulk query", err)
		}
		got, bad := 0, 0
		for brows.Next(ctx) {
			v := brows.Values()
			if v[1] != int32(got%1000) || v[2] != fmt.Sprintf("r%d", got) {
				bad++
			}
			got++
		}
		if err := brows.Err(); err != nil {
			fail("bulk iterate", err)
		}
		fetches := brows.Fetches()
		brows.Close()
		fmt.Printf("BULK FETCHES: %d result blocks for %d rows\n", fetches, total)
		if got != total || bad != 0 {
			fail("bulk verify", fmt.Errorf("got %d rows (%d mismatched), want %d", got, bad, total))
		}
		if _, err := c.Exec(ctx, "drop table "+bulkName); err != nil {
			fail("bulk drop", err)
		}
		fmt.Printf("BULK MULTI-BLOCK FETCH OK (%d rows)\n", total)
	}

	fmt.Println("ALL 2.x PUBLIC API STEPS PASSED")
}

func fail(step string, err error) {
	fmt.Fprintf(os.Stderr, "%s: %v\n", step, err)
	os.Exit(1)
}
