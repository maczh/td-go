// Command td260query runs a full TDengine 2.x native SELECT roundtrip:
// CONNECT -> CM_TABLE_META -> CM_QUERY -> CM_FETCH loop -> row decode.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fail(stage string, err error) {
	fmt.Fprintf(os.Stderr, "%s failed: %v\n", stage, err)
	os.Exit(1)
}

func main() {
	var (
		sqlF   = flag.String("sql", "", "SQL text; empty means select * from <table>")
		colF   = flag.String("cols", "", "comma-separated column ids to project; empty means all")
		skeyF  = flag.Int64("skey", 0, "ts window start (epoch ms), 0 = unbounded")
		ekeyF  = flag.Int64("ekey", 0, "ts window end (epoch ms), 0 = unbounded")
		limF   = flag.Int64("limit", 0, "row limit, 0 = none")
		offF   = flag.Int64("offset", 0, "row offset")
		descF  = flag.Bool("desc", false, "order by ts descending")
		hexF   = flag.Bool("hexdump", false, "dump raw fetch payloads")
		tableF = flag.String("table", "", "table to query; default TD260_TABLE or tdgo_ins.d3")
	)
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	addr := env("TD260_NATIVE", "127.0.0.1:6330")
	table := *tableF
	if table == "" {
		table = env("TD260_TABLE", "tdgo_ins.d3")
	}

	c, err := proto.DialLegacyAuth(ctx, addr, env("TD260_USER", "root"), env("TD260_PASS", "taosdata"))
	if err != nil {
		fail("dial", err)
	}
	defer c.Close()

	rsp, err := c.ConnectLegacy(ctx, proto.LegacyConnectReq{ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "td260query", PID: int32(os.Getpid())})
	if err != nil {
		fail("connect", err)
	}
	fmt.Printf("CONNECT OK: acctID=%q\n", rsp.AccountID)

	meta, err := c.TableMeta(ctx, rsp.AccountID+"."+table, false, nil)
	if err != nil {
		fail("table meta", err)
	}

	ids := map[int]bool{}
	for _, p := range strings.Split(*colF, ",") {
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			fail("cols", err)
		}
		ids[n] = true
	}
	cols := make([]proto.LegacyQueryCol, 0, len(meta.Columns))
	names := make([]string, 0, len(meta.Columns))
	for i, col := range meta.Columns {
		if len(ids) > 0 && !ids[i] {
			continue
		}
		cols = append(cols, proto.LegacyQueryCol{ColID: int16(i), Type: int16(col.Type), Bytes: int32(col.Bytes)})
		names = append(names, col.Name)
	}
	fmt.Printf("META OK: uid=%d tid=%d vgId=%d cols=%v\n", meta.Uid, meta.Tid, meta.VGroupID, cols)

	sql := *sqlF
	if sql == "" {
		sql = "select " + strings.Join(names, ", ") + " from " + table
		if *skeyF != 0 || *ekeyF != 0 {
			sql += fmt.Sprintf(" where ts >= %d and ts <= %d", *skeyF, *ekeyF)
		}
		if *descF {
			sql += " order by ts desc"
		}
		if *limF != 0 {
			sql += fmt.Sprintf(" limit %d", *limF)
		}
		if *offF != 0 {
			// 2.x grammar: OFFSET is only legal together with LIMIT.
			if *limF == 0 {
				fail("args", fmt.Errorf("-offset requires -limit"))
			}
			sql += fmt.Sprintf(" offset %d", *offF)
		}
	}
	order := int16(1) // TSDB_ORDER_ASC
	if *descF {
		order = 2 // TSDB_ORDER_DESC
	}
	body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: meta.VGroupID,
		UID:      meta.Uid,
		TID:      meta.Tid,
		Cols:     cols,
		SQL:      sql,
		Skey:     *skeyF,
		Ekey:     *ekeyF,
		SkeySet:  *skeyF != 0,
		EkeySet:  *ekeyF != 0,
		Limit:    *limF,
		Offset:   *offF,
		Order:    order,
	})
	if err != nil {
		fail("encode query", err)
	}
	fmt.Printf("SQL: %s\n", sql)
	qr, err := c.QueryLegacy(ctx, body)
	if err != nil {
		fail("query", err)
	}
	fmt.Printf("QUERY OK: qhandle=%d\n", qr.QHandle)

	var total int
	for {
		fr, err := c.FetchLegacy(ctx, meta.VGroupID, qr.QHandle, false)
		if err != nil {
			fail("fetch", err)
		}
		if *hexF {
			fmt.Printf("FETCH rows=%d completed=%d precision=%d compressed=%d compLen=%d datalen=%d\n",
				fr.Rows, fr.Completed, fr.Precision, fr.Compressed, fr.CompLen, len(fr.Data))
			for i := 0; i < len(fr.Data); i += 24 {
				e := i + 24
				if e > len(fr.Data) {
					e = len(fr.Data)
				}
				fmt.Printf("  %4d: % x\n", i, fr.Data[i:e])
			}
			if fr.Completed == 1 {
				break
			}
			continue
		}
		rows, tis, err := proto.DecodeLegacyProjectionRows(fr, cols)
		if err != nil {
			fail("decode rows", err)
		}
		for _, r := range rows {
			fmt.Println("ROW:", r)
		}
		total += len(rows)
		if len(tis) > 0 {
			fmt.Printf("RESUME: %+v\n", tis[0])
		}
		if fr.Completed == 1 {
			// The vnode destroys the handle with completed=1; an explicit
			// free fetch then fails with QRY_INVALID_QHANDLE, so skip it.
			break
		}
	}
	fmt.Printf("DONE: %d rows\n", total)
}
