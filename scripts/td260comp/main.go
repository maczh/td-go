// td260comp 实服验证 2.x RPC 层 LZ4 压缩载荷（需服务端 compressMsgSize 调小，
// 如 td-go-td260c1 设 1024）：>512KiB 的 INSERT 走 comp=1 请求被 taosd 接受，
// comp=1 的 TABLE_META/FETCH 响应在驱动内透明解压，行数与 ts 跨度对账。
package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/td"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	c, err := td.Open2x(ctx, td.Config2x{
		Addr: "127.0.0.1:6430", User: "root", Password: "taosdata",
		DB: "tdgo_comp", App: "td260comp",
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer c.Close()

	const rows = 4200
	if _, err := c.Exec(ctx, "drop table if exists big"); err != nil {
		fmt.Fprintln(os.Stderr, "drop:", err)
		os.Exit(1)
	}
	if err := c.CreateTable(ctx, "big", []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8},
		{Name: "txt", Type: proto.LegacyTypeBinary, Bytes: 201},
	}); err != nil {
		fmt.Fprintln(os.Stderr, "create:", err)
		os.Exit(1)
	}
	pad := strings.Repeat("x", 190)
	var sb strings.Builder
	sb.WriteString("insert into big values")
	base := time.Now().UnixMilli() - rows*1000
	for i := 0; i < rows; i++ {
		fmt.Fprintf(&sb, " (%d,'r%d_%s')", base+int64(i)*1000, i, pad)
	}
	t0 := time.Now()
	// SQL 超过 tsCompressMsgSize(512KiB)：Submit 报文以 SRpcComp 信封 + LZ4 块发送
	n, err := c.Exec(ctx, sb.String())
	if err != nil {
		fmt.Fprintln(os.Stderr, "insert:", err)
		os.Exit(1)
	}
	fmt.Printf("inserted %d rows in %v (sql %.1fKB)\n", n, time.Since(t0), float64(sb.Len())/1024)

	br, err := c.Query(ctx, "select * from big order by ts")
	if err != nil {
		fmt.Fprintln(os.Stderr, "query:", err)
		os.Exit(1)
	}
	count := 0
	var firstTS, lastTS int64
	for br.Next(ctx) {
		v := br.Values()
		ts, _ := v[0].(int64)
		if count == 0 {
			firstTS = ts
		}
		lastTS = ts
		count++
	}
	if err := br.Err(); err != nil {
		fmt.Fprintln(os.Stderr, "rows:", err)
		os.Exit(1)
	}
	fmt.Printf("read %d rows in %v, ts span %d..%d\n", count, time.Since(t0), firstTS, lastTS)
	if count != rows || lastTS-firstTS != int64((rows-1)*1000) {
		fmt.Fprintln(os.Stderr, "COMP MISMATCH")
		os.Exit(1)
	}
	fmt.Println("COMP OK")
}
