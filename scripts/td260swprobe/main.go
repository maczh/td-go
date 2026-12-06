package main

// Temporary probe: dump raw per-leg partial FETCH rows for the stable
// first/last window plan to pin the SFirstLastInfo layout.

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	lc, err := proto.DialLegacyAuth(ctx, "127.0.0.1:6430", "root", "taosdata")
	if err != nil {
		fmt.Println("dial:", err)
		os.Exit(1)
	}
	defer lc.Close()
	if _, err := lc.ConnectLegacy(ctx, proto.LegacyConnectReq{
		ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "probe", PID: int32(os.Getpid()),
	}); err != nil {
		fmt.Println("connect:", err)
		os.Exit(1)
	}
	if err := lc.UseDB(ctx, "0.tdgo_sw"); err != nil {
		fmt.Println("usedb:", err)
		os.Exit(1)
	}
	tsExpr := proto.LegacyQueryCol{ColID: 0, Type: 9, Bytes: 8, Agg: true, Fn: 16, ColType: 9, ColBytes: 8}
	cols := []proto.LegacyQueryCol{tsExpr,
		{ColID: 1, Type: 8, Bytes: 20, Agg: true, Fn: 25, ColType: 6, ColBytes: 4},
		{ColID: 1, Type: 8, Bytes: 20, Agg: true, Fn: 26, ColType: 6, ColBytes: 4},
		{ColID: 2, Type: 8, Bytes: 16, Agg: true, Fn: 1, ColType: 4, ColBytes: 4},
		{ColID: 0, Type: 5, Bytes: 8, Agg: true, Fn: 0, ColType: 9, ColBytes: 8},
	}
	win := &proto.LegacyQueryWindow{Interval: 3000, IntervalUnit: 's', Sliding: 3000, SlidingUnit: 's', OffsetUnit: 's'}
	for _, vg := range []int32{11, 12} {
		body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: vg, UID: 0xf5bbd4848a0367c7, Order: 1, Aggregate: true, StableScan: true,
			Window: win, Cols: cols, SQL: "select first(cur),last(cur),sum(vol),count(*) from tdgo_sw.sw interval(3s);",
		})
		if err != nil {
			fmt.Println("encode:", err)
			os.Exit(1)
		}
		rsp, err := lc.QueryLegacy(ctx, body)
		if err != nil {
			fmt.Println("query:", err)
			os.Exit(1)
		}
		part := make([]proto.LegacyQueryCol, len(cols))
		copy(part, cols)
		for i := range part {
			if part[i].Type == 8 {
				part[i].Raw = true
			}
		}
		for {
			fr, err := lc.FetchLegacy(ctx, vg, rsp.QHandle, false)
			if err != nil {
				fmt.Println("fetch:", err)
				os.Exit(1)
			}
			rows, _, err := proto.DecodeLegacyProjectionRows(fr, part)
			if err != nil {
				fmt.Println("decode:", err)
				os.Exit(1)
			}
			for _, r := range rows {
				fmt.Printf("vg%d ts=%v\n", vg, r[0])
				for j := 1; j < len(r); j++ {
					switch v := r[j].(type) {
					case string:
						b := []byte(v)
						fmt.Printf("  c%d raw=%s", j, hex.EncodeToString(b))
						if len(b) >= 20 {
							fmt.Printf(" flag=%02x ts=%d", b[4], int64(binary.LittleEndian.Uint64(b[12:])))
						}
						fmt.Println()
					default:
						fmt.Printf("  c%d %v (%T)\n", j, r[j], r[j])
					}
				}
			}
			if fr.Completed != 0 {
				break
			}
		}
	}
}
