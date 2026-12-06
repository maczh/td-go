// Command td260dbg is a temporary QA diagnostic: replays the stable aggregate
// fan-out (count and sum) at the proto level and hex-dumps the raw fetch
// payloads, to pin down why sum decodes as a bogus table-info section.
package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	lc, err := proto.DialLegacyAuth(ctx, "127.0.0.1:6330", "root", "taosdata")
	if err != nil {
		fmt.Println("dial:", err)
		os.Exit(1)
	}
	defer lc.Close()
	if _, err := lc.ConnectLegacy(ctx, proto.LegacyConnectReq{
		ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "td260dbg", PID: int32(os.Getpid()),
	}); err != nil {
		fmt.Println("connect:", err)
		os.Exit(1)
	}
	if err := lc.UseDB(ctx, "0.dbdbg"); err != nil {
		fmt.Println("use dbdbg:", err)
		os.Exit(1)
	}
	meta, err := lc.TableMeta(ctx, "0.dbdbg.sd", false, nil)
	if err != nil {
		fmt.Println("table meta:", err)
		os.Exit(1)
	}
	fmt.Printf("meta: type=%d uid=%d vgroup=%d cols=%+v tags=%+v\n", meta.TableType, meta.Uid, meta.VGroupID, meta.Columns, meta.Tags)
	_, svs, err := lc.TablesMeta(ctx, []string{"0.dbdbg.sd"})
	if err != nil {
		fmt.Println("tables meta:", err)
		os.Exit(1)
	}
	var vgID int32
	for _, sv := range svs {
		if sv.Name == "0.dbdbg.sd" {
			vgID = sv.VGroups[0].ID
		}
	}
	fmt.Println("stable vgroup:", vgID)

	run := func(label string, col proto.LegacyQueryCol) {
		body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: vgID, UID: meta.Uid, Cols: []proto.LegacyQueryCol{col},
			Aggregate: true, SQL: label, StableScan: true, Order: 1,
		})
		if err != nil {
			fmt.Println(label, "encode:", err)
			return
		}
		q, err := lc.QueryLegacy(ctx, body)
		if err != nil {
			fmt.Println(label, "query:", err)
			return
		}
		rsp, err := lc.FetchLegacy(ctx, vgID, q.QHandle, false)
		if err != nil {
			fmt.Println(label, "fetch:", err)
			return
		}
		fmt.Printf("%s: rows=%d completed=%d dataLen=%d data=%s\n",
			label, rsp.Rows, rsp.Completed, len(rsp.Data), hex.Dump(rsp.Data))
	}

	run("select count(*) from dbdbg.sd", proto.LegacyQueryCol{
		ColID: 0, Type: int16(proto.LegacyTypeBigInt), Bytes: 8, Agg: true, Fn: 0,
	})
	run("select sum(val) from dbdbg.sd", proto.LegacyQueryCol{
		ColID: 1, Type: int16(proto.LegacyTypeDouble), Bytes: 8, Agg: true, Fn: 1,
		ColType: int16(proto.LegacyTypeDouble), ColBytes: 8,
	})
}
