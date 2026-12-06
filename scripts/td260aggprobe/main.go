// Command td260aggprobe is a temporary wire-shape probe: dumps the raw FETCH
// payloads for every stable fan-out aggregate so the trailer layout can be
// pinned down empirically. Delete after the SUM trailer fix lands.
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
		ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "td260aggprobe", PID: int32(os.Getpid()),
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
		fmt.Printf("%-22s rows=%d completed=%d dataLen=%2d data=%s\n",
			label, rsp.Rows, rsp.Completed, len(rsp.Data), hex.EncodeToString(rsp.Data))
	}

	const TDouble = int16(proto.LegacyTypeDouble)
	const TBigInt = int16(proto.LegacyTypeBigInt)
	const TTime = int16(proto.LegacyTypeTime)
	sumCol := proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 1, ColType: TDouble, ColBytes: 8}

	// NULL / empty variants: stable sd2 has no children, sd3's val is all NULL.
	runOn := func(label, stableName string, col proto.LegacyQueryCol) {
		m, err := lc.TableMeta(ctx, "0.dbdbg."+stableName, false, nil)
		if err != nil {
			fmt.Println(label, "meta:", err)
			return
		}
		body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: vgID, UID: m.Uid, Cols: []proto.LegacyQueryCol{col},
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
		fmt.Printf("%-22s rows=%d completed=%d dataLen=%2d data=%s\n",
			label, rsp.Rows, rsp.Completed, len(rsp.Data), hex.EncodeToString(rsp.Data))
	}
	runOn("sum(val) empty sd2", "sd2", sumCol)
	runOn("sum(val) null sd3", "sd3", sumCol)
	runOn("count(*) empty sd2", "sd2", proto.LegacyQueryCol{ColID: 0, Type: TBigInt, Bytes: 8, Agg: true, Fn: 0})

	run("count(*)", proto.LegacyQueryCol{ColID: 0, Type: TBigInt, Bytes: 8, Agg: true, Fn: 0})
	run("count(val)", proto.LegacyQueryCol{ColID: 1, Type: TBigInt, Bytes: 8, Agg: true, Fn: 0, ColType: TDouble, ColBytes: 8})
	run("sum(val double)", proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 1, ColType: TDouble, ColBytes: 8})
	run("sum(ts time)", proto.LegacyQueryCol{ColID: 0, Type: TDouble, Bytes: 8, Agg: true, Fn: 1, ColType: TTime, ColBytes: 8})
	run("avg(val)", proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 2, ColType: TDouble, ColBytes: 8})
	run("min(val)", proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 3, ColType: TDouble, ColBytes: 8})
	run("max(val)", proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 4, ColType: TDouble, ColBytes: 8})
	run("first(val)", proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 8, ColType: TDouble, ColBytes: 8})
	run("last(val)", proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 9, ColType: TDouble, ColBytes: 8})

	// NOTE: deliberately no single-table agg with the stable's uid here — a
	// uid/tid-mismatched aggregate crashes taosd 2.6.0.12 (observed live).
}
