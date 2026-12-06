// Command td260hdrprobe is a temporary probe: prints the full SRetrieveTableRsp
// header (esp. the extend byte) for single-table vs stable fan-out fetches of
// count/sum, to find a wire flag that marks the interResult trailer. Delete
// after the SUM trailer fix lands.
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
		ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "td260hdrprobe", PID: int32(os.Getpid()),
	}); err != nil {
		fmt.Println("connect:", err)
		os.Exit(1)
	}
	if err := lc.UseDB(ctx, "0.dbdbg"); err != nil {
		fmt.Println("use dbdbg:", err)
		os.Exit(1)
	}
	// child table c1 (uid/tid valid) and stable sd
	child, err := lc.TableMeta(ctx, "0.dbdbg.c1", false, nil)
	if err != nil {
		fmt.Println("child meta:", err)
		os.Exit(1)
	}
	stable, err := lc.TableMeta(ctx, "0.dbdbg.sd", false, nil)
	if err != nil {
		fmt.Println("stable meta:", err)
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
	fmt.Printf("child vgroup=%d uid=%d tid=%d | stable vgroup=%d uid=%d\n",
		child.VGroupID, child.Uid, child.Tid, vgID, stable.Uid)

	show := func(label string, rsp proto.LegacyRetrieveRsp) {
		fmt.Printf("%-28s extend=%d rows=%d completed=%d prec=%d off=%d us=%d comp=%d/%d dataLen=%d data=%s\n",
			label, rsp.Extend, rsp.Rows, rsp.Completed, rsp.Precision, rsp.Offset, rsp.Useconds,
			rsp.Compressed, rsp.CompLen, len(rsp.Data), hex.EncodeToString(rsp.Data))
	}
	// NOTE: keep uid/tid consistent with the queried object — a mismatched
	// uid/tid aggregate crashes taosd 2.6.0.12.
	run := func(label string, uid uint64, tid int32, stable bool, col proto.LegacyQueryCol) {
		body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: vgID, UID: uid, TID: tid, Cols: []proto.LegacyQueryCol{col},
			Aggregate: true, SQL: label, StableScan: stable, Order: 1,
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
		show(label, rsp)
		// drain remaining blocks
		for rsp.Completed == 0 {
			rsp, err = lc.FetchLegacy(ctx, vgID, q.QHandle, false)
			if err != nil {
				fmt.Println(label, "drain fetch:", err)
				return
			}
			show(label+" (more)", rsp)
		}
	}

	const TDouble = int16(proto.LegacyTypeDouble)
	const TBigInt = int16(proto.LegacyTypeBigInt)
	countCol := proto.LegacyQueryCol{ColID: 0, Type: TBigInt, Bytes: 8, Agg: true, Fn: 0}
	sumCol := proto.LegacyQueryCol{ColID: 1, Type: TDouble, Bytes: 8, Agg: true, Fn: 1, ColType: TDouble, ColBytes: 8}
	// single-table count / sum on child c1
	run("single count(*)", child.Uid, child.Tid, false, countCol)
	run("single sum(val)", child.Uid, child.Tid, false, sumCol)
	// stable fan-out count / sum
	run("stable count(*)", stable.Uid, 0, true, countCol)
	run("stable sum(val)", stable.Uid, 0, true, sumCol)
	// projection fetch for contrast
	body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
		VGroupId: child.VGroupID, UID: child.Uid, TID: child.Tid,
		Cols: []proto.LegacyQueryCol{{ColID: 1, Type: TDouble, Bytes: 8}},
		SQL:  "select val from dbdbg.c1", Order: 1,
	})
	if err != nil {
		fmt.Println("proj encode:", err)
		return
	}
	q, err := lc.QueryLegacy(ctx, body)
	if err != nil {
		fmt.Println("proj query:", err)
		return
	}
	rsp, err := lc.FetchLegacy(ctx, child.VGroupID, q.QHandle, false)
	if err != nil {
		fmt.Println("proj fetch:", err)
		return
	}
	show("projection fetch", rsp)
}
