// Command td260insert exercises the ported TDengine 2.x CM_TABLE_META +
// CM_SUBMIT path against a live 2.6.0.12 server.
//
// Environment:
//
//	TD260_NATIVE  default 127.0.0.1:6330
//	TD260_USER    default root
//	TD260_PASS    default taosdata
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	c, err := proto.DialLegacyAuth(ctx, env("TD260_NATIVE", "127.0.0.1:6330"), env("TD260_USER", "root"), env("TD260_PASS", "taosdata"))
	if err != nil {
		fail("dial", err)
	}
	defer c.Close()

	rsp, err := c.ConnectLegacy(ctx, proto.LegacyConnectReq{ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "td260insert", PID: int32(os.Getpid())})
	if err != nil {
		fail("connect", err)
	}
	fmt.Printf("CONNECT OK: acctID=%q\n", rsp.AccountID)
	db := rsp.AccountID + ".tdgo_ins"
	_ = c.DropDB(ctx, db, true)
	if err := c.CreateDB(ctx, proto.LegacyCreateDBReq{DB: db}); err != nil {
		fail("create db", err)
	}

	cols := []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8},
		{Name: "current", Type: proto.LegacyTypeFloat, Bytes: 4},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4},
		{Name: "phase", Type: proto.LegacyTypeSmallInt, Bytes: 2},
		{Name: "location", Type: proto.LegacyTypeBinary, Bytes: 32},
	}
	if err := c.CreateTable(ctx, db+".t1", cols, nil, false, ""); err != nil {
		fail("create table", err)
	}

	meta, err := c.TableMeta(ctx, db+".t1", false, nil)
	if err != nil {
		fail("table meta", err)
	}
	fmt.Printf("META OK: uid=%d tid=%d vgId=%d sversion=%d cols=%d type=%d eps=%v\n",
		meta.Uid, meta.Tid, meta.VGroupID, meta.SVersion, len(meta.Columns), meta.TableType, meta.VGroupEps)

	base := time.Now().UnixMilli()
	var rows [][]byte
	for i := 0; i < 5; i++ {
		var vals []any
		if i == 2 {
			vals = []any{float64(10 + i), int64(220 + i), int64(1), "b{}"}
		} else {
			vals = []any{float64(10 + i), int64(220 + i), int64(1), fmt.Sprintf("loc-%d", i)}
		}
		if i == 3 {
			vals[2] = nil // null voltage
		}
		r, err := proto.EncodeLegacyMemRow(cols, meta.SVersion, base+int64(i), vals)
		if err != nil {
			fail("encode row", err)
		}
		rows = append(rows, r)
	}
	blk := proto.EncodeLegacySubmitBlk(meta.Uid, meta.Tid, meta.SVersion, rows)
	sr, err := c.Submit(ctx, meta.VGroupID, [][]byte{blk})
	if err != nil {
		fail("submit", err)
	}
	fmt.Printf("SUBMIT OK: code=%d rows=%d affected=%d failed=%d tables=%d\n", sr.Code, sr.NumOfRows, sr.AffectedRows, sr.FailedRows, sr.NumOfTables)

	// Child table auto-create through CM_TABLE_META(createFlag=1) + tag SKVRow.
	scols := cols[:3]
	stags := []proto.LegacyField{
		{Name: "location", Type: proto.LegacyTypeBinary, Bytes: 64},
		{Name: "group_id", Type: proto.LegacyTypeInt, Bytes: 4},
	}
	if err := c.CreateTable(ctx, db+".meters", scols, stags, false, ""); err != nil {
		fail("create stable", err)
	}
	smeta, err := c.TableMeta(ctx, db+".meters", false, nil)
	if err != nil {
		fail("stable meta", err)
	}
	kv, err := proto.EncodeLegacyKVRow(smeta.Tags, []any{"CA.CF.Apple", int64(42)})
	if err != nil {
		fail("encode tags", err)
	}
	cmeta, err := c.TableMeta(ctx, db+".d3", true, proto.EncodeLegacyTagData(db+".meters", kv))
	if err != nil {
		fail("child autocreate", err)
	}
	fmt.Printf("AUTOCREATE OK: child uid=%d tid=%d vgId=%d type=%d\n", cmeta.Uid, cmeta.Tid, cmeta.VGroupID, cmeta.TableType)
	crows, err := proto.EncodeLegacyMemRow(smeta.Columns, smeta.SVersion, base+10, []any{float64(9.9), int64(210)})
	if err != nil {
		fail("encode child row", err)
	}
	cr, err := c.Submit(ctx, cmeta.VGroupID, [][]byte{proto.EncodeLegacySubmitBlk(cmeta.Uid, cmeta.Tid, smeta.SVersion, [][]byte{crows})})
	if err != nil {
		fail("submit child", err)
	}
	fmt.Printf("SUBMIT CHILD OK: code=%d affected=%d\n", cr.Code, cr.AffectedRows)

	fmt.Println("ALL 2.x NATIVE INSERT STEPS PASSED")
}

func fail(name string, err error) {
	fmt.Printf("%s FAILED: %v\n", name, err)
	os.Exit(1)
}
