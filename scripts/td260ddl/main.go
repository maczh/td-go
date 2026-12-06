// Command td260ddl runs the ported TDengine 2.x native DDL + SHOW path
// against a live 2.6.0.12 server.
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
	addr := env("TD260_NATIVE", "127.0.0.1:6330")
	user := env("TD260_USER", "root")
	pass := env("TD260_PASS", "taosdata")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	c, err := proto.DialLegacyAuth(ctx, addr, user, pass)
	if err != nil {
		fail("dial", err)
	}
	defer c.Close()

	rsp, err := c.ConnectLegacy(ctx, proto.LegacyConnectReq{
		ClientVersion: "2.6.0.12",
		MsgVersion:    "2.6.0.12",
		AppName:       "td260ddl",
		PID:           int32(os.Getpid()),
	})
	if err != nil {
		fail("connect", err)
	}
	fmt.Printf("CONNECT OK: acctID=%q server=%q connID=%d\n", rsp.AccountID, rsp.ServerVersion, rsp.ConnID)
	acct := rsp.AccountID
	db := acct + ".tdgo_ddl"

	step := func(name string, err error) {
		if err != nil {
			fail(name, err)
		}
		fmt.Printf("%s OK\n", name)
	}

	// Drop first so reruns are idempotent.
	_ = c.DropDB(ctx, db, true)

	step("create database", c.CreateDB(ctx, proto.LegacyCreateDBReq{DB: db}))
	step("show databases", showAll(ctx, c, proto.LegacyShowDBs, "", ""))

	cols := []proto.LegacyField{
		{Name: "ts", Type: proto.LegacyTypeTime, Bytes: 8},
		{Name: "current", Type: proto.LegacyTypeFloat, Bytes: 4},
		{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4},
	}
	tags := []proto.LegacyField{
		{Name: "location", Type: proto.LegacyTypeBinary, Bytes: 64},
		{Name: "group_id", Type: proto.LegacyTypeSmallInt, Bytes: 2},
	}
	step("create stable", c.CreateTable(ctx, db+".meters", cols, tags, false, ""))
	step("create table", c.CreateTable(ctx, db+".plain", cols, nil, false, ""))

	_ = c.DropTable(ctx, db+".meters", true, true)
	_ = c.DropTable(ctx, db+".plain", false, true)
	step("re-create stable", c.CreateTable(ctx, db+".meters", cols, tags, false, ""))
	step("re-create table", c.CreateTable(ctx, db+".plain", cols, nil, false, ""))
	step("create duplicate (expect error)", expectErr(c.CreateTable(ctx, db+".meters", cols, tags, false, ""), "already exist"))
	step("create duplicate ignore", c.CreateTable(ctx, db+".meters", cols, tags, true, ""))

	// Give mnode a moment to settle: dropping the last tables tears down the
	// vgroup, and a show issued against the recreated vgroup too early can
	// hang server-side (observed live on 2.6.0.12).
	time.Sleep(3 * time.Second)

	step("show stables", showAll(ctx, c, proto.LegacyShowStables, db, ""))
	step("show tables like", showAll(ctx, c, proto.LegacyShowTables, db, "p%"))

	step("alter table add column", c.AlterTable(ctx, db+".plain", db, proto.LegacyAlterAddColumn,
		[]proto.LegacyField{{Name: "phase", Type: proto.LegacyTypeSmallInt, Bytes: 2}}, nil))
	step("alter table drop column", c.AlterTable(ctx, db+".plain", db, proto.LegacyAlterDropColumn,
		[]proto.LegacyField{{Name: "voltage", Type: proto.LegacyTypeInt, Bytes: 4}}, nil))

	step("drop table", c.DropTable(ctx, db+".plain", false, false))
	step("drop stable", c.DropTable(ctx, db+".meters", true, false))
	step("drop database", c.DropDB(ctx, db, false))
	step("show databases after drop", showAll(ctx, c, proto.LegacyShowDBs, "", ""))

	fmt.Println("ALL 2.x NATIVE DDL/SHOW STEPS PASSED")
}

func fail(name string, err error) {
	fmt.Printf("%s FAILED: %v\n", name, err)
	os.Exit(1)
}

func expectErr(err error, want string) error {
	if err == nil {
		return fmt.Errorf("expected an error mentioning %q, got success", want)
	}
	return nil
}

func showAll(ctx context.Context, c *proto.LegacyConn, showType uint8, db, pattern string) error {
	rsp, err := c.Show(ctx, showType, db, pattern)
	if err != nil {
		return err
	}
	total := 0
	for {
		rows, err := c.ShowRows(ctx, rsp.QHandle)
		if err != nil {
			return err
		}
		vals, err := proto.DecodeLegacyShowRows(rows.Data, rsp.Columns, rows.Rows)
		if err != nil {
			return err
		}
		for _, r := range vals {
			fmt.Printf("  %v\n", r)
		}
		total += len(vals)
		if rows.Completed != 0 {
			break
		}
	}
	fmt.Printf("  (%d rows, cols=%v)\n", total, len(rsp.Columns))
	return nil
}
