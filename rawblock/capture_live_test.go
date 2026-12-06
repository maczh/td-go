//go:build livecapture

package rawblock

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/wsx"
)

// TestCaptureFixture is a one-shot tool for regenerating rawblock's fixtures against a
// real server. It writes the blocks a known dataset produces, plus a hex dump, so the
// decoder is written against bytes a server actually sent.
//
//	go test -tags livecapture -run TestCaptureFixture ./rawblock/
func TestCaptureFixture(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for _, a := range []struct{ name, addr string }{
		{"344", env("TD344_WS_ADDR", "127.0.0.1:6241")},
		{"336", env("TD336_WS_ADDR", "127.0.0.1:6141")},
	} {
		t.Run(a.name, func(t *testing.T) {
			capture(t, ctx, a.name, a.addr)
		})
	}
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func capture(t *testing.T, ctx context.Context, tag, addr string) {
	c, err := wsx.Dial(ctx, wsx.Config{Addr: addr, User: "root", Password: env("TD_PASS", "taosdata")})
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer c.Close()
	t.Logf("adapter %s fronts %s", addr, c.ServerVersion())

	must := func(sql string) {
		t.Helper()
		if _, err := c.Exec(ctx, sql); err != nil {
			t.Fatalf("exec %q: %v", sql, err)
		}
	}

	must("DROP DATABASE IF EXISTS tdgo_rb")
	must("CREATE DATABASE tdgo_rb")
	// An explicit offset makes the stored epoch independent of the container's zone, so
	// the fixture's expected timestamps mean the same thing on any machine.
	must(`CREATE TABLE tdgo_rb.t (
		ts TIMESTAMP, b BOOL,
		t1 TINYINT, t2 SMALLINT, t3 INT, t4 BIGINT,
		u1 TINYINT UNSIGNED, u2 SMALLINT UNSIGNED, u3 INT UNSIGNED, u4 BIGINT UNSIGNED,
		f FLOAT, d DOUBLE, s VARCHAR(24), n NCHAR(24), v VARBINARY(16))`)

	must(`INSERT INTO tdgo_rb.t VALUES
		('2023-11-15 04:18:39.488+08:00', true,  1, 2, 3, 4, 5, 6, 7, 8, 1.5, 2.5, 'abc', '中文x', '0102ff')
		('2023-11-15 04:18:39.489+08:00', null, null, null, null, null, null, null, null, null, null, null, null, null, null)
		('2023-11-15 04:18:39.490+08:00', false, -128, -32768, -2147483648, -9223372036854775808, 255, 65535, 4294967295, 18446744073709551615, -0.25, -1e300, '', '', '')`)

	dump(t, ctx, c, tag+"-ms", "SELECT * FROM tdgo_rb.t")

	// The types a plain table will not take. Each is attempted on its own so one
	// rejection does not hide the others' evidence, and a failure is a log line rather
	// than a broken capture.
	for _, opt := range []struct{ name, table, ddl, insert string }{
		{"jsontag", "jc",
			`CREATE STABLE tdgo_rb.jst (ts TIMESTAMP, x INT) TAGS (j JSON)`,
			`INSERT INTO tdgo_rb.jc (ts, x, j) VALUES ('2023-11-15 04:18:39.488+08:00', 1, '{"a":1}')`},
		{"geometry", "geo",
			`CREATE TABLE tdgo_rb.geo (ts TIMESTAMP, g GEOMETRY(64))`,
			`INSERT INTO tdgo_rb.geo VALUES ('2023-11-15 04:18:39.488+08:00', 'POINT (1 2)')`},
		{"decimal", "dec",
			`CREATE TABLE tdgo_rb.dec (ts TIMESTAMP, d DECIMAL(12,4))`,
			`INSERT INTO tdgo_rb.dec VALUES ('2023-11-15 04:18:39.488+08:00', 123456.7891)`},
		{"blob", "bl",
			`CREATE TABLE tdgo_rb.bl (ts TIMESTAMP, b BLOB)`,
			`INSERT INTO tdgo_rb.bl VALUES ('2023-11-15 04:18:39.488+08:00', '0102ff')`},
	} {
		if _, err := c.Exec(ctx, opt.ddl); err != nil {
			t.Logf("%s: ddl refused: %v", opt.name, err)
			continue
		}
		if _, err := c.Exec(ctx, opt.insert); err != nil {
			t.Logf("%s: insert refused: %v", opt.name, err)
			continue
		}
		captureOptional(t, ctx, c, tag, opt.name, opt.table)
	}
}

// captureOptional dumps the blocks of a single-table select, writing the fixture only
// when the server produced one, so a type td-go has evidence for gains a test.
func captureOptional(t *testing.T, ctx context.Context, c *wsx.Client, tag, name, table string) {
	t.Helper()
	res, err := c.Query(ctx, "SELECT * FROM tdgo_rb."+table)
	if err != nil {
		t.Logf("%s: query refused: %v", name, err)
		return
	}
	defer res.Close()
	for i := 0; ; i++ {
		block, done, err := res.NextBlock(ctx)
		if err != nil {
			t.Logf("%s: fetch failed: %v", name, err)
			return
		}
		if done {
			return
		}
		file := fmt.Sprintf("testdata/optional-%s-%s-%d.bin", tag, name, i)
		if err := os.WriteFile(file, block, 0o644); err != nil {
			t.Fatalf("write %s: %v", file, err)
		}
		t.Logf("%s: %d bytes, precision %v, fields: %v", file, len(block), res.Precision, res.Fields)
		t.Logf("\n%s", hex.Dump(block))
	}
}

// dump runs one query and writes each block it returns, with a hex dump, so the fixture
// on disk is the byte sequence a server produced.
func dump(t *testing.T, ctx context.Context, c *wsx.Client, tag, sql string) {
	t.Helper()
	res, err := c.Query(ctx, sql)
	if err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	defer res.Close()

	for i := 0; ; i++ {
		block, done, err := res.NextBlock(ctx)
		if err != nil {
			t.Fatalf("next block: %v", err)
		}
		if done {
			break
		}
		name := fmt.Sprintf("testdata/capture-%s-%d.bin", tag, i)
		if err := os.WriteFile(name, block, 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		t.Logf("%s: %d bytes, precision %v, fields: %v", name, len(block), res.Precision, res.Fields)
		t.Logf("\n%s", hex.Dump(block))
	}
}
