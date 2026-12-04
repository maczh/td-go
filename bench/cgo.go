//go:build cgo

package main

import (
	"context"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"

	"github.com/taosdata/driver-go/v3/af"
	"github.com/taosdata/driver-go/v3/common"
	"github.com/taosdata/driver-go/v3/common/stmt"
)

// libtaosPresent reports whether the reference driver has a library to load. It is a file check rather
// than a connection attempt because the failure mode of a missing libtaosnative is an error code from a
// dlopen deep inside the wrapper, which reads as a server problem to anyone not expecting it.
//
// TD_BENCH_LIBTAOS names the directory the loader was pointed at, which is what the Makefile sets.
func libtaosPresent() bool {
	if dir := os.Getenv("TD_BENCH_LIBTAOS"); dir != "" {
		if _, err := os.Stat(filepath.Join(dir, "libtaosnative.so")); err == nil {
			return true
		}
	}
	for _, dir := range []string{"/usr/lib", "/usr/local/lib", "/usr/lib/x86_64-linux-gnu"} {
		if _, err := os.Stat(filepath.Join(dir, "libtaosnative.so")); err == nil {
			return true
		}
	}
	for _, dir := range filepath.SplitList(os.Getenv("LD_LIBRARY_PATH")) {
		if dir == "" {
			continue
		}
		if _, err := os.Stat(filepath.Join(dir, "libtaosnative.so")); err == nil {
			return true
		}
	}
	return false
}

// cgoStmt2 writes through driver-go's af.Stmt2, the API td-go's Stmt2 mirrors: one prepared template,
// bound once per table, executed against the same connection each time.
func cgoStmt2(_ context.Context, c config) (writeFunc, func(), error) {
	host, port, err := splitAddr(c.native)
	if err != nil {
		return nil, nil, err
	}
	conn, err := af.Open(host, c.user, c.pass, c.db, port)
	if err != nil {
		return nil, nil, fmt.Errorf("af.Open(%s): %w", c.native, err)
	}
	st := conn.Stmt2(common.GetReqID(), false)
	sql := fmt.Sprintf("INSERT INTO ? USING %s TAGS(?, ?) VALUES (?,?,?,?)", c.stable)
	if err := st.Prepare(sql); err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("prepare %q: %w", sql, err)
	}
	write := func(_ context.Context, b batch) (int64, error) {
		cols := make([][]driver.Value, 4)
		for _, p := range b.points {
			cols[0] = append(cols[0], p.ts)
			cols[1] = append(cols[1], p.current)
			cols[2] = append(cols[2], p.voltage)
			cols[3] = append(cols[3], p.phase)
		}
		bind := []*stmt.TaosStmt2BindData{{TableName: b.table,
			Tags: []driver.Value{b.groupID, []byte(b.location)}, Cols: cols}}
		if err := st.Bind(bind); err != nil {
			return 0, fmt.Errorf("bind %s: %w", b.table, err)
		}
		if err := st.Execute(); err != nil {
			return 0, fmt.Errorf("execute %s: %w", b.table, err)
		}
		return int64(st.GetAffectedRows()), nil
	}
	return write, func() { st.Close(); conn.Close() }, nil
}

// cgoSQLText is the shape driver-go's own benchmark measures: a hand-built multi-row INSERT over the
// native connection. It shares the statement text with the td-go route, so what it isolates is the
// route rather than the SQL.
func cgoSQLText(_ context.Context, c config) (writeFunc, func(), error) {
	host, port, err := splitAddr(c.native)
	if err != nil {
		return nil, nil, err
	}
	conn, err := af.Open(host, c.user, c.pass, c.db, port)
	if err != nil {
		return nil, nil, fmt.Errorf("af.Open(%s): %w", c.native, err)
	}
	write := func(_ context.Context, b batch) (int64, error) {
		sql := sqlText(c, b)
		if len(sql) > maxSQL {
			return 0, fmt.Errorf("statement is %d bytes, over the server's 1 MB limit: lower -rows", len(sql))
		}
		res, err := conn.Exec(sql)
		if err != nil {
			return 0, fmt.Errorf("exec %s: %w", b.table, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("rows affected for %s: %w", b.table, err)
		}
		return n, nil
	}
	return write, func() { conn.Close() }, nil
}
