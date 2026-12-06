package main

import (
	"context"
	"fmt"

	"github.com/maczh/td-go/v3/td"
)

// tdgoOpen makes one session carrying both routes, which is what a caller writing over the native
// protocol has: the adapter answers the SQL and the metadata, taosd takes the submits. The pool opens
// lazily, so the native socket appears at the first write rather than here.
func tdgoOpen(ctx context.Context, c config) (*td.Client, error) {
	return td.Open(ctx, td.Config{Endpoints: []string{c.ws}, Native: []string{c.native},
		User: c.user, Password: c.pass, DB: c.db, App: "td-go-bench"})
}

// tdgoStmt2 is the route the target is set against: the same template, bound once per table, executed
// over the same single connection the CGO baseline uses.
func tdgoStmt2(ctx context.Context, c config) (writeFunc, func(), error) {
	cli, err := tdgoOpen(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	sql := fmt.Sprintf("insert into ? using %s (group_id, location) tags (?, ?)"+
		" (ts, current, voltage, phase) values (?, ?, ?, ?)", c.stable)
	st, err := cli.PrepareInsert(sql)
	if err != nil {
		cli.Close()
		return nil, nil, fmt.Errorf("prepare %q: %w", sql, err)
	}
	write := func(ctx context.Context, b batch) (int64, error) {
		rows := make([][]any, 0, len(b.points))
		for _, p := range b.points {
			rows = append(rows, []any{p.ts, p.current, p.voltage, p.phase})
		}
		if err := st.Bind(td.Binding{Table: b.table, Tags: []any{b.groupID, b.location}, Rows: rows}); err != nil {
			return 0, fmt.Errorf("bind %s: %w", b.table, err)
		}
		n, err := st.Exec(ctx)
		if err != nil {
			return 0, fmt.Errorf("exec %s: %w", b.table, err)
		}
		return n, nil
	}
	return write, func() { st.Close(); cli.Close() }, nil
}

// tdgoBatch skips the template entirely and hands the encoder the table and rows directly, which is the
// cheaper API and the one a bulk loader with a fixed schema should use. It separates "the parse and the
// per-bind checks cost" from "the encode and the submit cost".
func tdgoBatch(ctx context.Context, c config) (writeFunc, func(), error) {
	cli, err := tdgoOpen(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	write := func(ctx context.Context, b batch) (int64, error) {
		rows := make([]td.Row, 0, len(b.points))
		for _, p := range b.points {
			rows = append(rows, td.Row{p.ts, p.current, p.voltage, p.phase})
		}
		n, err := cli.WriteRows(ctx, c.db, td.Batch{Table: b.table, Rows: rows,
			Stable: c.stable, Tags: []any{b.groupID, b.location}})
		if err != nil {
			return 0, fmt.Errorf("write %s: %w", b.table, err)
		}
		return n, nil
	}
	return write, func() { cli.Close() }, nil
}

// tdgoSQLText writes the same statement text through the adapter, so the table also reports what the
// WebSocket route costs against the native one -- the fallback's price, not a competitor's.
func tdgoSQLText(ctx context.Context, c config) (writeFunc, func(), error) {
	cli, err := tdgoOpen(ctx, c)
	if err != nil {
		return nil, nil, err
	}
	write := func(ctx context.Context, b batch) (int64, error) {
		sql := sqlText(c, b)
		if len(sql) > maxSQL {
			return 0, fmt.Errorf("statement is %d bytes, over the server's 1 MB limit: lower -rows", len(sql))
		}
		n, err := cli.Exec(ctx, sql)
		if err != nil {
			return 0, fmt.Errorf("exec %s: %w", b.table, err)
		}
		return n, nil
	}
	return write, func() { cli.Close() }, nil
}
