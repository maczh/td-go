// Copyright (c) 2026 Macro Zhang
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package td

import (
	"context"
	"errors"
	"fmt"

	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
)

// execNativeInsert translates the SQL INSERT subset already understood by the native stmt2 writer into
// metadata-backed columnar submit messages. It reuses the C-compatible INSERT scanner and the same literal
// conversion, schema lookup, child-table creation, routing, and submit path as WriteRows.
func (c *Client) execNativeInsert(ctx context.Context, sql string) (int64, error) {
	tpl, err := par.ParseInsert(sql)
	if err != nil {
		return 0, fmt.Errorf("td: native INSERT parse: %w", err)
	}
	if tpl.NumParams() != 0 {
		return 0, errors.New("td: native Exec does not bind INSERT placeholders; use PrepareInsert and Stmt2")
	}
	if c.native == nil {
		return 0, ErrNoNative
	}
	db := tpl.Database
	if db == "" {
		db = c.DB()
	}
	if db == "" {
		return 0, errors.New("td: native INSERT needs a database: qualify the table name, set Config.DB, or Use one")
	}
	stmt := &Stmt2{c: c, tpl: tpl}
	// One empty binding means “execute this SQL template once”; split walks the template's literal
	// VALUES fields and lets plan convert them using the fetched schema, just as it does for prepared SQL.
	batches, err := stmt.plan(ctx, db, Binding{Rows: make([][]any, 1)})
	if err != nil {
		return 0, fmt.Errorf("td: native INSERT plan: %w", err)
	}
	return c.WriteRows(ctx, db, batches...)
}

func (c *Client) execNativeDatabaseDDL(ctx context.Context, sql string) (int64, error) {
	stmt, err := par.ParseDatabaseStatement(sql)
	if err != nil {
		return 0, fmt.Errorf("td: native database DDL parse: %w", err)
	}
	if err := ddlName(stmt.Name); err != nil {
		return 0, err
	}
	n := c.native
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.ensure(ctx); err != nil {
		return 0, err
	}
	var rsp *transport.Response
	switch stmt.Op {
	case par.CreateDatabase:
		if stmt.Vgroups < 0 {
			stmt.Vgroups = 2 // TSDB_DEFAULT_VN_PER_DB from tdef.h
		}
		body := (proto.CreateDatabaseReq{Name: n.qualified(stmt.Name), Vgroups: stmt.Vgroups,
			IgnoreExist: stmt.IfNotExists, SQL: sql}).Encode(n.version.AtLeast34())
		rsp, err = n.mnodeDo(ctx, msgtype.MndCreateDb, body)
	case par.DropDatabase:
		body := (proto.DropDatabaseReq{Name: n.qualified(stmt.Name), IgnoreNotExist: stmt.IfExists,
			Force: stmt.Force, SQL: sql}).Encode()
		rsp, err = n.mnodeDo(ctx, msgtype.MndDropDb, body)
	default:
		return 0, fmt.Errorf("td: unsupported native database DDL operation %d", stmt.Op)
	}
	if err = nativeResult(rsp, err); err != nil {
		return 0, err
	}
	n.layouts = make(map[string]*proto.UseDbRsp)
	n.metas = make(map[string]*proto.TableMeta)
	return 0, nil
}

func (c *Client) execNativeDropTables(ctx context.Context, sql string) (int64, error) {
	stmt, err := par.ParseDropTable(sql)
	if err != nil {
		return 0, fmt.Errorf("td: native DROP TABLE parse: %w", err)
	}
	for _, target := range stmt.Targets {
		db := target.Database
		if db == "" {
			db = c.DB()
		}
		if db == "" {
			return 0, errors.New("td: native DROP TABLE needs a database: qualify the table name, set Config.DB, or Use one")
		}
		if err := c.DropTable(ctx, db, target.Table, stmt.IfExists); err != nil {
			return 0, err
		}
	}
	return 0, nil
}

func (c *Client) execNativeCreateTable(ctx context.Context, sql string) (int64, error) {
	stmt, err := par.ParseCreateTable(sql)
	if err != nil {
		return 0, fmt.Errorf("td: native CREATE TABLE parse: %w", err)
	}
	db := stmt.Database
	if db == "" {
		db = c.DB()
	}
	if db == "" {
		return 0, errors.New("td: native CREATE TABLE needs a database: qualify the table name, set Config.DB, or Use one")
	}
	cols := make([]DDLField, len(stmt.Columns))
	for i, col := range stmt.Columns {
		cols[i] = DDLField{Name: col.Name, Type: col.Type, Bytes: col.Bytes}
	}
	if err := c.CreateTable(ctx, db, stmt.Table, cols, stmt.IfNotExists); err != nil {
		return 0, err
	}
	return 0, nil
}
