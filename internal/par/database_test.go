// Copyright (c) 2026 Macro Zhang
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package par

import (
	"errors"
	"testing"

	"github.com/maczh/td-go/v3/errs"
)

func TestParseDatabaseStatement(t *testing.T) {
	for _, tt := range []struct {
		sql   string
		op    DatabaseOp
		name  string
		ifne  bool
		ife   bool
		force bool
		vg    int32
	}{
		{sql: "create database db", op: CreateDatabase, name: "db", vg: -1},
		{sql: "CREATE DATABASE IF NOT EXISTS db vgroups 4", op: CreateDatabase, name: "db", ifne: true, vg: 4},
		{sql: "create database `db`;", op: CreateDatabase, name: "db", vg: -1},
		{sql: "drop database db", op: DropDatabase, name: "db", vg: -1},
		{sql: "drop database if exists db force", op: DropDatabase, name: "db", ife: true, force: true, vg: -1},
	} {
		got, err := ParseDatabaseStatement(tt.sql)
		if err != nil {
			t.Errorf("%q: %v", tt.sql, err)
			continue
		}
		if got.Op != tt.op || got.Name != tt.name || got.IfNotExists != tt.ifne ||
			got.IfExists != tt.ife || got.Force != tt.force || got.Vgroups != tt.vg {
			t.Errorf("%q: %+v", tt.sql, *got)
		}
		if !IsDatabaseStatement(tt.sql) {
			t.Errorf("%q: dispatch does not recognise it", tt.sql)
		}
	}
}

// An option the struct has no field for is valid SQL, so it has to be distinguishable from a statement no
// server would accept: td routes the first to the adapter and reports the second. A trailing clause word reads
// as an unmodelled option, which is the harmless direction to be wrong in -- the server then gives its own
// verdict on a statement that was never ours to judge.
func TestParseDatabaseStatementDeclinesUnknownOptions(t *testing.T) {
	for _, sql := range []string{
		"create database db wal_retention_period 3600",
		"create database db buffer 64 pages 256",
		"create database db replica 2",
		"create database db vgroups 2 if not exists",
		"drop database db force if exists",
	} {
		if _, err := ParseDatabaseStatement(sql); !errors.Is(err, ErrOutsideNativeSubset) {
			t.Errorf("%q: got %v, want ErrOutsideNativeSubset", sql, err)
		}
	}
}

func TestParseDatabaseStatementRejectsMalformed(t *testing.T) {
	for _, sql := range []string{
		"create table db.t (ts timestamp)",
		"create database",
		"create database db vgroups",
		"create database db vgroups 0",
		"create database db 64",
		"create database db 'keep'",
		"drop database db vgroups 2",
		"drop database where db",
	} {
		_, err := ParseDatabaseStatement(sql)
		if err == nil {
			t.Errorf("%q: accepted", sql)
			continue
		}
		if errors.Is(err, ErrOutsideNativeSubset) {
			t.Errorf("%q: reported as an unmodelled option instead of a syntax error: %v", sql, err)
			continue
		}
		if !errors.Is(err, errs.TscSqlSyntaxError) {
			t.Errorf("%q: got %v, want the server's syntax code", sql, err)
		}
	}
}

func TestIsDatabaseStatement(t *testing.T) {
	for _, tt := range []struct {
		sql  string
		want bool
	}{
		{"-- a comment\ncreate database db", true},
		{"  DROP DATABASE db", true},
		{"create stable db.s (ts timestamp)", false},
		{"insert into db.t values (now, 1)", false},
		{"create index i on db.s(t)", false},
		{"", false},
	} {
		if got := IsDatabaseStatement(tt.sql); got != tt.want {
			t.Errorf("%q: %v, want %v", tt.sql, got, tt.want)
		}
	}
}
