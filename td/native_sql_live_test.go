package td

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/internal/live"
	"github.com/maczh/td-go/v3/types"
)

func nativeSQLLiveEndpoint(t *testing.T, ep live.Endpoint) {
	t.Helper()
	if ep.Name == "3.3.6.0" && live.Env("TD336_ADDR", "") == "127.0.0.1:6030" {
		return
	}
	if ep.Name == "3.4.4.2" && live.Env("TD344_ADDR", "") == "127.0.0.1:6030" {
		return
	}
	t.Skip("native SQL live test runs inside the matching TDengine container")
}

func TestLiveNativeSQLDatabaseDDL(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			c, _, _ := liveNative(t, ep, "")
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			db := live.DBName("native_sql")
			t.Cleanup(func() {
				if _, err := c.Exec(context.Background(), "drop database if exists "+db); err != nil {
					t.Errorf("native cleanup DROP DATABASE: %v", err)
				}
			})
			if _, err := c.Exec(ctx, fmt.Sprintf("create database %s vgroups 1", db)); err != nil {
				t.Fatalf("native CREATE DATABASE: %v", err)
			}
			verify := liveOpen(t, ep, db)
			if err := verify.Close(); err != nil {
				t.Errorf("close verification session: %v", err)
			}
			if _, err := c.Exec(ctx, "drop database if exists "+db); err != nil {
				t.Fatalf("native DROP DATABASE: %v", err)
			}
		})
	}
}

func TestLiveNativeSQLInsertValues(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			c, _, db := liveNative(t, ep, "")
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			stable := Stable{Name: "samples", Columns: []DDLField{{Name: "ts", Type: types.Timestamp, Bytes: 8}, {Name: "sample", Type: types.Int, Bytes: 4}}, Tags: []DDLField{{Name: "site", Type: types.Int, Bytes: 4}}}
			if err := c.CreateStable(ctx, db, stable); err != nil {
				t.Fatalf("native CREATE STABLE: %v", err)
			}
			base := time.Now().Add(-time.Minute).Truncate(time.Second)
			if _, err := c.WriteRows(ctx, db, Batch{Table: "sample_1", Stable: stable.Name, Tags: []any{int32(1)}, Rows: []Row{{base, int32(0)}}}); err != nil {
				t.Fatalf("seed native row: %v", err)
			}
			if affected, err := c.Exec(ctx, fmt.Sprintf("insert into %s.sample_1 using %s.samples tags (1) values (%d, 42)", db, db, base.UnixMilli())); err != nil {
				t.Fatalf("native INSERT VALUES: %v", err)
			} else if affected != 1 {
				t.Errorf("native INSERT affected %d rows, want 1", affected)
			}
			seen := false
			scan(t, c, "select sample from "+db+".samples where ts = "+fmt.Sprint(base.UnixMilli()), func(_ int, rows *Rows) {
				seen = true
				if got, err := rows.Int(0); err != nil || got != 42 {
					t.Errorf("sample = %d (%v), want 42", got, err)
				}
			})
			if !seen {
				t.Fatal("native INSERT did not update the seeded timestamp")
			}
		})
	}
}

func TestLiveNativeSQLDropTable(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			c, sql, db := liveNative(t, ep, "")
			name := "drop_by_sql"
			mustExec(t, sql, fmt.Sprintf("create table %s.%s (ts timestamp, sample int)", db, name))
			if _, err := c.Exec(context.Background(), fmt.Sprintf("drop table if exists %s.%s", db, name)); err != nil {
				t.Fatalf("native DROP TABLE: %v", err)
			}
			if err := c.DropTable(context.Background(), db, name, false); err == nil {
				t.Fatal("DROP TABLE left the table available")
			}
		})
	}
}

func TestLiveNativeSQLSelect(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			c, sql, db := liveNative(t, ep, "")
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			table := "native_select"
			mustExec(t, sql, fmt.Sprintf("create table %s.%s (ts timestamp, sample int)", db, table))
			base := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
			const total = 10000
			for offset := 0; offset < total; offset += 1000 {
				end := min(offset+1000, total)
				var insert strings.Builder
				fmt.Fprintf(&insert, "insert into %s.%s values", db, table)
				for i := offset; i < end; i++ {
					timestamp := base.Add(time.Duration(i) * time.Millisecond).UnixMilli()
					fmt.Fprintf(&insert, " (%d, %d)", timestamp, i)
				}
				if _, err := sql.Exec(ctx, insert.String()); err != nil {
					t.Fatalf("seed 10k SQL rows at offset %d: %v", offset, err)
				}
			}
			verify, err := sql.Query(ctx, "select count(*) from "+db+"."+table)
			if err != nil {
				t.Fatalf("adapter verification SELECT: %v", err)
			}
			if !verify.Next(ctx) {
				t.Fatalf("adapter verification returned no row: %v", verify.Err())
			}
			if got, err := verify.Int(0); err != nil || got != total {
				t.Fatalf("adapter verification count = %d (%v), want %d", got, err, total)
			}
			if err := verify.Close(); err != nil {
				t.Errorf("close adapter verification rows: %v", err)
			}
			check, err := sql.Query(ctx, "select sample from "+db+"."+table+" order by ts limit 1")
			if err != nil {
				t.Fatalf("adapter value verification SELECT: %v", err)
			}
			if !check.Next(ctx) {
				t.Fatalf("adapter value verification returned no row: %v", check.Err())
			}
			if got, err := check.Int(0); err != nil || got != 0 {
				t.Fatalf("adapter seeded sample = %d (%v), want 0", got, err)
			}
			if err := check.Close(); err != nil {
				t.Errorf("close adapter value verification rows: %v", err)
			}
			check2, err := sql.Query(ctx, "select sample from "+db+"."+table+" order by ts limit 2")
			if err != nil || !check2.Next(ctx) || !check2.Next(ctx) {
				t.Fatalf("adapter second value verification: %v", err)
			}
			if got, err := check2.Int(0); err != nil || got != 1 {
				t.Fatalf("adapter second sample = %d (%v), want 1", got, err)
			}
			check2.Close()
			native, err := Open(ctx, Config{Native: []string{live.NativeAddr(t, ep)},
				NativeVersion: c.ServerVersion(), User: live.User(), Password: live.Pass(), DB: db, App: live.App})
			if err != nil {
				t.Fatalf("open native-only session: %v", err)
			}
			defer native.Close()
			rows, err := native.Query(ctx, "select ts, sample from "+db+"."+table)
			if err != nil {
				t.Fatalf("native SELECT: %v", err)
			}
			defer rows.Close()
			for i := 0; i < total; i++ {
				if !rows.Next(ctx) {
					t.Fatalf("native SELECT row %d missing: %v", i, rows.Err())
				}
				if got, err := rows.Int(1); err != nil || got != int64(i) {
					t.Fatalf("native SELECT sample[%d] = %d (%v), want %d", i, got, err, i)
				}
			}
			if rows.Next(ctx) {
				t.Fatal("native SELECT returned more than 10,000 rows")
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("native SELECT: %v", err)
			}
			ranged, err := native.Query(ctx, fmt.Sprintf("select ts, sample from %s.%s where ts > %d and ts < %d", db, table, base.Add(99*time.Millisecond).UnixMilli(), base.Add(200*time.Millisecond).UnixMilli()))
			if err != nil {
				t.Fatalf("native time range SELECT: %v", err)
			}
			defer ranged.Close()
			for i := 100; i < 200; i++ {
				if !ranged.Next(ctx) {
					t.Fatalf("native time range row %d missing: %v", i, ranged.Err())
				}
				if got, err := ranged.Int(1); err != nil || got != int64(i) {
					t.Fatalf("native time range sample[%d] = %d (%v), want %d", i, got, err, i)
				}
			}
			if ranged.Next(ctx) {
				t.Fatal("native time range returned more than 100 rows")
			}
			limited, err := native.Query(ctx, "select ts, sample from "+db+"."+table+" limit 7")
			if err != nil {
				t.Fatalf("native LIMIT SELECT: %v", err)
			}
			defer limited.Close()
			for i := 0; i < 7; i++ {
				if !limited.Next(ctx) {
					t.Fatalf("native LIMIT row %d missing: %v", i, limited.Err())
				}
				if got, err := limited.Int(1); err != nil || got != int64(i) {
					t.Fatalf("native LIMIT sample[%d] = %d (%v), want %d", i, got, err, i)
				}
			}
			if limited.Next(ctx) {
				t.Fatal("native LIMIT returned more than 7 rows")
			}
			desc, err := native.Query(ctx, "select ts, sample from "+db+"."+table+" order by ts desc limit 7")
			if err != nil {
				t.Fatalf("native DESC SELECT: %v", err)
			}
			defer desc.Close()
			for i := 9999; i >= 9993; i-- {
				if !desc.Next(ctx) {
					t.Fatalf("native DESC row %d missing: %v", i, desc.Err())
				}
				if got, err := desc.Int(1); err != nil || got != int64(i) {
					t.Fatalf("native DESC sample[%d] = %d (%v), want %d", i, got, err, i)
				}
			}
			if desc.Next(ctx) {
				t.Fatal("native DESC returned more than 7 rows")
			}
		})
	}
}
