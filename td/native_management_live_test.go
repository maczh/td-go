package td

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/live"
)

func TestLiveNativeQueryKillAndFree(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			c, admin, db := liveNative(t, ep, "")
			mustExec(t, admin, "create table "+db+".query_rows (ts timestamp, val int)")
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			native, err := Open(ctx, Config{Native: []string{live.NativeAddr(t, ep)},
				NativeVersion: c.ServerVersion(), User: live.User(), Password: live.Pass(), DB: db,
				NativeHeartbeat: 30 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			defer native.Close()
			base := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
			data := make([]Row, 10000)
			for i := range data {
				data[i] = Row{base.Add(time.Duration(i) * time.Millisecond), 1}
			}
			if count, err := native.WriteRows(ctx, "", Batch{Table: "query_rows", Rows: data}); err != nil || count != int64(len(data)) {
				t.Fatalf("seed wrote %d: %v", count, err)
			}
			statement := "select val from " + db + ".query_rows"
			rows, err := native.Query(ctx, statement)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			if !rows.Next(ctx) {
				t.Fatalf("query did not reach the first row: %v", rows.Err())
			}
			var id string
			for id == "" {
				list, err := admin.Query(ctx, "select kill_id from performance_schema.perf_queries where sql = '"+statement+"'")
				if err != nil {
					t.Fatal(err)
				}
				if list.Next(ctx) {
					id, err = list.Str(0)
				}
				if err = errors.Join(err, list.Err(), list.Close()); err != nil {
					t.Fatal(err)
				}
				if id == "" {
					time.Sleep(25 * time.Millisecond)
				}
			}
			if _, err = admin.Exec(ctx, fmt.Sprintf("kill query '%s'", id)); err != nil {
				t.Fatal(err)
			}
			source := rows.src.(*nativeFetchSource)
			select {
			case <-source.activity.ctx.Done():
			case <-ctx.Done():
				t.Fatal("heartbeat did not deliver KILL QUERY")
			}
			if rows.Next(ctx) || !errors.Is(rows.Err(), errs.TscQueryKilled) {
				t.Fatalf("Next after KILL QUERY: %v", rows.Err())
			}
			for i := 0; i < 2; i++ {
				if err := rows.Close(); err != nil {
					t.Fatal(err)
				}
			}
			scan(t, native, statement, func(_ int, r *Rows) {
				if v, err := r.Int(0); err != nil || v != 1 {
					t.Fatalf("new query after cancellation: %d, %v", v, err)
				}
			})
		})
	}
}

func TestLiveNativeShowManagement(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			c, sql, db := liveNative(t, ep, "vgroups 1")
			mustExec(t, sql, "create stable "+db+".show_stable (ts timestamp, val int) tags (site int)")
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			native, err := Open(ctx, Config{Native: []string{live.NativeAddr(t, ep)}, NativeVersion: c.ServerVersion(),
				User: live.User(), Password: live.Pass(), DB: db})
			if err != nil {
				t.Fatal(err)
			}
			defer native.Close()
			for _, command := range []string{"databases", "dnodes", "mnodes", "users", "connections", "queries", "vgroups", "stables", "streams"} {
				rows, err := native.Query(ctx, "show "+command)
				if err != nil {
					t.Fatalf("show %s: %v", command, err)
				}
				if len(rows.Fields()) == 0 {
					t.Fatalf("show %s returned no schema", command)
				}
				n := 0
				for rows.Next(ctx) {
					if _, err := rows.Values(); err != nil {
						t.Fatalf("show %s row %d: %v", command, n, err)
					}
					n++
				}
				if err := errors.Join(rows.Err(), rows.Close()); err != nil {
					t.Fatalf("show %s: %v", command, err)
				}
				if n == 0 && command != "queries" && command != "streams" {
					t.Fatalf("show %s returned no rows", command)
				}
			}
		})
	}
}

func TestLiveNativeTimestampDelete(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			c, sql, db := liveNative(t, ep, "vgroups 1")
			mustExec(t, sql, "create table "+db+".delete_rows (ts timestamp, val int)")
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			native, err := Open(ctx, Config{Native: []string{live.NativeAddr(t, ep)}, NativeVersion: c.ServerVersion(),
				User: live.User(), Password: live.Pass(), DB: db})
			if err != nil {
				t.Fatal(err)
			}
			defer native.Close()
			ts := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
			rows := []Row{{ts, 1}, {ts.Add(time.Millisecond), 2}, {ts.Add(2 * time.Millisecond), 3}}
			if n, err := native.WriteRows(ctx, "", Batch{Table: "delete_rows", Rows: rows}); err != nil || n != 3 {
				t.Fatalf("seed affected %d: %v", n, err)
			}
			stmt := fmt.Sprintf("delete from %s.delete_rows where ts > %d and ts <= %d", db, ts.UnixMilli(), ts.UnixMilli()+1)
			if n, err := native.Exec(ctx, stmt); err != nil || n != 1 {
				t.Fatalf("delete affected %d, want 1: %v", n, err)
			}
			if n, err := native.Exec(ctx, stmt); err != nil || n != 0 {
				t.Fatalf("second delete affected %d, want 0: %v", n, err)
			}
			var got []int64
			scan(t, sql, "select val from "+db+".delete_rows order by ts", func(_ int, r *Rows) {
				v, err := r.Int(0)
				if err != nil {
					t.Fatal(err)
				}
				got = append(got, v)
			})
			if len(got) != 2 || got[0] != 1 || got[1] != 3 {
				t.Fatalf("remaining rows: %v", got)
			}
		})
	}
}

func TestLiveNativePasswordRotation(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			nativeSQLLiveEndpoint(t, ep)
			admin := liveOpen(t, ep, "")
			user := live.DBName("p5_auth")
			const before, after = "P5Test-PreRotate1!", "P5Test-PostRotate2!"
			mustExec(t, admin, fmt.Sprintf("create user %s pass '%s'", user, before))
			t.Cleanup(func() { mustExec(t, admin, "drop user "+user) })
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			native, err := Open(ctx, Config{Native: []string{live.NativeAddr(t, ep)},
				NativeVersion: admin.ServerVersion(), User: user, Password: before,
				NativeHeartbeat: 80 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			defer native.Close()
			mustExec(t, admin, fmt.Sprintf("alter user %s pass '%s'", user, after))
			for !errors.Is(native.Err(), errs.MndAuthFailure) {
				select {
				case <-ctx.Done():
					t.Fatalf("password rotation did not invalidate heartbeat identity: %v", native.Err())
				case <-time.After(50 * time.Millisecond):
				}
			}
			if err := native.ReauthenticateNative(ctx, after); err != nil {
				t.Fatal(err)
			}
			if err := native.Ping(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
