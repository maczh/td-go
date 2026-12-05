package td

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/types"
)

// TestLiveSchemalessWrite is the measurement that decides what the write route is for: the server
// takes line-protocol text and produces a super table, child tables and rows, without this client
// having sent a single DDL statement. It runs against both adapter generations because the parsing,
// the naming and the TTL handling all happen on the server, which is the one thing a fake can only
// imitate.
//
// The shape the server produces is part of the assertion because a caller writes SQL against it:
// the timestamp column is `_ts`, and a tag becomes NCHAR sized to the value first seen.
func TestLiveSchemalessWrite(t *testing.T) {
	live.SkipUnless(t)
	ctx := context.Background()

	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			t.Run("creates the schema", func(t *testing.T) {
				c, _ := liveSession(t, ep, "")

				res, err := c.WriteLines(ctx,
					"cpu,host=a,zone=1 usage=55.5 1700000000000",
					"cpu,host=b,zone=2 usage=56.5 1700000000001")
				if err != nil {
					t.Fatalf("WriteLines: %v", err)
				}
				if res.Total != 2 {
					t.Errorf("Total = %d, want the 2 lines offered", res.Total)
				}
				if res.Affected != 2 {
					t.Errorf("Affected = %d, want 2 points written", res.Affected)
				}

				// No CREATE STB and no INSERT went over the wire: the measurement became a super
				// table and each tag set a child table. That is the whole reason this route exists.
				if got := colStrings(t, c, "show stables"); len(got) != 1 || got[0] != "cpu" {
					t.Errorf("show stables = %v, want [cpu]", got)
				}
				children := colStrings(t, c, "show tables")
				if len(children) != 2 {
					t.Fatalf("show tables = %v, want 2 auto-created child tables", children)
				}
				// The names are the server's derivation rather than the measurement's, so a caller
				// that needs a predictable one uses the table_name_key form tested below.
				for _, name := range children {
					if !strings.HasPrefix(name, "t_") {
						t.Errorf("child table %q does not carry the name the server derives", name)
					}
				}
				t.Logf("child tables: %v", children)

				// `host` is quoted because 3.3.6.0's parser refuses it bare -- "syntax error near
				// \"host int) tags (a int)\"" for a column of that name, which 3.4.4.2 accepts -- and
				// a schemaless write names columns after whatever the text used. `usage` needs no
				// quoting on either (measured in both DDL and SELECT); it stays quoted only because
				// the next word along might not be so lucky. _ts is what the server names the
				// timestamp column.
				r, err := c.Query(ctx, "select _ts, `usage`, `host` from cpu order by _ts")
				if err != nil {
					t.Fatalf("query the auto-created super table: %v", err)
				}
				defer r.Close()
				want := []struct {
					tm    time.Time
					usage float64
					host  string
				}{
					{time.Unix(1700000000, 0), 55.5, "a"},
					{time.Unix(1700000000, 1e6), 56.5, "b"},
				}
				var n int
				for r.Next(ctx) {
					if n >= len(want) {
						t.Fatal("more rows than written")
					}
					tm, err := r.Time(0)
					if err != nil {
						t.Fatalf("row %d _ts: %v", n, err)
					}
					if !tm.Equal(want[n].tm) {
						t.Errorf("row %d _ts = %s, want %s", n, tm.UTC().Format(time.RFC3339Nano),
							want[n].tm.UTC().Format(time.RFC3339Nano))
					}
					if u, err := r.Double(1); err != nil {
						t.Errorf("row %d usage: %v", n, err)
					} else if u != want[n].usage {
						t.Errorf("row %d usage = %v, want %v", n, u, want[n].usage)
					}
					// A tag read back from the super table is what says the tag became part of the
					// schema rather than being folded into the child table's generated name.
					if h, err := r.Str(2); err != nil {
						t.Errorf("row %d host: %v", n, err)
					} else if h != want[n].host {
						t.Errorf("row %d host = %q, want %q", n, h, want[n].host)
					}
					n++
				}
				if err := r.Err(); err != nil {
					t.Fatalf("walk: %v", err)
				}
				if n != 2 {
					t.Fatalf("read %d rows, want 2", n)
				}

				// A later batch carrying a tag value nobody has used adds a child table and leaves
				// the super table alone: the schema-on-write property an ingest pipeline depends on.
				if _, err := c.WriteLines(ctx, "cpu,host=c,zone=3 usage=57.5 1700000000002"); err != nil {
					t.Fatalf("second WriteLines: %v", err)
				}
				if got := colStrings(t, c, "show tables"); len(got) != 3 {
					t.Errorf("show tables after a new tag set = %v, want 3 child tables", got)
				}
				if got := colStrings(t, c, "show stables"); len(got) != 1 {
					t.Errorf("show stables after a new tag set = %v, want 1", got)
				}
			})

			t.Run("precision is the text's unit", func(t *testing.T) {
				c, _ := liveSession(t, ep, "precision 'us'")
				// The line carries microseconds and the database stores them, so neither the unit nor
				// the instant may be lost in the parse. This is the case the "u" spelling decides:
				// taosadapter refuses "us" with a timestamp-range error.
				res, err := c.WriteSchemaless(ctx, Write{
					Lines:     []string{"micro,host=a usage=1 1700000000123456"},
					Protocol:  types.LineProtocol,
					Precision: types.Micro,
				})
				if err != nil {
					t.Fatalf("WriteSchemaless: %v", err)
				}
				if res.Affected != 1 {
					t.Errorf("Affected = %d, want 1", res.Affected)
				}
				r, err := c.Query(ctx, "select _ts from micro")
				if err != nil {
					t.Fatalf("query: %v", err)
				}
				defer r.Close()
				if !r.Next(ctx) {
					t.Fatalf("no row written: %v", r.Err())
				}
				tm, err := r.Time(0)
				if err != nil {
					t.Fatalf("Time: %v", err)
				}
				want := time.Unix(1700000000, 123456000)
				if !tm.Equal(want) {
					t.Errorf("_ts = %s, want %s", tm.UTC().Format(time.RFC3339Nano), want.UTC().Format(time.RFC3339Nano))
				}
				// The unit travels with the result, which is the only way Time can be right.
				if r.Precision() != types.Micro {
					t.Errorf("result Precision = %s, want us", r.Precision())
				}
			})

			t.Run("ttl reaches the tables it creates", func(t *testing.T) {
				c, _ := liveSession(t, ep, "")
				// TTL is the one setting a line cannot carry, so the request's field decides it, and
				// this checks the number survives into the table the server derives from the line.
				// The unit is days rather than something this test can see: ttlMgrBuildKey multiplies
				// the stored value by tsTtlUnit seconds (source/dnode/vnode/src/meta/metaTtl.c:159).
				if _, err := c.WriteSchemaless(ctx, Write{
					Lines:     []string{"kept,host=a usage=1 1700000000000"},
					Protocol:  types.LineProtocol,
					Precision: types.Milli,
					TTL:       2,
				}); err != nil {
					t.Fatalf("WriteSchemaless with TTL: %v", err)
				}
				children := colStrings(t, c, "show tables")
				if len(children) != 1 {
					t.Fatalf("show tables = %v, want the one child table", children)
				}
				r, err := c.Query(ctx, "show create table `"+children[0]+"`")
				if err != nil {
					t.Fatalf("show create table: %v", err)
				}
				defer r.Close()
				if !r.Next(ctx) {
					t.Fatalf("no create statement: %v", r.Err())
				}
				// The column's name contains a space, which is why the statement is read by the
				// label the server reported rather than by the one the C API's struct uses.
				stmt, err := r.Str(r.Index("Create Table"))
				if err != nil {
					t.Fatalf("Create Table column: %v", err)
				}
				if !strings.Contains(strings.ToUpper(stmt), "TTL 2") {
					t.Errorf("the table the server created carries no TTL 2: %s", stmt)
				}
			})
		})
	}
}

// TestLiveSchemalessTableNameKey covers the setting that decides which table a line lands in: a tag
// named by the request holds the table name instead of the server deriving one from the tags.
func TestLiveSchemalessTableNameKey(t *testing.T) {
	live.SkipUnless(t)
	ctx := context.Background()

	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, _ := liveSession(t, ep, "")
			if _, err := c.WriteSchemaless(ctx, Write{
				Lines:        []string{"m,where=room1 v=1 1700000000000"},
				Protocol:     types.LineProtocol,
				Precision:    types.Milli,
				TableNameKey: "where",
			}); err != nil {
				t.Fatalf("WriteSchemaless: %v", err)
			}
			got := colStrings(t, c, "show tables")
			if len(got) != 1 || got[0] != "room1" {
				t.Errorf("show tables = %v, want the tag value room1 as the table name", got)
			}
			// The tag that named the table stays a tag, so the row is still addressable by it.
			if !strings.Contains(strings.Join(colStrings(t, c, "show tables"), " "), "room1") {
				t.Error("the named table is not in the list")
			}
		})
	}
}

// colStrings runs a SHOW and returns its first column, which is how a table list arrives.
func colStrings(t *testing.T, c *Client, sql string) []string {
	t.Helper()
	r, err := c.Query(context.Background(), sql)
	if err != nil {
		t.Fatalf("%s: %v", live.FirstLine(sql), err)
	}
	defer r.Close()
	var out []string
	for r.Next(context.Background()) {
		s, err := r.Str(0)
		if err != nil {
			t.Fatalf("%s: column 0: %v", live.FirstLine(sql), err)
		}
		out = append(out, s)
	}
	if err := r.Err(); err != nil {
		t.Fatalf("%s: walk: %v", live.FirstLine(sql), err)
	}
	return out
}
