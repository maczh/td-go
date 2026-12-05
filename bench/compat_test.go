//go:build cgo && cgo_compat

// SPDX-License-Identifier: AGPL-3.0-or-later
// Compatibility checks against the official CGO driver. This file is gated twice: the nested module keeps
// cgo out of the root `make no-cgo` gate, and the `cgo_compat` tag keeps it out of an ordinary `go test
// ./...` in this module, which would otherwise fail to link on a machine without libtaos.

package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/internal/metajson"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/td"
	"github.com/maczh/td-go/v2/tmq"
	aftmq "github.com/taosdata/driver-go/v3/af/tmq"
	"github.com/taosdata/driver-go/v3/common"
	ctmq "github.com/taosdata/driver-go/v3/common/tmq"
	_ "github.com/taosdata/driver-go/v3/taosSql"
	"github.com/taosdata/driver-go/v3/wrapper"
)

// One body compares the native, WS and official C driver against actual storage.
// This nested module keeps libtaos out of the root dependency graph.
func TestThreeBackendCompatibility(t *testing.T) {
	if os.Getenv("TD_COMPAT") == "" {
		t.Skip("set TD_COMPAT=1 with libtaos available")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	native := os.Getenv("TD_COMPAT_NATIVE")
	if native == "" {
		native = "127.0.0.1:6030"
	}
	ws := os.Getenv("TD_COMPAT_WS")
	if ws == "" {
		ws = "127.0.0.1:6041"
	}
	c, e := td.Open(ctx, td.Config{Endpoints: []string{ws}, Native: []string{native}, User: "root", Password: "taosdata", NativeCompressThreshold: 1})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	host, port, e := splitAddr(native)
	if e != nil {
		t.Fatal(e)
	}
	ref, e := sql.Open("taosSql", fmt.Sprintf("root:taosdata@tcp(%s:%d)/", host, port))
	if e != nil {
		t.Fatal(e)
	}
	defer ref.Close()
	db := fmt.Sprintf("tdgo_compat_%d", time.Now().UnixNano()%1000000000)
	if _, e = c.Exec(ctx, "create database "+db+" vgroups 1"); e != nil {
		t.Fatal(e)
	}
	defer c.Exec(context.Background(), "drop database "+db)
	ts := time.Now().UnixMilli()
	for _, backend := range []string{"native", "ws", "cgo"} {
		t.Run(backend, func(t *testing.T) {
			table := db + "." + backend
			if _, e = c.Exec(ctx, "create table "+table+" (ts timestamp,v int,s varchar(20),n nchar(10),b bool)"); e != nil {
				t.Fatal(e)
			}
			text := fmt.Sprintf("insert into %s values(%d,42,'abc','你好',true)(%d,NULL,NULL,NULL,NULL)", table, ts, ts+1)
			switch backend {
			case "native":
				_, e = c.WriteRows(ctx, db, td.Batch{Table: backend, Rows: []td.Row{{ts, 42, "abc", "你好", true}, {ts + 1, nil, nil, nil, nil}}})
			case "ws":
				_, e = c.Exec(ctx, text)
			case "cgo":
				_, e = ref.ExecContext(ctx, text)
			}
			if e != nil {
				t.Fatal("write", e)
			}
			rows, e := c.Query(ctx, "select v,s,n,b from "+table+" order by ts")
			if e != nil {
				t.Fatal(e)
			}
			defer rows.Close()
			if !rows.Next(ctx) {
				t.Fatal(rows.Err())
			}
			v, _ := rows.Int(0)
			s, _ := rows.Str(1)
			n, _ := rows.Str(2)
			b, _ := rows.Bool(3)
			if v != 42 || s != "abc" || n != "你好" || !b {
				t.Fatal(v, s, n, b)
			}
			if !rows.Next(ctx) || !rows.IsNull(0) || !rows.IsNull(1) || !rows.IsNull(2) || !rows.IsNull(3) {
				t.Fatal("NULL round trip")
			}
			var count int
			if e = ref.QueryRowContext(ctx, "select count(*) from "+table).Scan(&count); e != nil || count != 2 {
				t.Fatal("CGO read", count, e)
			}
		})
	}
}

// cell renders one column value the way both consumers can be compared with it. The two drivers disagree
// about width -- td-go hands back an int64 timestamp and an int32, the CGO driver a time.Time and whatever
// its type map chooses -- and that difference is not what this test is about.
func cell(v any) string {
	switch x := v.(type) {
	case time.Time:
		return strconv.FormatInt(x.UnixMilli(), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	case int32:
		return strconv.FormatInt(int64(x), 10)
	default:
		return fmt.Sprint(x)
	}
}

func TestTMQMatchesCGO(t *testing.T) {
	if os.Getenv("TD_COMPAT") == "" {
		t.Skip("set TD_COMPAT=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// The two env names TestThreeBackendCompatibility uses: this half compares consumers rather than
	// writers, but it needs the same pair of addresses, and a run inside a server container overrides them
	// the same way.
	native := os.Getenv("TD_COMPAT_NATIVE")
	if native == "" {
		native = "127.0.0.1:6030"
	}
	ws := os.Getenv("TD_COMPAT_WS")
	if ws == "" {
		ws = "127.0.0.1:6041"
	}
	host, port, e := splitAddr(native)
	if e != nil {
		t.Fatal(e)
	}
	c, e := td.Open(ctx, td.Config{Endpoints: []string{ws}, User: "root", Password: "taosdata"})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	db := fmt.Sprintf("tdgo_tmqcmp_%d", time.Now().UnixNano()%1000000000)
	topic := db + "_topic"
	exec := func(s string) {
		t.Helper()
		if _, e := c.Exec(ctx, s); e != nil {
			t.Fatal(s, e)
		}
	}
	exec("create database " + db + " vgroups 1 wal_retention_period 3600")
	defer c.Exec(context.Background(), "drop database "+db)
	exec("create table " + db + ".t (ts timestamp,v int)")
	exec("create topic " + topic + " as select * from " + db + ".t")
	defer c.Exec(context.Background(), "drop topic "+topic)
	// Fixed timestamps and three rows rather than one: a single cell says the offsets landed in the same
	// neighborhood, while the whole ordered set says the record batches were decoded the same way.
	base := time.Now().UnixMilli()
	const rows = 3
	exec(fmt.Sprintf("insert into %s.t values (%d,1)(%d,2)(%d,3)", db, base, base+1, base+2))
	pure, e := tmq.Open(ctx, tmq.Config{Endpoints: []string{native}, ServerVersion: c.ServerVersion(), User: "root", Password: "taosdata", GroupID: db + "_go", ResetOffset: proto.ResetEarliest})
	if e != nil {
		t.Fatal(e)
	}
	defer pure.Close()
	if e = pure.Subscribe(ctx, topic); e != nil {
		t.Fatal(e)
	}
	got := make([]string, 0, rows)
	for len(got) < rows && ctx.Err() == nil {
		m, e := pure.Poll(ctx)
		if e != nil {
			t.Fatal(e)
		}
		for _, b := range m.Blocks {
			for i := 0; i < b.Rows(); i++ {
				r, e := b.Row(i)
				if e != nil {
					t.Fatal(e)
				}
				got = append(got, cell(r[0])+"/"+cell(r[1]))
			}
		}
		if e = pure.Commit(ctx, m); e != nil {
			t.Fatal(e)
		}
	}
	if len(got) != rows {
		t.Fatalf("pure Go consumer delivered %v", got)
	}
	ref, e := aftmq.NewConsumer(&ctmq.ConfigMap{"group.id": db + "_c", "auto.offset.reset": "earliest", "td.connect.ip": host, "td.connect.user": "root", "td.connect.pass": "taosdata", "td.connect.port": strconv.Itoa(port), "enable.auto.commit": "false"})
	if e != nil {
		t.Fatal(e)
	}
	defer ref.Close()
	if e = ref.Subscribe(topic, nil); e != nil {
		t.Fatal(e)
	}
	want := make([]string, 0, rows)
	for len(want) < rows && ctx.Err() == nil {
		event := ref.Poll(500)
		if event == nil {
			continue
		}
		if data, ok := event.(*ctmq.DataMessage); ok {
			for _, d := range data.Value().([]*ctmq.Data) {
				for _, r := range d.Data {
					want = append(want, cell(r[0])+"/"+cell(r[1]))
				}
			}
			continue
		}
		if e, ok := event.(error); ok {
			t.Fatal(e)
		}
	}
	if len(want) != rows {
		t.Fatalf("CGO consumer delivered %v", want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("row %d: Go=%v CGO=%v (Go %v, CGO %v)", i, got[i], want[i], got, want)
		}
	}
}

// metaDDL is the script both consumers replay. Each statement stands for one renderer branch: the stable
// and child creates, the auto-created child of the insert, the two stable alters, the tag update, the
// delete (which the C hands back as an SQL statement) and both drops.
func metaDDL(db string) []string {
	return []string{
		"create stable " + db + ".meters (ts timestamp, current float, voltage int, phase int) tags (groupid int, location binary(64))",
		"create table " + db + ".d0 using " + db + ".meters tags (0, 'shanghai')",
		"insert into " + db + ".d1 using " + db + ".meters tags (1, 'beijing') values (1700000000000, 3.5, 220, 1)",
		"alter stable " + db + ".meters add column ground int",
		"alter stable " + db + ".meters add tag region binary(32)",
		"alter table " + db + ".d0 set tag groupid = 9",
		"delete from " + db + ".d1 where ts < 1700000000001",
		"drop table " + db + ".d0",
		"drop stable " + db + ".meters",
	}
}

// TestTMQJsonMetaMatchesCGO compares the metadata JSON this driver renders against tmq_get_json_meta for
// the same WAL records, on every server generation the compose fixture starts.
//
// The two consumers read the topic under different group ids so that each sees every record from the
// beginning. The C side goes through wrapper rather than driver-go's af facade because that facade frees
// the message before a caller can reach it and hands back a struct parsed from the JSON, which would hide
// the spelling this comparison is about.
func TestTMQJsonMetaMatchesCGO(t *testing.T) {
	if os.Getenv("TD_COMPAT") == "" {
		t.Skip("set TD_COMPAT=1 with libtaos available")
	}
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			compareMetaJSON(t, ep)
		})
	}
}

func compareMetaJSON(t *testing.T, ep live.Endpoint) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	native := live.NativeAddr(t, ep)
	ws := live.Addr(t, ep)
	host, port, e := splitAddr(native)
	if e != nil {
		t.Fatal(e)
	}
	c, e := td.Open(ctx, td.Config{Endpoints: []string{ws}, Native: []string{native}, User: live.User(), Password: live.Pass()})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if v := c.ServerVersion(); !strings.HasPrefix(v, ep.VerWant) {
		t.Skipf("%s: %s is not generation %s", ep.Name, v, ep.VerWant)
	}

	db := fmt.Sprintf("tdgo_metajson_%d", time.Now().UnixNano()%1000000000)
	topic := db + "_topic"
	// Every statement goes through this driver's own write path, including the DDL: the point of the
	// comparison is that a record this driver produced replays as the same JSON the C client prints for it.
	exec := func(s string) {
		t.Helper()
		if _, e := c.Exec(ctx, s); e != nil {
			t.Fatalf("%s: %v", s, e)
		}
	}
	exec("create database " + db + " vgroups 1 wal_retention_period 3600")
	defer c.Exec(context.Background(), "drop database "+db)
	// A meta-only database topic is what carries DDL records on its own; a topic over a query delivers them
	// interleaved with rows, which this comparison does not need. If the generation refuses the form, the
	// plain database topic still works because both sides ignore data messages.
	if e := execErr(ctx, c, "create topic "+topic+" only meta as database "+db); e != nil {
		t.Logf("%s: only-meta topic refused (%v), using a database topic", ep.Name, e)
		exec("create topic " + topic + " as database " + db)
	}
	defer c.Exec(context.Background(), "drop topic "+topic)
	ddl := metaDDL(db)
	for _, s := range ddl {
		exec(s)
	}

	// The records the two consumers must agree on. Both loops stop on a deadline rather than a count: the
	// server splits a DDL into one record per affected vnode, so the exact number is the server's business.
	got, e := goMetaJSON(ctx, native, c.ServerVersion(), topic, db+"_go")
	if e != nil {
		t.Fatal(e)
	}
	want, e := cgoMetaJSON(ctx, host, port, topic, db+"_c")
	if e != nil {
		t.Fatal(e)
	}
	if len(got) == 0 {
		t.Fatal("the Go consumer rendered no metadata")
	}
	if len(got) != len(want) {
		t.Fatalf("record count: Go %d, CGO %d\nGo  %v\nCGO %v", len(got), len(want), got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("record %d:\n go  %s\n cgo %s", i, got[i], want[i])
		}
	}
	t.Logf("%s: %d metadata records match", ep.Name, len(got))
}

// execErr runs one statement and reports its error instead of failing the test.
func execErr(ctx context.Context, c *td.Client, s string) error {
	_, e := c.Exec(ctx, s)
	return e
}

// goMetaJSON consumes the topic with this driver and returns the JSON of every message that had metadata.
// Poll only answers twice -- with a message, or with the error of a context that ended -- so the quiet window
// is a per-call deadline rather than a clock checked between non-blocking calls. Both sides stop the same way:
// five seconds after the last record, inside a thirty-second budget.
func goMetaJSON(ctx context.Context, native string, ver string, topic, group string) ([]string, error) {
	p, e := tmq.Open(ctx, tmq.Config{
		Endpoints:     []string{native},
		ServerVersion: ver,
		User:          live.User(),
		Password:      live.Pass(),
		GroupID:       group,
		ResetOffset:   proto.ResetEarliest,
	})
	if e != nil {
		return nil, e
	}
	defer p.Close()
	if e := p.Subscribe(ctx, topic); e != nil {
		return nil, e
	}
	var out []string
	budget := time.Now().Add(30 * time.Second)
	for {
		left := 5 * time.Second
		if len(out) == 0 {
			left = time.Until(budget)
		}
		if left <= 0 {
			return out, nil
		}
		call, cancel := context.WithTimeout(ctx, left)
		m, e := p.Poll(call)
		cancel()
		if e != nil {
			// A window that elapsed is the end of the stream; a parent that ended is a failure to report.
			if errors.Is(e, context.DeadlineExceeded) && ctx.Err() == nil {
				return out, nil
			}
			return nil, e
		}
		s, e := m.JSONMeta()
		switch {
		case e == nil:
			// A batched answer is one string here and one string on the C side too: tmq_get_json_meta
			// renders the whole batch through processBatchMetaToJson (clientRawBlockJson.c:1166) rather than
			// handing back one record, so the comparison stays element-wise without unwrapping anything.
			out = append(out, s)
		case errors.Is(e, metajson.ErrNothingToRender):
			// A data record on a database topic: the C side has no metadata for it either.
		default:
			// A record this driver cannot render is a failure of the comparison, not a skipped element: the C
			// has a branch for every type the server writes into a topic of this shape. The types and lengths
			// travel with the error, since they are what a mismatch has to be read against.
			kinds := make([]string, 0, len(m.Metas))
			for _, meta := range m.Metas {
				kinds = append(kinds, fmt.Sprintf("%#x(%d bytes)", uint16(meta.MsgType), len(meta.Content)))
			}
			return nil, fmt.Errorf("render metadata of %v: %w", kinds, e)
		}
		if e := p.Commit(ctx, m); e != nil {
			return nil, e
		}
	}
}

func cgoMetaJSON(ctx context.Context, host string, port int, topic, group string) ([]string, error) {
	conf := wrapper.TMQConfNew()
	defer wrapper.TMQConfDestroy(conf)
	for _, kv := range [][2]string{
		{"group.id", group},
		{"auto.offset.reset", "earliest"},
		{"enable.auto.commit", "true"},
		{"msg.with.table.name", "true"},
		{"td.connect.ip", host},
		{"td.connect.port", strconv.Itoa(port)},
		{"td.connect.user", live.User()},
		{"td.connect.pass", live.Pass()},
	} {
		if code := wrapper.TMQConfSet(conf, kv[0], kv[1]); code != 0 {
			return nil, fmt.Errorf("tmq_conf_set %s: %d", kv[0], code)
		}
	}
	ref, e := wrapper.TMQConsumerNew(conf)
	if e != nil {
		return nil, e
	}
	defer wrapper.TMQConsumerClose(ref)
	list := wrapper.TMQListNew()
	if code := wrapper.TMQListAppend(list, topic); code != 0 {
		wrapper.TMQListDestroy(list)
		return nil, fmt.Errorf("tmq_list_append: %d", code)
	}
	if code := wrapper.TMQSubscribe(ref, list); code != 0 {
		wrapper.TMQListDestroy(list)
		return nil, fmt.Errorf("tmq_subscribe: %d", code)
	}
	wrapper.TMQListDestroy(list)
	defer wrapper.TMQUnsubscribe(ref)

	var out []string
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			break
		}
		msg := wrapper.TMQConsumerPoll(ref, 500)
		if msg == nil {
			continue
		}
		if s, ok := metaOf(msg); ok {
			out = append(out, s)
			deadline = time.Now().Add(5 * time.Second)
		}
		wrapper.TaosFreeResult(msg)
	}
	return out, nil
}

// metaOf renders one C message's metadata, reporting whether it had any. The pointer the poll handed back
// is freed by the caller, so the string is copied here.
func metaOf(msg unsafe.Pointer) (string, bool) {
	switch wrapper.TMQGetResType(msg) {
	case common.TMQ_RES_TABLE_META, common.TMQ_RES_METADATA:
	default:
		return "", false
	}
	p := wrapper.TMQGetJsonMeta(msg)
	if p == nil {
		return "", false
	}
	s := string(wrapper.ParseJsonMeta(p))
	wrapper.TMQFreeJsonMeta(p)
	return s, true
}
