# td-go/v2

This branch targets TDengine 2.6.x only. Its public API remains compatible with the
former v3 line while transport implementations are selected for 2.6 REST/WebSocket
and legacy RPC.

td-go is a pure-Go, CGO-free TDengine client. It does not load `libtaos.so`.

## Compatibility matrix

| Version | Protocol | Capabilities |
|---|---|---|
| 2.6.x | REST `/rest/sql` | Full SQL, DDL, DML and time-series queries |
| 2.6.x | WebSocket `/rest/ws` | Text SQL actions, DDL and DML |

## Quick start

### TDengine 2.6 REST

```go
c := td.RESTClient("http://127.0.0.1:6341", "root", "taosdata")
_, err := c.Exec(ctx, "create database if not exists demo")
_, err = c.Exec(ctx, "create table demo.m (ts timestamp, v double)")
_, err = c.Exec(ctx, "insert into demo.m values (now, 1.2)")
r, err := c.Query(ctx, "select avg(v) from demo.m")
```

### TDengine 2.6 WebSocket

```go
c, err := wsx.Dial(ctx, wsx.Config{
	Addr: "127.0.0.1:6341", Path: "/rest/ws",
	User: "root", Password: "taosdata",
})
defer c.Close()
_, err = c.Exec(ctx, "insert into demo.m values (now, 2.3)")
```

### TDengine 3.x WebSocket

```go
c, err := td.Open(ctx, td.Config{
	Endpoints: []string{"127.0.0.1:6141"},
	User: "root", Password: "taosdata", DB: "demo",
})
defer c.Close()
rows, err := c.Query(ctx, "select _wstart, avg(v) from demo.m interval(1m)")
```

### TDengine 3.x native writes

```go
c, err := td.Open(ctx, td.Config{
	Native: []string{"127.0.0.1:6130"}, NativeVersion: "3.3.6.0",
	User: "root", Password: "taosdata", DB: "demo",
})
defer c.Close()
n, err := c.WriteRows(ctx, "demo", td.Batch{
	Table: "m", Rows: []td.Row{{time.Now(), 3.4}},
})
```

## Build and verification

```bash
CGO_ENABLED=0 go test ./...
CGO_ENABLED=0 go vet ./...
```

For complete API examples, see [`docs/api.en.md`](docs/api.en.md). 中文 README：
[`README.zh-CN.md`](README.zh-CN.md)。
