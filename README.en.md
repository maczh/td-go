# td-go

td-go is a pure-Go, CGO-free TDengine client. It does not load `libtaos.so`.

## Compatibility matrix

| Version | Protocol | Capabilities |
|---|---|---|
| 3.3.x | WebSocket `/ws` | Full SQL, DDL, DML and time-series queries |
| 3.3.x / 3.4.x | REST `/rest/sql` | Full SQL, DDL, DML and time-series queries |
| 3.3.x / 3.4.x | Native TCP | Structured writes, DDL and limited single-table queries |

## Quick start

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
