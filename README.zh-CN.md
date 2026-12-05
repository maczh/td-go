# td-go

td-go 是纯 Go、免 CGO 的 TDengine 客户端，不加载 `libtaos.so`。

## 支持矩阵

| 版本 | 协议 | 能力 |
|---|---|---|
| 2.6.x | REST `/rest/sql` | 完整 SQL、DDL、DML、时序查询 |
| 2.6.x | WebSocket `/rest/ws` | 文本 SQL action、DDL、DML |
| 3.3.x | WebSocket `/ws` | 完整 SQL、DDL、DML、时序查询 |
| 3.3.x / 3.4.x | native TCP | 结构化写入、DDL、有限单表查询 |

## 快速开始

### 2.6 REST

```go
c := td.RESTClient("http://127.0.0.1:6341", "root", "taosdata")
_, err := c.Exec(ctx, "create database if not exists demo")
_, err = c.Exec(ctx, "create table demo.m (ts timestamp, v double)")
_, err = c.Exec(ctx, "insert into demo.m values (now, 1.2)")
r, err := c.Query(ctx, "select avg(v) from demo.m")
```

### 2.6 WebSocket

```go
c, err := wsx.Dial(ctx, wsx.Config{
	Addr: "127.0.0.1:6341", Path: "/rest/ws",
	User: "root", Password: "taosdata",
})
defer c.Close()
_, err = c.Exec(ctx, "insert into demo.m values (now, 2.3)")
```

### 3.x WebSocket

```go
c, err := td.Open(ctx, td.Config{
	Endpoints: []string{"127.0.0.1:6141"},
	User: "root", Password: "taosdata", DB: "demo",
})
defer c.Close()
rows, err := c.Query(ctx, "select _wstart, avg(v) from demo.m interval(1m)")
```

### 3.x native 写入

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

## 构建验证

```bash
CGO_ENABLED=0 go test ./...
CGO_ENABLED=0 go vet ./...
```

详细 API 示例见 [`docs/api.md`](docs/api.md)，英文文档见 [`README.en.md`](README.en.md)。
