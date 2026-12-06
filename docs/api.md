# td-go API 文档

td-go 是纯 Go、免 CGO 的 TDengine 客户端。不同 TDengine 版本使用不同协议路径：

| TDengine | 推荐连接 | SQL/DDL/DML | 时序查询 |
|---|---|---|---|
| 3.3.x | `td.Open` + taosadapter `/ws` | WebSocket 全 SQL；native 结构化写入/有限 SQL | WebSocket 全支持；native 支持单表基础查询 |
| 3.4.x | `td.Open` + taosadapter `/ws` | WebSocket 全 SQL；native 结构化写入/有限 SQL | WebSocket 全支持；native 支持单表基础查询 |

所有路径均可使用 `CGO_ENABLED=0` 构建，不加载 `libtaos.so`。

## TDengine 3.x WebSocket

3.3.6.0 和 3.4.4.2 使用 `/ws`，支持完整 SQL 查询、DDL、DML 和时序函数。

```go
c, err := td.Open(ctx, td.Config{
	Endpoints: []string{"127.0.0.1:6141"}, // 3.3; 3.4 使用 6241
	User: "root", Password: "taosdata", DB: "demo",
})
if err != nil { log.Fatal(err) }
defer c.Close()

_, _ = c.Exec(ctx, "create stable meters (ts timestamp, v double) tags (site int)")
_, _ = c.Exec(ctx, "create table m1 using meters tags (1)")
_, _ = c.Exec(ctx, "insert into m1 values (now, 12.5)")

rows, err := c.Query(ctx, "select _wstart, avg(v) from meters interval(1m)")
if err != nil { log.Fatal(err) }
defer rows.Close()
for rows.Next(ctx) {
	values, err := rows.Values()
	if err != nil { log.Fatal(err) }
	fmt.Println(values)
}
if err := rows.Err(); err != nil { log.Fatal(err) }
```

## TDengine 3.x native TCP

native TCP 不发送 SQL 文本，而是发送客户端生成的协议计划。当前 API 适合免 CGO
结构化写入和有限单表查询：

```go
c, err := td.Open(ctx, td.Config{
	Native: []string{"127.0.0.1:6130"},
	NativeVersion: "3.3.6.0",
	User: "root", Password: "taosdata", DB: "demo",
})
if err != nil { log.Fatal(err) }
defer c.Close()

n, err := c.WriteRows(ctx, "demo", td.Batch{
	Table: "m1",
	Rows: []td.Row{{time.Now(), 12.5}},
})
fmt.Println("written:", n, err)
```

native SQL 已验证 `CREATE/DROP DATABASE`、`DROP TABLE`、literal `INSERT ... VALUES`，
以及单表列投影、timestamp 范围、`ORDER BY ts`、`LIMIT`。聚合、多表和超级表复杂查询
应使用 WebSocket 或 REST。

## 构建与验证

```bash
CGO_ENABLED=0 go test ./...
CGO_ENABLED=0 go vet ./...
```

完整协议边界见 [native-client-go-port.md](native-client-go-port.md)，里程碑状态见
[milestone-status.md](milestone-status.md)。
