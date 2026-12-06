# td-go API Reference

td-go is a pure-Go, CGO-free TDengine client. The supported protocol path depends
on the server generation:

| TDengine | Recommended path | SQL / DDL / DML | Time-series queries |
|---|---|---|---|
| 3.3.x | `td.Open` with adapter `/ws` | WebSocket SQL; native structured writes and limited SQL | Full WebSocket queries; basic single-table native queries |
| 3.4.x | `td.Open` with adapter `/ws` | WebSocket SQL; native structured writes and limited SQL | Full WebSocket queries; basic single-table native queries |

All paths build with `CGO_ENABLED=0` and do not load `libtaos.so`.

## TDengine 3.x WebSocket

TDengine 3.3.6.0 and 3.4.4.2 use `/ws` and support SQL queries, DDL, DML and
time-series functions.

```go
c, err := td.Open(ctx, td.Config{
	Endpoints: []string{"127.0.0.1:6141"}, // use 6241 for 3.4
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

Native TCP does not send SQL text. It sends client-generated protocol plans. The
current API is intended for CGO-free structured writes and limited single-table
queries:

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

Native SQL has been verified for `CREATE/DROP DATABASE`, `DROP TABLE`, literal
`INSERT ... VALUES`, single-table projections, timestamp ranges, `ORDER BY ts`,
and `LIMIT`. Use WebSocket or REST for aggregates, joins and complex super-table
queries.

## Build and test

```bash
CGO_ENABLED=0 go test ./...
CGO_ENABLED=0 go vet ./...
```

See [native-client-go-port.md](native-client-go-port.md) for protocol boundaries
and [milestone-status.md](milestone-status.md) for milestone status.
