# td-go

README：中文 [`README.zh-CN.md`](README.zh-CN.md) · English [`README.en.md`](README.en.md)。

API 文档：中文 [`docs/api.md`](docs/api.md) · English [`docs/api.en.md`](docs/api.en.md)。
当前 v2 分支面向 TDengine 2.6.x，提供 REST/WebSocket/legacy 协议的连接、DDL、DML
和时序查询示例；对外 API 保持与原 v3 线路一致。

A pure-Go TDengine 2.6.x client. No CGO, no `libtaos.so`: legacy RPC, taosadapter
WebSocket and REST `/rest/sql` are spoken directly by Go.

This module is a translation of TDengine's client-side protocol code
(`source/libs/transport`, `source/util/src/tencode.c`, parts of
`source/common/src/msg/tmsg.c`) into Go, so it is **AGPL-3.0-or-later** (see
[LICENSE](LICENSE) and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md)).

## Status

Milestones are tracked in [the execution plan](docs/execution-plan.md) and
[the acceptance record](docs/milestone-status.md); the honest summary is:

| Package | State | What it gives you |
|---|---|---|
| `wire` | done, fuzzed | tencode codec: length-prefixed scopes, LEB128, zigzag, `Binary`/`CStr`/`CStrWithLen`, sticky errors |
| `transport` | done, fuzzed | 62-byte `STransMsgHead` framing, CRC32C/magic seals, transport-layer LZ4, `EpSet`, pipelined `Conn`, endpoint lists and a dial policy |
| `msgtype`, `errs` | done, generated | 852 message types and 1213 error codes, both regenerated from the C source by `make gen` |
| `proto` | done, verified against 3.3.6.0 and 3.4.4.2 | version parsing and the four gates, MD5/TOTP/token auth, CONNECT handshake, and the write payloads: `VND_SUBMIT` frames (columnar, version 1, with the `SUBMIT_REQ_AUTO_CREATE_TABLE` slot) and their response decoder, `STableMetaRsp` for both table-metadata messages, `STag` values, and the `SVCreateTbReq`/`SVCreateTbBatchReq` encoders |
| `internal/faked` | done | an in-process taosd: real framing and seals, the mnode's CONNECT answers, a heartbeat answer a driver acts on, and a handler per message type |
| `types` | done | the TSDB data-type table: widths, variable-length and numeric predicates, timestamp precision |
| `wsx` | done, verified against 3.3.6.0 and 3.4.4.2 | taosadapter's WebSocket transport: handshake, `binary_query`, `fetch_raw_block`, `free_result`, schemaless `insert`, one multiplexed connection |
| `rest` | done, tested with TDengine 2.x response shapes | pure-Go HTTP `/rest/sql` query/exec, Basic Auth, bounded request/response sizes |
| `rawblock` | done, from wire captures of both generations | the columnar `SSDataBlock` decoder: bitmap-nulled fixed columns, offset-list variable columns, DECIMAL/GEOMETRY/BLOB, without `unsafe` |
| `internal/par` | done, grammar cross-checked live | the narrow insert grammar: the C scanner's token table (generated into `tokens_gen.go`), a tokenizer, and an `INSERT ... VALUES` template parser that keeps every literal as spelled |
| `td` | read and native write done, verified live | the client API: `Open`, `Pool`, `Query`, `Exec`, `Use`, `WriteRows` (native `VND_SUBMIT`, with auto-create), `PrepareInsert`/`Stmt2`, `WriteRawBlock`, structured DDL, `WriteSchemaless`, and typed getters that read the block rather than text. The native writes measure at 103-126% of the CGO driver on one machine, and `bench/` is how that is measured. `Config.NativeHeartbeat` makes a native session report itself to the mnode, which is what lets `KILL CONNECTION` and an endpoint move reach a client that is sitting idle. |
| `driver` | done, verified live | `database/sql`: `sql.Open("tdengine", dsn)`, argument interpolation, the four `Rows` metadata interfaces, pool health checks |
| `tmq` | native consumer, verified on both generations and against `af/tmq` | subscribe, poll, explicit commit, seek, heartbeat and epoch-based reassignment, data and metadata answers |

`proto.Dial` completes a real native handshake today, and `wsx.Dial` completes a real
adapter session and reads rows back as columnar blocks — the parts of the protocol that
cannot be faked convincingly. `td` is usable against a taosadapter now, for everything the
SQL route carries, and `driver` puts it behind `database/sql`. Give the same `td` session
`Config.Native` and `WriteRows` submits on the native protocol instead, verified live against
both target generations.

## Why SQL needs taosadapter

TDengine's native protocol does not send SQL text to the server for queries. The
client parses the statement, builds a physical plan, and serializes plan nodes
into the request; `taosd` only deserializes them. Reproducing that in Go means
porting roughly 240k lines of parser, planner, and catalog code, so td-go does not
do it.

What the native protocol carries, td-go speaks natively: connect and
authenticate, heartbeat, endpoint redirection, and `VND_SUBMIT` — the columnar
rows `td.WriteRows` sends, and the same rows bound through `td.PrepareInsert`. TMQ
consumption uses the native `tmq` package.
Everything the
client has to think about first is routed to taosadapter (`/ws` on 6041): a SQL
string — `SELECT`, `SHOW`, DDL text, `INSERT ... VALUES` — and schemaless text,
for the reason measured below. Routing is decided by operation kind, never by
guessing at SQL text, and if no adapter is configured a query returns
`ErrSQLRequiresAdapter`, which is matchable with `errors.Is`.

`proto.SubmitReq` already builds that payload: a columnar `SSubmitReq2Msg`, 16
big-endian header bytes plus the little-endian body, field for field out of
`tEncodeSubmitReq`, `tEncodeSSubmitTbData` and `tEncodeColDataVersion0/1`, with
`proto.DecodeSubmitRsp` for the answer. Around it sits the rest of what the write
route needs: `proto.DecodeTableMeta` reads an `STableMetaRsp` from either
generation and yields the uid, schema version, vgroup id and column layout a frame
is built from; `proto.EncodeTags` writes the `STag` a child table carries;
`proto.CreateTbReq`/`CreateTbBatchReq` encode `SVCreateTbReq`, and when a submit
sets `SUBMIT_REQ_AUTO_CREATE_TABLE` the create request rides inside the table slot
rather than as a separate message. `td.WriteRows` sends all of it: the batch is
routed by hashing the table's full name into the database's vgroup ranges
(`proto.Route`), so the frame reaches the dnode that owns the table, and the
answer is decoded per generation — a 3.4 vnode names the request each create
answer belongs to, a 3.3.6.0 one does not, and reading one as the other swallows
bytes instead of failing. What the route does not carry yet is a BLOB column,
refused rather than approximated (`ErrBlobColumn`). Its tests
are byte-level — the golden frames were derived by transcribing those C encoders a
second time in Python, and a decoder written from `tDecodeColData` checks every
shape round-trips — and the live suite writes to both generations and reads every
value back with SQL, which is the only check that a frame the server accepts is a
frame the server understood.

### Why schemaless writes ride the WebSocket too

TDengine has no schemaless message type: `grep -rn "TDMT_SML" include/` returns
nothing. What the C client has is a parser. `taos_schemaless_insert_inner`
(`source/client/src/clientSml.c:1856`) turns line, telnet and JSON text into
tagged key-values, and the resulting rows are submitted under the same message an
`INSERT` uses — `pQuery->msgType = TDMT_VND_SUBMIT`
(`source/libs/parser/src/parInsertSml.c:411`) — while the tables a new measurement
needs are created by `pCmdMsg.msgType = TDMT_MND_CREATE_STB`
(`clientSml.c:959`, reached from `smlModifyDBSchemas` at `:1189` and
`smlCreateTable` at `:1143`). So the dialect is client-side work rather than a
protocol, and supporting it natively means porting the 4,030 lines of
`clientSml*.c` and `parInsertSml.c` that do it.

td-go therefore hands the text to the adapter's `insert` action, where the same
parser runs on the server side of the socket:

```go
res, err := c.WriteSchemaless(ctx, td.Write{
    Protocol:  types.LineProtocol,
    Precision: types.Milli,
    Lines: []string{
        "cpu,host=a,zone=1 usage=55.5 1700000000000",
        "cpu,host=b,zone=2 usage=56.5 1700000000001",
    },
})
// res.Affected == 2 points written, res.Total == 2 lines offered — the server
// counts the newlines itself, so Total is what was sent, not what was kept.
```

`c.WriteLines(ctx, lines...)` is the same call with the millisecond line protocol
assumed, and `TableNameKey` makes the table name come from a tag rather than from
the `t_<32 hex>` the server derives for each tag set. A batch is one
frame, the write lands in the session's current database, and the schema the
server creates is measured in `td/schemaless_live_test.go`: the timestamp column
is `_ts`, a tag becomes `NCHAR` sized to the first value seen, and the request's
`TTL` reaches the tables it creates — in days, since a line carries no unit and
`ttlMgrBuildKey` multiplies the value by `tsTtlUnit` seconds
(`source/dnode/vnode/src/meta/metaTtl.c:159`).

Two spellings there are traps, both measured against the two adapter generations:

- Microseconds are `u`. The adapter accepts `ms`, `u`, `ns` — and answers `us`,
  `µs`, `micro`, `mcs` or an empty string with 1547
  `TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE`, which blames the timestamp for the unit
  that named it. Note the asymmetry: SQL spells the same unit `precision 'us'` in
  `CREATE DATABASE`, and the `insert` action's `precision` field does not accept
  that spelling. `wsx.smlPrecision` does the mapping, so a `types.Precision`
  never reaches the wire as `String()`'s `us`.
- A schemaless-created column may be a reserved word. `host` is one on 3.3.6.0 —
  a `create stable ... (host int)` there is `syntax error near "host int)"`, while
  3.4.4.2 accepts it — and `value` behaves the same way. `keep`, `ttl` and `range`
  are refused on both. The server's own schemaless parser accepts all of these as
  line-protocol field names, so the collision only appears when you read the data
  back: quote the identifiers. (`usage` is *not* reserved on either version, in DDL
  or in `SELECT` — it is `host` that bites.)

## Two things you must know about your server

1. **The server version string has to match.** `taosd` checks the `sVer` in the
   CONNECT request two ways (`taosCheckVersionCompatibleFromStr` in
   `source/util/src/tversion.c`): the packed version numbers must be equal after
   integer division by 100, and the text from the last dot onward must compare
   equal as strings. That second check is unconditional, which produces an
   asymmetry measured against both generations:

   | server | `td_version` | accepted | refused |
   |---|---|---|---|
   | 3.3.6.0 | `3.3.6.0` | `3.3.6.0` | `3.3.6.1` — the fourth segment is the "edition" there, so even a build bump fails |
   | 3.4.4.2 | `3.4.4.2.community` | `3.4.4.3.community` — same /100 bucket, same edition | `3.4.4.3`, `3.3.6.0` |

   So td-go needs the server version up front: set `ConnectReq.ServerVersion`.
   The WebSocket route learns it from the adapter's own answer, and a `Client` with `Config.Native`
   hands that same string to the native `CONNECT` — the mnode refuses a version that is not its own,
   so a session that reached both is the evidence the claim was right. `Config.NativeVersion`
   overrides it for the cluster where an adapter fronts a differently versioned dnode, which is the
   one mistake only a live run can see.
2. **Frame generation differs.** Up to 3.3.6.0 uses `TRANS_VER = 2` with the
   constant magic `0x5f375a86` and no checksum. 3.4.4.2 uses `TRANS_VER = 3` and
   fills `magicNum` with a CRC32C over the whole frame (`rpcCrcEnable` defaults to
   on). `proto` picks the seal from the version string:

   ```go
   v, err := proto.ParseVersion("3.4.4.2.community")
   seal := v.Seal()   // transport.SealCRC; SealMagicV2 for 3.3.x
   ```

   A frame on the wrong generation is not answered with an error code: the peer
   marks it invalid in `transReadComplete` and closes the socket, so a first-frame
   `EOF` is the signal to retry the other seal.

## Usage today

The handshake is a real, working call:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, rsp, err := proto.Dial(ctx, "127.0.0.1:6030", proto.ConnectReq{
		User:          "root",
		Password:      "taosdata",
		ServerVersion: "3.4.4.2.community",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	fmt.Printf("session %d cluster %d dnodes %d super=%v\n",
		rsp.ConnID, rsp.ClusterID, rsp.DnodeNum, rsp.SuperUser)
	fmt.Println("mnode endpoints:", rsp.EpSet)
}
```

`Conn` pipelines: responses are matched by `seqNum` and by the protocol's
`rspMsgType == reqMsgType + 1` rule, so many goroutines may share one connection.
Canceling a request's context drops that call alone and leaves the connection
usable.

Reading through the client API needs taosadapter, because it is the route that carries SQL:

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/maczh/td-go/v2/td"
)

func main() {
	ctx := context.Background()
	c, err := td.Open(ctx, td.Config{Endpoints: []string{"127.0.0.1:6041"},
		User: "root", Password: "taosdata", DB: "weather"})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	r, err := c.Query(ctx, "select ts, temp from rooms where city = 'shanghai'")
	if err != nil {
		log.Fatal(err)
	}
	defer r.Close()

	ts, temp := r.Index("ts"), r.Index("temp")
	for r.Next(ctx) {
		tm, err := r.Time(ts) // the unit comes from the result, not from the block
		if err != nil {
			log.Fatal(err)
		}
		if r.IsNull(temp) {
			fmt.Println(tm, "no reading")
			continue
		}
		v, err := r.Double(temp)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(tm, v)
	}
	if err := r.Err(); err != nil {
		log.Fatal(err)
	}
}
```

A NULL is `ErrNull` rather than a zero value, a getter the column cannot answer is `ErrType`,
and a BIGINT UNSIGNED above `MaxInt64` read into an int64 is `ErrRange` — so a missing reading
cannot be reported as a temperature of 0.

Writes go natively, which means no SQL text is built and no parser is asked to read one back:

```go
c, err := td.Open(ctx, td.Config{
	Endpoints: []string{"127.0.0.1:6041"}, // taosadapter, which carries SQL
	Native:    []string{"127.0.0.1:6030"}, // taosd, which carries the rows
	User:      "root", Password: "taosdata", DB: "weather",
})
if err != nil {
	log.Fatal(err)
}
defer c.Close()

n, err := c.WriteRows(ctx, "",
	// No Stable: the table has to exist. A Go nil is a stored NULL, td.None says nothing about
	// the column, so its default applies instead.
	td.Batch{Table: "dev1", Rows: []td.Row{
		{time.Now(), 21.5, nil},
		{time.Now().Add(time.Second), 22.0, td.None},
	}},
	// With a Stable, the child table's create rides inside the submit, so the first write to a new
	// device needs no DDL round trip. A nil tag is absent from the STag rather than present and zero.
	td.Batch{Table: "dev2", Stable: "meters", Tags: []any{"SF", int32(3)}, Rows: []td.Row{
		{time.Now(), 12.5, "L1"},
	}},
)
if err != nil {
	log.Fatal(err)
}
fmt.Println(n, "rows stored") // the server's count, not the number of rows handed in
```

`n` counts what landed, because it is read out of the submit response. A refusal that a refreshed
vgroup layout or table schema could fix is retried inside the call; anything else comes back with the
TDengine code wrapped in it, and since an `errs.Code` is itself an `error`, the refusal is matchable:

```go
if errors.Is(err, errs.ParTableNotExist) { ... }   // a Batch.Table the mnode has never heard of
```

Without `Config.Native`, `WriteRows` reports `ErrNoNative` rather than quietly routing the write
through the adapter.

### Prepared inserts

`td.PrepareInsert` is what `stmt2` looks like without the C library: the statement is read once,
on the client, and every `Bind` queues a set of values that `Exec` turns into the same
`VND_SUBMIT` frames `WriteRows` builds.

```go
st, err := c.PrepareInsert("insert into ? using meters (group_id, location) tags (?, 'SF')" +
	" (ts, current) values (?, ?)")
if err != nil {
	log.Fatal(err) // the statement was refused before anything reached the server
}
defer st.Close()

for _, d := range devices {
	if err := st.Bind(td.Binding{
		Table: d.name,
		Tags:  []any{d.group}, // one entry per '?' inside TAGS(...), in the written order
		Rows:  [][]any{{d.at, d.current}},
	}); err != nil {
		log.Fatal(err)
	}
}
n, err := st.Exec(ctx) // the queued sets, written as one submit per child table
```

The C client has no general insert parser behind `stmt2`. `qPureParseInsert`
(`source/libs/parser/src/parser.c:69`) counts placeholders and refuses `USING`, and it is reached
from one call site (`clientStmt2.c:5517`), so a template that names columns, tags and literals has
to be read by whoever prepares it. `internal/par` is that reader: a tokenizer whose keyword table
is generated from the C scanner, and a parser for the `INSERT` shape and nothing else.

Nothing gets decided twice. Bound values reach `td`'s `valueEncoder` untouched, so a prepared
insert and a hand-built `Batch` cannot disagree about what an `int64` means in a `SMALLINT UNSIGNED`
column; literals are typed against the column they land in, where the width, range and timestamp
unit rules already live; and the metadata a template needs — uid, schema version, vgroup — comes
from the same cached lookups `WriteRows` warms, so preparing costs no round trip at all.

The rules below are the ones a transcription would have guessed, taken from the grammar being
cross-checked against both servers (`td/grammar_live_test.go`, `td/stmt2_live_test.go`):

- A number in a text column stores the letters as written (`7` becomes `"7"`, `0b101` becomes
  `"0b101"`), and text in a number column converts.
- `0x` and `0b` are prefixes only in lower case, and a leading zero stays decimal: `010` is ten.
- `now` and `today` are read when the rows are encoded, not when the template is parsed, so one
  statement bound twice yields two timestamps.
- `now-1s` is a fixed span. `now-1y`, `now-1q` and `now-1n` are calendar durations, which both
  generations refuse (`IS_CALENDAR_TIME_DURATION`, `source/util/inc/ttime.h:50`).
- A bare non-ASCII name is scanned as an alias and refused, and a keyword as a column name needs
  backquotes in DDL but not in an `INSERT`.
- `trimString` (`parUtil.c:540`) takes the delimiter from the first byte, collapses a doubled
  delimiter to one, and applies its backslash branch inside backquotes too.
- A child that `insert into <stb> (tbname, ...)` creates arrives with every tag absent, which the
  create request spells as a full-width list of NULLs rather than an empty one.
- An integer in a timestamp column is ticks in the *database's* unit and passes through unconverted.
  The digits `1700000000000` are a 2023 instant in a `ms` database and a 1970 one in a `us` or `ns`
  one, which the vnode then refuses as outside the retention window
  (`vnodeSvr.c:365`: `minKey = now - tsTickPerMin[precision] * keep`).

`Bind` is safe for concurrent use; `Exec` drains what is queued, and a statement with no
placeholders still has to be bound once — `Bind(td.Binding{Rows: [][]any{{}}})` says "write this
statement one time".

One deployment constraint: taosd answers the handshake with the address it registered itself under,
and a submit is then sent to the dnode that owns the table's vgroup at *that* address. So the host
name in `Config.Native` has to be one the client can resolve and reach, not the mapped port of a
container. `docker exec`-style setups and any host on the taosd's own network satisfy this; a client
outside an isolated compose network does not, and fails at the write rather than at the encoding.

The same session behind `database/sql`:

```go
import _ "github.com/maczh/td-go/v2/driver"

db, err := sql.Open("tdengine", "root:taosdata@ws(127.0.0.1:6041)/weather")
if err != nil {
	log.Fatal(err)
}
defer db.Close()

For a direct CGO-free native TCP session, use taosd port 6030 and provide the server version:

```go
db, err := sql.Open("tdengine", "root:taosdata@tcp(127.0.0.1:6030)/weather?serverVersion=3.4.4.2")
```

Native SQL is limited to the subset implemented by `td`; use `ws(...)` when adapter fallback is
needed for unsupported SQL.

rows, err := db.Query("select ts, temp from rooms where city = ?", "shanghai")
if err != nil {
	log.Fatal(err)
}
defer rows.Close()
for rows.Next() {
	var tm time.Time
	var temp float64
	if err := rows.Scan(&tm, &temp); err != nil {
		log.Fatal(err)
	}
	fmt.Println(tm, temp)
}
if err := rows.Err(); err != nil {
	log.Fatal(err)
}
```

Arguments are quoted into the statement (TDengine's WebSocket route carries text and no
parameters), so an `it's` arrives as `it's`. What that costs is stated in the package doc:
no transactions, `LastInsertId` always zero, and a `uint64` argument refused by
`database/sql` itself before it gets here.

A DSN can name more than one adapter, and the pool behind it dials them in order, starting with
the one that last answered:

```go
db, err := sql.Open("tdengine",
	"root:taosdata@ws(adapter-1:6041,adapter-2:6041)/weather?reconnectRetryCount=3")
```

So a replacement rolled out under an unedited connection string costs one failed connect rather
than every query. `adapterHa=true` asks each adapter to name the instances behind it and adds the
answer to that list; `token`, `totpCode` and `bearerToken` carry cloud and enterprise
authentication. `td.Pool` is the same object without `database/sql`, and its `Stats()` reports
dials, failovers and refusals for a metric handler.

## Verifying no CGO is used

```sh
./scripts/check-no-cgo.sh   # or: make no-cgo
```

It lists the dependency graph with `CGO_ENABLED=1` and fails if the `cgo`
pseudo-package appears, then builds with `CGO_ENABLED=0`.

## Write throughput

The claim worth testing is not that the frame builder is fast on synthetic input, but that a
submit assembled in Go lands rows as fast as `libtaos` submits them. `bench/` is a nested module
that writes one dataset -- the same child tables, the same values, one table per call -- through
five routes and compares them:

```sh
make bench-lib            # extract libtaos from the TDengine image into bench/.lib
make bench-server         # a taosd on --network host, so a submit reaches the dnode's own address
make bench-run            # the comparison, with BENCH_ARGS for -tables/-rows/-runs/-only
```

The gate is that the native routes reach at least 80% of the CGO `stmt2` throughput on the same
machine (`-min-ratio`, default 0.8). Measured on one 12-core host against 3.3.6.0, median of 5
runs, `vgroups 4`:

| shape | cgo-stmt2 | tdgo-stmt2 | tdgo-batch |
|---|---|---|---|
| 100 tables x 1000 rows (default) | 1,152,002 rows/s | 125.5% | 116.5% |
| 500 tables x 1000 rows | 1,284,974 | 110.3% | 106.7% |
| 200 tables x 3000 rows | 1,686,838 | 103.6% | 102.7% |

The two SQL-text routes are measured but not gated: they cost 8-15x more than a native submit
because the server parses text, which is the point of the native route.

Two things about the harness are load-bearing, and both were learned the hard way:

- **The dataset for a run is built before the run and dropped after it.** Holding every run's rows
  live -- 240MB at 500x1000x5, 7GB at 200x3000x15 -- makes the collector spend the comparison
  marking the harness, and the ratio moves for reasons that have nothing to do with the route.
- **The order within a round rotates.** A route measured after three others have written 1.8M rows
  is measured on a server with a compaction backlog. With a fixed order, the same route that
  reaches 2.31M rows/s alone measures 1.70M when it goes fourth, and the baseline that always goes
  first looks 35% faster than it is. Rotating gives every route every position once, so what is
  left over is the routes' own difference rather than the order they were listed in.

## Tests

```sh
make test     # CGO_ENABLED=0 go test ./...
make race     # go test -race ./...
make fuzz     # frame and codec fuzzers
make gen      # regenerate msgtype/ and errs/ from the C source, then test them
make golden   # regenerate the golden wire frames from the Python transcriptions
```

The golden frames in `proto/*_test.go` are not what the Go encoders produce -- that
would only prove the code agrees with itself. `gen/golden_create.py` and
`gen/golden_submit.py` are a second, independent transcription of the C encoders
(`tEncodeSVCreateTbReq`, `tEncodeColDataVersion0/1`, and the rest), and
`gen/golden_apply.py` splices their output into the test files. Hand-copying hex
into these tests produced two nibble errors that the tests then failed to notice,
which is why the values are generated text rather than typed literals: if a golden
changes, the diff says so and `make golden` re-runs the package.

`internal/faked` is the half that needs no server: an in-process taosd that speaks the
real framing and answers CONNECT the way `mndProcessConnectReq` does, so the layers
above `proto` can be tested against answers a live server will not produce on demand — a
chosen error code, an endpoint redirect, a compressed or deliberately corrupted frame.

The protocol gates can only be checked against real servers, so they are:
`proto/live_test.go` dials both generations through a recording proxy and asserts
the frame the server actually received — header version, seal, `compatibilityVer`,
the NUL-padded user field, the 33-byte password field, the signature — plus that a
wrong password and a wrong version are refused the way the C code says they will
be. It is skipped unless `TD_LIVE=1`:

```sh
make up      # tdengine/tdengine:3.3.6.0 and tdengine/tsdb:3.4.4.2
make live
make live-native   # the native write suite, inside each server's own network namespace
```

`make live-native` exists because `td/native_live_test.go` cannot run from the host. A submit is
sent to the dnode that owns the table's vgroup at the address that dnode registered, which is
`127.0.0.1:6030` inside its own container, so a host-side write fails on the way to the server rather
than in the encoder — an apparent pass would prove nothing and an apparent failure would blame the
wrong layer. The target builds a static test binary, copies it into each container, and runs only that
generation's subtests there.

A live case that needs a database of its own is capped by the server, not by the suite: `taosd` holds
no more vnodes than `supportVnodes` (a small multiple of the core count unless `taos.cfg` says
otherwise), and a dropped database's vnodes are only released when the mnode's timer gets to them.
`createDatabase` in `td/live_test.go` waits that lag out and reports the wall as a skip naming what to
raise, so a run on a busy or small server says so instead of failing a statement that was never the
problem.

`td/grammar_live_test.go` and `td/stmt2_live_test.go` are where a client-side parser earns its keep.
A fake server can say that a template produced a frame with a given column id and byte width; only a
real vnode can say that it read those bytes back as the value the statement spelled. A parser that is
wrong in the accepting direction reports nothing and simply writes the wrong thing, so these suites
write on the native port and read the values back with SQL through the adapter, on both generations.

`wsx/live_test.go`, `td/live_test.go`, `td/schemaless_live_test.go` and
`driver/live_test.go` are the other half of the
same idea: the block layout, the fifteen-column result, the timestamp precision of a `us`
database, and a ten thousand row walk that crosses a fetch boundary are all asserted against
both servers. The schemaless suite is the one that runs no code of ours on the write side —
it offers line protocol to an adapter and then reads the schema the server derived, so
`_ts`, the NCHAR-sized tag, the `t_<32 hex>` child name, `table_name_key`, the `u` spelling
of microseconds and a `TTL` that reaches the created table are all the server's answers
rather than assumptions. The pool is asserted the same way rather than simulated, because a
failover is a property of a real refusal: a DSN whose first endpoint is dead has to open a
session anyway,
remember which one answered, start the next dial there, and retire the read pump of every socket
it closes. The driver suite is where the assumptions a `database/sql` adapter inherits get
measured rather than assumed -- that a `BIGINT UNSIGNED` arrives as a `uint64` the standard
library accepts in the slot, that a server refusal still carries its code after two wrappers,
that `INSERT` counts the rows it wrote and a `SELECT` through `Exec` is refused, and that the
quoting in `interpolate` is something taosd's lexer agrees with. It also records two things
the SQL language itself refuses: JSON is a tag type, not a column type, and microsecond
precision is set with `precision 'us'`, not `timeunit us`. `internal/live` holds the endpoints
and the `TD_LIVE` gate that all three suites share.
`compat/` (planned) runs the same cases against the native, websocket, and official
CGO drivers side by side.

## Layout

```
wire/        tencode port: Encoder, Decoder
transport/   STransMsgHead framing, seals, LZ4 envelope, EpSet, pipelined Conn, endpoints
msgtype/     generated TDMT_* table (rsp == req + 1)
errs/        generated TDengine error codes
proto/       version gates, auth, CONNECT handshake, write payloads (submit, metadata, create-table, tags)
internal/par/  the insert grammar: generated scanner tokens, tokenizer, template parser
td/          client API and pool: read path, native writes and prepared inserts
driver/      database/sql on top of td/
internal/live/  what the TD_LIVE suites agree on
tmq/         native consumer
rawblock/    block decoding, from driver-go (MIT)
wsx/         taosadapter WebSocket transport
internal/faked/  in-process taosd stand-in
gen/         the message-type and error-code generators, and the golden-frame transcriptions
compat/      same cases against native / websocket / cgo drivers
```

## Native-only sessions and structured DDL

`td.Open` accepts `Config.Native` without `Config.Endpoints` when `NativeVersion`
is explicit. This authenticates directly with taosd; SQL returns
`td.ErrSQLRequiresAdapter`. Native `Use` checks the database routing metadata.
`NewPool` continues to require adapter endpoints.

`Client.WriteRawBlock(ctx, db, table, columns, data)` accepts a serialized
`SSDataBlock`, checks its column types against the destination schema, then
submits through the same native write path as `WriteRows`. Empty `columns` means
all columns. NULL, NCHAR and decimal mantissas are preserved; BLOB writes retain
the native writer's existing rejection.

`CreateStable(ctx, db, td.Stable{...})`, `CreateTagIndex(ctx, db, stable, column,
index)` and `DropTable(ctx, db, table, ifExists)` construct native DDL messages.
A `td.DDLField` names its type and storage width, including the two-byte prefix
for VARCHAR and NCHAR. Database creation still uses SQL through the adapter.

## Native TMQ

```go
consumer, err := tmq.Open(ctx, tmq.Config{
    Endpoints: []string{"127.0.0.1:6030"},
    ServerVersion: "3.4.4.2.community",
    User: "root", Password: "taosdata", GroupID: "my-app",
    ResetOffset: proto.ResetEarliest,
})
if err != nil { return err }
defer consumer.Close()
if err := consumer.Subscribe(ctx, "my_topic"); err != nil { return err }
message, err := consumer.Poll(ctx)
if err != nil { return err }
// Process message.Blocks before acknowledging the position.
return consumer.Commit(ctx, message)
```

This API consumes data topics (`CREATE TOPIC ... AS SELECT ...`). A message
contains owned raw blocks, table names, timestamp precisions and its acknowledgement
offset. A topic whose schema changed answers a poll with metadata instead of rows, and
that message carries `Metas` -- each record is a vnode request plus the `msgtype` that
says how to read it -- so a consumer reads through the DDL to the rows behind it.
`JSONMeta` renders those records as the string `tmq_get_json_meta` returns, including the
`tmq_meta_version` envelope a batched answer carries, so replaying the DDL does not need the
`proto` decoders by hand. A record this renderer cannot render comes back as an error naming
the reason; the C leaves the string NULL or prints the record partly instead.
`CreateTables` holds the auto-create-table requests a data answer can carry beside its
rows. There is no automatic commit, and a metadata position is as committable as a data
one. Heartbeats refresh the partition assignment; commits from an earlier epoch return
`tmq.ErrAssignment`. `Seek` changes the next poll position without persisting it,
matching `tmq_offset_seek`. Closing unsubscribes and stops the heartbeat. Snapshot
replication and raw-data delivery are not exposed by this consumer API. A transport or
heartbeat failure is returned; applications should reopen and resubscribe to resume from
committed positions.

## Authentication, compression and release checks

`Config.NativeSCRAM` enables SASL/SCRAM-SHA-256 before CONNECT. It requires a server
built with the `MND_AUTH_SASL` extension and configured to accept SCRAM tokens
(`forceScram` in the reference source); the stock target images do not establish
support for that extension. The implementation verifies the server signature and
requires a one-time token, with no fallback to legacy authentication. The RFC 7677
vector and a full fake-server exchange cover the calculation and TDengine's
31-byte MD5-hex password convention. Real SASL-enabled server acceptance remains a
separate deployment check.

`Config.NativeCompressThreshold` enables outbound transport LZ4 when a payload
reaches that size and compression saves bytes; zero leaves it disabled. Both
framing generations and first-frame user information are tested. Inbound LZ4
continues to be handled automatically.

`make compat` builds the pure-Go native tests plus a separately tagged
`cgo_compat` binary in `bench/`, then runs both target containers with each
container's own libtaos. The shared tests compare native, WS and CGO writes and
reads, and compare TMQ results with `af/tmq`. `make fuzz-release` runs each of the
frame, wire and raw-block fuzz targets for ten minutes. See the acceptance record
for the actual validation results and release limitations.
