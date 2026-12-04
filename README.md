# td-go

A pure-Go TDengine 3.x client. No CGO, no `libtaos.so`: the native TCP protocol on
port 6030 is spoken directly by Go, and SQL that the native protocol cannot carry
without a client-side query planner goes over taosadapter's WebSocket.

This module is a translation of TDengine's client-side protocol code
(`source/libs/transport`, `source/util/src/tencode.c`, parts of
`source/common/src/msg/tmsg.c`) into Go, so it is **AGPL-3.0-or-later** (see
[LICENSE](LICENSE) and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md)).

## Status

Milestones are tracked in the repository plan; the honest summary is:

| Package | State | What it gives you |
|---|---|---|
| `wire` | done, fuzzed | tencode codec: length-prefixed scopes, LEB128, zigzag, `Binary`/`CStr`/`CStrWithLen`, sticky errors |
| `transport` | done, fuzzed | 62-byte `STransMsgHead` framing, CRC32C/magic seals, transport-layer LZ4, `EpSet`, pipelined `Conn`, endpoint lists and a dial policy |
| `msgtype`, `errs` | done, generated | 852 message types and 1213 error codes, both regenerated from the C source by `make gen` |
| `proto` | done, verified against 3.3.6.0 and 3.4.4.2 | version parsing and the four gates, MD5/TOTP/token auth, CONNECT handshake, and the write payloads: `VND_SUBMIT` frames (columnar, version 1, with the `SUBMIT_REQ_AUTO_CREATE_TABLE` slot) and their response decoder, `STableMetaRsp` for both table-metadata messages, `STag` values, and the `SVCreateTbReq`/`SVCreateTbBatchReq` encoders |
| `internal/faked` | done | an in-process taosd: real framing and seals, the mnode's CONNECT answers, a handler per message type |
| `types` | done | the TSDB data-type table: widths, variable-length and numeric predicates, timestamp precision |
| `wsx` | done, verified against 3.3.6.0 and 3.4.4.2 | taosadapter's WebSocket transport: handshake, `binary_query`, `fetch_raw_block`, `free_result`, schemaless `insert`, one multiplexed connection |
| `rawblock` | done, from wire captures of both generations | the columnar `SSDataBlock` decoder: bitmap-nulled fixed columns, offset-list variable columns, DECIMAL/GEOMETRY/BLOB, without `unsafe` |
| `td` | read and native write done, verified live | the client API: `Open`, `Pool`, `Query`, `Exec`, `Use`, `WriteRows` (native `VND_SUBMIT`, with auto-create), `WriteSchemaless`, and typed getters that read the block rather than text |
| `driver` | done, verified live | `database/sql`: `sql.Open("tdengine", dsn)`, argument interpolation, the four `Rows` metadata interfaces, pool health checks |
| `tmq` | not yet written | TMQ consumer |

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
rows `td.WriteRows` sends. `stmt2` binding and TMQ consumption are still ahead.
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
bytes instead of failing. What the route does not carry yet is `stmt2` binding and
a BLOB column, both refused rather than approximated (`ErrBlobColumn`). Its tests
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

	"github.com/maczh/td-go/proto"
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

	"github.com/maczh/td-go/td"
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

One deployment constraint: taosd answers the handshake with the address it registered itself under,
and a submit is then sent to the dnode that owns the table's vgroup at *that* address. So the host
name in `Config.Native` has to be one the client can resolve and reach, not the mapped port of a
container. `docker exec`-style setups and any host on the taosd's own network satisfy this; a client
outside an isolated compose network does not, and fails at the write rather than at the encoding.

The same session behind `database/sql`:

```go
import _ "github.com/maczh/td-go/driver"

db, err := sql.Open("tdengine", "root:taosdata@ws(127.0.0.1:6041)/weather")
if err != nil {
	log.Fatal(err)
}
defer db.Close()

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
td/          client API and pool: read path done, native writes planned
driver/      database/sql on top of td/
internal/live/  what the TD_LIVE suites agree on
tmq/         native consumer                               (planned)
rawblock/    block decoding, from driver-go (MIT)
wsx/         taosadapter WebSocket transport
internal/faked/  in-process taosd stand-in
gen/         the message-type and error-code generators, and the golden-frame transcriptions
compat/      same cases against native / websocket / cgo drivers
```
