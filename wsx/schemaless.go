package wsx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/gorilla/websocket"

	"github.com/maczh/td-go/v3/types"
)

// Protocol is a schemaless dialect: the text format whose lines the server parses. The
// constants live in types, beside the column types taos.h defines them next to, because the
// same write is the same request whichever route carries it.
type Protocol = types.Protocol

const (
	// Line is InfluxDB line protocol: measurement,tags value=... ts.
	Line = types.LineProtocol
	// Telnet is OpenTSDB telnet: put metric ts value tag=value...
	Telnet = types.TelnetProtocol
	// JSON is OpenTSDB JSON, which arrives as one document holding an array of points.
	JSON = types.JSONProtocol
)

// Write is one schemaless request: lines of text, and the settings a parser needs but cannot
// read out of the text itself.
type Write struct {
	// Lines are the data points. An element may hold several newline-separated lines, which
	// matters for the JSON dialect, where one document carries an array of points.
	Lines []string
	// Protocol names the dialect Lines are written in. Required: the unset zero value is the
	// server's own "unknown protocol".
	Protocol Protocol
	// Precision is the unit a timestamp in the text is counted in, and the zero value is
	// milliseconds. It is the text's unit, not the database's: the server converts, so an
	// ms-stamped line in a microsecond database keeps its instant at 1000us resolution, and an
	// ns-stamped one is truncated to the database's unit rather than refused. Measured against
	// both generations.
	//
	// Only the three units a TDengine database can hold are named here. The adapter also reads
	// "s" and "h", but a line stamped in seconds -- which is OpenTSDB telnet's usual form --
	// arrives as milliseconds or microseconds from the caller's own arithmetic, so the units
	// that cannot be a column's precision are not offered.
	Precision types.Precision
	// TTL is how long the tables this write creates live, in days: ttlMgrBuildKey turns the
	// stored value into a deadline by multiplying it by tsTtlUnit seconds
	// (source/dnode/vnode/src/meta/metaTtl.c:159, tsTtlUnit = 86400 in tglobal.c:565). Zero
	// means the database's default.
	TTL int
	// TableNameKey is a line-protocol tag whose value names the table instead of letting the
	// server derive one from the measurement and tags. It is meaningless for the other two
	// dialects, and the server ignores it there.
	TableNameKey string
}

// WriteResult is what the server said about a schemaless write.
type WriteResult struct {
	// Affected is the number of points written.
	Affected int64
	// Total is the number of lines the request carried. It counts what was offered, not what
	// was accepted: taosd's own client fills its total-rows output from the newline count of
	// the payload before it sends anything (source/client/src/clientSml.c:2109), and the
	// adapter reports the same pair. A caller that wants to notice a difference compares them.
	Total int64
}

var (
	// ErrNoLines reports a write with nothing in it. The adapter answers an empty payload with
	// its own "line num is invalid" (code 12290, measured against taosadapter 3.4.4.2), which
	// leaves a caller working out which batch was empty, so td-go says it before spending a
	// round trip.
	ErrNoLines = errors.New("wsx: schemaless write has no lines")
	// ErrBadProtocol reports a Protocol the server has no parser for, which includes the unset
	// zero value.
	ErrBadProtocol = errors.New("wsx: unknown schemaless protocol")
)

// WriteSchemaless sends line-protocol text and lets the server turn it into rows, creating the
// tables the lines need.
//
// The parsing is the server's job and not this package's: TDengine has no schemaless message type
// at all, it parses the text client-side and submits the result as an ordinary TDMT_VND_SUBMIT
// (source/libs/parser/src/parInsertSml.c:411), creating tables with TDMT_MND_CREATE_STB
// (source/client/src/clientSml.c:959). A native route would therefore have to port the 4,030 lines
// of clientSml*.c and parInsertSml.c that do that parsing and schema evolution. The WebSocket
// insert action is the same write with the parsing done by taosadapter, which is what the official
// driver's WebSocket route uses too.
//
// The write lands in the session's current database: the action has no field for another one, so
// a caller that needs a different database opens a Client with it or selects one first.
//
// A batch is one frame. Several thousand lines therefore want several calls rather than one large
// one, since the adapter bounds the message it will decode and a request over that limit is
// refused without saying how large was too large.
func (c *Client) WriteSchemaless(ctx context.Context, w Write) (WriteResult, error) {
	if !w.Protocol.Valid() {
		return WriteResult{}, fmt.Errorf("%w: %s", ErrBadProtocol, w.Protocol)
	}
	if !w.Precision.Valid() {
		return WriteResult{}, fmt.Errorf("wsx: schemaless precision %s is not a unit a database can hold", w.Precision)
	}
	data, err := joinLines(w.Lines)
	if err != nil {
		return WriteResult{}, err
	}

	id := c.nextReqID()
	f, err := frame(actionInsert, schemalessArgs{
		ReqID:        id,
		Protocol:     int(w.Protocol),
		Precision:    smlPrecision(w.Precision),
		TTL:          w.TTL,
		Data:         data,
		TableNameKey: w.TableNameKey,
	}, true)
	if err != nil {
		return WriteResult{}, err
	}
	r, err := c.roundTrip(ctx, id, websocket.TextMessage, f)
	if err != nil {
		return WriteResult{}, fmt.Errorf("wsx: schemaless write: %w", err)
	}
	if r.binary {
		return WriteResult{}, fmt.Errorf("%w: insert answered with a binary frame", ErrUnexpectedReply)
	}
	var wr schemalessResp
	if err := json.Unmarshal(r.body, &wr); err != nil {
		return WriteResult{}, fmt.Errorf("%w: %s", ErrBadResponse, firstPrintable(r.body))
	}
	if err := newError(actionInsert, wr.head); err != nil {
		return WriteResult{}, err
	}
	return WriteResult{Affected: wr.AffectedRows, Total: wr.TotalRows}, nil
}

// smlPrecision spells a timestamp unit the way taosadapter's parser reads it, which is not how a
// result's precision is spelled. Microseconds are "u" -- TDengine's own duration suffix for the
// unit -- and "us" is refused: measured against both taosadapter 3.3.6.0 and 3.4.4.2, the strings
// the insert action accepts are ms, u, ns (plus s and h, which no TDengine database can hold),
// while "us", "µs", "micro", "microsecond", "mcs", "US" and "" all come back as
// TSDB_CODE_TDB_TIMESTAMP_OUT_OF_RANGE. That message is the reason this function exists rather
// than a String() call: a wrong spelling is reported as a value problem, dozens of lines away
// from the field that caused it.
func smlPrecision(p types.Precision) string {
	switch p {
	case types.Micro:
		return "u"
	case types.Nano:
		return "ns"
	default:
		return "ms"
	}
}

// joinLines puts a batch on the wire as the single string the action carries, which is the shape
// the reference driver takes directly (driver-go ws/unified/schemaless.go:40). A []string is the
// shape a caller already has, so the joining happens here.
func joinLines(lines []string) (string, error) {
	if len(lines) == 0 {
		return "", ErrNoLines
	}
	// A slice of blank strings is the case a caller hits when it filters a batch and forgets to
	// check. Sending it would write nothing and report success, which is worse than an error at
	// the point the mistake was made.
	var content int
	var b strings.Builder
	for i, l := range lines {
		if strings.TrimSpace(l) != "" {
			content++
		}
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(l)
	}
	if content == 0 {
		return "", ErrNoLines
	}
	return b.String(), nil
}
