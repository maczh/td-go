package td

import (
	"context"
	"fmt"

	"github.com/maczh/td-go/v2/types"
	"github.com/maczh/td-go/v2/wsx"
)

// Write is a schemaless batch: lines of InfluxDB or OpenTSDB text, plus the settings the parser
// on the server needs. Its Protocol is a types.Protocol, the same package a caller already
// reaches for to name a column type or a timestamp unit.
type Write = wsx.Write

// WriteResult reports what the server did with a schemaless batch.
type WriteResult = wsx.WriteResult

// WriteSchemaless inserts lines of a line protocol, letting the server create the tables they
// need.
//
// It is the one write route that needs no schema to be known ahead of time: the measurement and
// its tags become a super table and a child table, and a later batch that carries a new tag or
// field alters them. That behaviour lives in the server because there is no schemaless message to
// send: TDengine parses the text in its own client (source/client/src/clientSml*.c and
// source/libs/parser/src/parInsertSml.c, 4k lines between them) and submits the result as an
// ordinary TDMT_VND_SUBMIT, so a native route would have to carry that parser. This call needs
// taosadapter the way Query does.
//
// The lines land in the session's current database, set by Config.DB or by Use. A batch is one
// request, so a caller feeding a stream of them picks a size that fits the adapter's inbound
// limit rather than discovering it from a refusal.
//
// As with Exec, the counts are the server's: a line the server can parse is a line it counted, so
// compare WriteResult.Affected against WriteResult.Total when a batch has to be accounted for.
func (c *Client) WriteSchemaless(ctx context.Context, w Write) (WriteResult, error) {
	if c == nil || c.ws == nil {
		return WriteResult{}, ErrClosed
	}
	res, err := c.ws.WriteSchemaless(ctx, w)
	if err != nil {
		return WriteResult{}, fmt.Errorf("td: schemaless write: %w", err)
	}
	return res, nil
}

// WriteLines is the common case of WriteSchemaless: line protocol into the session's database,
// with timestamps in milliseconds and no TTL of its own.
//
// It exists because a caller that has lines rarely has an opinion about the rest, and the
// alternative -- a zero Write -- names no protocol, which the server refuses.
func (c *Client) WriteLines(ctx context.Context, lines ...string) (WriteResult, error) {
	return c.WriteSchemaless(ctx, Write{
		Lines:     lines,
		Protocol:  types.LineProtocol,
		Precision: types.Milli,
	})
}
