package wsx

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gorilla/websocket"

	"github.com/maczh/td-go/v2/types"
)

// Field is one result column as the adapter described it.
//
// Length is the declared column size, which for NCHAR is in characters while the
// block's own column header counts bytes (four of them per character). A caller
// that needs the storage width reads it from the block, which is what rawblock
// does.
type Field struct {
	Name      string
	Type      types.Type
	Length    int64
	Precision int64
	Scale     int64
}

// Result is a query the adapter has accepted, plus the handle its blocks live
// under.
//
// The handle is a server-side resource on one connection: fetching it through a
// different Client fails with the adapter's own "result is nil", and leaving it
// unfetched leaks it until the socket closes. Close, not garbage collection, is
// what frees it.
type Result struct {
	c *Client
	// ID is the adapter's result handle, 0 for a statement that returns no rows.
	ID uint64

	Fields    []Field
	Precision types.Precision

	// IsUpdate says the statement affected rows rather than producing them.
	IsUpdate     bool
	AffectedRows int64
	// StatusRows is what the adapter reports for a statement like SHOW, where the
	// row count is metadata rather than a write count.
	StatusRows int64

	// done is set when the server has said there are no more blocks; closed when the
	// handle has been freed.
	done   bool
	closed bool
}

// Query runs sql through the binary protocol: the metadata comes back as JSON and
// the rows as columnar blocks, which is the only shape where td-go can decode a
// result without parsing every value as text.
//
// The returned Result holds a server-side handle. Callers that do not consume it to
// the end must Close it.
func (c *Client) Query(ctx context.Context, sql string) (*Result, error) {
	if c.cfg.Path == "/rest/ws" {
		return c.queryLegacyWS(ctx, sql)
	}
	id := c.nextReqID()
	buf := binaryQueryRequest(nil, id, sql)
	r, err := c.roundTrip(ctx, id, websocket.BinaryMessage, buf)
	if err != nil {
		return nil, fmt.Errorf("wsx: query: %w", err)
	}
	// binary_query answers with the JSON metadata even though the request was
	// binary; the blocks come only from fetch_raw_block afterwards.
	if r.binary {
		return nil, fmt.Errorf("%w: binary_query answered with a binary frame", ErrUnexpectedReply)
	}

	var qr queryResp
	if err := json.Unmarshal(r.body, &qr); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrBadResponse, firstPrintable(r.body))
	}
	if err := newError(actionBinaryQuery, qr.head); err != nil {
		return nil, err
	}

	res := &Result{
		c:            c,
		ID:           qr.ID,
		Precision:    types.Precision(qr.Precision),
		IsUpdate:     qr.IsUpdate,
		AffectedRows: qr.AffectedRows,
		StatusRows:   qr.StatusRows,
	}
	if qr.IsUpdate || qr.FieldsCount == 0 {
		return res, nil
	}
	fields, err := fieldsOf(qr)
	if err != nil {
		return nil, fmt.Errorf("wsx: query: %w", err)
	}
	res.Fields = fields
	return res, nil
}

// queryLegacyWS uses TDengine 2.6's text JSON query action. Its result blocks
// are not the 3.x binary_query contract, but DDL/DML metadata is identical
// enough to expose Exec and capability discovery through the same Result API.
func (c *Client) queryLegacyWS(ctx context.Context, sql string) (*Result, error) {
	id := c.nextReqID()
	f, err := frame(actionQuery, map[string]any{"req_id": id, "sql": sql}, true)
	if err != nil {
		return nil, err
	}
	r, err := c.roundTrip(ctx, id, websocket.TextMessage, f)
	if err != nil {
		return nil, fmt.Errorf("wsx: query: %w", err)
	}
	var qr queryResp
	if err := json.Unmarshal(r.body, &qr); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrBadResponse, firstPrintable(r.body))
	}
	if err := newError(actionQuery, qr.head); err != nil {
		return nil, err
	}
	fields, err := fieldsOf(qr)
	if err != nil && !qr.IsUpdate {
		return nil, err
	}
	return &Result{c: c, ID: qr.ID, Fields: fields, IsUpdate: qr.IsUpdate, AffectedRows: qr.AffectedRows, StatusRows: qr.StatusRows, Precision: types.Precision(qr.Precision)}, nil
}

// Exec runs a statement that returns no rows and reports how many it touched.
//
// It is Query with the parts of a result set discarded, which is also what makes it
// refuse a SELECT rather than silently dropping the rows: a caller that meant to
// write should not be shown a count of zero for a read.
func (c *Client) Exec(ctx context.Context, sql string) (int64, error) {
	res, err := c.Query(ctx, sql)
	if err != nil {
		return 0, err
	}
	if !res.IsUpdate {
		_ = res.Close()
		return 0, fmt.Errorf("wsx: statement returned rows, use Query: %s", firstLine(sql))
	}
	return res.AffectedRows, nil
}

// fieldsOf zips the parallel arrays of a query response into columns, refusing a
// response whose arrays disagree, since reading past one of them would describe a
// column the server never sent.
func fieldsOf(qr queryResp) ([]Field, error) {
	n := qr.FieldsCount
	if n < 0 {
		return nil, fmt.Errorf("%w: negative fields_count %d", ErrBadResponse, n)
	}
	if len(qr.FieldsNames) != n || len(qr.FieldsTypes) != n || len(qr.FieldsLengths) != n {
		return nil, fmt.Errorf("%w: fields_count %d with %d names, %d types, %d lengths",
			ErrBadResponse, n, len(qr.FieldsNames), len(qr.FieldsTypes), len(qr.FieldsLengths))
	}
	fields := make([]Field, 0, n)
	for i := 0; i < n; i++ {
		f := Field{
			Name:   qr.FieldsNames[i],
			Type:   types.Type(qr.FieldsTypes[i]),
			Length: qr.FieldsLengths[i],
		}
		// Decimal precision and scale are only meaningful for the two decimal types,
		// and the adapter fills the arrays for every column, so a short array is not
		// an error.
		if i < len(qr.FieldsPrecisions) {
			f.Precision = qr.FieldsPrecisions[i]
		}
		if i < len(qr.FieldsScales) {
			f.Scale = qr.FieldsScales[i]
		}
		fields = append(fields, f)
	}
	return fields, nil
}

// NextBlock returns the next raw columnar block, the same bytes the native
// protocol's response carries and what rawblock decodes.
//
// done is true when the result has no more blocks; block is then nil and no
// further call is made. The adapter produces one block per round trip, so a large
// result is a loop of these rather than a stream, and a context deadline that
// expires mid-loop leaves the rest of the result on the server for Close to free.
func (r *Result) NextBlock(ctx context.Context) (block []byte, done bool, err error) {
	if r.done || r.closed {
		return nil, true, nil
	}
	if r.ID == 0 {
		// An update, or a result the adapter gave no handle for.
		return nil, true, nil
	}

	id := r.c.nextReqID()
	buf := fetchRawBlockRequest(nil, id, r.ID)
	rp, err := r.c.roundTrip(ctx, id, websocket.BinaryMessage, buf)
	if err != nil {
		return nil, false, fmt.Errorf("wsx: fetch_raw_block: %w", err)
	}

	if !rp.binary {
		// The adapter answers a stale handle in JSON rather than binary, where the
		// message is the only thing that says what went wrong.
		if _, cerr := checkText(actionFetchBlock, rp.body); cerr != nil {
			return nil, false, cerr
		}
		return nil, false, fmt.Errorf("%w: fetch_raw_block answered in JSON text: %s",
			ErrUnexpectedReply, firstPrintable(rp.body))
	}

	br, derr := decodeBinaryResp(rp.body, msgFetchRawBlock)
	if derr != nil {
		return nil, false, derr
	}
	if br.Code != 0 {
		return nil, false, newError(actionFetchBlock, head{Code: br.Code, Message: br.Msg})
	}
	if br.Completed {
		r.done = true
		return nil, true, nil
	}
	if len(br.Block) == 0 {
		// A zero-length block is not "no more rows" -- that is what completed says --
		// so treat it as a protocol surprise rather than handing back an empty decode.
		r.done = true
		return nil, false, fmt.Errorf("%w: completed=0 with an empty block", ErrBadBinaryFrame)
	}
	return br.Block, false, nil
}

// Close stops the result from being read and tells the server to free it. It is safe
// to call twice.
//
// The notification is fire and forget: taosadapter answers neither free_result nor,
// once fetch_raw_block has reported completed, does it need one -- driver-go 3.9.0
// skips the request for a drained result and sends it without waiting for a reply
// otherwise, and both generations measured here ignore it. A client that waited would
// sit until its read deadline and then tear down a connection that is working.
//
// That leaves the handle's release unconfirmed, so a Result that was never drained
// still relies on the socket's own cleanup: Close returns an error only when the frame
// could not be written at all.
func (r *Result) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if r.ID == 0 {
		return nil
	}
	f, err := frame(actionFreeResult, idArgs{ReqID: r.c.nextReqID(), ID: r.ID}, true)
	if err != nil {
		return err
	}
	if err := r.c.write(websocket.TextMessage, f); err != nil {
		return fmt.Errorf("wsx: free_result: %w", err)
	}
	return nil
}

// Done reports whether the server has said there are no more blocks.
func (r *Result) Done() bool { return r.done }

// firstLine quotes the start of a statement for an error message without letting a
// multi-line query turn it into a paragraph.
func firstLine(sql string) string {
	if i := strings.IndexByte(sql, '\n'); i >= 0 {
		sql = sql[:i] + "..."
	}
	const max = 80
	if len(sql) > max {
		return sql[:max] + "..."
	}
	return sql
}
