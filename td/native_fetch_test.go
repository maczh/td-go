package td

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
)

type fetchSequenceConn struct {
	requests  []*transport.Request
	responses []*transport.Response
}

func (c *fetchSequenceConn) Do(_ context.Context, req *transport.Request) (*transport.Response, error) {
	c.requests = append(c.requests, req)
	if len(c.responses) == 0 {
		return &transport.Response{Type: req.Type + 1}, nil
	}
	rsp := c.responses[0]
	c.responses = c.responses[1:]
	return rsp, nil
}

func fetchRspFixture(completed bool, block []byte) []byte {
	const hdr = 265
	body := make([]byte, hdr)
	if completed {
		body[8] = 1
	}
	if len(block) > 0 {
		body = append(body, make([]byte, 8+len(block))...)
		binary.BigEndian.PutUint32(body[12:16], uint32(8+len(block)))
		binary.BigEndian.PutUint32(body[16:20], uint32(8+len(block)))
		binary.BigEndian.PutUint32(body[20:24], 1)
		binary.LittleEndian.PutUint32(body[hdr:hdr+4], uint32(len(block)))
		binary.LittleEndian.PutUint32(body[hdr+4:hdr+8], uint32(len(block)))
		copy(body[hdr+8:], block)
	}
	return body
}

func TestNativeFetchSourceReadsBlocksAndDropsTask(t *testing.T) {
	conn := &fetchSequenceConn{responses: []*transport.Response{
		{Type: uint32(msgtype.SchFetchRsp), Body: fetchRspFixture(false, []byte("block-1"))},
		{Type: uint32(msgtype.SchFetchRsp), Body: fetchRspFixture(true, nil)},
		{Type: uint32(msgtype.SchDropTaskRsp)},
	}}
	fetch := proto.ResFetchReq{VGroupID: 3, SID: 1, QueryID: 2, TaskID: 4, ClientID: 5}
	drop := proto.TaskDropReq{VGroupID: 3, SID: 1, QueryID: 2, TaskID: 4, ClientID: 5, RefID: 6}
	source, err := newNativeFetchSource(conn, fetch, drop)
	if err != nil {
		t.Fatal(err)
	}
	block, done, err := source.NextBlock(context.Background())
	if err != nil || done || string(block) != "block-1" {
		t.Fatalf("first block %q done=%v err=%v", block, done, err)
	}
	if block, done, err = source.NextBlock(context.Background()); err != nil || !done || block != nil {
		t.Fatalf("completion block=%q done=%v err=%v", block, done, err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	if len(conn.requests) != 3 || conn.requests[0].Type != uint32(msgtype.SchFetch) || conn.requests[1].Type != uint32(msgtype.SchFetch) || conn.requests[2].Type != uint32(msgtype.SchDropTask) {
		t.Fatalf("requests: %+v", conn.requests)
	}
}

func TestRowsCanceledFetchDropsTaskOnce(t *testing.T) {
	conn := &fetchSequenceConn{}
	fetch := proto.ResFetchReq{VGroupID: 3, SID: 1, QueryID: 2, TaskID: 4, ClientID: 5}
	drop := proto.TaskDropReq{VGroupID: 3, SID: 1, QueryID: 2, TaskID: 4, ClientID: 5, RefID: 6}
	source, err := newNativeFetchSource(conn, fetch, drop)
	if err != nil {
		t.Fatal(err)
	}
	rows := &Rows{src: source}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if rows.Next(ctx) || !errors.Is(rows.Err(), context.Canceled) {
		t.Fatalf("canceled Next returned %v", rows.Err())
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if len(conn.requests) != 1 || conn.requests[0].Type != uint32(msgtype.SchDropTask) {
		t.Fatalf("requests = %v, want a single drop", conn.requests)
	}
}
