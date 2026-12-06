package tmq

import (
	"context"
	"errors"
	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/internal/faked"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/proto"
	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wire"
	"net"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func TestRebalanceRejectsOldAcknowledgement(t *testing.T) {
	s, e := faked.New(faked.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	var epoch atomic.Int32
	epoch.Store(1)
	s.SetHandler(msgtype.MndTmqSubscribe, func(r *faked.Request) faked.Response { return faked.OK(nil) })
	s.SetHandler(msgtype.MndTmqAskEp, func(r *faked.Request) faked.Response {
		q, e := proto.DecodeAskEpReq(r.Body)
		if e != nil {
			t.Error(e)
		}
		b, e := proto.EncodeAskEpRsp(&proto.AskEpRsp{Head: proto.MqRspHead{Type: proto.MqEpRsp, ConsumerID: q.ConsumerID, Epoch: epoch.Load()}, Topics: []proto.SubTopicEp{{Topic: "1.topic", DB: "1.db", Vgs: []proto.SubVgEp{{VgID: 3, EpSet: transport.EpSet{Eps: []transport.Ep{{FQDN: "127.0.0.1", Port: 6030}}}}}}}}, true)
		if e != nil {
			t.Error(e)
		}
		return faked.OK(b)
	})
	s.SetHandler(msgtype.MndTmqHb, func(r *faked.Request) faked.Response {
		e := wire.NewEncoder()
		e.Start()
		e.I32(0)
		e.End()
		return faked.OK(e.Bytes())
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()
	c, e := Open(ctx, Config{Endpoints: []string{s.Addr()}, ServerVersion: s.Version().Text, GroupID: "group", Password: faked.DefaultPassword, HeartbeatInterval: time.Hour})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.Subscribe(ctx, "topic"); e != nil {
		t.Fatal(e)
	}
	if e = c.Seek(ctx, "topic", 3, 42); e != nil {
		t.Fatal(e)
	}
	old := &Message{Topic: "1.topic", VGroup: 3, Epoch: 1, Offset: proto.LogOffsetAt(42), owner: c.id}
	epoch.Store(2)
	c.mu.Lock()
	e = c.refresh(ctx)
	position := c.parts[0].offset.Version
	c.mu.Unlock()
	if e != nil {
		t.Fatal(e)
	}
	if position != 42 {
		t.Fatalf("retained partition position=%d", position)
	}
	if e = c.Commit(ctx, old); !errors.Is(e, ErrAssignment) {
		t.Fatalf("stale commit: %v", e)
	}
	if n := len(s.RequestsOfType(msgtype.VndTmqCommitOffset)); n != 0 {
		t.Fatal("sent stale commit")
	}
	if e = c.Close(); e != nil {
		t.Fatal(e)
	}
	if e = c.Subscribe(ctx, "topic"); !errors.Is(e, ErrClosed) {
		t.Fatal(e)
	}
}

func TestCloseCancelsSubscriptionWait(t *testing.T) {
	s, e := faked.New(faked.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	waiting := make(chan struct{}, 1)
	s.SetHandler(msgtype.MndTmqSubscribe, func(r *faked.Request) faked.Response { return faked.OK(nil) })
	s.SetHandler(msgtype.MndTmqAskEp, func(r *faked.Request) faked.Response {
		select {
		case waiting <- struct{}{}:
		default:
		}
		return faked.Fail(errs.MndConsumerNotReady)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, e := Open(ctx, Config{Endpoints: []string{s.Addr()}, ServerVersion: s.Version().Text, GroupID: "group", Password: faked.DefaultPassword})
	if e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() { done <- c.Subscribe(context.Background(), "topic") }()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if e = c.Close(); e != nil {
		t.Fatal(e)
	}
	select {
	case e := <-done:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal("Subscribe leaked after Close")
	}
}

func TestPollCommitAndHeartbeat(t *testing.T) {
	s, e := faked.New(faked.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	host, portText, e := net.SplitHostPort(s.Addr())
	if e != nil {
		t.Fatal(e)
	}
	port, _ := strconv.Atoi(portText)
	s.SetHandler(msgtype.MndTmqSubscribe, func(r *faked.Request) faked.Response { return faked.OK(nil) })
	s.SetHandler(msgtype.MndTmqAskEp, func(r *faked.Request) faked.Response {
		q, _ := proto.DecodeAskEpReq(r.Body)
		body, e := proto.EncodeAskEpRsp(&proto.AskEpRsp{Head: proto.MqRspHead{Type: proto.MqEpRsp, ConsumerID: q.ConsumerID, Epoch: 1}, Topics: []proto.SubTopicEp{{Topic: "1.topic", DB: "1.db", Vgs: []proto.SubVgEp{{VgID: 3, EpSet: transport.EpSet{Eps: []transport.Ep{{FQDN: host, Port: uint16(port)}}}}}}}}, true)
		if e != nil {
			t.Error(e)
		}
		return faked.OK(body)
	})
	retrieve := retrieveFixture(t)
	s.SetHandler(msgtype.VndTmqConsume, func(r *faked.Request) faked.Response {
		q, e := proto.DecodePollReq(r.Body, true)
		if e != nil {
			t.Error(e)
		}
		data := proto.DataRsp{ReqOffset: q.ReqOffset, RspOffset: proto.LogOffsetAt(42), BlockNum: 1, WithTbName: true, Blocks: []proto.DataBlock{{Data: retrieve, TableName: "table"}}}
		body, e := data.Encode()
		if e != nil {
			t.Error(e)
		}
		return faked.OK(append((proto.MqRspHead{Type: proto.MqPollData, ConsumerID: q.ConsumerID, Epoch: q.Epoch}).Encode(), body...))
	})
	s.SetHandler(msgtype.VndTmqCommitOffset, func(r *faked.Request) faked.Response {
		q, e := proto.DecodeCommitOffsetReq(r.Body)
		if e != nil || q.Offset.Version != 42 {
			t.Error("commit", q, e)
		}
		return faked.OK(nil)
	})
	polled := make(chan bool, 4)
	s.SetHandler(msgtype.MndTmqHb, func(r *faked.Request) faked.Response {
		q, e := proto.DecodeMqHbReq(r.Body)
		if e != nil {
			t.Error(e)
		}
		select {
		case polled <- q.PollFlag:
		default:
		}
		return faked.OK((&proto.MqHbRsp{}).Encode())
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, e := Open(ctx, Config{Endpoints: []string{s.Addr()}, ServerVersion: s.Version().Text, GroupID: "group", Password: faked.DefaultPassword, HeartbeatInterval: 20 * time.Millisecond})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if _, e = c.Poll(ctx); !errors.Is(e, ErrNotSubscribed) {
		t.Fatal(e)
	}
	if e = c.Subscribe(ctx, "topic"); e != nil {
		t.Fatal(e)
	}
	m, e := c.Poll(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if len(m.Blocks) != 1 || m.Offset.Version != 42 || m.Tables[0] != "table" {
		t.Fatal(m)
	}
	if e = c.Commit(ctx, m); e != nil {
		t.Fatal(e)
	}
	for {
		select {
		case flag := <-polled:
			if flag {
				return
			}
		case <-ctx.Done():
			t.Fatal("heartbeat never reported Poll")
		}
	}
}

// TestPollMetadata covers the answers a topic produces whenever its schema changed: a metadata record carries no
// rows but does advance the WAL position, so a consumer that refused them could never read the rows behind the
// DDL (processMqRsp, clientTmq.c:1851-1865).
func TestPollMetadata(t *testing.T) {
	s, e := faked.New(faked.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	host, portText, e := net.SplitHostPort(s.Addr())
	if e != nil {
		t.Fatal(e)
	}
	port, _ := strconv.Atoi(portText)
	retrieve := retrieveFixture(t)
	s.SetHandler(msgtype.MndTmqSubscribe, func(r *faked.Request) faked.Response { return faked.OK(nil) })
	s.SetHandler(msgtype.MndTmqAskEp, func(r *faked.Request) faked.Response {
		q, _ := proto.DecodeAskEpReq(r.Body)
		body, e := proto.EncodeAskEpRsp(&proto.AskEpRsp{Head: proto.MqRspHead{Type: proto.MqEpRsp, ConsumerID: q.ConsumerID, Epoch: 1},
			Topics: []proto.SubTopicEp{{Topic: "1.topic", DB: "1.db", Vgs: []proto.SubVgEp{{VgID: 3, EpSet: transport.EpSet{Eps: []transport.Ep{{FQDN: host, Port: uint16(port)}}}}}}}}, true)
		if e != nil {
			t.Error(e)
		}
		return faked.OK(body)
	})
	const walEnd = 70
	var answers int32
	resumed := make(chan int64, 8)
	s.SetHandler(msgtype.VndTmqConsume, func(r *faked.Request) faked.Response {
		q, e := proto.DecodePollReq(r.Body, true)
		if e != nil {
			t.Error(e)
		}
		select {
		case resumed <- q.ReqOffset.Version:
		default:
		}
		head := proto.MqRspHead{ConsumerID: q.ConsumerID, Epoch: q.Epoch, WalEndVer: walEnd}
		var body []byte
		switch atomic.AddInt32(&answers, 1) {
		case 1:
			head.Type = proto.MqPollMeta
			m := &proto.MetaRsp{RspOffset: proto.LogOffsetAt(11), ResMsgType: int16(msgtype.VndAlterStb), Meta: []byte{0x64, 0x07}}
			body = append(head.Encode(), m.Encode()...)
		case 2:
			head.Type = proto.MqPollBatchMeta
			b := &proto.BatchMetaRsp{RspOffset: proto.LogOffsetAt(23), Metas: []proto.MetaRsp{
				{RspOffset: proto.LogOffsetAt(21), ResMsgType: int16(msgtype.VndCreateStb), Meta: []byte{0x01}},
				{RspOffset: proto.LogOffsetAt(23), ResMsgType: int16(msgtype.VndDropTable), Meta: []byte{0x02}}}}
			body = append(head.Encode(), b.Encode()...)
		default:
			head.Type = proto.MqPollData
			d := proto.DataRsp{ReqOffset: q.ReqOffset, RspOffset: proto.LogOffsetAt(42), BlockNum: 1, WithTbName: true,
				Blocks: []proto.DataBlock{{Data: retrieve, TableName: "table"}}}
			data, de := d.Encode()
			if de != nil {
				t.Error(de)
			}
			body = append(head.Encode(), data...)
		}
		return faked.OK(body)
	})
	committed := make(chan int64, 8)
	s.SetHandler(msgtype.VndTmqCommitOffset, func(r *faked.Request) faked.Response {
		q, e := proto.DecodeCommitOffsetReq(r.Body)
		if e != nil {
			t.Error(e)
			return faked.OK(nil)
		}
		select {
		case committed <- q.Offset.Version:
		default:
		}
		return faked.OK(nil)
	})
	hb := make(chan *proto.MqHbReq, 8)
	s.SetHandler(msgtype.MndTmqHb, func(r *faked.Request) faked.Response {
		q, e := proto.DecodeMqHbReq(r.Body)
		if e != nil {
			t.Error(e)
		}
		select {
		case hb <- q:
		default:
		}
		return faked.OK((&proto.MqHbRsp{}).Encode())
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, e := Open(ctx, Config{Endpoints: []string{s.Addr()}, ServerVersion: s.Version().Text, GroupID: "group",
		Password: faked.DefaultPassword, HeartbeatInterval: 20 * time.Millisecond})
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = c.Subscribe(ctx, "topic"); e != nil {
		t.Fatal(e)
	}

	m, e := c.Poll(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if len(m.Metas) != 1 || m.Metas[0].MsgType != msgtype.VndAlterStb || m.Offset.Version != 11 || m.DB != "1.db" || len(m.Blocks) != 0 {
		t.Fatalf("meta message: %+v %+v", m.Metas, m.Offset)
	}
	if e = c.Commit(ctx, m); e != nil {
		t.Fatal(e)
	}
	if v := <-committed; v != 11 {
		t.Fatalf("committed a metadata message at %d", v)
	}

	m, e = c.Poll(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if len(m.Metas) != 2 || m.Metas[0].MsgType != msgtype.VndCreateStb || m.Metas[1].MsgType != msgtype.VndDropTable {
		t.Fatalf("batch meta: %+v", m.Metas)
	}
	if m.Offset.Version != 23 {
		t.Fatalf("batch position %d, want the offset after the whole batch", m.Offset.Version)
	}

	m, e = c.Poll(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if len(m.Blocks) != 1 || m.Offset.Version != 42 {
		t.Fatalf("data after metadata: blocks=%d offset=%+v", len(m.Blocks), m.Offset)
	}
	rows := int64(m.Blocks[0].Rows())
	// Every answer moves the read position, including one that carried no rows at all: the first request names
	// the reset directive, the ones after it the offsets the metadata answers returned.
	for i, want := range []int64{0, 11, 23} {
		select {
		case v := <-resumed:
			if v != want {
				t.Fatalf("poll %d asked for %d, want %d", i, v, want)
			}
		case <-ctx.Done():
			t.Fatalf("missing the poll from %d", want)
		}
	}
	for {
		select {
		case q := <-hb:
			if len(q.Topics) != 1 || len(q.Topics[0].Rows) != 1 {
				continue
			}
			got := q.Topics[0].Rows[0]
			if got.Rows != rows || got.Offset.Version != 42 || got.Ever != walEnd+1 {
				t.Fatalf("report rows=%d offset=%d ever=%d, want %d/42/%d", got.Rows, got.Offset.Version, got.Ever, rows, walEnd+1)
			}
			return
		case <-ctx.Done():
			t.Fatal("heartbeat never reported the metadata positions")
		}
	}
}
