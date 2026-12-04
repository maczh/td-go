package tmq

import (
	"context"
	"errors"
	"github.com/maczh/td-go/errs"
	"github.com/maczh/td-go/internal/faked"
	"github.com/maczh/td-go/msgtype"
	"github.com/maczh/td-go/proto"
	"github.com/maczh/td-go/transport"
	"github.com/maczh/td-go/wire"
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
