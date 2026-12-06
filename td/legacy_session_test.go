package td

import (
	"context"
	"io"
	"net"
	"testing"

	"github.com/maczh/td-go/v2/proto"
)

func TestLegacySessionClosed(t *testing.T) {
	var s *legacySession
	if err := s.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.query(context.Background(), []byte{1}); err == nil {
		t.Fatal("query on nil legacy session succeeded")
	}
	if _, err := s.fetch(context.Background(), 0, 1, false); err == nil {
		t.Fatal("fetch on nil legacy session succeeded")
	}
	if _, err := s.heartbeat(context.Background()); err == nil {
		t.Fatal("heartbeat on nil legacy session succeeded")
	}
	if _, err := s.connect(context.Background(), proto.LegacyConnectReq{}); err == nil {
		t.Fatal("connect on nil legacy session succeeded")
	}
}

func TestLegacySessionConnect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	done := make(chan error, 1)
	go func() {
		c, e := ln.Accept()
		if e != nil {
			done <- e
			return
		}
		defer c.Close()
		b := make([]byte, proto.LegacyRPCHeaderLen)
		if _, e = io.ReadFull(c, b); e != nil {
			done <- e
			return
		}
		h, e := proto.DecodeLegacyRPCHeader(b)
		if e != nil {
			done <- e
			return
		}
		body := make([]byte, int(h.MsgLen)-proto.LegacyRPCHeaderLen)
		if _, e = io.ReadFull(c, body); e != nil {
			done <- e
			return
		}
		rsp := make([]byte, proto.LegacyConnectRspLen)
		rsp[12] = '2'
		h.MsgType = proto.LegacyMsgConnectRsp
		h.MsgLen = int32(proto.LegacyRPCHeaderLen + len(rsp))
		_, e = c.Write(append(proto.EncodeLegacyRPCHeader(h), rsp...))
		done <- e
	}()
	s, err := openLegacySession(context.Background(), ln.Addr().String(), "root")
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	r, err := s.connect(context.Background(), proto.LegacyConnectReq{DB: "demo"})
	if err != nil || r.ServerVersion != "2" {
		t.Fatalf("rsp=%+v err=%v", r, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
