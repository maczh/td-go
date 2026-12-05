package proto

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

func TestLegacyConnDo(t *testing.T) {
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
		h, e := readLegacyHeader(c)
		if e != nil {
			done <- e
			return
		}
		body := make([]byte, int(h.MsgLen)-LegacyRPCHeaderLen)
		if _, e = io.ReadFull(c, body); e != nil {
			done <- e
			return
		}
		h.MsgType++
		h.MsgLen = LegacyRPCHeaderLen + 2
		_, e = c.Write(append(EncodeLegacyRPCHeader(h), []byte("ok")...))
		done <- e
	}()
	c, err := DialLegacy(context.Background(), ln.Addr().String(), "root")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	h, body, err := c.Do(context.Background(), LegacyRequest{MsgType: 7, Body: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	if h.MsgType != 8 || string(body) != "ok" {
		t.Fatalf("response type=%d body=%q", h.MsgType, body)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestDialLegacyContextCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	if _, err := DialLegacy(ctx, "127.0.0.1:1", "root"); err == nil {
		t.Fatal("cancelled legacy dial succeeded")
	}
}

func TestLegacyConnQueryEmpty(t *testing.T) {
	var c LegacyConn
	if _, err := c.QueryLegacy(context.Background(), nil); err == nil {
		t.Fatal("empty legacy query accepted")
	}
}

func TestLegacyConnQueryTooLarge(t *testing.T) {
	var c LegacyConn
	if _, err := c.QueryLegacy(context.Background(), make([]byte, 16<<20+1)); err == nil {
		t.Fatal("oversized legacy query accepted")
	}
}
