package proto

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/errs"
)

func TestLegacyInFlightCancellationDiscardsConnection(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	c := &LegacyConn{c: client, connected: true}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	read := make(chan error, 1)
	go func() {
		_, err := readLegacyHeader(server)
		read <- err
		cancel()
	}()
	if _, _, err := c.Do(ctx, LegacyRequest{MsgType: LegacyMsgFetch}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled in-flight request returned %v", err)
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	if c.Connected() {
		t.Fatal("connection remained usable after an interrupted exchange")
	}
}

func TestLegacyFetchFreeAcknowledgement(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	c := &LegacyConn{c: client, connected: true}
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		h, err := readLegacyHeader(server)
		if err != nil {
			done <- err
			return
		}
		body := make([]byte, LegacyRetrieveReqLen)
		if _, err := io.ReadFull(server, body); err != nil {
			done <- err
			return
		}
		req, err := DecodeLegacyRetrieveReq(body)
		if err != nil || h.MsgType != LegacyMsgFetch || req.Free != 1 || req.VGroup != 3 || req.QHandle != 42 {
			done <- fmt.Errorf("unexpected free request: header=%+v body=%+v error=%v", h, req, err)
			return
		}
		h.MsgType++
		h.MsgLen = LegacyRPCHeaderLen
		h.Code = int32(errs.TscQueryCancelled)
		_, err = server.Write(EncodeLegacyRPCHeader(h))
		done <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.FetchLegacy(ctx, 3, 42, true); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestLegacyFetchFreeStaleHandleAcknowledgement(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	c := &LegacyConn{c: client, connected: true}
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		h, err := readLegacyHeader(server)
		if err != nil {
			done <- err
			return
		}
		body := make([]byte, LegacyRetrieveReqLen)
		if _, err := io.ReadFull(server, body); err != nil {
			done <- err
			return
		}
		req, err := DecodeLegacyRetrieveReq(body)
		if err != nil || h.MsgType != LegacyMsgFetch || req.Free != 1 || req.VGroup != 3 || req.QHandle != 42 {
			done <- fmt.Errorf("unexpected stale-handle release: header=%+v body=%+v error=%v", h, req, err)
			return
		}
		h.MsgType++
		h.MsgLen = LegacyRPCHeaderLen
		h.Code = int32(errs.QryInvalidQhandle)
		_, err = server.Write(EncodeLegacyRPCHeader(h))
		done <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.FetchLegacy(ctx, 3, 42, true); err != nil {
		t.Fatalf("free of already stale handle returned %v, want nil", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestLegacyFetchPreservesTopologyErrorCode(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	c := &LegacyConn{c: client, connected: true}
	done := make(chan error, 1)
	go func() {
		defer server.Close()
		h, err := readLegacyHeader(server)
		if err != nil {
			done <- err
			return
		}
		body := make([]byte, LegacyRetrieveReqLen)
		if _, err := io.ReadFull(server, body); err != nil {
			done <- err
			return
		}
		req, err := DecodeLegacyRetrieveReq(body)
		if err != nil || h.MsgType != LegacyMsgFetch || req.Free != uint16(legacyQueryTypeTablePrj) || req.VGroup != 3 || req.QHandle != 42 {
			done <- fmt.Errorf("unexpected topology-error fetch: header=%+v body=%+v error=%v", h, req, err)
			return
		}
		h.MsgType++
		h.MsgLen = LegacyRPCHeaderLen
		h.Code = int32(errs.VndInvalidVgroupId)
		_, err = server.Write(EncodeLegacyRPCHeader(h))
		done <- err
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.FetchLegacy(ctx, 3, 42, false); err == nil {
		t.Fatal("FetchLegacy succeeded after a topology error")
	} else {
		var rpcErr *LegacyRPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != int32(errs.VndInvalidVgroupId) {
			t.Fatalf("FetchLegacy error = %v, want VND_INVALID_VGROUP_ID LegacyRPCError", err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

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
