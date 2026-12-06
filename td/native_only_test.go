package td

import (
	"context"
	"errors"
	"github.com/maczh/td-go/v3/internal/faked"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/transport"
	"testing"
	"time"
)

func TestOpenNativeWithoutAdapter(t *testing.T) {
	s, e := faked.New(faked.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	var gotDDL bool
	s.SetHandler(msgtype.MndCreateDb, func(req *faked.Request) faked.Response {
		gotDDL = req.Type == uint32(msgtype.MndCreateDb)
		return faked.OK(nil)
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	c, e := Open(ctx, Config{Native: []string{s.Addr()}, NativeVersion: s.Version().Text, User: faked.DefaultUser, Password: faked.DefaultPassword})
	if e != nil {
		t.Fatal(e)
	}
	if c.IsClosed() || c.ServerVersion() != s.Version().Text {
		t.Fatal("native session is unusable")
	}
	if _, e = c.Query(ctx, "select 1"); e == nil || errors.Is(e, ErrSQLRequiresAdapter) {
		t.Fatal(e)
	}
	if _, e = c.Exec(ctx, "create database d"); e != nil {
		t.Fatal(e)
	}
	if !gotDDL {
		t.Fatal("CREATE DATABASE did not use the native mnode request")
	}
	c.Close()
	if !c.IsClosed() {
		t.Fatal("session remained open")
	}
}

func TestNativeCompressionOnFirstAndLaterFrames(t *testing.T) {
	for _, ver := range []string{"3.3.6.0.community", faked.DefaultVersion} {
		t.Run(ver, func(t *testing.T) {
			s, e := faked.New(faked.Config{Version: ver})
			if e != nil {
				t.Fatal(e)
			}
			defer s.Close()
			s.SetHandler(msgtype.MndServerVersion, func(r *faked.Request) faked.Response { return faked.OK(r.Body) })
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			conn, e := transport.Dial(ctx, s.Addr(), transport.Config{User: faked.DefaultUser, Seal: s.Seal(), CompressThreshold: 1})
			if e != nil {
				t.Fatal(e)
			}
			defer conn.Close()
			body := make([]byte, 8192)
			for i := 0; i < 2; i++ {
				r, e := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndServerVersion), Body: body})
				if e != nil || len(r.Body) != len(body) {
					t.Fatal(e)
				}
			}
			reqs := s.RequestsOfType(msgtype.MndServerVersion)
			if len(reqs) != 2 {
				t.Fatal(len(reqs))
			}
			for i, r := range reqs {
				if !r.Header.Compressed || r.User != faked.DefaultUser {
					t.Fatalf("frame %d: %+v", i, r.Header)
				}
			}
		})
	}
}
