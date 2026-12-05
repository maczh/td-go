package proto_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"github.com/maczh/td-go/v2/internal/faked"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/wire"
	"strings"
	"testing"
	"time"
)

func TestSCRAMEarlyDoneDoesNotConnect(t *testing.T) {
	s, e := faked.New(faked.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	s.SetHandler(msgtype.MndAuthSasl, func(r *faked.Request) faked.Response {
		enc := wire.NewEncoder()
		enc.Start()
		enc.CStr("server-id")
		enc.I8(1)
		enc.Binary(nil)
		enc.CStr("unverified-token")
		enc.End()
		return faked.OK(enc.Bytes())
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	c, _, e := proto.Dial(ctx, s.Addr(), proto.ConnectReq{SCRAM: true, User: faked.DefaultUser, Password: faked.DefaultPassword, ServerVersion: s.Version().Text})
	if c != nil {
		c.Close()
	}
	if e == nil {
		t.Fatal("accepted unverified server")
	}
	if n := len(s.RequestsOfType(msgtype.MndConnect)); n != 0 {
		t.Fatalf("sent %d CONNECTs", n)
	}
}

func TestSCRAMHandshakeCarriesVerifiedToken(t *testing.T) {
	s, e := faked.New(faked.Config{})
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	var first, server string
	round := 0
	hmac256 := func(key []byte, text string) []byte {
		h := hmac.New(sha256.New, key)
		h.Write([]byte(text))
		return h.Sum(nil)
	}
	s.SetHandler(msgtype.MndAuthSasl, func(r *faked.Request) faked.Response {
		d := wire.NewDecoder(r.Body)
		d.Start()
		mech, user, id, version := d.CStr(), d.CStr(), d.CStr(), d.CStr()
		payload := d.Binary()
		d.End()
		if d.Err() != nil || mech != "SCRAM-SHA-256" || user != faked.DefaultUser || version != s.Version().Text {
			t.Error("bad SASL framing")
		}
		decoded, e := base64.StdEncoding.DecodeString(strings.TrimSuffix(string(payload), "\x00"))
		if e != nil {
			t.Error(e)
		}
		enc := wire.NewEncoder()
		enc.Start()
		enc.CStr("server-id")
		if round == 0 {
			if id != "" || !strings.HasPrefix(string(decoded), "n,,n=root,r=") {
				t.Error("bad first step")
			}
			first = string(decoded)[3:]
			nonce := strings.Split(first, ",r=")[1]
			server = "r=" + nonce + "server,s=c2FsdA==,i=4096"
			enc.I8(0)
			enc.Binary([]byte(base64.StdEncoding.EncodeToString([]byte(server))))
			enc.CStr("")
		} else {
			final := string(decoded)
			at := strings.LastIndex(final, ",p=")
			if at < 0 {
				t.Fatal("missing proof")
			}
			auth := first + "," + server + "," + final[:at]
			password := proto.PassHash(faked.DefaultPassword)[:31]
			u := hmac256([]byte(password), "salt\x00\x00\x00\x01")
			key := append([]byte(nil), u...)
			for i := 1; i < 4096; i++ {
				u = hmac256([]byte(password), string(u))
				for j := range key {
					key[j] ^= u[j]
				}
			}
			clientKey := hmac256(key, "Client Key")
			stored := sha256.Sum256(clientKey)
			sig := hmac256(stored[:], auth)
			for j := range clientKey {
				clientKey[j] ^= sig[j]
			}
			if final[at+3:] != base64.StdEncoding.EncodeToString(clientKey) {
				t.Error("client proof does not use TDengine's 31-byte password hash")
			}
			verifier := base64.StdEncoding.EncodeToString(hmac256(hmac256(key, "Server Key"), auth))
			enc.I8(1)
			enc.Binary([]byte(base64.StdEncoding.EncodeToString([]byte("v=" + verifier))))
			enc.CStr("one-time-token")
		}
		round++
		enc.End()
		return faked.OK(enc.Bytes())
	})
	s.SetHandler(msgtype.MndConnect, func(r *faked.Request) faked.Response {
		req, e := proto.DecodeConnectReq(r.Body)
		if e != nil || req.SASLToken != "one-time-token" || req.PassHash != "" {
			t.Error("CONNECT missing verified SASL token", e)
		}
		return faked.OK(proto.EncodeConnectRsp(&proto.ConnectRsp{Version: s.Version().Text}))
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, e := proto.Dial(ctx, s.Addr(), proto.ConnectReq{SCRAM: true, User: faked.DefaultUser, Password: faked.DefaultPassword, ServerVersion: s.Version().Text})
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	if round != 2 {
		t.Fatalf("%d SASL rounds", round)
	}
}
