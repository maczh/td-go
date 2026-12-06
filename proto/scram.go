// SPDX-License-Identifier: AGPL-3.0-or-later
// SASL framing follows tSerializeSSaslStepReq/Rsp and clientImpl.c's
// doScramHandshake. The SCRAM calculation follows RFC 7677 and RFC 5802.
package proto

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wire"
)

var ErrSCRAM = errors.New("proto: SCRAM authentication failed")

type scramClient struct{ first, nonce, expected string }

func newSCRAM(user string) (*scramClient, error) {
	if user == "" || len(user) >= MaxUserLen || strings.ContainsRune(user, 0) {
		return nil, ErrSCRAM
	}
	nonce := make([]byte, 24)
	if _, e := rand.Read(nonce); e != nil {
		return nil, e
	}
	c := &scramClient{nonce: base64.RawStdEncoding.EncodeToString(nonce)}
	c.first = "n=" + strings.NewReplacer("=", "=3D", ",", "=2C").Replace(user) + ",r=" + c.nonce
	return c, nil
}
func scramAttrs(s string) (map[string]string, error) {
	out := make(map[string]string)
	for _, part := range strings.Split(s, ",") {
		if len(part) < 3 || part[1] != '=' || out[part[:1]] != "" {
			return nil, ErrSCRAM
		}
		out[part[:1]] = part[2:]
	}
	if _, ok := out["m"]; ok {
		return nil, ErrSCRAM
	}
	return out, nil
}
func mac(key []byte, s string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(s))
	return h.Sum(nil)
}
func (c *scramClient) challenge(server, password string) (string, error) {
	a, e := scramAttrs(server)
	if e != nil {
		return "", e
	}
	if !strings.HasPrefix(a["r"], c.nonce) || len(a["r"]) <= len(c.nonce) {
		return "", ErrSCRAM
	}
	salt, e := base64.StdEncoding.DecodeString(a["s"])
	if e != nil || len(salt) == 0 || len(salt) > 1024 {
		return "", ErrSCRAM
	}
	iter, e := strconv.Atoi(a["i"])
	if e != nil || iter < 4096 || iter > 1000000 {
		return "", ErrSCRAM
	}
	// PBKDF2-HMAC-SHA-256, one 32-byte block.
	u := mac([]byte(password), string(salt)+"\x00\x00\x00\x01")
	key := append([]byte(nil), u...)
	for i := 1; i < iter; i++ {
		u = mac([]byte(password), string(u))
		for j := range key {
			key[j] ^= u[j]
		}
	}
	clientKey := mac(key, "Client Key")
	stored := sha256.Sum256(clientKey)
	final := "c=biws,r=" + a["r"]
	auth := c.first + "," + server + "," + final
	signature := mac(stored[:], auth)
	proof := make([]byte, len(clientKey))
	for j := range proof {
		proof[j] = clientKey[j] ^ signature[j]
	}
	c.expected = base64.StdEncoding.EncodeToString(mac(mac(key, "Server Key"), auth))
	return final + ",p=" + base64.StdEncoding.EncodeToString(proof), nil
}
func (c *scramClient) verify(final string) error {
	a, e := scramAttrs(final)
	if e != nil {
		return e
	}
	if c.expected == "" || a["e"] != "" || !hmac.Equal([]byte(a["v"]), []byte(c.expected)) {
		return ErrSCRAM
	}
	return nil
}

// authenticateSCRAM returns the one-time token CONNECT must carry. TDengine
// uses the first 31 bytes of the hexadecimal MD5 as the SCRAM password, matching
// tstrncpy(scramPass, auth, TSDB_PASSWORD_LEN) in the reference client.
func authenticateSCRAM(ctx context.Context, conn *transport.Conn, req ConnectReq) (string, error) {
	c, e := newSCRAM(req.User)
	if e != nil {
		return "", e
	}
	authID := ""
	out := "n,," + c.first
	for round := 0; round < 2; round++ {
		enc := wire.NewEncoder()
		enc.Start()
		enc.CStr("SCRAM-SHA-256")
		enc.CStr(req.User)
		enc.CStr(authID)
		enc.CStr(req.ServerVersion)
		enc.Binary(append([]byte(base64.StdEncoding.EncodeToString([]byte(out))), 0))
		enc.End()
		r, e := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndAuthSasl), Body: enc.Bytes()})
		if e != nil {
			return "", e
		}
		if code := errs.FromWire(r.Code); code != 0 {
			return "", fmt.Errorf("SASL: %w", code)
		}
		d := wire.NewDecoder(r.Body)
		d.Start()
		id := d.CStr()
		done := d.I8()
		data := d.Binary()
		token := d.CStr()
		d.End()
		if e = d.Err(); e != nil {
			return "", e
		}
		if id == "" || len(id) > 128 || (authID != "" && authID != id) {
			return "", ErrSCRAM
		}
		authID = id
		decoded, e := base64.StdEncoding.DecodeString(strings.TrimSuffix(string(data), "\x00"))
		if e != nil {
			return "", ErrSCRAM
		}
		if done != 0 {
			if round != 1 || token == "" || len(token) >= MaxTokenLen {
				return "", ErrSCRAM
			}
			if e = c.verify(string(decoded)); e != nil {
				return "", e
			}
			return token, nil
		}
		if round != 0 {
			return "", ErrSCRAM
		}
		hash := PassHash(req.Password)
		out, e = c.challenge(string(decoded), hash[:31])
		if e != nil {
			return "", e
		}
	}
	return "", ErrSCRAM
}
