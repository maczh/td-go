package proto

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v3/errs"
	"github.com/maczh/td-go/v3/msgtype"
	"github.com/maczh/td-go/v3/transport"
)

// processStart is what the C client reports as appInfo.startTime, the moment the
// library came up. It is only used for SHOW CONNECTIONS uptime.
var processStart = time.Now()

// Dial opens a native connection to addr and completes the CONNECT handshake,
// which is the only message the protocol requires before anything else can be
// sent: it establishes the session id, the account's password version, and the
// mnode endpoint set to redirect to.
//
// The caller owns the connection and must Close it. If the handshake fails the
// connection is already closed and the error explains why.
func Dial(ctx context.Context, addr string, req ConnectReq) (*transport.Conn, *ConnectRsp, error) {
	return DialConfig(ctx, addr, req, transport.Config{})
}

// DialConfig also applies socket timeouts and outbound compression to the management connection.
func DialConfig(ctx context.Context, addr string, req ConnectReq, cfg transport.Config) (*transport.Conn, *ConnectRsp, error) {
	ver, err := ParseVersion(req.ServerVersion)
	if err != nil {
		return nil, nil, err
	}
	if req.PID == 0 {
		req.PID = int32(os.Getpid()) //nolint:gosec // a pid fits, and C stores it as int32 too
	}
	if req.StartTime.IsZero() {
		req.StartTime = processStart
	}

	cfg.User = req.User
	cfg.Seal = ver.Seal()
	cfg.CompatVer = ver.CompatVer()
	if req.Token != "" {
		// A token authenticating connection carries the 128-byte identifier
		// field instead of the 24-byte user name.
		cfg.UseToken = true
		cfg.Identifier = req.Token
	}

	conn, err := transport.Dial(ctx, addr, cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("dial %s: %w", addr, err)
	}

	rsp, err := Handshake(ctx, conn, req)
	if err != nil {
		return nil, nil, errors.Join(err, conn.Close())
	}
	return conn, rsp, nil
}

// Handshake sends CONNECT on an already dialed connection. The first frame of a
// connection is what binds it to a user, so a connection may be handed a
// handshake only once.
func Handshake(ctx context.Context, conn *transport.Conn, req ConnectReq) (*ConnectRsp, error) {
	if req.PID == 0 {
		req.PID = int32(os.Getpid()) //nolint:gosec
	}
	if req.StartTime.IsZero() {
		req.StartTime = processStart
	}
	if req.SCRAM {
		token, err := authenticateSCRAM(ctx, conn, req)
		if err != nil {
			return nil, err
		}
		req.SASLToken = token
	}
	body, err := req.Encode()
	if err != nil {
		return nil, err
	}

	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndConnect), Body: body})
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if code := errs.FromWire(resp.Code); code != errs.Success {
		// The mnode says what it did not like: AUTH_FAILURE, a bad signature,
		// a version or edition mismatch. Pass it through unwrapped so callers
		// can errors.Is against the code.
		return nil, fmt.Errorf("connect refused: %w", code)
	}

	rsp, err := DecodeConnectRsp(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}
	if rsp.Version == "" {
		return rsp, nil
	}
	// The server says its own version string in the reply. Comparing it here
	// turns a guessed serverVersion into a clear message instead of a later
	// protocol error, and it costs two string parses.
	got, err := ParseVersion(rsp.Version)
	want, werr := ParseVersion(req.ServerVersion)
	if err != nil || werr != nil {
		return rsp, nil
	}
	if err := want.CompareTo(got); err != nil {
		return nil, err
	}
	return rsp, nil
}
