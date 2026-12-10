package td

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
)

// DefaultNativeHeartbeat is the interval the driver recommends for Config.NativeHeartbeat. Setting the
// field to zero, which is its zero value, sends no heartbeats at all -- so this constant exists to let a
// caller ask for the recommended interval without naming a number.
//
// The C client uses 1500ms (HEARTBEAT_INTERVAL, clientInt.h:44). That is the right number for what a
// heartbeat is for -- a KILL CONNECTION or a password change reaches an idle client within one tick -- and
// the wrong one for a driver whose sessions come from a pool: fifty idle sessions at 1.5s is thirty-three
// messages a second to the mnode, and nothing on the client side is waiting for the answer. Fifteen seconds
// bounds the same staleness at a latency an admin already lives with, at a twentieth of the traffic.
const DefaultNativeHeartbeat = 15 * time.Second

// hbRoundTimeout bounds one heartbeat round trip. The tick is background work with no caller holding a
// context, and a mnode that accepts a frame and never answers it must not leave a goroutine parked on a
// socket for the life of the process.
const hbRoundTimeout = 5 * time.Second

// processStart is when this process came up, which is what the C reports as the application's start time
// (SAppHbReq.startTime) and what SHOW CONNECTIONS turns into an uptime.
var processStart = time.Now()

// appID is the application id every report of this process carries. The C takes one from tGenIdPI64 while
// initialising the heartbeat manager (clientHb.c:2037); the mnode only groups connections by it, so what
// matters is that it is stable within a process and unlikely to collide with another process of the same
// binary, which a pid mixed with a boot-time fragment gives.
var appID = (int64(os.Getpid()) << 32) | int64(time.Now().UnixNano()&0xffff)

// hbRidSeq hands out each native connection's tscRid and hbReqSeq each batch's request id. The mnode
// echoes both and looks up neither (tmsg.h:6796), so a counter is enough -- but it has to be unique inside
// the process, because tscRid plus the connection type is the only thing a response is matched on.
var (
	hbRidSeq atomic.Int64
	hbReqSeq atomic.Int64
)

// hbLoop is the client half of the heartbeat: one goroutine per native connection, reporting that
// connection to the mnode on a timer and acting on the answer.
//
// The C runs one thread per application instance and batches every connection of that instance into a
// single message (clientHb.c:1830-1886). A nativeSession here *is* one connection -- its own CONNECT, its
// own connId, its own password version -- so each batch carries one report and the batching rule the C
// obeys still holds. What that shape buys is the lifecycle: the loop starts with the socket it reports on
// and ends when that socket goes, so there is no registry to keep in step with connections that came and
// went. A session that later gains a TMQ consumer registers it as a second report on the same loop.
//
// What it leaves out, and why:
//
//   - The keyed DB, TMQ and transaction payloads. The 3.3 query heartbeat does request
//     the password version through the user-auth key.
//   - The user-declared fields (userApp, userIp, connector info, the dual-stack address), which the C fills
//     from taos_set_connection_option (clientMain.c:485-518) and td-go has no equivalent of.
//   - The C's clock-skew refusal, which drops a reply whose svrTimestamp is more than
//     tsTimestampDeltaLimit -- 900s, tglobal.c:620 -- from the client's own clock (clientHb.c:885-890).
//     Nothing on this route sets a clock from the server's, so the check would only add a failure mode.
type hbLoop struct {
	n        *nativeSession
	interval time.Duration

	stop chan struct{}
	done chan struct{}
	once sync.Once
}

func newHbLoop(n *nativeSession, interval time.Duration) *hbLoop {
	return &hbLoop{n: n, interval: interval, stop: make(chan struct{}), done: make(chan struct{})}
}

// startHeartbeat brings the loop up after a handshake, when the caller asked for heartbeats at all. It runs
// under the session lock and does not replace a loop that is already running: a session that re-dials after
// a dropped socket keeps the goroutine it had, and that goroutine finds the new socket on its next tick.
func (n *nativeSession) startHeartbeat() {
	if n.cfg.NativeHeartbeat <= 0 || n.hb != nil || n.closed {
		return
	}
	h := newHbLoop(n, n.cfg.NativeHeartbeat)
	n.hb = h
	go h.run()
}

// run ticks until shutdown, and then leaves. A tick that cannot complete is not retried on the spot: the
// next tick is the retry, which is what keeps a dead mnode from turning into a tight error loop.
func (h *hbLoop) run() {
	defer close(h.done)
	t := time.NewTicker(h.interval)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case <-t.C:
			h.tick()
		}
	}
}

// shutdown stops the loop. It is safe to call twice and safe to call from the loop's own goroutine, which
// is what the kill branch does; wait is what closes the door behind it.
func (h *hbLoop) shutdown() {
	h.once.Do(func() { close(h.stop) })
}

// wait blocks until the loop's goroutine has left.
func (h *hbLoop) wait() { <-h.done }

// tick runs one heartbeat exchange. It holds the session lock only long enough to read state or to publish
// a change, never across the round trip: a heartbeat that delayed a write by a network latency would be
// worse than no heartbeat at all.
func (h *hbLoop) tick() {
	ctx, cancel := context.WithTimeout(context.Background(), hbRoundTimeout)
	defer cancel()
	req, conn, tail := h.prepare(ctx)
	if req == nil {
		return
	}
	body, err := req.Encode(tail)
	if err != nil {
		// The report is built only from state this package controls, so an unencodable report is a bug
		// rather than a condition. Skipping the tick is the mildest answer: the alternative is failing a
		// connection that is otherwise working.
		return
	}

	resp, err := conn.Do(ctx, &transport.Request{Type: uint32(msgtype.MndHeartbeat), Body: body})
	if err != nil {
		h.dropped(conn)
		return
	}
	if code := errs.FromWire(resp.Code); code != errs.Success {
		// The batch was refused. The C responds by marking the cluster offline (clientHb.c:904-912), which
		// is information this route has no use for: the next write discovers the same thing on its own.
		return
	}
	rsp, err := proto.DecodeHbBatchRsp(resp.Body)
	if err != nil {
		// A reply this driver cannot read says nothing about the connection, so it changes nothing. The
		// socket is still the mnode's own answer to a frame it accepted, which is the half that matters.
		return
	}
	if task := h.apply(conn, rsp); task != nil {
		_ = task.releaseTask()
	}
}

// prepare reads what a report needs and the socket to send it on. A nil report means there is nothing to do
// this tick: the session is closed, marked dead by an earlier answer, or has no connection yet.
func (h *hbLoop) prepare(ctx context.Context) (*proto.HbBatchReq, *transport.Conn, bool) {
	n := h.n
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || n.hbErr != nil {
		return nil, nil, false
	}
	if err := n.ensure(ctx); err != nil {
		return nil, nil, false
	}
	return &proto.HbBatchReq{
		ReqID: hbReqSeq.Add(1),
		Reqs:  []proto.HbReq{n.hbReport()},
	}, n.mnode, n.version.AtLeast34()
}

// hbReport is this connection's SClientHbReq, built under the session lock from the state the handshake
// left behind. The counters of the application block stay zero: the summary is what the mnode publishes in
// information_schema.app, and a driver that reported guesses there would be worse than one that reports
// nothing.
func (n *nativeSession) hbReport() proto.HbReq {
	query := &proto.HbQueryReq{ConnID: n.connID}
	n.queries.Range(func(_, value any) bool {
		desc := value.(*nativeFetchSource).activity.desc
		desc.Useconds = (time.Now().UnixMilli() - desc.StartTime) * 1000
		query.Descs = append(query.Descs, desc)
		return true
	})
	req := proto.HbReq{
		Key: proto.HbConnKey{TscRid: n.tscRid, Conn: proto.ConnTypeQuery},
		App: proto.HbApp{
			ID:        appID,
			PID:       int32(os.Getpid()), //nolint:gosec // a pid fits, and C stores it as int32 too
			Name:      n.app,
			StartTime: processStart.UnixMilli(),
		},
		// A connection with nothing running still reports itself, because connId is the half the mnode
		// answers to: it is how a KILL CONNECTION finds this session (mndProfile.c:976).
		Query:     query,
		ServerVer: n.version.Text,
		User:      n.tcfg.User,
		Token:     n.cfg.Token,
		PassVer:   n.passVer,
	}
	if !n.version.AtLeast34() && n.cfg.Token == "" {
		req.Info = []proto.HbKV{proto.HeartbeatUserAuth(n.tcfg.User)}
	}
	return req
}

// apply takes the answer for this connection out of the batch. The C looks the report up by key and ignores
// a response for a connection it does not have (clientHb.c:709-716); this has one connection, so the match
// is against its own rid.
func (h *hbLoop) apply(conn *transport.Conn, rsp *proto.HbBatchRsp) *nativeFetchSource {
	n := h.n
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed || n.mnode != conn {
		return nil
	}
	var mine *proto.HbRsp
	for i := range rsp.Rsps {
		if rsp.Rsps[i].Key.TscRid == n.tscRid && rsp.Rsps[i].Key.Conn == proto.ConnTypeQuery {
			mine = &rsp.Rsps[i]
			break
		}
	}
	if mine == nil {
		return nil
	}
	if !n.version.AtLeast34() {
		for _, info := range mine.Info {
			if info.Key != proto.HbKeyUserAuth {
				continue
			}
			version, err := proto.HeartbeatPasswordVersion(info.Value, n.tcfg.User)
			if err == nil && version > n.passVer {
				n.hbErr = fmt.Errorf("td: password changed after this session authenticated: %w", errs.MndAuthFailure)
				h.shutdown()
				return nil
			}
		}
	}
	q := mine.Query
	if q == nil {
		return nil
	}
	// The mnode's copy of the connection id wins: it recreates the object when a heartbeat arrives for a
	// connection it had freed, and the new id is the only one the next report will be recognised by
	// (mndProfile.c:987-1002, clientHb.c:737).
	n.connID = q.ConnID
	// Query-node endpoints are what libtaos feeds into its scheduler when it creates the
	// physical-plan job. Keep the mnode's latest copy under the native-session lock so the
	// native SQL path can choose a qnode without going through the adapter.
	n.qnodes = append(n.qnodes[:0], q.Qnodes...)
	if q.TotalDnodes > 1 && len(q.EpSet.Eps) != 0 && !q.EpSet.Equal(n.mgmt) {
		// A single-dnode cluster has nothing to move to, which is why the C only follows the answer when it
		// claims more than one dnode (clientHb.c:731).
		n.mgmt = q.EpSet
		clear(n.layouts)
		clear(n.metas)
	}
	switch q.Kill {
	case proto.KillConnAuth:
		// The account's password changed after this session authenticated. Every request from here is
		// refused with the authentication error rather than with whatever the server would say about a
		// connection it has already dropped (clientHb.c:755, and clientEnv.c:648-651 for the code).
		n.hbErr = fmt.Errorf("td: password changed after this session authenticated: %w", errs.MndAuthFailure)
		h.shutdown()
	case proto.KillConn:
		// KILL CONNECTION. The C closes the handle (clientHb.c:759), which is what forgetting the sockets
		// does here: the mnode has already dropped its side, so keeping the connection costs a row in
		// information_schema.connections and buys nothing.
		n.hbErr = fmt.Errorf("td: connection killed by the server: %w", errs.TscDisconnected)
		_ = n.forgetLocked()
		h.shutdown()
	}
	if q.KillRid != 0 {
		if value, ok := n.queries.Load(q.KillRid); ok {
			source := value.(*nativeFetchSource)
			source.activity.cancel(errs.TscQueryKilled)
			return source
		}
	}
	return nil
}

// dropped is the transport error path. Only the management socket is known to be at fault, and the caches
// stay: a heartbeat that could not reach the mnode says nothing about a vgroup connection that is working,
// and the next write re-dials and rebuilds them if it turns out to be wrong about that.
func (h *hbLoop) dropped(conn *transport.Conn) {
	n := h.n
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.mnode == conn {
		_ = conn.Close()
		n.mnode = nil
	}
}

// ReauthenticateNative starts a fresh native session after the mnode reports
// a password change. A failed handshake leaves the authentication failure
// in place so the caller can retry with updated credentials.
func (c *Client) ReauthenticateNative(ctx context.Context, password string) error {
	if c == nil || c.native == nil {
		return ErrNoNative
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n := c.native
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return ErrClosed
	}
	if !errors.Is(n.hbErr, errs.MndAuthFailure) {
		n.mu.Unlock()
		return errors.New("td: native session has no pending password change")
	}

	old := n.hb
	n.hb = nil
	previousPassword, previousError := n.cfg.Password, n.hbErr
	n.cfg.Password, n.hbErr = password, nil
	_ = n.forgetLocked()
	err := n.dial(ctx)
	if err != nil {
		n.cfg.Password, n.hbErr = previousPassword, previousError
	}
	n.mu.Unlock()
	if old != nil {
		old.shutdown()
		old.wait()
	}
	return err
}
