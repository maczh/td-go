package td

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/faked"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
)

// The heartbeat loop against a fake taosd. The codecs are pinned by proto's golden tests; what is pinned
// here is the wiring: that a session reports the connection the handshake gave it, that the answer's
// instructions are obeyed, that the loop goes when the session goes, and that a session which never asked
// for a heartbeat stays quiet.
//
// The loop runs on its own clock, so these tests wait for conditions rather than sleeping a fixed time and
// then looking: a fixed sleep is what makes an asynchronous test pass by waiting too long. The tick is
// 20ms, so "did the next report carry the new value" is a question answerable inside a second. Nothing here
// depends on DefaultNativeHeartbeat, because the interval is a Config field.

// hbEnv is one fake taosd plus the native session pointed at it.
type hbEnv struct {
	t        *testing.T
	cfg      faked.Config
	interval time.Duration
	setup    func(*faked.Server) *faked.Database
	addr     string

	s *faked.Server
	n *nativeSession
}

func startHb(t *testing.T, fc faked.Config, interval time.Duration, setup func(*faked.Server) *faked.Database) *hbEnv {
	t.Helper()
	e := &hbEnv{t: t, cfg: fc, interval: interval, setup: setup, addr: freeAddr(t)}
	e.listen()
	t.Cleanup(e.close)
	return e
}

func (e *hbEnv) listen() {
	e.t.Helper()
	s, err := faked.Listen(e.addr, e.cfg)
	if err != nil {
		e.t.Fatalf("faked: listen %s: %v", e.addr, err)
	}
	e.s = s
	e.setup(s)
	if e.n == nil {
		ver := e.cfg.Version
		if ver == "" {
			ver = faked.DefaultVersion
		}
		e.n = newNativeSession(Config{
			User: faked.DefaultUser, Password: faked.DefaultPassword, NativeHeartbeat: e.interval,
		}, []string{e.addr}, ver)
	}
	e.t.Cleanup(func() { _ = s.Close() })
}

// restart stands a new taosd back up at the address the session already holds, which is the only way to ask
// whether a loop that lost its socket recovers.
func (e *hbEnv) restart() {
	e.t.Helper()
	if err := e.s.Close(); err != nil {
		e.t.Fatalf("faked: close: %v", err)
	}
	e.listen()
}

// close stops the session and the server, and reports a Close that will not return: the loop is joined
// there, so a goroutine that outlives its session fails here instead of leaking quietly.
func (e *hbEnv) close() {
	done := make(chan struct{})
	go func() {
		_ = e.n.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		e.t.Error("nativeSession.Close did not return; a heartbeat goroutine outlived its session")
	}
}

func (e *hbEnv) ctx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	e.t.Cleanup(cancel)
	return ctx
}

// dial brings the management connection up, which is what a first write does.
func (e *hbEnv) dial() {
	e.t.Helper()
	n := e.n
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.ensure(e.ctx()); err != nil {
		e.t.Fatalf("native dial: %v", err)
	}
}

// useApp renames the application, which a caller does through Config.App before the session dials.
func (e *hbEnv) useApp(name string) {
	e.t.Helper()
	e.n.mu.Lock()
	defer e.n.mu.Unlock()
	e.n.cfg.App = name
	e.n.app = name
}

type hbState struct {
	rid    int64
	connID uint32
	mgmt   transport.EpSet
	err    error
	loop   *hbLoop
	live   bool
}

// state reads what the loop writes, under the session lock.
func (e *hbEnv) state() hbState {
	e.t.Helper()
	n := e.n
	n.mu.Lock()
	defer n.mu.Unlock()
	return hbState{rid: n.tscRid, connID: n.connID, mgmt: n.mgmt, err: n.hbErr, loop: n.hb, live: n.mnode != nil}
}

// until polls a condition on the loop's clock.
func (e *hbEnv) until(d time.Duration, what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(d)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("no %s within %s", what, d)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// batches is how many heartbeats the current fake has received.
func (e *hbEnv) batches() int {
	e.t.Helper()
	return len(e.s.RequestsOfType(msgtype.MndHeartbeat))
}

// waitBatches blocks until the fake has been sent count heartbeats.
func (e *hbEnv) waitBatches(count int) {
	e.t.Helper()
	if _, err := e.s.WaitForType(msgtype.MndHeartbeat, count, 3*time.Second); err != nil {
		e.t.Fatal(err)
	}
}

// batch decodes the nth heartbeat, which only works if the frame had the shape that server reads -- so
// taking the decode for granted is itself an assertion about the generation.
func (e *hbEnv) batch(i int) *proto.HbBatchReq {
	e.t.Helper()
	got := e.s.RequestsOfType(msgtype.MndHeartbeat)
	if i >= len(got) {
		e.t.Fatalf("the fake saw %d heartbeats, wanted at least %d", len(got), i+1)
	}
	batch, err := proto.DecodeHbBatchReq(got[i].Body, e.n.version.AtLeast34())
	if err != nil {
		e.t.Fatalf("decoding heartbeat %d: %v", i, err)
	}
	return batch
}

// TestHeartbeatReportsItsConnection is the point of the loop: the mnode learns that this connection exists,
// with the id it handed out and the password version the client authenticated at.
func TestHeartbeatReportsItsConnection(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			fc := rel.cfg
			fc.PassVer = 3
			e := startHb(t, fc, 20*time.Millisecond, wideDB)
			st := e.dialAndReport()

			batch := e.batch(0)
			if len(batch.Reqs) != 1 {
				t.Fatalf("a session reports %d connections, want 1", len(batch.Reqs))
			}
			if batch.ReqID == 0 {
				t.Error("ReqID is zero; the C takes a generated id so a batch can be traced")
			}
			r := batch.Reqs[0]
			if r.Key.Conn != proto.ConnTypeQuery {
				t.Errorf("conn type = %d, want QUERY", r.Key.Conn)
			}
			if r.Key.TscRid != st.rid {
				t.Errorf("tscRid = %d, the session calls itself %d", r.Key.TscRid, st.rid)
			}
			if r.Query == nil {
				t.Fatal("a QUERY report carries no query block, so the mnode has no connId to answer")
			}
			if r.Query.ConnID != st.connID {
				t.Errorf("reported connId = %d, the handshake said %d", r.Query.ConnID, st.connID)
			}
			if r.Query.ConnID == 0 {
				t.Error("the report carries no connId at all")
			}
			// Everything from passVer onward exists only in a 3.4 report: the older serializer stops after
			// userApp (ver-3.3.6.0's tmsg.c:246), so a 3.3 mnode learns who is connecting from the header's
			// user field and nothing else. Asserting the split here is what keeps the encoder honest about
			// which tail it wrote.
			tail := e.n.version.AtLeast34()
			if got := r.PassVer; tail != (got == fc.PassVer) {
				t.Errorf("passVer = %d on a %s report, want %d when the field exists and -1 when it does not",
					got, map[bool]string{true: "3.4", false: "3.3"}[tail], fc.PassVer)
			}
			if tail {
				if r.User != faked.DefaultUser {
					t.Errorf("user = %q, want %q", r.User, faked.DefaultUser)
				}
				if r.ServerVer != e.n.version.Text {
					t.Errorf("server version = %q, the session dials as %q", r.ServerVer, e.n.version.Text)
				}
			} else {
				if r.User != "" || r.ServerVer != "" || r.Token != "" {
					t.Errorf("a 3.3 report carries user %q, version %q, token %q", r.User, r.ServerVer, r.Token)
				}
				if reqs := e.s.RequestsOfType(msgtype.MndHeartbeat); reqs[0].User != faked.DefaultUser {
					t.Errorf("the header's user field is %q, which is all a 3.3 mnode has to go on", reqs[0].User)
				}
			}
			if r.App.ID != appID {
				t.Errorf("appId = %d, this process says %d", r.App.ID, appID)
			}
			if want := int32(os.Getpid()); r.App.PID != want { //nolint:gosec // a pid fits in int32
				t.Errorf("app pid = %d, want %d", r.App.PID, want)
			}
			// Config.App is empty here, so the report has to agree with what CONNECT sent, which proto
			// resolves to its own default name.
			if r.App.Name != proto.DefaultAppName {
				t.Errorf("app name = %q, want %q", r.App.Name, proto.DefaultAppName)
			}
			if age := time.Since(time.UnixMilli(r.App.StartTime)); age < 0 || age > time.Minute {
				t.Errorf("app start time is %v old; the process started moments ago", age)
			}
			// The fields the driver has no answer for yet must stay empty rather than be guessed: an
			// invented user IP or connector string lands in information_schema as if the operator set it.
			if !e.s.Version().AtLeast34() {
				want := proto.HeartbeatUserAuth(faked.DefaultUser)
				if len(r.Info) != 1 || r.Info[0].Key != want.Key || !bytes.Equal(r.Info[0].Value, want.Value) {
					t.Errorf("legacy heartbeat auth info = %v, want user auth version request", r.Info)
				}
			} else if len(r.Info) != 0 {
				t.Errorf("3.4 heartbeat has unexpected keyed info: %v", r.Info)
			}
			if r.UserIP != 0 || r.UserApp != "" || r.ConnInfo != "" || r.DualIP != (proto.HbIPRange{}) {
				t.Error("a report filled in a user-declared field td-go has no value for")
			}
			if r.App.Summary != (proto.HbSummary{}) {
				t.Error("the application counters are reported before anything counts them")
			}
		})
	}
}

// dialAndReport dials, waits for the first heartbeat, and returns the session state that report was built
// from.
func (e *hbEnv) dialAndReport() hbState {
	e.t.Helper()
	e.dial()
	e.waitBatches(1)
	return e.state()
}

// TestHeartbeatAgreesWithHandshake: the application a connection reports has to be the application it
// connected as, or information_schema.app groups one client under two names.
func TestHeartbeatAgreesWithHandshake(t *testing.T) {
	e := startHb(t, faked.Config{Version: faked.DefaultVersion}, 20*time.Millisecond, wideDB)
	e.useApp("loader")
	e.dialAndReport()

	reqs := e.s.RequestsOfType(msgtype.MndConnect)
	if len(reqs) != 1 {
		t.Fatalf("%d CONNECT requests, want 1", len(reqs))
	}
	fields, err := proto.DecodeConnectReq(reqs[0].Body)
	if err != nil {
		t.Fatalf("decoding the handshake: %v", err)
	}
	got := e.batch(0).Reqs[0].App.Name
	if fields.App != got {
		t.Errorf("CONNECT says app %q, the heartbeat reports %q", fields.App, got)
	}
	if got != "loader" {
		t.Errorf("app name = %q, want the configured one", got)
	}
}

// TestHeartbeatAdoptsAnswer covers what the mnode can tell a client that is sitting idle: the connection id
// it assigned, and the endpoints the mnode moved to.
func TestHeartbeatAdoptsAnswer(t *testing.T) {
	moved := transport.EpSet{InUse: 1, Eps: []transport.Ep{
		{FQDN: "old-1", Port: 6030}, {FQDN: "new-1", Port: 6030}, {FQDN: "new-2", Port: 6030},
	}}
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			fc := rel.cfg
			fc.DnodeNum = 1
			e := startHb(t, fc, 20*time.Millisecond, wideDB)
			e.dialAndReport()
			before := e.state().mgmt
			queryNodes := []proto.HbQnodeLoad{{NodeID: 17, EpSet: moved, Load: 23}}

			e.s.SetHb(faked.HbPolicy{ConnID: 4242, EpSet: &moved, Dnodes: 3, QueryNodes: queryNodes})
			e.waitBatches(2)
			e.until(2*time.Second, "an adopted answer", func() bool {
				s := e.state()
				e.n.mu.Lock()
				defer e.n.mu.Unlock()
				return s.connID == 4242 && s.mgmt.Equal(moved) && len(e.n.qnodes) == 1 &&
					e.n.qnodes[0].NodeID == 17 && e.n.qnodes[0].Load == 23 && e.n.qnodes[0].EpSet.Equal(moved)
			})

			// The next report carries the id the server answered with, which is the only way a connection
			// object the mnode recreated stays recognisable (mndProfile.c:987-1002).
			e.waitBatches(3)
			if got := e.batch(2).Reqs[0].Query.ConnID; got != 4242 {
				t.Errorf("the next report carries connId %d, want the one the server answered with", got)
			}

			// One dnode has nowhere to move to, and the C only follows an answer that claims more than one
			// (clientHb.c:731). The answer to a request that arrived just before SetHb is still on the wire
			// when the policy changes, so let a few batches go by under the new one before moving the
			// endpoints back; only then can "it stays put" mean "the 1-dnode answer was ignored".
			e.s.SetHb(faked.HbPolicy{EpSet: &moved, Dnodes: 1})
			e.waitBatches(6)
			time.Sleep(60 * time.Millisecond)
			e.n.mu.Lock()
			e.n.mgmt = before
			e.n.mu.Unlock()
			time.Sleep(120 * time.Millisecond)
			if e.state().mgmt.Equal(moved) {
				t.Error("a one-dnode answer moved the management endpoints")
			}
		})
	}
}

// TestHeartbeatKillConnection is KILL CONNECTION reaching a client with nothing in flight.
func TestHeartbeatKillConnection(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startHb(t, rel.cfg, 20*time.Millisecond, wideDB)
			loop := e.dialAndReport().loop
			e.s.SetHb(faked.HbPolicy{Kill: proto.KillConn})
			e.until(2*time.Second, "a killed connection", func() bool { return e.state().err != nil })

			s := e.state()
			if !errors.Is(s.err, errs.TscDisconnected) {
				t.Errorf("the kill reports %v, want the C's TSC_DISCONNECTED", s.err)
			}
			// The C closes the handle (clientHb.c:759): the sockets go, and the loop stops with them,
			// because there is no connection left to report on and ticking would re-dial one the server has
			// already dropped.
			if s.live {
				t.Error("a killed session kept its management socket")
			}
			e.waitLoopDone(loop)

			if _, err := e.n.write(e.ctx(), "wr", Batch{Table: "wide",
				Columns: []string{"ts", "i"}, Rows: []Row{{time.Unix(1700000000, 0), int32(1)}}}); !errors.Is(err, errs.TscDisconnected) {
				t.Errorf("a write after the kill reports %v, want the kill", err)
			}

			// Let any tick that was already in flight finish, then hold still: nothing may be sent after a
			// connection is known dead.
			time.Sleep(60 * time.Millisecond)
			before := e.batches()
			time.Sleep(120 * time.Millisecond)
			if got := e.batches(); got != before {
				t.Errorf("%d heartbeats after the kill, want the %d already counted", got, before)
			}
		})
	}
}

// TestHeartbeatKillAuth is a password change reaching an idle client. The C marks the connection rather than
// closing it (clientHb.c:755), so later requests fail with the authentication error the client raises itself
// (clientEnv.c:648-651) and the socket stays where a reconnect would find it.
func TestHeartbeatKillAuth(t *testing.T) {
	for _, rel := range nativeReleases {
		t.Run(rel.name, func(t *testing.T) {
			e := startHb(t, rel.cfg, 20*time.Millisecond, wideDB)
			loop := e.dialAndReport().loop
			e.s.SetHb(faked.HbPolicy{Kill: proto.KillConnAuth})
			e.until(2*time.Second, "a stale-password connection", func() bool { return e.state().err != nil })

			s := e.state()
			if !errors.Is(s.err, errs.MndAuthFailure) {
				t.Errorf("an auth kill reports %v, want MND_AUTH_FAILURE", s.err)
			}
			if !s.live {
				t.Error("an auth kill dropped the socket, which the C leaves open")
			}
			e.waitLoopDone(loop)
			if _, err := e.n.schema(e.ctx(), "wr", "wide", ""); !errors.Is(err, errs.MndAuthFailure) {
				t.Errorf("a read after an auth kill reports %v, want the kill", err)
			}
		})
	}
}

// waitLoopDone fails rather than hangs when a loop will not leave.
func (e *hbEnv) waitLoopDone(loop *hbLoop) {
	e.t.Helper()
	if loop == nil {
		e.t.Fatal("no loop to wait for")
	}
	done := make(chan struct{})
	go func() { loop.wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		e.t.Error("the heartbeat goroutine outlived the connection it reports on")
	}
}

// TestHeartbeatRedialsAfterTheServerGoes is the recovery path: a socket dies under a tick, the tick gives up
// on it, and the next one finds a fresh handshake. A loop that stopped on its first failure would leave a
// long-lived pool telling the mnode nothing, forever.
func TestHeartbeatRedialsAfterTheServerGoes(t *testing.T) {
	e := startHb(t, faked.Config{Version: faked.DefaultVersion}, 20*time.Millisecond, wideDB)
	e.dialAndReport()

	e.restart()
	// The new fake counts only what it has received itself, so any heartbeat here arrived after the restart.
	e.waitBatches(1)
	s := e.state()
	if s.err != nil {
		t.Fatalf("the loop gave up on a dead server: %v", s.err)
	}
	if !s.live {
		t.Fatal("no management socket after the server came back")
	}
	// A re-handshake is a new connection as far as the mnode is concerned, so a report carries the
	// connection the session holds now rather than anything left over from the socket that died.
	e.waitBatches(2)
	if got := e.batch(1).Reqs[0].Query.ConnID; got != s.connID {
		t.Errorf("a report after the reconnect carries connId %d, want %d", got, s.connID)
	}
	// A write still works on the socket the loop brought back.
	if _, err := e.n.write(e.ctx(), "wr", Batch{Table: "wide",
		Columns: []string{"ts", "i"}, Rows: []Row{{time.Unix(1700000000, 0), int32(1)}}}); err != nil {
		t.Fatalf("writing after the server came back: %v", err)
	}
}

// TestHeartbeatDroppedSocketIsForgotten covers what a tick concludes when the round trip fails: the one
// socket that could not answer is given up on, and nothing else about the session changes. A heartbeat is a
// report, not an authority -- it has no verdict on a vgroup connection that is working, and no grounds to
// mark the connection dead.
//
// The loop is stopped before the state is inspected: a tick running underneath would re-dial, and a fresh
// handshake resets the caches, which is a different rule from the one being pinned here.
func TestHeartbeatDroppedSocketIsForgotten(t *testing.T) {
	e := startHb(t, faked.Config{Version: faked.DefaultVersion}, 20*time.Millisecond, wideDB)
	loop := e.dialAndReport().loop
	n := e.n
	loop.shutdown()
	loop.wait()

	// A second socket, standing in for the vgroup connection a write opened.
	other, err := transport.Dial(e.ctx(), e.addr, transport.Config{User: faked.DefaultUser})
	if err != nil {
		t.Fatalf("faked: second socket: %v", err)
	}
	defer func() { _ = other.Close() }()
	n.mu.Lock()
	n.conns["vgroup"] = other
	mnode := n.mnode
	n.mu.Unlock()

	// Losing a socket the loop does not report on is none of its business.
	loop.dropped(other)
	n.mu.Lock()
	untouched := n.mnode == mnode && n.conns["vgroup"] == other && n.hbErr == nil
	n.mu.Unlock()
	if !untouched {
		t.Error("a dropped write socket took the management connection with it")
	}

	// Prime the caches, so "the caches stay" is a question with an answer other than vacuity.
	if _, err := n.schema(e.ctx(), "wr", "wide", ""); err != nil {
		t.Fatalf("reading the schema: %v", err)
	}
	n.mu.Lock()
	mnode = n.mnode
	n.mu.Unlock()

	// Losing the management socket forgets exactly that, and says nothing more.
	loop.dropped(mnode)
	s := e.state()
	if s.live {
		t.Error("the management socket survived a failed round trip")
	}
	if s.err != nil {
		t.Errorf("a heartbeat that could not reach the mnode poisoned the session: %v", s.err)
	}
	n.mu.Lock()
	kept := n.conns["vgroup"] == other && len(n.layouts) > 0 && len(n.metas) > 0
	n.mu.Unlock()
	if !kept {
		t.Error("the failed tick discarded the write sockets and the caches with the management one")
	}

	// The session is still usable: the next request finds its own handshake, which is the difference
	// between a dropped socket and a connection the server killed.
	if _, err := n.schema(e.ctx(), "wr", "wide", ""); err != nil {
		t.Fatalf("reading the schema after the socket was dropped: %v", err)
	}
	if !e.state().live {
		t.Error("nothing re-handshaked after the management socket was dropped")
	}
}

// TestHeartbeatUnreadableAnswerChangesNothing is the tick's last defensive branch: a reply that arrives on a
// socket the mnode kept, but whose body this driver cannot parse. It says nothing about the connection, so
// it must change nothing -- and it must not stop the loop, because a truncated frame from one proxy is not
// a dead cluster.
func TestHeartbeatUnreadableAnswerChangesNothing(t *testing.T) {
	e := startHb(t, faked.Config{Version: faked.DefaultVersion}, 20*time.Millisecond, wideDB)
	loop := e.dialAndReport().loop
	before := e.state()

	var seen atomic.Int32
	tail := e.n.version.AtLeast34()
	e.s.SetHandler(msgtype.MndHeartbeat, func(*faked.Request) faked.Response {
		if seen.Add(1) <= 2 {
			return faked.OK([]byte{0x01, 0x02, 0x03, 0x04})
		}
		body, err := proto.EncodeHbBatchRsp(&proto.HbBatchRsp{
			ReqID: int64(seen.Load()),
			Rsps: []proto.HbRsp{{Key: proto.HbConnKey{TscRid: before.rid, Conn: proto.ConnTypeQuery},
				Query: &proto.HbQueryRsp{ConnID: 9090, TotalDnodes: 1, OnlineDnodes: 1}}},
			HasMonitor: true,
		}, tail)
		if err != nil {
			return faked.Fail(errs.AppError)
		}
		return faked.OK(body)
	})

	// Two unreadable answers, and the session has not noticed them.
	e.waitBatches(3)
	s := e.state()
	if s.err != nil || !s.live || s.connID != before.connID || !s.mgmt.Equal(before.mgmt) {
		t.Errorf("an unreadable answer changed the session: err %v, live %v, connId %d, mgmt %s",
			s.err, s.live, s.connID, s.mgmt)
	}
	if s.loop != loop {
		t.Error("the loop left after a reply it could not parse")
	}

	// The readable answer that follows still lands, which is the proof the loop kept ticking. Only the first
	// two reports were mangled, so once 9090 appears it cannot disappear again.
	e.until(3*time.Second, "an answer after a bad frame", func() bool { return e.state().connID == 9090 })
	if s := e.state(); !s.mgmt.Equal(before.mgmt) {
		t.Error("a one-dnode answer that arrived after a bad frame moved the endpoints")
	}
}

// TestHeartbeatIsSilentUnlessConfigured holds the default: a session that was not asked to heartbeat sends
// nothing, so a pool of idle sessions costs the mnode no traffic at all.
func TestHeartbeatIsSilentUnlessConfigured(t *testing.T) {
	e := startHb(t, faked.Config{Version: faked.DefaultVersion}, 0, wideDB)
	e.dial()
	if e.state().loop != nil {
		t.Fatal("a session with no NativeHeartbeat started a loop")
	}
	if _, err := e.n.write(e.ctx(), "wr", Batch{Table: "wide",
		Columns: []string{"ts", "i"}, Rows: []Row{{time.Unix(1700000000, 0), int32(1)}}}); err != nil {
		t.Fatalf("writing with heartbeats off: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := e.batches(); got != 0 {
		t.Errorf("%d heartbeats on a session that never asked for one", got)
	}
}

// TestHeartbeatWithoutHandlerIsRefused: a server with no heartbeat answer at all -- which is what a
// 3.0-era taosd or a stubbed fake is -- must leave the session usable. The tick fails, the next one tries
// again, and nothing about a write changes.
func TestHeartbeatWithoutHandlerIsRefused(t *testing.T) {
	fc := faked.Config{Version: faked.DefaultVersion}
	e := startHb(t, fc, 20*time.Millisecond, wideDB)
	// Replace the built-in answer with a refusal, the way an unhandled type comes back.
	e.s.SetHandler(msgtype.MndHeartbeat, func(*faked.Request) faked.Response { return faked.Fail(errs.AppError) })
	e.dialAndReport()

	if _, err := e.n.write(e.ctx(), "wr", Batch{Table: "wide",
		Columns: []string{"ts", "i"}, Rows: []Row{{time.Unix(1700000000, 0), int32(1)}}}); err != nil {
		t.Fatalf("a refused heartbeat broke a write: %v", err)
	}
	if e.state().err != nil {
		t.Errorf("a refused heartbeat marked the session dead: %v", e.state().err)
	}
	e.waitBatches(2)
}

func TestNativeHeartbeatReauthenticatesAfterPasswordChange(t *testing.T) {
	e := startHb(t, faked.Config{Version: faked.DefaultVersion}, 20*time.Millisecond, wideDB)
	start := e.dialAndReport()
	c := &Client{native: e.n, db: "wr"}
	e.s.SetHb(faked.HbPolicy{Kill: proto.KillConnAuth})
	e.until(2*time.Second, "password change", func() bool { return errors.Is(c.Err(), errs.MndAuthFailure) })
	e.s.SetHb(faked.HbPolicy{})
	if err := c.ReauthenticateNative(e.ctx(), "incorrect"); err == nil || !errors.Is(c.Err(), errs.MndAuthFailure) {
		t.Fatalf("failed reauthentication returned %v and left session error %v", err, c.Err())
	}
	if err := c.ReauthenticateNative(e.ctx(), faked.DefaultPassword); err != nil {
		t.Fatal(err)
	}
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	e.until(2*time.Second, "replacement heartbeat loop", func() bool {
		s := e.state()
		return s.loop != nil && s.loop != start.loop && s.live
	})
}

func TestNativeHeartbeatKillDropsRegisteredQueryOnce(t *testing.T) {
	e := startHb(t, faked.Config{Version: faked.DefaultVersion}, 20*time.Millisecond, wideDB)
	e.dialAndReport()
	const rid = 11
	fetch := proto.ResFetchReq{VGroupID: 3, SID: 1, QueryID: 2, TaskID: 4, ClientID: 5}
	drop := proto.TaskDropReq{VGroupID: 3, SID: 1, QueryID: 2, TaskID: 4, ClientID: 5, RefID: rid}
	conn := &fetchSequenceConn{}
	source, err := newNativeFetchSource(conn, fetch, drop)
	if err != nil {
		t.Fatal(err)
	}
	ctx, kill := context.WithCancelCause(context.Background())
	source.activity = &nativeQueryActivity{
		ctx: ctx, cancel: kill, desc: proto.HbQueryDesc{ReqRid: rid, SQL: "select * from wide"},
		unregister: func() { e.n.queries.Delete(uint64(rid)) },
	}
	e.n.queries.Store(uint64(rid), source)
	e.s.SetHb(faked.HbPolicy{KillRid: rid})
	e.until(2*time.Second, "heartbeat kill", func() bool { return errors.Is(context.Cause(ctx), errs.TscQueryKilled) })
	rows := &Rows{src: source}
	if rows.Next(context.Background()) || !errors.Is(rows.Err(), errs.TscQueryKilled) {
		t.Fatalf("Next after KILL QUERY returned %v", rows.Err())
	}
	for i := 0; i < 2; i++ {
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if len(conn.requests) != 1 || conn.requests[0].Type != uint32(msgtype.SchDropTask) {
		t.Fatalf("got %d RPCs after KILL QUERY and Close", len(conn.requests))
	}
}
