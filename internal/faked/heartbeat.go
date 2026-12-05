package faked

import (
	"fmt"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
)

// HbPolicy configures the built-in heartbeat answer. A real mnode replies to an ordinary batch by telling
// every reported connection that nothing is wrong, and the interesting cases are exceptions to that: a
// KILL CONNECTION, a password that moved, an mnode that relocated. Those are what the fields below stand in
// for, so a test of the client's heartbeat loop states the exception instead of rebuilding the frame.
//
// The zero value is the ordinary answer.
type HbPolicy struct {
	// Kill is the instruction attached to every connection the batch reported.
	Kill proto.KillKind
	// KillRid asks the client to stop one in-flight query, which is how KILL QUERY reaches a client that is
	// otherwise idle (mndProfile.c:1035).
	KillRid uint64
	// Status is the per-connection code the mnode answers with (mndProfile.c:1220). The C client reads the
	// field and does nothing with it, so a driver that acted on it would refuse connections a server is
	// content with.
	Status int32
	// ConnID replaces the connection id the client reported. A mnode does that when its own connection object
	// was freed and the heartbeat recreated it (mndProfile.c:987-1002), and the client overwrites its copy.
	ConnID uint32
	// EpSet is the management endpoint set in the answer. Unset advertises the fake's own address, which is
	// what the CONNECT reply advertised too and what lets a test watch the client adopt a moved mnode.
	EpSet *transport.EpSet
	// QueryNodes advertises query nodes with their load, the list a client schedules the next query against.
	QueryNodes []proto.HbQnodeLoad
	// Dnodes is totalDnodes and onlineDnodes together. Unset uses Config.DnodeNum, and a client only follows
	// an advertised endpoint set when the count is above one, as the C's does (clientHb.c:731).
	Dnodes int32
	// NoMonitor answers without the monitoring block, which is the shape a 3.3.6.0 reply always has and a
	// malformed 3.4 one may have.
	NoMonitor bool
	// Monitor is the monitoring block, sent when NoMonitor is false.
	Monitor proto.HbMonitorParas
	// Err answers the batch with an error code instead of a body, standing in for the mnode that refused to
	// decode it or lost the session.
	Err errs.Code
	// Delay holds the answer back, so a test can observe what a slow heartbeat does to a concurrent write.
	Delay time.Duration
}

// SetHb replaces the built-in heartbeat answer. A handler installed for msgtype.MndHeartbeat with SetHandler
// still wins, which is the route a test takes when it wants to answer with a byte string rather than a
// description.
func (s *Server) SetHb(p HbPolicy) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hb = p
}

func (s *Server) hbPolicy() HbPolicy {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hb
}

// installHeartbeatHandler registers the heartbeat answer, which unlike the catalog-backed write handlers is
// needed by a session that has never named a database: the loop starts when the connection opens.
func (s *Server) installHeartbeatHandler() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.cfg.Handlers[msgtype.MndHeartbeat]; !ok {
		s.cfg.Handlers[msgtype.MndHeartbeat] = s.answerHeartbeat
	}
}

// answerHeartbeat is mndProcessHeartBeatReq (mndProfile.c:1233) reduced to what a client can observe. The
// bookkeeping it leaves out -- the SAppObj and SConnObj rows behind information_schema.app and
// .connections, the expired-database and TMQ payloads, the white list push -- is state a fake has no reason
// to keep, and none of it changes the bytes a client reads back.
//
// The batch is decoded rather than echoed because the generation decides the frame: a client that wrapped its
// reports for the wrong server is refused here the way a real mnode refuses it, instead of being answered
// with a reply built from a body nobody read.
func (s *Server) answerHeartbeat(req *Request) Response {
	p := s.hbPolicy()
	if p.Delay > 0 {
		time.Sleep(p.Delay)
	}
	batch, err := proto.DecodeHbBatchReq(req.Body, s.ver.AtLeast34())
	if err != nil {
		return Fail(errs.InvalidMsg)
	}
	if p.Err != errs.Success {
		return Fail(p.Err)
	}

	eps := p.EpSet
	if eps == nil {
		full := s.epSet()
		eps = &full
	}
	dnodes := p.Dnodes
	if dnodes == 0 {
		dnodes = s.cfg.DnodeNum
	}

	rsp := &proto.HbBatchRsp{
		ReqID:        batch.ReqID,
		RspID:        batch.ReqID,
		SvrTimestamp: int32(time.Now().Unix()),
		Monitor:      p.Monitor,
		HasMonitor:   !p.NoMonitor,
		// A community server with the factory configuration reports every audit switch off and strong
		// passwords off (mndProfile.c:1290-1300), which is what the zero values already say.
	}
	rsp.Rsps = make([]proto.HbRsp, 0, len(batch.Reqs))
	for _, r := range batch.Reqs {
		answer := proto.HbRsp{Key: r.Key, Status: p.Status}
		// Only a QUERY or TMQ connection has something to say about: a UDF report carries no connId, so
		// answering it with a query block would invent one.
		if r.Query != nil {
			id := r.Query.ConnID
			if p.ConnID != 0 {
				id = p.ConnID
			}
			answer.Query = &proto.HbQueryRsp{
				ConnID:       id,
				KillRid:      p.KillRid,
				TotalDnodes:  dnodes,
				OnlineDnodes: dnodes,
				Kill:         p.Kill,
				EpSet:        *eps,
				Qnodes:       p.QueryNodes,
			}
		}
		rsp.Rsps = append(rsp.Rsps, answer)
	}

	body, err := proto.EncodeHbBatchRsp(rsp, s.ver.AtLeast34())
	if err != nil {
		return Fail(errs.InvalidMsg)
	}
	return OK(body)
}

// WaitForType blocks until the fake has seen count requests of one type, and returns them. A driver sends a
// heartbeat on its own schedule, so a test of it cannot ask for the request and expect it to have arrived.
func (s *Server) WaitForType(t msgtype.Type, count int, d time.Duration) ([]Request, error) {
	deadline := time.Now().Add(d)
	for {
		got := s.RequestsOfType(t)
		if len(got) >= count {
			return got, nil
		}
		if time.Now().After(deadline) {
			return got, fmt.Errorf("faked: %d of %d %s requests in %s", len(got), count, t, d)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
