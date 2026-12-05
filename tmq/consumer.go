// Package tmq consumes TDengine topics directly over the native protocol.
package tmq

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/msgtype"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/rawblock"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/types"
)

// ErrClosed reports use after Close.
var ErrClosed = errors.New("tmq: closed")

// ErrAssignment rejects acknowledgements from a previous partition assignment.
var ErrAssignment = errors.New("tmq: partition is no longer assigned")

// ErrNotSubscribed reports Poll before Subscribe has joined a group.
var ErrNotSubscribed = errors.New("tmq: consumer is not subscribed")

// ErrNoPrivilege means every topic in the assignment has been revoked from the user, which the mnode reports
// in a heartbeat answer. The C skips a revoked topic when it picks a vgroup to poll (clientTmq.c:1593); when
// nothing is left to poll there is no record to deliver, and saying so beats spinning. Granting the privilege
// back makes the next Poll work, so the consumer stays usable and the application decides what to do.
var ErrNoPrivilege = errors.New("tmq: no topic in the assignment is readable")

// Config uses explicit acknowledgement: Commit stores a Message's offset only
// after the application has processed it. Closing never commits unseen data.
type Config struct {
	Endpoints         []string
	ServerVersion     string
	User              string
	Password          string
	GroupID           string
	ClientID          string
	ResetOffset       proto.OffsetType
	HeartbeatInterval time.Duration
}

type partition struct {
	topic string
	// db is the database the topic reads from, straight from the endpoint answer. A metadata record belongs to
	// that database rather than to the topic's name, which is why the application sees it beside the topic.
	db     string
	vg     proto.SubVgEp
	offset proto.OffsetVal
	// rows counts the records delivered from this vgroup since the consumer took it over, which is what the
	// heartbeat reports (SMqClientVg's numOfRows, accumulated at clientTmq.c:1502). It survives a rebalance
	// for a partition the consumer keeps, so a group does not look idle mid-read.
	rows int64
	// ever is one past the last WAL version the vnode answered from, or -1 before any answer. The heartbeat
	// reports 0 for the unset case, as buildVgHeartbeatData does (clientTmq.c:257).
	ever int64
}

// Meta is one metadata record: the DDL-shaped request a vnode carries in place of rows, with the message type
// that says how to read Content. processSimpleMeta renders four of them and a delete (clientRawBlockJson.c:1055
// -1078); everything else reaches the application as a type and the bytes, which is all the wire offers.
type Meta struct {
	MsgType msgtype.Type
	// Content is the encoded vnode request, borrowed from the frame the answer arrived in.
	Content []byte
}

// Message owns its decoded blocks and the position to acknowledge.
type Message struct {
	Topic      string
	DB         string
	VGroup     int32
	Epoch      int32
	Offset     proto.OffsetVal
	Blocks     []*rawblock.Block
	Tables     []string
	Precisions []types.Precision
	// Metas holds a metadata answer: one record for MqPollMeta, the whole batch for MqPollBatchMeta. Such a
	// message carries no rows and is still committable, because a metadata record advances the WAL position
	// just as a block does (processMqRsp calls tmqUpdateVgInfo for it, clientTmq.c:1851-1853).
	Metas []Meta
	// CreateTables holds the auto-create-table requests a data answer carried beside its rows, which is what
	// makes the answer MqPollDataMeta rather than MqPollData. Each element is an encoded vnode request.
	CreateTables [][]byte
	owner        int64
	// resp records which of the four shapes the vnode's answer had, which is the only way JSONMeta can tell a
	// metadata message from a data one: a message with rows and one with a DDL record look the same from
	// their fields, since a data answer may carry create requests too.
	resp proto.MqMsgType
	// ver is the server version the consumer is talking to, which the create-stable decoder needs to pick
	// the layout of the roll-up parameters that trail a schema.
	ver proto.Version
}

// Consumer serializes position changes and owns one cancellable heartbeat loop.
type Consumer struct {
	mu    sync.Mutex
	cfg   Config
	conn  *transport.Conn
	conns map[string]*transport.Conn
	ver   proto.Version
	acct  int32
	id    int64
	epoch int32
	parts []partition
	// noPriv records the topics the mnode said this consumer's user may not read, as reported in each
	// heartbeat answer. It is keyed by fully qualified topic name, the form the answer uses.
	noPriv     map[string]bool
	next       int
	seq        uint64
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	err        error
	closed     bool
	subscribed bool
	polled     bool
	closeErr   error
}

// Open authenticates a native TMQ session; Subscribe starts group membership.
func Open(ctx context.Context, cfg Config) (*Consumer, error) {
	if len(cfg.Endpoints) == 0 || cfg.GroupID == "" || len(cfg.GroupID) > 192 || strings.ContainsAny(cfg.GroupID, ":\x00") {
		return nil, errors.New("tmq: endpoints and a valid group id are required")
	}
	if cfg.User == "" {
		cfg.User = "root"
	}
	if cfg.ResetOffset == 0 {
		cfg.ResetOffset = proto.ResetLatest
	}
	if cfg.ResetOffset != proto.ResetEarliest && cfg.ResetOffset != proto.ResetLatest && cfg.ResetOffset != proto.ResetNone {
		return nil, proto.ErrBadTMQReq
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = time.Second
	}
	if cfg.HeartbeatInterval < 0 {
		return nil, proto.ErrBadTMQReq
	}
	ver, err := proto.ParseVersion(cfg.ServerVersion)
	if err != nil {
		return nil, err
	}
	var id [8]byte
	if _, err = rand.Read(id[:]); err != nil {
		return nil, err
	}
	c := &Consumer{cfg: cfg, ver: ver, id: int64(binary.LittleEndian.Uint64(id[:]) & 0x7fffffffffffffff), epoch: -1, conns: make(map[string]*transport.Conn), noPriv: make(map[string]bool), done: make(chan struct{})}
	for _, addr := range cfg.Endpoints {
		var rsp *proto.ConnectRsp
		c.conn, rsp, err = proto.Dial(ctx, addr, proto.ConnectReq{User: cfg.User, Password: cfg.Password, ServerVersion: cfg.ServerVersion, ConnType: proto.ConnTypeTMQ})
		if err == nil {
			c.acct = rsp.AcctID
			c.conns[addr] = c.conn
			break
		}
	}
	if err != nil {
		return nil, err
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	go c.heartbeat()
	return c, nil
}

func (c *Consumer) topic(s string) string {
	if strings.Contains(s, ".") {
		return s
	}
	return strconv.FormatInt(int64(c.acct), 10) + "." + s
}
func rpc(ctx context.Context, conn *transport.Conn, typ msgtype.Type, body []byte) ([]byte, error) {
	r, e := conn.Do(ctx, &transport.Request{Type: uint32(typ), Body: body})
	if e != nil {
		return nil, e
	}
	if code := errs.FromWire(r.Code); code != 0 {
		return nil, code
	}
	return r.Body, nil
}
func (c *Consumer) check() error {
	if c.closed {
		return ErrClosed
	}
	return c.err
}

// Subscribe replaces this consumer's topic set and waits for its assignment.
func (c *Consumer) Subscribe(ctx context.Context, topics ...string) error {
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.check(); e != nil {
		return e
	}
	return c.subscribe(ctx, topics)
}
func (c *Consumer) sendSubscription(ctx context.Context, topics []string) error {
	names := make([]string, len(topics))
	for i, t := range topics {
		if t == "" || strings.ContainsRune(t, 0) {
			return proto.ErrBadTMQReq
		}
		names[i] = c.topic(t)
	}
	req := proto.SubscribeReq{ConsumerID: c.id, GroupID: c.cfg.GroupID, ClientID: c.cfg.ClientID, Topics: names, WithTbName: true, ResetOffset: c.cfg.ResetOffset, SessionTimeoutMs: 45000, MaxPollIntervalMs: 300000, User: c.cfg.User}
	body, e := req.Encode()
	if e != nil {
		return e
	}
	if _, e = rpc(ctx, c.conn, msgtype.MndTmqSubscribe, body); e != nil {
		return e
	}
	// A new topic set has new privileges: the mnode reports only the topics the consumer currently holds, so
	// a stale revocation for a topic that was dropped must not silence a re-subscribed one.
	c.noPriv = make(map[string]bool, len(names))
	c.subscribed = len(topics) > 0
	return nil
}

func (c *Consumer) subscribe(ctx context.Context, topics []string) error {
	if err := c.sendSubscription(ctx, topics); err != nil {
		return err
	}
	if len(topics) == 0 {
		c.parts = nil
		return nil
	}
	for {
		err := c.refresh(ctx)
		if !errors.Is(err, errs.MndConsumerNotReady) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// refresh preserves positions only for partitions retained in the new epoch.
func (c *Consumer) refresh(ctx context.Context) error {
	body, e := rpc(ctx, c.conn, msgtype.MndTmqAskEp, (&proto.AskEpReq{ConsumerID: c.id, Epoch: -1, GroupID: c.cfg.GroupID}).Encode())
	if e != nil {
		return e
	}
	r, e := proto.DecodeAskEpRsp(body, c.ver.AtLeast34())
	if e != nil {
		return e
	}
	if r.Head.ConsumerID != c.id || r.Head.Type != proto.MqEpRsp {
		return proto.ErrBadTMQRsp
	}
	if code := errs.FromWire(uint32(r.Code)); code != 0 {
		return code
	}
	if r.Head.Epoch < c.epoch {
		return nil
	}
	var parts []partition
	for _, t := range r.Topics {
		for _, v := range t.Vgs {
			p := partition{topic: t.Topic, db: t.DB, vg: v, offset: proto.OffsetVal{Type: c.cfg.ResetOffset}, ever: -1}
			for _, old := range c.parts {
				if old.topic == p.topic && old.vg.VgID == v.VgID {
					// A retained partition keeps its whole read history: the position, the rows reported in
					// the heartbeat and the WAL watermark (clientTmq.c:427 and :484 carry the same three).
					p.offset, p.rows, p.ever = old.offset, old.rows, old.ever
					break
				}
			}
			parts = append(parts, p)
		}
	}
	c.epoch = r.Head.Epoch
	c.parts = parts
	if len(parts) > 0 {
		c.next %= len(parts)
	} else {
		c.next = 0
	}
	return nil
}
func (c *Consumer) vnode(ctx context.Context, p partition) (*transport.Conn, error) {
	ep, ok := p.vg.EpSet.Current()
	if !ok {
		return nil, proto.ErrNoVgroup
	}
	addr := ep.String()
	conn := c.conns[addr]
	if conn != nil && !conn.IsClosed() {
		return conn, nil
	}
	var e error
	conn, e = transport.Dial(ctx, addr, transport.Config{User: c.cfg.User, Seal: c.ver.Seal(), CompatVer: c.ver.CompatVer()})
	if e == nil {
		c.conns[addr] = conn
	}
	return conn, e
}

// Poll waits until a message arrives or ctx ends. Calls are serialized; heartbeat
// and Close remain able to run between bounded vnode polls. A message carries rows, or
// the metadata records a topic produced between them, or both.
func (c *Consumer) Poll(ctx context.Context) (*Message, error) {
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	for {
		if e := ctx.Err(); e != nil {
			return nil, e
		}
		c.mu.Lock()
		m, e := c.poll(ctx)
		c.mu.Unlock()
		if e != nil {
			return nil, e
		}
		if m != nil {
			return m, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.ctx.Done():
			return nil, ErrClosed
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// nextPartition is the round-robin pick, skipping a topic the mnode said the user may no longer read. The C
// does the same thing at clientTmq.c:1593: a revoked topic is not polled, and the consumer keeps reading the
// rest of its assignment rather than reporting a failure it cannot recover from by retrying.
func (c *Consumer) nextPartition() *partition {
	for i := range c.parts {
		p := &c.parts[(c.next+i)%len(c.parts)]
		if !c.noPriv[p.topic] {
			c.next = (c.next + i + 1) % len(c.parts)
			return p
		}
	}
	return nil
}

func (c *Consumer) poll(ctx context.Context) (*Message, error) {
	if e := c.check(); e != nil {
		return nil, e
	}
	if !c.subscribed {
		return nil, ErrNotSubscribed
	}
	if len(c.parts) == 0 {
		return nil, c.refresh(ctx)
	}
	c.polled = true
	p := c.nextPartition()
	if p == nil {
		return nil, ErrNoPrivilege
	}
	conn, e := c.vnode(ctx, *p)
	if e != nil {
		return nil, e
	}
	c.seq++
	req := proto.PollReq{VgID: p.vg.VgID, SubKey: proto.SubKey(c.cfg.GroupID, p.topic), WithTbName: true, Epoch: c.epoch, ReqID: c.seq, ConsumerID: c.id, Timeout: 200, ReqOffset: p.offset}
	body, e := req.Encode(c.ver.AtLeast34())
	if e != nil {
		return nil, e
	}
	pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	body, e = rpc(pollCtx, conn, msgtype.VndTmqConsume, body)
	if e != nil {
		if errors.Is(e, errs.TmqConsumerMismatch) || errors.Is(e, errs.VndInvalidVgroupId) || errors.Is(e, errs.SynNotLeader) {
			return nil, c.refresh(ctx)
		}
		return nil, e
	}
	h, e := proto.DecodeMqRspHead(body)
	if e != nil {
		return nil, e
	}
	if h.ConsumerID != c.id || h.Epoch != c.epoch {
		return nil, c.refresh(ctx)
	}
	if code := errs.FromWire(uint32(h.Code)); code != 0 {
		return nil, code
	}
	m, e := c.message(p, h, body[proto.MqRspHeadLen:])
	if e != nil {
		return nil, e
	}
	p.offset = m.Offset
	// The WAL range the answer covered is reported in the heartbeat even when it carried no rows: it is how
	// the server side sees a consumer that is reading but finding nothing, as opposed to one that stopped.
	p.ever = h.WalEndVer + 1
	for _, block := range m.Blocks {
		p.rows += int64(block.Rows())
	}
	if len(m.Blocks) == 0 && len(m.Metas) == 0 {
		return nil, nil
	}
	return m, nil
}

// message turns one poll answer into what the application sees. A vnode picks among four shapes -- rows, rows
// beside auto-create-table requests, one metadata record, a batch of them -- and all four carry the position to
// resume from, so the offset travels with the message instead of being read off two different structs.
//
// A fetch-timeout answer is refused the way the C refuses it: nothing is delivered and the position is left
// where it was (processMqRsp jumps to END with acceptDataRsp unset, clientTmq.c:1796-1801), so the next poll
// re-reads the same place. td-go never sets min.poll.rows, so a vnode has no reason to answer that way.
func (c *Consumer) message(p *partition, h proto.MqRspHead, body []byte) (*Message, error) {
	m := &Message{Topic: p.topic, DB: p.db, VGroup: p.vg.VgID, Epoch: c.epoch, owner: c.id, resp: h.Type, ver: c.ver}
	switch h.Type {
	case proto.MqPollData, proto.MqPollDataMeta:
		var (
			r *proto.DataRsp
			e error
		)
		if h.Type == proto.MqPollData {
			r, e = proto.DecodeDataRsp(body)
		} else {
			r, e = proto.DecodeTaosxRsp(body)
		}
		if e != nil {
			return nil, e
		}
		if r.HasTimeout && r.Timeout {
			return nil, errs.TmqFetchTimeout
		}
		for _, b := range r.Blocks {
			block, prec, err := decodeBlock(b.Data)
			if err != nil {
				return nil, err
			}
			m.Blocks = append(m.Blocks, block)
			m.Tables = append(m.Tables, b.TableName)
			m.Precisions = append(m.Precisions, prec)
		}
		m.Offset = r.RspOffset
		m.CreateTables = r.CreateTables
	case proto.MqPollMeta:
		r, e := proto.DecodeMetaRsp(body)
		if e != nil {
			return nil, e
		}
		m.Offset = r.RspOffset
		m.Metas = []Meta{{MsgType: msgtype.Type(r.ResMsgType), Content: r.Meta}}
	case proto.MqPollBatchMeta:
		r, e := proto.DecodeBatchMetaRsp(body)
		if e != nil {
			return nil, e
		}
		m.Offset = r.RspOffset
		m.Metas = make([]Meta, 0, len(r.Metas))
		for _, meta := range r.Metas {
			m.Metas = append(m.Metas, Meta{MsgType: msgtype.Type(meta.ResMsgType), Content: meta.Meta})
		}
	default:
		return nil, fmt.Errorf("tmq: unsupported response %s", h.Type)
	}
	return m, nil
}

// Commit persists a processed message position, rejecting stale epochs.
func (c *Consumer) Commit(ctx context.Context, m *Message) error {
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.check(); e != nil {
		return e
	}
	if m == nil || m.owner != c.id || m.Epoch != c.epoch {
		return ErrAssignment
	}
	for _, p := range c.parts {
		if p.topic == m.Topic && p.vg.VgID == m.VGroup {
			conn, e := c.vnode(ctx, p)
			if e != nil {
				return e
			}
			body, e := (proto.CommitOffsetReq{VgID: m.VGroup, ConsumerID: c.id, SubKey: proto.SubKey(c.cfg.GroupID, m.Topic), Offset: m.Offset}).Encode()
			if e != nil {
				return e
			}
			_, e = rpc(ctx, conn, msgtype.VndTmqCommitOffset, body)
			return e
		}
	}
	return ErrAssignment
}

// Seek changes the next poll position without committing it, matching tmq_offset_seek.
func (c *Consumer) Seek(ctx context.Context, topic string, vg int32, version int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.check(); e != nil {
		return e
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	if version < 0 {
		return proto.ErrBadTMQReq
	}
	for i := range c.parts {
		p := &c.parts[i]
		if p.topic == c.topic(topic) && p.vg.VgID == vg {
			p.offset = proto.LogOffsetAt(version)
			return nil
		}
	}
	return ErrAssignment
}

// reportHeartbeat is called under mu, so the assignment and its read positions
// describe one consistent generation. Only real Poll calls refresh the poll clock.
func (c *Consumer) reportHeartbeat(ctx context.Context) error {
	req := proto.MqHbReq{ConsumerID: c.id, Epoch: c.epoch, PollFlag: c.polled}
	slots := make(map[string]int)
	for _, p := range c.parts {
		slot, ok := slots[p.topic]
		if !ok {
			slot = len(req.Topics)
			slots[p.topic] = slot
			req.Topics = append(req.Topics, proto.HbTopic{Topic: p.topic})
		}
		ever := p.ever
		if ever < 0 {
			ever = 0
		}
		req.Topics[slot].Rows = append(req.Topics[slot].Rows, proto.HbOffsetRow{VgID: p.vg.VgID, Rows: p.rows, Offset: p.offset, Ever: ever})
	}
	body, err := req.Encode()
	if err != nil {
		return err
	}
	body, err = rpc(ctx, c.conn, msgtype.MndTmqHb, body)
	if err != nil {
		return err
	}
	rsp, err := proto.DecodeMqHbRsp(body)
	if err != nil {
		return err
	}
	for _, priv := range rsp.Privileges {
		c.noPriv[priv.Topic] = priv.NoPrivilege
	}
	return nil
}

func (c *Consumer) heartbeat() {
	defer close(c.done)
	timer := time.NewTicker(c.cfg.HeartbeatInterval)
	defer timer.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-timer.C:
			c.mu.Lock()
			if !c.closed && c.subscribed && c.err == nil {
				ctx, cancel := context.WithTimeout(c.ctx, 2*time.Second)
				e := c.reportHeartbeat(ctx)
				if e == nil {
					c.polled = false
					e = c.refresh(ctx)
				}
				cancel()
				if e != nil && c.ctx.Err() == nil && !errors.Is(e, errs.MndConsumerNotReady) {
					c.err = e
				}
			}
			c.mu.Unlock()
		}
	}
}

// operationContext lets Close release network calls even with an unbounded caller context.
func (c *Consumer) operationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	call, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	return call, func() { stop(); cancel() }
}

// Close unsubscribes and joins the heartbeat loop. It never commits positions.
func (c *Consumer) Close() error {
	c.cancel()
	c.mu.Lock()
	if !c.closed {
		if c.subscribed {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			c.closeErr = c.sendSubscription(ctx, nil)
			cancel()
		}
		c.closed = true
		for _, conn := range c.conns {
			c.closeErr = errors.Join(c.closeErr, conn.Close())
		}
	}
	err := c.closeErr
	c.mu.Unlock()
	<-c.done
	return err
}
