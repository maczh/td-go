package td

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wsx"
)

// Pool turns one Config into many sessions, and remembers what the last one learned.
//
// It exists because a session is a socket: when it dies, the replacement has to be a new dial,
// and a program that dials the same dead address every time -- because that is what its
// configuration says -- never recovers. What the Pool carries is therefore only the ordering of
// the endpoints and the count of what happened, which is also the two things worth putting in a
// metric.
//
// It holds no connections and opens none in the background: database/sql, or the caller, decides
// how many sessions exist. Concurrent Dial is safe. A session it returns also carries the taosd
// half of itself when Config.Native is set, and that half opens its sockets the same way -- on
// the first write that needs one, never before.
type Pool struct {
	cfg    Config
	eps    *transport.Endpoints
	policy transport.DialPolicy

	// mu guards askedHA, the one-per-pool latch on the peer-list request.
	mu      sync.Mutex
	askedHA bool

	dials     atomic.Uint64
	failovers atomic.Uint64
	failures  atomic.Uint64
}

// PoolStats is what a Pool has done, for a /metrics handler or a log line.
type PoolStats struct {
	// Dials counts sessions that reached the server.
	Dials uint64
	// Failovers counts those that had to move off the endpoint the Pool preferred.
	Failovers uint64
	// Failures counts endpoints that refused, across every attempt.
	Failures uint64
	// Endpoints is the current list, including any an adapter reported.
	Endpoints []string
	// Current is the endpoint the next Dial starts with.
	Current string
}

// NewPool prepares a Pool from cfg.Endpoints. An empty list is an error: the fallback would be
// a guessed address, which is the one thing a connection string must not do silently.
func NewPool(cfg Config) (*Pool, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("td: Config.Endpoints is required")
	}
	eps, err := transport.NewEndpoints(cfg.Endpoints...)
	if err != nil {
		return nil, fmt.Errorf("td: %w", err)
	}
	return &Pool{cfg: cfg, eps: eps, policy: cfg.Dial}, nil
}

// Dial opens one session, sweeping the endpoints under the configured policy.
//
// The returned Client says which address it reached; a Pool that fails over does not report the
// dead endpoint anywhere else, because the caller has no use for it that Client.Err() lacks.
func (p *Pool) Dial(ctx context.Context) (*Client, error) {
	first := p.eps.Current()

	var ws *wsx.Client
	err := p.policy.Dial(ctx, p.eps, func(ctx context.Context, addr string) error {
		c, err := wsx.Dial(ctx, p.cfg.wsx(addr))
		if err != nil {
			p.failures.Add(1)
			return err
		}
		p.learn(c)
		ws = c
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("td: open: %w", err)
	}
	// A session that reached the server, not a call: Failures already counts the endpoints that
	// refused on the way here, so counting attempts as dials would make the two numbers mean
	// the same event twice.
	p.dials.Add(1)
	if ws.Addr() != first {
		p.failovers.Add(1)
	}
	// The handshake carries the database, so a session with a DB set has already had it
	// checked by the server; there is nothing to re-apply here. Keeping the name is what lets
	// the next Dial from this Pool land on another adapter with the same database selected.
	return &Client{ws: ws, db: p.cfg.DB, native: p.nativeSession(ws)}, nil
}

// nativeSession is the taosd half of a dialled client, or nil for a client that was never given an
// endpoint to write rows to.
//
// The version the native handshake claims has to be the server's own, because the framing
// generation and the compatibility field are read out of it. Config.NativeVersion is the answer for
// a program that knows; otherwise the adapter reports what it is talking to, which is the only way
// to learn it without a socket to taosd. Where the adapter is a proxy in front of a differently
// versioned dnode, that guess is wrong and Config.NativeVersion has to be set.
func (p *Pool) nativeSession(ws *wsx.Client) *nativeSession {
	if len(p.cfg.Native) == 0 {
		return nil
	}
	ver := p.cfg.NativeVersion
	if ver == "" {
		ver = ws.ServerVersion()
	}
	return newNativeSession(p.cfg, p.cfg.Native, ver)
}

// learn adopts what the adapter told us about the deployment, once per Pool.
//
// The peer list is asked for on the first handshake only: a running pool that re-asked on every
// reconnect would be polling the topology, which is the adapter's administrative answer rather
// than a health check.
func (p *Pool) learn(c *wsx.Client) {
	if !p.cfg.AdapterHA {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.askedHA {
		return
	}
	p.askedHA = true
	if added := p.eps.Add(dialableAddrs(c.Instances())); added > 0 {
		// The address that just answered is the good one, and Add put the new ones behind it.
		p.eps.Succeeded(c.Addr())
	}
}

// Endpoints is the address list, in the order the next Dial will try it.
func (p *Pool) Endpoints() []string { return p.eps.Order() }

// Stats is a snapshot of what the Pool has done.
func (p *Pool) Stats() PoolStats {
	return PoolStats{
		Dials:     p.dials.Load(),
		Failovers: p.failovers.Load(),
		Failures:  p.failures.Load(),
		Endpoints: p.eps.List(),
		Current:   p.eps.Current(),
	}
}

// Config is the config the Pool dials with.
func (p *Pool) Config() Config { return p.cfg }

// dialableAddrs turns what an adapter names as its peers into addresses wsx can dial. A
// deployment reports "host:port", and one that was configured with a URL reports that instead, so
// both have to work: the scheme, path and query carry nothing this transport is choosing per
// endpoint (TLS comes from the Config, and the path is always /ws).
func dialableAddrs(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if !strings.Contains(s, "://") {
			out = append(out, s)
			continue
		}
		u, err := url.Parse(s)
		if err != nil || u.Host == "" {
			continue
		}
		out = append(out, u.Host)
	}
	return out
}
