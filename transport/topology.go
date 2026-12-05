package transport

import (
	"fmt"
	"strings"
	"sync"
)

// Endpoints is the address list a client dials, and which of them it believes is up.
//
// It holds no connections: the object that keeps sockets open is either database/sql's pool
// or a caller's own, and this is the policy those hand the dial to. The state it does keep is
// one integer -- the last address that accepted a connection -- which is what turns a list
// written in configuration order into a list ordered by what is actually working. Without it,
// a deployment with a dead adapter first in the DSN pays a connection timeout on every
// reconnect rather than once.
//
// Concurrent use is safe; the list itself is fixed after construction, so the only races are
// on the cursor.
type Endpoints struct {
	mu   sync.Mutex
	eps  []string
	good int
}

// NewEndpoints builds the list from dialable "host:port" strings, dropping duplicates and
// blank entries. An empty list is an error rather than something to fall back on, because the
// fallback would be a guess at an address the caller did not write.
func NewEndpoints(addrs ...string) (*Endpoints, error) {
	eps := make([]string, 0, len(addrs))
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if !contains(eps, a) {
			eps = append(eps, a)
		}
	}
	if len(eps) == 0 {
		return nil, fmt.Errorf("%w: no endpoint given", ErrBadEpSet)
	}
	return &Endpoints{eps: eps}, nil
}

// EndpointsFromEpSet is the server's own answer as a list: the endpoint marked in use leads,
// the rest follow in the order the dnodes were written. The native route needs it as soon as
// it exists; the WebSocket route is configured by address and never sees an EpSet.
func EndpointsFromEpSet(es EpSet) *Endpoints {
	eps := make([]string, 0, len(es.Eps))
	if cur, ok := es.Current(); ok {
		eps = append(eps, cur.String())
	}
	for _, e := range es.Eps {
		s := e.String()
		if s != ":" && !contains(eps, s) {
			eps = append(eps, s)
		}
	}
	if len(eps) == 0 {
		return nil
	}
	return &Endpoints{eps: eps}
}

// Order returns the addresses to try, starting with the one that last worked.
func (e *Endpoints) Order() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, 0, len(e.eps))
	out = append(out, e.eps[e.good:]...)
	out = append(out, e.eps[:e.good]...)
	return out
}

// Current is the address a dial should start with.
func (e *Endpoints) Current() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.eps) == 0 {
		return ""
	}
	return e.eps[e.good]
}

// Succeeded pins addr as the one to try first, which is how a list that came from a server's
// EpSet or from an adapter's instance report gets reordered around reality.
func (e *Endpoints) Succeeded(addr string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if i := index(e.eps, addr); i >= 0 {
		e.good = i
	}
}

// Failed rotates past addr. Only the believed-good endpoint can move the cursor: a failure at
// any other position is expected during a sweep and would otherwise shuffle the list while one
// is in progress.
func (e *Endpoints) Failed(addr string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if index(e.eps, addr) == e.good && len(e.eps) > 1 {
		e.good = (e.good + 1) % len(e.eps)
	}
}

// Add appends addresses the caller has learned about, returning how many were new. This is
// the seam for adapter HA: an adapter reports its peers, and the next dial includes them.
func (e *Endpoints) Add(addrs []string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	var added int
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a == "" || contains(e.eps, a) {
			continue
		}
		e.eps = append(e.eps, a)
		added++
	}
	return added
}

// Remove drops an address, keeping the cursor valid. An endpoint the server has retired should
// not stay in the list just because the DSN named it.
func (e *Endpoints) Remove(addr string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	i := index(e.eps, addr)
	if i < 0 {
		return false
	}
	e.eps = append(e.eps[:i], e.eps[i+1:]...)
	if e.good >= len(e.eps) {
		e.good = 0
	}
	return true
}

// Len is the number of endpoints.
func (e *Endpoints) Len() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.eps)
}

// List is the addresses in configuration order, for reporting.
func (e *Endpoints) List() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.eps...)
}

func (e *Endpoints) String() string {
	return strings.Join(e.List(), ",")
}

func contains(s []string, v string) bool { return index(s, v) >= 0 }

func index(s []string, v string) int {
	for i, x := range s {
		if x == v {
			return i
		}
	}
	return -1
}
