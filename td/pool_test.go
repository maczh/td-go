package td

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/transport"
)

// fastDial is the retry policy these tests dial with: one pass, so a list of dead ports costs
// one connect each rather than the two seconds the reference driver sleeps between passes.
var fastDial = transport.DialPolicy{AutoReconnect: true, Retries: 1}

func TestNewPoolNeedsAnEndpoint(t *testing.T) {
	for _, eps := range [][]string{nil, {}, {""}, {"  ", "\t"}} {
		if _, err := NewPool(Config{Endpoints: eps}); err == nil {
			t.Errorf("NewPool with Endpoints %#v succeeded, want a refusal", eps)
		}
	}
	// Duplicates and blanks are cleaned rather than refused, since an endpoint list arrives
	// from a config file and from an adapter's own report, and neither is written by hand.
	p, err := NewPool(Config{Endpoints: []string{"a:6041", " a:6041 ", "", "b:6041"}})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	if got := strings.Join(p.Endpoints(), ","); got != "a:6041,b:6041" {
		t.Errorf("Endpoints = %q, want the list deduplicated in order", got)
	}
	// The Config is kept whole, including the endpoints as written: a caller that reads
	// Pool.Config() wants what it asked for, and Pool.Endpoints() is what it will get.
	if len(p.Config().Endpoints) != 4 {
		t.Errorf("Config().Endpoints = %v, want the caller's own slice", p.Config().Endpoints)
	}
}

func TestPoolDialReportsTheWholeListAsDown(t *testing.T) {
	// Port 1 is refused instantly on loopback, so this exercises the sweep's error contract
	// without a server: the caller sees the outage, the counters see no session, and the
	// ordering belief is untouched because nothing ever answered.
	p, err := NewPool(Config{
		Endpoints:   []string{"127.0.0.1:1", "127.0.0.1:2"},
		Dial:        fastDial,
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	before := p.Endpoints()
	c, err := p.Dial(context.Background())
	if err == nil {
		_ = c.Close()
		t.Fatal("a Pool of dead ports opened a session")
	}
	if c != nil {
		t.Error("Dial returned a client beside its error")
	}
	if !errors.Is(err, transport.ErrAllEndpointsDown) {
		t.Errorf("err = %v, want it to report every endpoint down", err)
	}
	if !strings.Contains(err.Error(), "127.0.0.1:1") || !strings.Contains(err.Error(), "127.0.0.1:2") {
		t.Errorf("err = %v, want both addresses named so a caller can fix the right one", err)
	}
	st := p.Stats()
	if st.Dials != 0 || st.Failovers != 0 {
		t.Errorf("stats after a failed dial = %+v, want no session counted", st)
	}
	if st.Failures < 2 {
		t.Errorf("Failures = %d, want one per endpoint that refused", st.Failures)
	}
	if got := strings.Join(p.Endpoints(), ","); got != strings.Join(before, ",") {
		t.Errorf("a sweep that reached nothing reordered the list: %q", got)
	}
	// Context: a caller that gives up mid-dial gets its own error, not an outage report, which
	// is the difference between "my deadline was short" and "the cluster is down".
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.Dial(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("a canceled dial = %v, want context.Canceled", err)
	}
}

func TestPoolIsSafeForConcurrentDial(t *testing.T) {
	// database/sql opens sessions from whichever goroutine finds the pool empty, so the
	// counters and the endpoint cursor are shared state. Run this under -race.
	p, err := NewPool(Config{Endpoints: []string{"127.0.0.1:1"}, Dial: fastDial,
		DialTimeout: time.Second})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	const callers = 8
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := p.Dial(context.Background()); err == nil {
				t.Error("a dead port opened a session")
			}
			_ = p.Stats()
			_ = p.Endpoints()
		}()
	}
	wg.Wait()
	if st := p.Stats(); st.Dials != 0 || st.Failures != callers {
		t.Errorf("stats = %+v, want %d failures and no dials", st, callers)
	}
}

func TestDialableAddrsAcceptsWhatAnAdapterNames(t *testing.T) {
	// A community 3.4 adapter reports "td344:6041" -- a bare host:port that goes straight
	// through. A cloud-style deployment reports a URL, whose scheme, path and query carry
	// nothing this transport picks per endpoint, so only the host is kept.
	in := []string{
		"td344:6041",
		" ws://adapter.internal:6041/ws?token=x ",
		"https://a.example.com",
		"",
		"   ",
		"://nonsense",
		"wss://[::1]:6041/ws",
	}
	want := []string{"td344:6041", "adapter.internal:6041", "a.example.com", "[::1]:6041"}
	got := dialableAddrs(in)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("dialableAddrs = %v, want %v", got, want)
	}
	if out := dialableAddrs(nil); len(out) != 0 {
		t.Errorf("dialableAddrs(nil) = %v, want nothing to add", out)
	}
}
