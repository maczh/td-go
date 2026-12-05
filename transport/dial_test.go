package transport

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestNewEndpointsDropsBlanksAndDuplicates(t *testing.T) {
	got, err := NewEndpoints(" a:1 ", "a:1", "", "  ", "b:2")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"a:1", "b:2"}; strings.Join(got.List(), ",") != strings.Join(want, ",") {
		t.Errorf("List = %v, want %v", got.List(), want)
	}
	if strings.Join(got.Order(), ",") != "a:1,b:2" {
		t.Errorf("Order = %v, want the configuration order before anything has been dialed", got.Order())
	}

	for _, addrs := range [][]string{{}, {""}, {"  "}, nil} {
		if _, err := NewEndpoints(addrs...); !errors.Is(err, ErrBadEpSet) {
			t.Errorf("NewEndpoints(%q) = %v, want it to refuse rather than guess an address", addrs, err)
		}
	}
}

func TestEndpointsPinAndRotate(t *testing.T) {
	e, err := NewEndpoints("a:1", "b:2", "c:3")
	if err != nil {
		t.Fatal(err)
	}

	// A successful dial is remembered, so the next reconnect starts where the last one
	// worked rather than at whatever the config happened to list first.
	e.Succeeded("c:3")
	if got := e.Order(); got[0] != "c:3" {
		t.Errorf("Order after success = %v, want c:3 first", got)
	}
	if e.Current() != "c:3" {
		t.Errorf("Current = %s, want c:3", e.Current())
	}

	// Failing at the front moves it to the back; failing elsewhere does not disturb the
	// sweep in progress.
	e.Failed("c:3")
	if got := strings.Join(e.Order(), ","); got != "a:1,b:2,c:3" {
		t.Errorf("Order after the good endpoint failed = %s, want it to rotate away", got)
	}
	e.Failed("b:2")
	if got := strings.Join(e.Order(), ","); got != "a:1,b:2,c:3" {
		t.Errorf("Order after a non-leading failure = %s, want the sweep order left alone", got)
	}

	// An address the caller never heard of cannot pin anything.
	e.Succeeded("nowhere:99")
	if e.Current() != "a:1" {
		t.Errorf("Current = %s after an unknown address, want a:1", e.Current())
	}

	// A single endpoint has nowhere to rotate to.
	one, err := NewEndpoints("only:1")
	if err != nil {
		t.Fatal(err)
	}
	one.Failed("only:1")
	if one.Current() != "only:1" || one.Len() != 1 {
		t.Errorf("single endpoint list = %v, want it unchanged", one.List())
	}
}

func TestEndpointsAddAndRemove(t *testing.T) {
	e, err := NewEndpoints("a:1")
	if err != nil {
		t.Fatal(err)
	}
	if n := e.Add([]string{"b:2", "a:1", "", " c:3 "}); n != 2 {
		t.Errorf("Add reported %d new, want 2 (the duplicate and the blank are not new)", n)
	}
	if got := strings.Join(e.List(), ","); got != "a:1,b:2,c:3" {
		t.Errorf("List = %s", got)
	}

	e.Succeeded("c:3")
	if !e.Remove("c:3") {
		t.Fatal("Remove said the current endpoint was not there")
	}
	if e.Current() == "c:3" {
		t.Error("the cursor still points at a removed address")
	}
	// Order must stay a permutation of the list; a stale cursor would panic or repeat.
	if got := strings.Join(e.Order(), ","); got != "a:1,b:2" {
		t.Errorf("Order = %s, want a:1,b:2", got)
	}
	if e.Remove("gone:9") {
		t.Error("Remove reported dropping an address the list never had")
	}
}

func TestEndpointsCurrentAfterRemovingLast(t *testing.T) {
	e, err := NewEndpoints("only:1")
	if err != nil {
		t.Fatal(err)
	}
	if !e.Remove("only:1") {
		t.Fatal("Remove returned false")
	}
	if got := e.Current(); got != "" {
		t.Fatalf("Current = %q, want empty", got)
	}
}

func TestEndpointsFromEpSetLeadsWithInUse(t *testing.T) {
	es := EpSet{InUse: 2, Eps: []Ep{{"h1", 6030}, {"h2", 6030}, {"h3", 6030}}}
	e := EndpointsFromEpSet(es)
	if e == nil {
		t.Fatal("EndpointsFromEpSet returned nil for a filled EpSet")
	}
	if got := strings.Join(e.Order(), ","); got != "h3:6030,h1:6030,h2:6030" {
		t.Errorf("Order = %s, want the in-use endpoint followed by the others", got)
	}
	if EndpointsFromEpSet(EpSet{}) != nil {
		t.Error("an empty EpSet produced a list")
	}
}

func TestDialSweepsUntilOneAnswers(t *testing.T) {
	e, err := NewEndpoints("dead:1", "also-dead:2", "live:3")
	if err != nil {
		t.Fatal(err)
	}
	want := errors.New("no route to host")
	var tried []string
	err = DialPolicy{AutoReconnect: true, Interval: time.Millisecond, Retries: 3}.
		Dial(context.Background(), e, func(_ context.Context, addr string) error {
			tried = append(tried, addr)
			if addr == "live:3" {
				return nil
			}
			return want
		})
	if err != nil {
		t.Fatalf("Dial = %v, want the third endpoint to succeed", err)
	}
	if strings.Join(tried, ",") != "dead:1,also-dead:2,live:3" {
		t.Errorf("tried %v, want each endpoint once in order", tried)
	}
	if e.Current() != "live:3" {
		t.Errorf("Current = %s, want the endpoint that answered", e.Current())
	}
}

func TestDialReportsEveryEndpoint(t *testing.T) {
	e, err := NewEndpoints("a:1", "b:2")
	if err != nil {
		t.Fatal(err)
	}
	err = DialPolicy{AutoReconnect: true, Interval: time.Millisecond, Retries: 2}.
		Dial(context.Background(), e, func(_ context.Context, addr string) error {
			return errors.New("refused by " + addr)
		})
	if !errors.Is(err, ErrAllEndpointsDown) {
		t.Fatalf("Dial = %v, want it to wrap ErrAllEndpointsDown", err)
	}
	for _, want := range []string{"a:1: refused by a:1", "b:2: refused by b:2"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
}

func TestDialHonoursRetriesAndAutoReconnect(t *testing.T) {
	type caseT struct {
		name   string
		policy DialPolicy
		want   int // attempts expected against a two-endpoint list that always fails
	}
	cases := []caseT{
		{"zero policy takes the defaults", DialPolicy{}, 2 * DefaultReconnectRetries},
		{"retries count passes", DialPolicy{AutoReconnect: true, Interval: time.Millisecond, Retries: 2}, 4},
		{"no auto reconnect sweeps once", DialPolicy{AutoReconnect: false, Interval: time.Hour}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, err := NewEndpoints("a:1", "b:2")
			if err != nil {
				t.Fatal(err)
			}
			var attempts int
			err = tc.policy.Dial(context.Background(), e, func(_ context.Context, _ string) error {
				attempts++
				return errors.New("down")
			})
			if !errors.Is(err, ErrAllEndpointsDown) {
				t.Fatalf("Dial = %v, want the failure to be reportable", err)
			}
			if attempts != tc.want {
				t.Errorf("%d attempts, want %d", attempts, tc.want)
			}
		})
	}
}

func TestDialStopsWhenTheCallerGivesUp(t *testing.T) {
	e, err := NewEndpoints("a:1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	start := time.Now()
	// One long interval: the wait has to be abandonable, or a caller with a 30ms deadline
	// would hold a connection slot for two seconds. It must also read as a deadline rather
	// than as a cluster outage, because nothing refused anything here.
	err = DialPolicy{AutoReconnect: true, Interval: time.Hour, Retries: 10}.
		Dial(ctx, e, func(_ context.Context, _ string) error { return errors.New("down") })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Dial = %v, want the deadline to be the reason it stopped", err)
	}
	if errors.Is(err, ErrAllEndpointsDown) {
		t.Errorf("Dial = %v, want a timeout reported as a timeout rather than an outage", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Errorf("Dial waited %v past a 30ms deadline", d)
	}

	// A caller that had already given up before the first attempt sees the same contract.
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	err = DialPolicy{AutoReconnect: true, Retries: 5}.Dial(cancelled, e, func(_ context.Context, _ string) error {
		return errors.New("attempt refused")
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Dial with a canceled context = %v, want context.Canceled", err)
	}
}

func TestDialWithNoEndpoints(t *testing.T) {
	err := DialPolicy{}.Dial(context.Background(), nil, func(_ context.Context, _ string) error { return nil })
	if !errors.Is(err, ErrAllEndpointsDown) {
		t.Errorf("Dial with no list = %v, want it to refuse to try nothing", err)
	}
}

func TestNegativeRetriesSweepUntilCanceled(t *testing.T) {
	e, err := NewEndpoints("a:1")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	var attempts int
	err = DialPolicy{AutoReconnect: true, Interval: time.Millisecond, Retries: -1}.
		Dial(ctx, e, func(_ context.Context, _ string) error {
			attempts++
			return errors.New("down")
		})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Dial = %v, want the deadline to end the sweep", err)
	}
	// Both reasons survive: which of the two a caller matches depends on the question it is
	// asking, and the refusal text is what says whether the endpoint was ever reached.
	if !strings.Contains(err.Error(), "down") {
		t.Errorf("Dial = %v, want the endpoint's own reason in the message", err)
	}
	if attempts < 2 {
		t.Errorf("%d attempts, want the sweep to keep going until the deadline", attempts)
	}
}
