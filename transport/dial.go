package transport

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Defaults shared with the DSN, taken from what taosWS uses so a program moved from the
// official driver keeps the behaviour it tuned for.
const (
	// DefaultReconnectInterval is how long Dial waits before another pass over the
	// endpoints.
	DefaultReconnectInterval = 2 * time.Second
	// DefaultReconnectRetries is how many passes a pass is worth: taosWS sends three
	// connection requests before it gives a caller the failure.
	DefaultReconnectRetries = 3
)

// DialPolicy is how hard a client tries when an endpoint refuses it.
//
// It holds no state and starts no goroutine: a reconnect is a caller's dial that has not
// returned yet, which is what makes a canceled context a clean stop rather than something a
// background loop has to notice.
type DialPolicy struct {
	// AutoReconnect allows the wait between passes. When it is false a single sweep runs,
	// so a caller that would rather fail in one timeout than in three intervals gets that.
	AutoReconnect bool
	// Interval is the pause between passes; 0 means DefaultReconnectInterval.
	Interval time.Duration
	// Retries counts passes over the endpoint list, not individual attempts: with three
	// endpoints and Retries 3, a fully dead cluster costs nine attempts. Zero means
	// DefaultReconnectRetries, and a negative value means keep sweeping until the context
	// expires.
	Retries int
}

// DefaultDialPolicy is what an unspecified policy means: reconnect, sweep three times, two
// seconds apart.
func DefaultDialPolicy() DialPolicy {
	return DialPolicy{AutoReconnect: true, Interval: DefaultReconnectInterval, Retries: DefaultReconnectRetries}
}

// IsZero reports a policy nobody configured. Every knob here is default-on in the reference
// driver, so an unset struct has to mean the defaults rather than the zero fields -- which is
// also what the rest of this module's Configs do with a zero timeout.
func (p DialPolicy) IsZero() bool { return p == DialPolicy{} }

func (p DialPolicy) withDefaults() DialPolicy {
	if p.IsZero() {
		return DefaultDialPolicy()
	}
	if p.Interval == 0 {
		p.Interval = DefaultReconnectInterval
	}
	if p.Retries == 0 {
		p.Retries = DefaultReconnectRetries
	}
	return p
}

// ErrAllEndpointsDown reports that every pass over every endpoint failed, with one error per
// endpoint from the last pass so the reason is visible without a log.
var ErrAllEndpointsDown = errors.New("transport: every endpoint refused the connection")

// Dial runs attempt against the endpoints until one succeeds, the policy runs out, or ctx is
// done.
//
// attempt is expected to be a dial that returns quickly on a dead address; the policy does not
// impose a per-attempt timeout of its own, because the caller's transport already has one and a
// second bound would only make the two disagree about which wins.
//
// The endpoint list is reordered as it goes: an address that accepts is pinned, one that
// refuses while believed good moves to the back. A pool that dials repeatedly therefore stops
// paying for a dead adapter after the first sweep.
//
// Exhausting the policy returns ErrAllEndpointsDown with one error per endpoint; a context that
// ends the dial first returns the context error instead, so a caller with too short a deadline
// is not told its cluster is down.
func (p DialPolicy) Dial(ctx context.Context, eps *Endpoints, attempt func(ctx context.Context, addr string) error) error {
	if eps == nil || eps.Len() == 0 {
		return fmt.Errorf("%w: no endpoint to dial", ErrAllEndpointsDown)
	}
	p = p.withDefaults()
	if !p.AutoReconnect && p.Retries > 1 {
		// AutoReconnect off means "do not wait", not "try once per endpoint", so the sweep
		// still happens -- it is what a list of addresses is for.
		p.Retries = 1
	}

	var lastErrs []error
	for pass := 0; p.Retries < 0 || pass < p.Retries; pass++ {
		if err := ctx.Err(); err != nil {
			// A caller that has run out of time is not an outage, and saying every endpoint
			// refused would send it looking in the wrong place.
			return fmt.Errorf("transport: dial %s: %w", eps, err)
		}
		if pass > 0 {
			if err := sleep(ctx, p.Interval); err != nil {
				// The waits only happen between passes, so the endpoints that refused are
				// already known and belong in the message: this caller is giving up on a
				// deployment it has just watched fail.
				return fmt.Errorf("transport: dial %s: gave up waiting to reconnect: %w (%s)",
					eps, err, strings.Join(errStrings(lastErrs), "; "))
			}
		}
		lastErrs = lastErrs[:0]
		for _, addr := range eps.Order() {
			err := attempt(ctx, addr)
			if err == nil {
				eps.Succeeded(addr)
				return nil
			}
			eps.Failed(addr)
			// A canceled caller is not an endpoint failure: returning the refusal alone would
			// make a timeout look like an outage in the error text. Both are wrapped, because
			// which one a caller wants to match depends on whether it is asking "did my
			// deadline fire" or "what did the address say", and the two are decided a
			// microsecond apart on this path.
			if cerr := ctx.Err(); cerr != nil {
				return fmt.Errorf("transport: dial %s: the caller gave up on %s: %w (endpoint said: %w)",
					eps, addr, cerr, err)
			}
			lastErrs = append(lastErrs, fmt.Errorf("%s: %w", addr, err))
		}
	}
	return fmt.Errorf("%w (%s)", ErrAllEndpointsDown, strings.Join(errStrings(lastErrs), "; "))
}

func errStrings(errs []error) []string {
	out := make([]string, len(errs))
	for i, e := range errs {
		out[i] = e.Error()
	}
	return out
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
