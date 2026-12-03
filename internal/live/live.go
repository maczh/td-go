// Package live holds what the TD_LIVE suites agree on: which adapter deployments to point
// at, the environment that overrides them, and how a test names the database it borrows.
//
// It deliberately opens nothing. A package that imported td could not be imported by td's
// own tests, and the dial call belongs with the package being tested anyway; what is worth
// sharing is the facts around it, so that moving a port means editing one table instead of
// three suites that must stay in step.
package live

import (
	"fmt"
	"net/url"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Endpoint is one server generation with the taosadapter in front of it.
type Endpoint struct {
	// Name is the subtest name, and the version a run must report to be that generation.
	Name string
	// AddrEnv overrides the WebSocket address; DefAddr is the port testdata/docker maps.
	AddrEnv string
	DefAddr string
	// VerWant is the version prefix the adapter reports, whichever handshake shape the
	// generation behind it uses.
	VerWant string
	// NativeEnv/DefNative are the same container's taosd port, for a suite that needs the
	// TCP route beside the SQL one.
	NativeEnv string
	DefNative string
}

// Adapters is the pair the compose fixture starts. Both are asserted side by side because
// the point of this module is that one client covers both generations, and a difference
// that only shows up on one of them -- the frame layout, a timestamp unit, an error shape --
// is exactly what a single-server test would miss.
var Adapters = []Endpoint{
	{
		Name: "3.3.6.0", AddrEnv: "TD336_WS_ADDR", DefAddr: "127.0.0.1:6141", VerWant: "3.3.6.0",
		NativeEnv: "TD336_ADDR", DefNative: "127.0.0.1:6130",
	},
	{
		Name: "3.4.4.2", AddrEnv: "TD344_WS_ADDR", DefAddr: "127.0.0.1:6241", VerWant: "3.4.4.2",
		NativeEnv: "TD344_ADDR", DefNative: "127.0.0.1:6230",
	},
}

// App is what the adapter logs a session under, so a live run is recognisable from the
// server side.
const App = "td-go-live"

// Env reads an override, falling back to the compose fixture's default.
func Env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// Addr is the endpoint's WebSocket host:port.
func Addr(t testing.TB, e Endpoint) string {
	t.Helper()
	return Env(e.AddrEnv, e.DefAddr)
}

// NativeAddr is the same container's taosd address.
func NativeAddr(t testing.TB, e Endpoint) string {
	t.Helper()
	return Env(e.NativeEnv, e.DefNative)
}

// User and Pass are the TDengine images' factory defaults, which the compose fixture leaves
// untouched; TD_USER and TD_PASS point the suites at a server with its own credentials.
func User() string { return Env("TD_USER", "root") }
func Pass() string { return Env("TD_PASS", "taosdata") }

// DeadAddr is an address that refuses a connection at once, which is what the endpoint a
// failover test starts on has to do: a port that filters packets instead would be indistinguishable
// from a retry policy that is merely slow, and the test would be measuring the wrong thing.
func DeadAddr() string { return Env("TD_DEAD_ADDR", "127.0.0.1:1") }

// Goroutines is the live goroutine count, for a suite that closes sessions and then wants to
// know the read pumps ended with them.
func Goroutines() int { return runtime.NumGoroutine() }

// Settle waits for the goroutine count to come back down to n and reports where it stopped.
// Closing a session ends its read pump asynchronously, so a comparison made the instant Close
// returns fails on a machine that simply had not run it yet; a wait with a deadline distinguishes
// that from a goroutine that is never coming back.
func Settle(t testing.TB, n int, within time.Duration) int {
	t.Helper()
	cur := runtime.NumGoroutine()
	deadline := time.Now().Add(within)
	for cur > n && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		cur = runtime.NumGoroutine()
	}
	return cur
}

// SkipUnless holds a suite until the containers are up, which is the only reason a normal
// `go test ./...` needs no server.
func SkipUnless(t testing.TB) {
	t.Helper()
	if os.Getenv("TD_LIVE") != "1" {
		t.Skip("set TD_LIVE=1 to run against the taosd containers in testdata/docker (make up)")
	}
}

// DSN builds the connection string for an endpoint. The password is percent-encoded because
// a credential that reaches a parser unescaped can silently lose a character, and an auth
// failure far from here is a poor way to learn that.
func DSN(t testing.TB, e Endpoint, db string) string {
	t.Helper()
	return fmt.Sprintf("%s:%s@ws(%s)/%s", url.QueryEscape(User()), url.QueryEscape(Pass()), Addr(t, e), db)
}

// DBName is a database name of its own, so a live run cannot disturb a server somebody is
// using by hand. The suite prefix keeps the two suites' leftovers distinguishable if a run
// is killed before its cleanup.
func DBName(suite string) string {
	return fmt.Sprintf("tdgo_%s_%d", suite, time.Now().UnixNano()%1e9)
}

// FirstLine shortens a statement for a failure message, where the whole INSERT of a thousand
// rows says nothing a name does not.
func FirstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i] + "..."
	}
	if len(s) > 120 {
		return s[:120] + "..."
	}
	return s
}
