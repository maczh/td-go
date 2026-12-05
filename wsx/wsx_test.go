package wsx

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/types"
)

// dial connects to a fake with the timeouts a test can wait on.
func dial(t *testing.T, f *fakeAdapter) *Client {
	t.Helper()
	return dialWith(t, f, Config{})
}

func dialWith(t *testing.T, f *fakeAdapter, cfg Config) *Client {
	t.Helper()
	cfg.Addr = f.addr()
	cfg.User = "root"
	cfg.Password = "taosdata"
	cfg.DB = "test"
	c, err := Dial(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// TestHandshakeFrameShape pins the one quirk of the protocol that a generic JSON
// writer gets wrong: every frame is newline-terminated except conn. An adapter that
// sees a newline after the connect args reads a second, empty request.
func TestHandshakeFrameShape(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	res, err := c.Query(context.Background(), "select ts from t")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if err := res.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	free := waitText(t, f, `"action":"free_result"`)
	got := f.receivedText()
	if len(got) < 2 {
		t.Fatalf("adapter saw %d text frames, want the handshake plus a free_result", len(got))
	}
	if strings.HasSuffix(got[0], "\n") {
		t.Errorf("conn frame ends with a newline: %q", got[0])
	}
	if !strings.HasSuffix(free, "\n") {
		t.Errorf("free_result frame does not end with a newline: %q", free)
	}

	var req struct {
		Action string          `json:"action"`
		Args   json.RawMessage `json:"args"`
	}
	if err := json.Unmarshal([]byte(got[0]), &req); err != nil {
		t.Fatalf("conn frame is not the JSON it claims: %v", err)
	}
	if req.Action != actionConnect {
		t.Errorf("action = %q, want %q", req.Action, actionConnect)
	}
	var args connectArgs
	if err := json.Unmarshal(req.Args, &args); err != nil {
		t.Fatalf("conn args: %v", err)
	}
	for name, got := range map[string]string{"user": args.User, "password": args.Password, "db": args.DB} {
		if got == "" {
			t.Errorf("conn args dropped %s", name)
		}
	}
	if args.ReqID == 0 {
		t.Error("conn args carried req_id 0, which no caller could route a reply to")
	}
	if args.Connector != "td-go" {
		t.Errorf("connector = %q, want the td-go default", args.Connector)
	}
}

// TestVersionFromConn is the 3.4 shape: the connect answer names the server, so no
// second round trip is spent on it.
func TestVersionFromConn(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	if v := c.ServerVersion(); v != "3.4.4.2.community" {
		t.Errorf("ServerVersion = %q, want the conn answer", v)
	}
	for _, txt := range f.receivedText() {
		if strings.Contains(txt, `"action":"version"`) {
			t.Errorf("handshake asked for a version it was handed: %s", txt)
		}
	}
}

func TestBinaryQueryAvailable(t *testing.T) {
	if (&Client{cfg: Config{Path: "/rest/ws"}}).BinaryQueryAvailable() {
		t.Fatal("2.6 /rest/ws reported binary query support")
	}
	if (&Client{cfg: Config{Path: "/ws"}}).BinaryQueryAvailable() == false {
		t.Fatal("3.x /ws did not report binary query support")
	}
}

func TestFieldsOfRejectsNegativeCount(t *testing.T) {
	if _, err := fieldsOf(queryResp{FieldsCount: -1}); err == nil {
		t.Fatal("negative fields_count accepted")
	}
}

func TestTDengine2VersionFromConn(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.version = "2.6.0.0" })
	c := dial(t, f)
	if got := c.ServerVersion(); got != "2.6.0.0" {
		t.Fatalf("ServerVersion = %q, want 2.6.0.0", got)
	}
}

// TestVersionFallback is the 3.3 shape: conn says nothing, so the version action is
// the only way to learn what is on the other end.
func TestVersionFallback(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.hideVersion = true })
	c := dial(t, f)
	if v := c.ServerVersion(); v != "3.4.4.2.community" {
		t.Errorf("ServerVersion = %q, want the version action's answer", v)
	}
	var asked bool
	for _, txt := range f.receivedText() {
		asked = asked || strings.Contains(txt, `"action":"version"`)
	}
	if !asked {
		t.Error("no version action was sent")
	}
}

// TestVersionUnknownButUsable covers a deployment that implements conn and not
// version. The connection works, so a version that will not answer must not fail it;
// td-go reports an empty string instead of guessing.
func TestVersionUnknownButUsable(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) {
		s.hideVersion = true
		s.versionCode = errs.AdapterCodeInternal
		s.versionMsg = "unknown action"
	})
	c := dial(t, f)
	if v := c.ServerVersion(); v != "" {
		t.Errorf("ServerVersion = %q, want empty", v)
	}
	if c.IsClosed() {
		t.Error("a server that will not state its version killed a working connection")
	}
}

// TestAuthFailureIsATDengineCode is the point of errs.FromAdapter: the adapter's 855
// has to arrive as the code every other td-go transport reports, or callers cannot
// write one errors.Is chain for both paths.
func TestAuthFailureIsATDengineCode(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) {
		s.connCode = 855
		s.connMsg = "Authentication failure"
	})
	_, err := Dial(context.Background(), Config{Addr: f.addr(), User: "root", Password: "wrong"})
	if err == nil {
		t.Fatal("a refused handshake returned no error")
	}
	if !errors.Is(err, errs.MndAuthFailure) {
		t.Errorf("errors.Is(err, MndAuthFailure) = false for %v", err)
	}
	var we *Error
	if !errors.As(err, &we) {
		t.Fatalf("error is %T, want *wsx.Error", err)
	}
	if !we.Known {
		t.Error("855 is a TDengine code, so Known must be true")
	}
	if we.Msg != "Authentication failure" {
		t.Errorf("Msg = %q, want the adapter's own text", we.Msg)
	}
	if we.Action != actionConnect {
		t.Errorf("Action = %q, want conn", we.Action)
	}
	if !strings.Contains(err.Error(), "TSDB_CODE_MND_AUTH_FAILURE") {
		t.Errorf("Error() = %q, want the macro name", err.Error())
	}
	if f.connectionCount() != 1 {
		t.Errorf("handshake left %d connections open", f.connectionCount())
	}
}

// TestAdapterInternalCode keeps a failure that is the adapter's own reportable: no
// TDengine code has 0xffff in its low 16 bits, so Known says "believe the message".
func TestAdapterInternalCode(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.connCode = errs.AdapterCodeInternal })
	_, err := Dial(context.Background(), Config{Addr: f.addr()})
	if err == nil {
		t.Fatal("a refused handshake returned no error")
	}
	var we *Error
	if !errors.As(err, &we) {
		t.Fatalf("error is %T, want *wsx.Error", err)
	}
	if we.Known {
		t.Error("65535 is not a TDengine code; Known must be false so the caller reads Msg")
	}
	if we.Code != errs.AdapterCodeInternal {
		t.Errorf("Code = %d, want the raw number kept", we.Code)
	}
}

// TestQueryBlocks walks the whole read path: binary_query for the metadata, one
// fetch_raw_block per block, completed at the end.
func TestQueryBlocks(t *testing.T) {
	blockA := []byte(strings.Repeat("A", 64))
	blockB := []byte(strings.Repeat("B", 32))
	f := newFake(t)
	f.setBlocks(blockA, blockB)
	c := dial(t, f)

	res, err := c.Query(context.Background(), "select ts, i from t")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if res.ID != 1 {
		t.Errorf("result handle = %d, want the one the metadata named", res.ID)
	}
	if len(res.Fields) != 2 {
		t.Fatalf("%d fields, want 2", len(res.Fields))
	}
	want := []Field{
		{Name: "ts", Type: types.Timestamp, Length: 8},
		{Name: "i", Type: types.Int, Length: 4},
	}
	for i, w := range want {
		if res.Fields[i].Name != w.Name || res.Fields[i].Type != w.Type || res.Fields[i].Length != w.Length {
			t.Errorf("field %d = %+v, want %+v", i, res.Fields[i], w)
		}
	}
	if res.IsUpdate {
		t.Error("a SELECT reported IsUpdate")
	}

	var blocks [][]byte
	for {
		b, done, err := res.NextBlock(context.Background())
		if err != nil {
			t.Fatalf("NextBlock: %v", err)
		}
		if done {
			break
		}
		blocks = append(blocks, b)
		if len(blocks) > 8 {
			t.Fatal("the result never completed")
		}
	}
	if len(blocks) != 2 {
		t.Fatalf("%d blocks, want the 2 that were scripted", len(blocks))
	}
	if string(blocks[0]) != string(blockA) || string(blocks[1]) != string(blockB) {
		t.Error("block bytes did not survive the frame")
	}
	if !res.Done() {
		t.Error("Done after the completed flag = false")
	}
	if b, done, err := res.NextBlock(context.Background()); !done || err != nil || b != nil {
		t.Errorf("a completed result returned (%d bytes, done=%v, err=%v)", len(b), done, err)
	}

	if err := res.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := res.Close(); err != nil {
		t.Errorf("Close twice: %v", err)
	}

	// Close is idempotent on this side, so the second call must not notify again.
	waitText(t, f, `"action":"free_result"`)
	time.Sleep(50 * time.Millisecond)
	frees := 0
	for _, txt := range f.receivedText() {
		if strings.Contains(txt, `"action":"free_result"`) {
			frees++
		}
	}
	if frees != 1 {
		t.Errorf("%d free_result frames, want exactly 1 however many times Close ran", frees)
	}
}

// TestFetchRequestShape reads the bytes the client put on the wire, since an offset
// that is wrong at both ends would still pass TestQueryBlocks.
func TestFetchRequestShape(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	res, err := c.Query(context.Background(), "select ts from t")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if _, _, err := res.NextBlock(context.Background()); err != nil {
		t.Fatalf("NextBlock: %v", err)
	}

	bin := f.receivedBinary()
	if len(bin) != 2 {
		t.Fatalf("%d binary frames, want the query and one fetch", len(bin))
	}
	query, fetch := bin[0], bin[1]
	if n := len(query); n != reqQueryHeadLen+len("select ts from t") {
		t.Errorf("query frame is %d bytes, want the header plus the statement", n)
	}
	if got := string(query[reqQueryHeadLen:]); got != "select ts from t" {
		t.Errorf("query payload = %q", got)
	}
	if got := binary.LittleEndian.Uint32(query[reqPayloadLenOff:]); got != uint32(len("select ts from t")) {
		t.Errorf("declared payload length = %d", got)
	}
	if got := binary.LittleEndian.Uint64(query[reqTypeOffset:]); got != msgBinaryQuery {
		t.Errorf("query message type = %d, want %d", got, msgBinaryQuery)
	}
	if got := binary.LittleEndian.Uint64(query[reqArgOffset:]); got != 0 {
		t.Errorf("query argument = %d, want 0", got)
	}
	if got := binary.LittleEndian.Uint16(query[reqVerOffset:]); got != protoVersion {
		t.Errorf("protocol version = %d, want %d", got, protoVersion)
	}

	if got := binary.LittleEndian.Uint64(fetch[reqTypeOffset:]); got != msgFetchRawBlock {
		t.Errorf("fetch message type = %d, want %d", got, msgFetchRawBlock)
	}
	if got := binary.LittleEndian.Uint64(fetch[reqArgOffset:]); got != res.ID {
		t.Errorf("fetch argument = %d, want the handle %d", got, res.ID)
	}
	if len(fetch) != reqHeadLen {
		t.Errorf("fetch frame is %d bytes, want the header alone", len(fetch))
	}
	if a, b := binary.LittleEndian.Uint64(query[0:]), binary.LittleEndian.Uint64(fetch[0:]); a == b {
		t.Errorf("two requests shared req_id %d", a)
	}
}

func TestExecRefusesRows(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	_, err := c.Exec(context.Background(), "select ts, i from t")
	if err == nil {
		t.Fatal("Exec accepted a statement that returns rows")
	}
	if !strings.Contains(err.Error(), "use Query") {
		t.Errorf("error = %v, want it to point at Query", err)
	}
	if !strings.Contains(waitText(t, f, `"action":"free_result"`), `"id":1`) {
		t.Error("Exec dropped the rows without freeing the handle they live under")
	}
}

func TestExecUpdate(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.isUpdate = true; s.affectedRows = 3 })
	c := dial(t, f)
	n, err := c.Exec(context.Background(), "insert into t values (now, 1)")
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if n != 3 {
		t.Errorf("affected = %d, want 3", n)
	}
	if len(f.receivedBinary()) != 1 {
		t.Error("a write fetched blocks nobody asked for")
	}
}

func TestQueryServerError(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) {
		s.queryAsJSON = true
		s.queryCode = 9731
		s.queryMsg = "Table does not exist"
	})
	c := dial(t, f)
	_, err := c.Query(context.Background(), "select * from nosuchtable")
	if !errors.Is(err, errs.ParTableNotExist) {
		t.Errorf("errors.Is(err, ParTableNotExist) = false for %v", err)
	}
}

// TestStaleHandle covers a result the adapter has forgotten. It answers a binary
// request with a binary frame carrying a code, which is not the success shape, so the
// caller must see the server's reason rather than an empty block.
func TestStaleHandle(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	res, err := c.Query(context.Background(), "select ts from t")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	f.set(func(s *fakeState) { s.staleResult = true })

	_, done, err := res.NextBlock(context.Background())
	if err == nil {
		t.Fatal("a forgotten handle reported success")
	}
	if done {
		t.Error("an error is not the end of the result; the handle still needs freeing")
	}
	var we *Error
	if !errors.As(err, &we) {
		t.Fatalf("error is %T, want *wsx.Error", err)
	}
	if we.Msg != "result is nil" {
		t.Errorf("Msg = %q", we.Msg)
	}
}

// TestJSONReplyToFetch is the other shape of the same failure: some adapter releases
// answer a stale handle in text.
func TestJSONReplyToFetch(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.jsonInsteadOfBinary = true })
	c := dial(t, f)
	res, err := c.Query(context.Background(), "select ts from t")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	_, _, err = res.NextBlock(context.Background())
	if err == nil {
		t.Fatal("a text answer to a binary request reported success")
	}
	if !strings.Contains(err.Error(), "result is nil") {
		t.Errorf("error = %v, want the adapter's message", err)
	}
}

func TestEmptyBlockIsNotCompletion(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	res, err := c.Query(context.Background(), "select ts from t")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	// completed=0 with a zero length block is a frame no measured adapter sends, and
	// reporting "no more rows" for it would silently truncate the result.
	f.set(func(s *fakeState) { s.emptyBlock = true })
	_, _, err = res.NextBlock(context.Background())
	if !errors.Is(err, ErrBadBinaryFrame) {
		t.Errorf("error = %v, want %v", err, ErrBadBinaryFrame)
	}
}

// TestConcurrentQueries is the reason requests carry a client-chosen req_id: 64
// callers share one socket and each must get its own answer. Run with -race.
func TestConcurrentQueries(t *testing.T) {
	const callers = 64
	f := newFake(t)
	blocks := make([][]byte, 0, callers*2+8)
	for i := 0; i < callers*2+8; i++ {
		blocks = append(blocks, []byte{byte(i), byte(i >> 8)})
	}
	f.setBlocks(blocks...)
	c := dial(t, f)

	var wg sync.WaitGroup
	errs := make([]error, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, err := c.Query(context.Background(), "select ts from t")
			if err != nil {
				errs[i] = err
				return
			}
			var seen int
			for {
				_, done, err := res.NextBlock(context.Background())
				if err != nil {
					errs[i] = err
					break
				}
				if done {
					break
				}
				seen++
			}
			if err := res.Close(); err != nil {
				errs[i] = err
			}
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("caller %d: %v", i, err)
		}
	}
	if c.IsClosed() {
		t.Errorf("client died under concurrency: %v", c.Err())
	}
	if got := c.Dropped(); got != 0 {
		t.Errorf("%d frames were dropped, which means a reply went to the wrong caller", got)
	}

	seen := make(map[uint64]bool, len(f.receivedBinary()))
	for _, b := range f.receivedBinary() {
		id := binary.LittleEndian.Uint64(b[0:])
		if seen[id] {
			t.Fatalf("req_id %d was issued twice", id)
		}
		seen[id] = true
	}
	if n := f.connectionCount(); n != 1 {
		t.Errorf("%d connections for %d concurrent callers, want the socket multiplexed", n, callers)
	}
}

// TestCancelKeepsConnection is the invariant that makes a canceled call cheap: the
// abandoned response is routed to nobody, and the stream still lines up.
func TestCancelKeepsConnection(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.binaryDelay = 150 * time.Millisecond })
	c := dial(t, f)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := c.Query(ctx, "select ts from t")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled query returned %v", err)
	}
	if _, err := c.Query(context.Background(), "select ts from t"); err != nil {
		t.Fatalf("query after a cancelled one: %v", err)
	}
	// The abandoned answer arrives while the next call is in flight, so it is counted
	// rather than mistaken for something the caller wanted.
	waitFor(t, func() bool { return c.Dropped() >= 1 }, "the late response to be counted")
	if c.IsClosed() {
		t.Errorf("a cancelled call killed the connection: %v", c.Err())
	}
}

func TestCloseWakesWaiters(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.dropBinary = true })
	c := dial(t, f)

	done := make(chan error, 1)
	go func() {
		_, err := c.Query(context.Background(), "select ts from t")
		done <- err
	}()
	waitFor(t, func() bool { return len(f.receivedBinary()) > 0 }, "the query to reach the adapter")
	c.Close()

	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Errorf("waiter woke with %v, want ErrClosed", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not wake the waiter")
	}

	if _, err := c.Query(context.Background(), "select ts from t"); !errors.Is(err, ErrClosed) {
		t.Errorf("query on a closed client returned %v, want ErrClosed", err)
	}
}

// TestIdleReadTimeout distinguishes the socket's idle guard from a per-call budget:
// a connection that delivers nothing dies, and everybody waiting on it finds out.
func TestIdleReadTimeout(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.dropBinary = true })
	c := dialWith(t, f, Config{ReadTimeout: 120 * time.Millisecond})

	_, err := c.Query(context.Background(), "select ts from t")
	if err == nil {
		t.Fatal("a socket that delivered nothing stayed healthy")
	}
	var ne net.Error
	if !errors.As(err, &ne) || !ne.Timeout() {
		t.Errorf("error %v is not a timeout, so a caller cannot tell idle from broken", err)
	}
	if !c.IsClosed() {
		t.Error("an expired idle deadline left the client reporting itself usable")
	}
}

// TestFrameTooLarge bounds what one inbound message may cost, which is the difference
// between a confused adapter and a denial of service.
func TestFrameTooLarge(t *testing.T) {
	f := newFake(t)
	// The limit has to sit above the metadata answer and below the block, so that what
	// it stops is the oversized fetch rather than the connection.
	c := dialWith(t, f, Config{MaxFrameBytes: 512})
	res, err := c.Query(context.Background(), "select ts from t")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	f.setBlocks([]byte(strings.Repeat("x", 4096)))
	if _, _, err := res.NextBlock(context.Background()); !errors.Is(err, websocket.ErrReadLimit) {
		t.Errorf("error = %v, want the read limit to fire", err)
	}
}

func TestDialUpgradesFailed(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer s.Close()

	_, err := Dial(context.Background(), Config{Addr: strings.TrimPrefix(s.URL, "http://")})
	if err == nil {
		t.Fatal("a port that is not an adapter connected")
	}
	// The status is what makes the message actionable: 404 means the wrong port, 401
	// means a deployment that wants a token.
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("error = %v, want the HTTP status", err)
	}
}

func TestDialUnreachableAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	c, err := Dial(ctx, Config{Addr: "127.0.0.1:1", TLS: true, DialTimeout: 300 * time.Millisecond})
	if err == nil {
		c.Close()
		t.Fatal("wss to a closed port connected")
	}
	if !strings.Contains(err.Error(), "127.0.0.1:1") {
		t.Errorf("error = %v, want the address named", err)
	}
}

func TestServerSideCloseFailsCallers(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	f.set(func(s *fakeState) { s.dropBinary = true })

	done := make(chan error, 1)
	go func() {
		_, err := c.Query(context.Background(), "select ts from t")
		done <- err
	}()
	waitFor(t, func() bool { return len(f.receivedBinary()) > 0 }, "the query to reach the adapter")

	// Drop the socket the way a restarting adapter does.
	f.dropConnections()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a dropped socket returned a result")
		}
		if c.Err() == nil {
			t.Error("the client still reports itself usable after the peer vanished")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the peer hanging up did not wake the waiter")
	}
}

// waitFor polls until cond holds, so an assertion about a frame the adapter should
// have seen, or a counter the read pump owns, does not become a race with the test's
// own timing.
func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// waitText polls until a frame containing substr reaches the fake. Close is fire and
// forget, so nothing in the client waits for the server to have seen it.
func waitText(t *testing.T, f *fakeAdapter, substr string) string {
	t.Helper()
	waitFor(t, func() bool {
		for _, txt := range f.receivedText() {
			if strings.Contains(txt, substr) {
				return true
			}
		}
		return false
	}, "a frame containing "+substr)
	for _, txt := range f.receivedText() {
		if strings.Contains(txt, substr) {
			return txt
		}
	}
	return ""
}

func TestReqIDOfBinaryBothLayouts(t *testing.T) {
	full := binaryFrame(99, msgFetchRawBlock, 7, 0, "", true, nil, fakeState{})
	if id, ok := reqIDOfBinary(full); !ok || id != 99 {
		t.Errorf("extended header routed to req_id %d (ok=%v), want 99", id, ok)
	}

	// The older layout puts the req id where the argument field sits here.
	old := make([]byte, reqHeadLen)
	binary.LittleEndian.PutUint64(old[reqArgOffset:], 1234)
	if id, ok := reqIDOfBinary(old); !ok || id != 1234 {
		t.Errorf("legacy frame routed to req_id %d (ok=%v), want 1234", id, ok)
	}
	if _, ok := reqIDOfBinary(old[:reqArgOffset]); ok {
		t.Error("a frame with no room for a req id claimed one")
	}
}

// TestDecodeBinaryRespCorrupt feeds the parser the frames a confused peer can produce.
// Each case must be refused: guessing at a truncated header is how a partial block
// becomes a result that looks complete.
func TestDecodeBinaryRespCorrupt(t *testing.T) {
	base := func() []byte {
		return binaryFrame(5, msgFetchRawBlock, 1, 0, "note", false, []byte("0123456789"), fakeState{})
	}
	mutate := func(t *testing.T, fn func([]byte)) []byte {
		t.Helper()
		b := base()
		fn(b)
		return b
	}

	// partial marks a frame the parser read far enough to be able to name the code and
	// the request; the two earliest rejections cannot say anything trustworthy about
	// either, so they return no decode at all.
	tests := []struct {
		name    string
		b       []byte
		want    error
		partial bool
	}{
		{"good", base(), nil, false},
		{"truncated header", base()[:respMinLen-1], ErrShortBinaryFrame, false},
		{"no marker", mutate(t, func(b []byte) {
			binary.LittleEndian.PutUint64(b[0:], 0)
		}), ErrNoBinaryMarker, false},
		{"wrong version", mutate(t, func(b []byte) {
			binary.LittleEndian.PutUint16(b[respVersion:], protoVersion+1)
		}), ErrBadBinaryVersion, true},
		{"wrong type", mutate(t, func(b []byte) {
			binary.LittleEndian.PutUint64(b[respType:], msgBinaryQuery)
		}), ErrWrongMessageType, true},
		{"message longer than frame", mutate(t, func(b []byte) {
			binary.LittleEndian.PutUint32(b[respMsgLen:], uint32(len(b)))
		}), ErrBadBinaryFrame, true},
		{"no room for the tail", mutate(t, func(b []byte) {
			binary.LittleEndian.PutUint32(b[respMsgLen:], uint32(len(b)-respMsgStart))
		}), ErrShortBinaryFrame, true},
		{"incomplete block tail", func() []byte {
			b := base()
			tail := respMsgStart + len("note")
			return b[:tail+respMinTail]
		}(), ErrShortBinaryFrame, true},
		{"block longer than frame", mutate(t, func(b []byte) {
			tail := respMsgStart + len("note")
			binary.LittleEndian.PutUint32(b[tail+9:], 1<<20)
		}), ErrBadBinaryFrame, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := decodeBinaryResp(tc.b, msgFetchRawBlock)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("decodeBinaryResp: %v", err)
				}
				if r.ReqID != 5 || r.ID != 1 || r.Msg != "note" || r.Completed || string(r.Block) != "0123456789" {
					t.Errorf("decoded %+v, want the fields the frame carried", *r)
				}
				if r.Timing != 42 {
					t.Errorf("Timing = %d, want the server's reported microseconds", r.Timing)
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			if tc.partial && r == nil {
				t.Fatal("a rejected frame returned no partial decode; callers need its code")
			}
			if !tc.partial && r != nil {
				t.Errorf("a frame with no trustworthy header decoded to %+v", *r)
			}
		})
	}
}

// TestCompletedCarriesNoBlock keeps the two ways a result ends apart: completed means
// "no more blocks", a code means "the fetch failed", and neither is an empty block.
func TestDecodeRespErrorAndCompletion(t *testing.T) {
	done := binaryFrame(1, msgFetchRawBlock, 1, 0, "", true, nil, fakeState{})
	r, err := decodeBinaryResp(done, msgFetchRawBlock)
	if err != nil || !r.Completed || len(r.Block) != 0 {
		t.Fatalf("completed decode: %+v, %v", r, err)
	}

	failed := binaryFrame(1, msgFetchRawBlock, 1, 65535, "result is nil", true, nil, fakeState{})
	r, err = decodeBinaryResp(failed, msgFetchRawBlock)
	if err != nil {
		t.Fatalf("an error code is still a well formed frame: %v", err)
	}
	if r.Code != 65535 || r.Msg != "result is nil" {
		t.Errorf("decoded %+v", *r)
	}
}

// TestHandshakeCarriesTheAuthFields is the M1.5 half of cloud and two-factor support that the
// WebSocket route can honour: the token is a query parameter, because that is where taosadapter
// reads it, and the two-factor fields are handshake arguments. The token in this test is written
// to break a hand-built URL, which is the only way to prove it is encoded rather than pasted.
func TestHandshakeCarriesTheAuthFields(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.instances = []string{"10.0.0.2:6041", "10.0.0.3:6041"} })

	c, err := Dial(context.Background(), Config{
		Addr:          f.addr(),
		Token:         "abc&x=1 /",
		TOTPCode:      "123456",
		BearerToken:   "bearer",
		ListInstances: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	uri := f.requestURI(0)
	if !strings.HasPrefix(uri, "/ws?") {
		t.Fatalf("upgrade path = %q, want /ws with the token as a query parameter", uri)
	}
	if !strings.Contains(uri, "token=abc%26x%3D1+%2F") {
		t.Errorf("upgrade URI = %q, want the token escaped into one parameter", uri)
	}
	q, err := url.ParseQuery(strings.SplitN(uri, "?", 2)[1])
	if err != nil {
		t.Fatal(err)
	}
	if got := q["token"]; len(got) != 1 || got[0] != "abc&x=1 /" {
		t.Errorf("token parameter = %q, want the one value the config held", got)
	}

	args := f.connectArgs()
	for key, want := range map[string]string{"totp_code": "123456", "bearer_token": "bearer"} {
		if got, _ := args[key].(string); got != want {
			t.Errorf("%s = %v, want %q", key, args[key], want)
		}
	}
	if asked, _ := args["list_instances"].(bool); !asked {
		t.Errorf("list_instances = %v, want the handshake to ask for the peer list", args["list_instances"])
	}
	if got := c.Instances(); strings.Join(got, ",") != "10.0.0.2:6041,10.0.0.3:6041" {
		t.Errorf("Instances = %v, want what the adapter reported", got)
	}
}

// TestHandshakeOmitsFieldsNobodySet keeps a plain deployment's bytes plain: driver-go sends
// every field with an empty value, and an adapter that validates what it is given should not be
// the reason a working DSN starts failing.
func TestHandshakeOmitsFieldsNobodySet(t *testing.T) {
	f := newFake(t)
	f.set(func(s *fakeState) { s.instances = []string{"10.0.0.2:6041"} })

	c, err := Dial(context.Background(), Config{Addr: f.addr(), User: "root", Password: "taosdata"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if uri := f.requestURI(0); uri != "/ws" {
		t.Errorf("upgrade URI = %q, want no query section", uri)
	}
	args := f.connectArgs()
	for _, key := range []string{"totp_code", "bearer_token", "list_instances"} {
		if _, ok := args[key]; ok {
			t.Errorf("conn args carry %s = %v, want it absent when unset", key, args[key])
		}
	}
	if len(c.Instances()) != 0 {
		t.Errorf("Instances = %v for a handshake that did not ask", c.Instances())
	}
}
