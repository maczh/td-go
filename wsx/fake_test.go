package wsx

import (
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// fakeAdapter is an in-process taosadapter for these tests. It is deliberately not
// faithful in general: it exists so a test can say "answer this query with these two
// blocks" or "refuse the handshake with code 855", which a live server cannot be made
// to do on demand.
//
// Response frames are built by hand rather than with this package's builders, so a
// wrong offset in the parser is not hidden by the same wrong offset in a writer.
type fakeAdapter struct {
	t  *testing.T
	s  *httptest.Server
	up websocket.Upgrader

	mu      sync.Mutex
	wmu     sync.Mutex // gorilla allows one writer; a delayed answer is a second goroutine
	conns   int
	live    []*websocket.Conn
	texts   []string // every text frame received, raw
	uris    []string // the request URI of each upgrade, so a query parameter is visible
	connArg json.RawMessage
	// insertArg is the last schemaless insert body, kept as the client wrote it.
	insertArg json.RawMessage
	binReqs   [][]byte // every binary frame received
	fs        fakeState
}

// fakeState is the test-scriptable behaviour of the fake. It is copied under mu so a
// test may change it while the connection is open, which the idle-timeout and
// stale-handle cases need.
type fakeState struct {
	blocks   [][]byte // fetch_raw_block answers, in order
	connCode uint32   // non-zero makes the handshake refuse
	connMsg  string
	// version is what the server reports, in either place it can be asked.
	version string
	// hideVersion makes the conn answer omit the version field, which is the shape a
	// 3.3 adapter has, so the client has to fall back to the version action.
	hideVersion bool
	// dropBinary accepts a binary request and never answers, for the idle-timeout test.
	dropBinary bool
	// noBinaryMarker answers fetch_raw_block in the layout without the extended header.
	noBinaryMarker bool
	// jsonInsteadOfBinary answers a binary request in text, as the adapter does when it
	// has no such handle.
	jsonInsteadOfBinary bool
	// staleResult answers "result is nil" in a binary frame, which is what a 3.4
	// adapter reports for a handle it has forgotten.
	staleResult bool
	// queryAsJSON answers binary_query in the JSON text protocol rather than returning
	// metadata, i.e. the failure shape a query with a syntax error takes.
	queryAsJSON bool
	queryCode   uint32
	queryMsg    string
	// binaryDelay answers a binary request from a goroutine after this long, which is
	// how a response that arrives after its caller gave up is produced.
	binaryDelay time.Duration
	// emptyBlock reports completed=0 with a zero length block, a frame no measured
	// adapter sends.
	emptyBlock bool
	// isUpdate makes the query metadata describe a write, so Exec has something to
	// report a count for.
	isUpdate     bool
	affectedRows int64
	// instances is the peer list the conn answer reports, which is what an adapter in front
	// of several instances returns when the handshake asks.
	instances []string
	// versionCode non-zero makes the version action fail, which is what a deployment
	// that does not implement it does.
	versionCode uint32
	versionMsg  string
	// insertCode/insertMsg make the schemaless insert action refuse, which is how a bad
	// protocol or a missing table gets tested without a server.
	insertCode     uint32
	insertMsg      string
	insertAffected int64
}

func newFake(t *testing.T) *fakeAdapter {
	t.Helper()
	f := &fakeAdapter{t: t}
	f.fs.version = "3.4.4.2.community"
	f.s = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.s.Close)
	return f
}

// addr is the host:port to hand a Client, with the http:// scheme cut off.
func (f *fakeAdapter) addr() string { return strings.TrimPrefix(f.s.URL, "http://") }

func (f *fakeAdapter) state() fakeState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fs
}

// set changes the fake's behaviour mid-connection.
func (f *fakeAdapter) set(fn func(*fakeState)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(&f.fs)
}

// setBlocks scripts the fetch_raw_block answers, in order; after the last one the
// fake reports the result completed.
func (f *fakeAdapter) setBlocks(blocks ...[]byte) {
	f.set(func(s *fakeState) { s.blocks = blocks })
}

// dropConnections hangs up every open socket, which is how an adapter being restarted
// or killed ends a session.
func (f *fakeAdapter) dropConnections() {
	f.mu.Lock()
	live := f.live
	f.live = nil
	f.mu.Unlock()
	for _, c := range live {
		_ = c.Close()
	}
}

// connectionCount is how many WebSockets the client has opened.
func (f *fakeAdapter) connectionCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conns
}

// receivedText is every text frame the fake saw, in order.
func (f *fakeAdapter) receivedText() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.texts...)
}

// receivedBinary is every binary frame the fake saw, in order.
func (f *fakeAdapter) receivedBinary() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.binReqs...)
}

func (f *fakeAdapter) handle(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/ws" {
		f.t.Errorf("adapter path = %q, want /ws", r.URL.Path)
		http.NotFound(w, r)
		return
	}
	c, err := f.up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer c.Close()

	f.mu.Lock()
	f.conns++
	f.live = append(f.live, c)
	f.uris = append(f.uris, r.URL.RequestURI())
	f.mu.Unlock()

	for {
		typ, body, err := c.ReadMessage()
		if err != nil {
			return
		}
		st := f.state()
		if typ == websocket.BinaryMessage {
			f.mu.Lock()
			f.binReqs = append(f.binReqs, append([]byte(nil), body...))
			f.mu.Unlock()
			if st.dropBinary {
				continue
			}
			if st.binaryDelay > 0 {
				// A late answer is what a caller that gave up leaves behind, and it has
				// to land while a different call is in flight.
				go func(d time.Duration, raw []byte) {
					time.Sleep(d)
					_ = f.answerBinary(c, raw, st)
				}(st.binaryDelay, append([]byte(nil), body...))
				continue
			}
			if err := f.answerBinary(c, body, st); err != nil {
				return
			}
			continue
		}
		f.mu.Lock()
		f.texts = append(f.texts, string(body))
		f.mu.Unlock()
		if err := f.answerText(c, body, st); err != nil {
			return
		}
	}
}

func (f *fakeAdapter) answerText(c *websocket.Conn, raw []byte, st fakeState) error {
	var req struct {
		Action string          `json:"action"`
		Args   json.RawMessage `json:"args"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return f.write(c, []byte(`{"code":65535,"message":"invalid json"}`))
	}
	var args struct {
		ReqID uint64 `json:"req_id"`
		ID    uint64 `json:"id"`
	}
	_ = json.Unmarshal(req.Args, &args)

	switch req.Action {
	case actionConnect:
		var conn struct {
			ReqID         uint64 `json:"req_id"`
			ListInstances bool   `json:"list_instances"`
		}
		_ = json.Unmarshal(req.Args, &conn)
		f.mu.Lock()
		// Kept as the client wrote it: the point of the auth-field tests below is what the
		// handshake sent, not what the fake chose to understand.
		f.connArg = append(json.RawMessage(nil), req.Args...)
		f.mu.Unlock()
		var b strings.Builder
		b.WriteString(`{"code":`)
		b.WriteString(strconv.FormatUint(uint64(st.connCode), 10))
		b.WriteString(`,"message":`)
		b.WriteString(jsonString(st.connMsg))
		b.WriteString(`,"action":"conn","req_id":`)
		b.WriteString(itoa64(args.ReqID))
		b.WriteString(`,"timing":1`)
		if !st.hideVersion {
			b.WriteString(`,"version":`)
			b.WriteString(jsonString(st.version))
		}
		// Only an adapter that was asked names its peers.
		if conn.ListInstances && len(st.instances) > 0 {
			b.WriteString(`,"list_instances":`)
			b.WriteString(jsonStringList(st.instances))
		}
		b.WriteByte('}')
		return f.write(c, []byte(b.String()))
	case actionVersion:
		return f.write(c, []byte(`{"code":`+itoa64(uint64(st.versionCode))+`,"message":`+
			jsonString(st.versionMsg)+`,"action":"version","req_id":`+itoa64(args.ReqID)+
			`,"version":`+jsonString(st.version)+`}`))
	case actionFreeResult:
		// Both adapter generations swallow this one: the request is a notification, and
		// a client that waits for an answer sits until its read deadline fires. Answering
		// nothing here is the test that Close does not wait.
		_ = args.ID
		return nil
	case actionInsert:
		var a struct {
			ReqID     uint64 `json:"req_id"`
			Protocol  int    `json:"protocol"`
			Precision string `json:"precision"`
			TTL       int    `json:"ttl"`
			Data      string `json:"data"`
		}
		if err := json.Unmarshal(req.Args, &a); err != nil {
			return f.write(c, []byte(`{"code":65535,"message":"unreadable insert args"}`))
		}
		f.mu.Lock()
		f.insertArg = append(json.RawMessage(nil), req.Args...)
		f.mu.Unlock()
		// The adapter's own answer to a payload with no line in it, measured against
		// taosadapter 3.4.4.2, which is what a client that sends an empty batch gets.
		if strings.TrimSpace(a.Data) == "" {
			return f.write(c, []byte(`{"code":12290,"message":"line num is invalid","action":"insert","req_id":`+
				itoa64(a.ReqID)+`}`))
		}
		return f.write(c, []byte(`{"code":`+itoa64(uint64(st.insertCode))+`,"message":`+
			jsonString(st.insertMsg)+`,"action":"insert","req_id":`+itoa64(a.ReqID)+
			`,"timing":1,"affected_rows":`+itoa64(uint64(st.insertAffected))+
			// total_rows counts the lines offered, which is the newline count the C
			// client computes before it sends (clientSml.c:2109), not what was written.
			`,"total_rows":`+itoa64(uint64(strings.Count(a.Data, "\n")+1))+`}`))
	default:
		return f.write(c, []byte(`{"code":65535,"message":`+jsonString("unknown action "+req.Action)+
			`,"action":"`+req.Action+`","req_id":`+itoa64(args.ReqID)+`}`))
	}
}

func (f *fakeAdapter) write(c *websocket.Conn, b []byte) error {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	return c.WriteMessage(websocket.TextMessage, b)
}

func (f *fakeAdapter) answerBinary(c *websocket.Conn, b []byte, st fakeState) error {
	if len(b) < reqHeadLen {
		return f.write(c, []byte(`{"code":65535,"message":"short binary request"}`))
	}
	reqID := binary.LittleEndian.Uint64(b[0:])
	arg := binary.LittleEndian.Uint64(b[reqArgOffset:])
	typ := binary.LittleEndian.Uint64(b[reqTypeOffset:])

	switch typ {
	case msgBinaryQuery:
		if len(b) < reqQueryHeadLen {
			return f.write(c, []byte(`{"code":65535,"message":"query header truncated"}`))
		}
		// The declared length is what the adapter reads its statement by, so a client
		// that wrote the SQL over that field -- or over the header -- is caught here
		// instead of being answered from bytes nobody measured.
		if n := binary.LittleEndian.Uint32(b[reqPayloadLenOff:]); int(n) != len(b)-reqQueryHeadLen {
			f.t.Errorf("query declares %d payload bytes, frame carries %d", n, len(b)-reqQueryHeadLen)
			return f.write(c, []byte(`{"code":65535,"message":"bad payload length"}`))
		}
		sql := string(b[reqQueryHeadLen:])
		var sb strings.Builder
		sb.WriteString(`{"code":`)
		sb.WriteString(strconv.FormatUint(uint64(st.queryCode), 10))
		sb.WriteString(`,"message":`)
		sb.WriteString(jsonString(st.queryMsg))
		sb.WriteString(`,"action":"binary_query","req_id":`)
		sb.WriteString(itoa64(reqID))
		sb.WriteString(`,"timing":1`)
		if !st.queryAsJSON {
			// binary_query answers with the JSON metadata even though the request was
			// binary, which is what both adapter generations measured here do. The
			// rows only arrive when fetch_raw_block asks for them.
			sb.WriteString(`,"id":1,"is_update":` + boolString(st.isUpdate) +
				`,"affected_rows":` + itoa64(uint64(st.affectedRows)) +
				`,"fields_count":2,"fields_names":["ts","i"],"fields_types":[9,4],` +
				`"fields_lengths":[8,4],"precision":0,"fields_precisions":[0,0],` +
				`"fields_scales":[0,0],"status_rows":0`)
		}
		sb.WriteString(`,"sql":`)
		sb.WriteString(jsonString(sql))
		sb.WriteByte('}')
		return f.write(c, []byte(sb.String()))
	case msgFetchRawBlock:
		if st.jsonInsteadOfBinary {
			return f.write(c, []byte(`{"code":65535,"message":"result is nil","action":"fetch_raw_block","req_id":`+
				itoa64(reqID)+`}`))
		}
		if st.emptyBlock {
			return f.writeBinary(c, binaryFrame(reqID, typ, arg, 0, "", false, nil, st))
		}
		if st.staleResult {
			return f.writeBinary(c, binaryFrame(reqID, typ, arg, 65535, "result is nil", true, nil, st))
		}
		f.mu.Lock()
		var block []byte
		if len(f.fs.blocks) > 0 {
			block, f.fs.blocks = f.fs.blocks[0], f.fs.blocks[1:]
		}
		f.mu.Unlock()
		return f.writeBinary(c, binaryFrame(reqID, typ, arg, 0, "", len(block) == 0, block, st))
	default:
		return f.writeBinary(c, binaryFrame(reqID, typ, 0, 65535, "unknown message type", true, nil, st))
	}
}

func (f *fakeAdapter) writeBinary(c *websocket.Conn, b []byte) error {
	f.wmu.Lock()
	defer f.wmu.Unlock()
	return c.WriteMessage(websocket.BinaryMessage, b)
}

// binaryFrame builds one response in the layout documented in binary.go. The
// no-marker form is the older generation's, whose tail offsets td-go refuses to
// guess.
func binaryFrame(reqID, msgType, id uint64, code uint32, msg string, completed bool, block []byte, st fakeState) []byte {
	b := make([]byte, respMsgStart+len(msg)+respFixedTail+len(block))
	if !st.noBinaryMarker {
		binary.LittleEndian.PutUint64(b[0:], ^uint64(0))
	}
	binary.LittleEndian.PutUint64(b[respType:], msgType)
	binary.LittleEndian.PutUint16(b[respVersion:], protoVersion)
	binary.LittleEndian.PutUint64(b[respTiming:], 42)
	binary.LittleEndian.PutUint64(b[respReqID:], reqID)
	binary.LittleEndian.PutUint32(b[respCode:], code)
	binary.LittleEndian.PutUint32(b[respMsgLen:], uint32(len(msg)))
	copy(b[respMsgStart:], msg)
	tail := respMsgStart + len(msg)
	binary.LittleEndian.PutUint64(b[tail:], id)
	if completed {
		b[tail+8] = 1
	}
	binary.LittleEndian.PutUint32(b[tail+9:], uint32(len(block)))
	copy(b[tail+respFixedTail:], block)
	return b
}

func itoa64(v uint64) string { return strconv.FormatUint(v, 10) }

// boolString exists because encoding/json would need a struct for one field and the
// adapter sends the bare word.
func boolString(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// jsonStringList writes a string array, which is the shape list_instances arrives in.
func jsonStringList(s []string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// requestURI is the path and query of the i'th upgrade, which is where a cloud token has to
// appear for the adapter to see it.
func (f *fakeAdapter) requestURI(i int) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if i >= len(f.uris) {
		f.t.Fatalf("fake saw %d upgrades, wanted the %d'th", len(f.uris), i+1)
	}
	return f.uris[i]
}

// connectArgs is the conn handshake body as the client wrote it.
func (f *fakeAdapter) connectArgs() map[string]any {
	f.mu.Lock()
	raw := append(json.RawMessage(nil), f.connArg...)
	f.mu.Unlock()
	if len(raw) == 0 {
		f.t.Fatal("no conn handshake reached the fake")
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		f.t.Fatalf("conn args are not a JSON object: %v", err)
	}
	return m
}

// insertArgs is the schemaless insert body as the client wrote it.
func (f *fakeAdapter) insertArgs() map[string]any {
	f.mu.Lock()
	raw := append(json.RawMessage(nil), f.insertArg...)
	f.mu.Unlock()
	if len(raw) == 0 {
		f.t.Fatal("no insert action reached the fake")
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		f.t.Fatalf("insert args are not a JSON object: %v", err)
	}
	return m
}
