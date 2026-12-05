package wsx

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/maczh/td-go/v2/errs"
)

// The actions td-go speaks. taosadapter implements more (stmt2, TMQ); the
// milestones that need them add their own constants here.
const (
	actionConnect     = "conn"
	actionBinaryQuery = "binary_query"
	actionQuery       = "query"
	actionFetchBlock  = "fetch_raw_block"
	actionFreeResult  = "free_result"
	actionVersion     = "version"
	actionInsert      = "insert"
)

// request is the envelope every text frame is wrapped in:
// {"action":<name>,"args":{...}}.
type request struct {
	Action string `json:"action"`
	Args   any    `json:"args"`
}

// connectArgs is the body of the conn action. The adapter does the password
// hashing, so this field travels as cleartext JSON: the WebSocket path is only as
// private as its socket, which is why Config.TLS exists and why a remote adapter
// should sit behind TLS.
//
// The three authentication fields are optional in the way the reference driver sends
// them: totp_code and bearer_token are what an enterprise adapter reads, and a
// community one ignores them. The cloud token is not here -- taosadapter takes it as a
// query parameter on the WebSocket URL, which is what driver-go's ws/unified builds.
type connectArgs struct {
	ReqID     uint64 `json:"req_id"`
	User      string `json:"user"`
	Password  string `json:"password"`
	DB        string `json:"db,omitempty"`
	TZ        string `json:"tz,omitempty"`
	App       string `json:"app,omitempty"`
	Connector string `json:"connector,omitempty"`

	TOTPCode    string `json:"totp_code,omitempty"`
	BearerToken string `json:"bearer_token,omitempty"`

	// ListInstances asks the adapter to name its peers, which is how a client in front of a
	// load balancer learns the individual addresses to fail over to. The field is omitted
	// unless asked for: an older adapter that does not implement it should not be given a
	// reason to complain.
	ListInstances bool `json:"list_instances,omitempty"`
}

// head is what every JSON response carries. The field names were read off the
// answers of taosadapter 3.3.6.0 and 3.4.4.2 rather than from documentation,
// which describes an older subset of them.
type head struct {
	Code    uint32 `json:"code"`
	Message string `json:"message"`
	Action  string `json:"action"`
	ReqID   uint64 `json:"req_id"`
	Timing  int64  `json:"timing"`
}

// versionResp is the answer to the version action, which is how a client on a 3.3
// adapter learns what it is talking to: that generation's conn response has no
// version field, 3.4's does. Both generations answer version, measured against
// taosadapter 3.3.6.0 and 3.4.4.2.
type versionResp struct {
	head
	Version string `json:"version"`
}

// connectResp is the answer to conn. The version field is 3.4 only, and
// list_instances only comes back when the request asked for it.
type connectResp struct {
	head
	Version   string   `json:"version"`
	Instances []string `json:"list_instances"`
}

// queryResp is the answer to both query and binary_query. fields_names is the
// shape a 3.x adapter writes; the older "field" array some documents describe is
// not present in either server measured here.
//
// FieldsLengths is in characters for NCHAR and not the bytes the block column
// uses, which is why rawblock reads widths out of the block itself.
type queryResp struct {
	head
	ID               uint64   `json:"id"`
	IsUpdate         bool     `json:"is_update"`
	AffectedRows     int64    `json:"affected_rows"`
	FieldsCount      int      `json:"fields_count"`
	FieldsNames      []string `json:"fields_names"`
	FieldsTypes      []uint8  `json:"fields_types"`
	FieldsLengths    []int64  `json:"fields_lengths"`
	Precision        int      `json:"precision"`
	FieldsPrecisions []int64  `json:"fields_precisions"`
	FieldsScales     []int64  `json:"fields_scales"`
	StatusRows       int64    `json:"status_rows"`
}

// idArgs is the body of an action that names a result handle.
type idArgs struct {
	ReqID uint64 `json:"req_id"`
	ID    uint64 `json:"id"`
}

// schemalessArgs is the body of the insert action: line-protocol text the server parses,
// plus the three settings a parser needs and cannot read from the text itself.
//
// There is no database field, so the write lands in the session's current database -- the one
// the handshake selected. The reference driver writes table_name_key unconditionally
// (driver-go ws/unified/proto/schemaless.go:31), and an empty string is what "unset" means
// there, so td-go keeps the field present rather than omitting it.
type schemalessArgs struct {
	ReqID     uint64 `json:"req_id"`
	Protocol  int    `json:"protocol"`
	Precision string `json:"precision"`
	TTL       int    `json:"ttl"`
	Data      string `json:"data"`

	TableNameKey string `json:"table_name_key"`
}

// schemalessResp is the answer to insert. total_rows counts the lines the request offered,
// not the ones the server accepted: taosd's own client sets its total-rows output from the
// newline count of the payload before it sends anything (source/client/src/clientSml.c:2109),
// and the adapter reports the same pair.
type schemalessResp struct {
	head
	AffectedRows int64 `json:"affected_rows"`
	TotalRows    int64 `json:"total_rows"`
}

// frame encodes one request envelope into a fresh slice.
//
// The trailing newline is kept because the reference driver keeps it for every
// action except the conn handshake (driver-go ws/unified/conn.go:111 passes
// appendNewline=false while every other call site passes true). The adapter's
// JSON decoder ignores either form, so this is purely about producing the same
// bytes on the wire as the driver everybody compares against.
func frame(action string, args any, newline bool) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	// HTML escaping is off because SQL text goes through here. Escaping <, > and &
	// would still parse, but it would make the frame differ from every other
	// client's for no reason.
	enc.SetEscapeHTML(false)
	if err := enc.Encode(request{Action: action, Args: args}); err != nil {
		return nil, fmt.Errorf("wsx: encode %s: %w", action, err)
	}
	out := buf.Bytes()
	if !newline {
		// json.Encoder.Encode always appends '\n'.
		out = out[:len(out)-1]
	}
	return out, nil
}

// checkText reports the refusal a text frame carries, or nil if it succeeded.
func checkText(action string, b []byte) (head, error) {
	var h head
	if err := json.Unmarshal(b, &h); err != nil {
		return h, fmt.Errorf("%w: %s", ErrBadResponse, firstPrintable(b))
	}
	if h.Code == 0 {
		return h, nil
	}
	return h, newError(action, h)
}

// Error is a refusal from taosadapter: the code its response carried, plus the
// message written with it.
//
// The adapter truncates TDengine's code to 16 bits -- TSDB_CODE_MND_AUTH_FAILURE
// is 0x80000357 on the native protocol and 855 here -- and Err recovers the full
// value from the table, so errors.Is against an errs.Code works across both
// transports. Known is false when the number is not a TDengine code at all, which
// is the case for the adapter's own failures (65535, "result is nil"); those have
// only their text, and Unwrap returns nil rather than a code that would match
// something else.
type Error struct {
	// Action is the request that was refused, so the message says what the caller
	// was doing.
	Action string
	// Code is the number as it arrived.
	Code uint32
	// Msg is the adapter's own text, usually more specific than the code table's.
	Msg string
	// TD is the TDengine code the number was truncated from.
	TD errs.Code
	// Known says whether TD is that code rather than a carried-through number.
	Known bool
}

func (e *Error) Error() string {
	if e.Known {
		return fmt.Sprintf("wsx: %s: %s: %s", e.Action, e.TD.Name(), e.Msg)
	}
	return fmt.Sprintf("wsx: %s: adapter error %s: %s", e.Action, strconv.FormatUint(uint64(e.Code), 10), e.Msg)
}

// Unwrap exposes the TDengine code so errors.Is and errors.As reach it.
func (e *Error) Unwrap() error {
	if e.Known {
		return e.TD
	}
	return nil
}

// newError turns a response's status fields into an error, nil for success.
func newError(action string, h head) error {
	if h.Code == 0 {
		return nil
	}
	code, known := errs.FromAdapter(h.Code)
	return &Error{Action: action, Code: h.Code, Msg: strings.TrimSpace(h.Message), TD: code, Known: known}
}

// firstPrintable quotes a malformed response without letting server-supplied
// bytes put escape sequences into a log line.
func firstPrintable(b []byte) string {
	const max = 120
	s := strings.ToValidUTF8(string(b), "?")
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	if len(s) > max {
		return s[:max] + "..."
	}
	return s
}
