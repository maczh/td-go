package wsx

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/maczh/td-go/v2/types"
)

// TestWriteSchemalessFrameIsWhatTheAdapterParses pins the request shape, since the field
// names are the only contract: a batch sent as "lines" or "data_str" is refused by the
// adapter as "line num is invalid" (code 12290, measured), which is a message about the
// payload's shape rather than about its contents.
func TestWriteSchemalessFrameIsWhatTheAdapterParses(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	f.set(func(s *fakeState) { s.insertAffected = 2 })

	got, err := c.WriteSchemaless(context.Background(), Write{
		Lines:        []string{"cpu,host=a usage=55 1000", "cpu,host=b usage=56 1001"},
		Protocol:     Line,
		Precision:    types.Micro,
		TTL:          7,
		TableNameKey: "tbl",
	})
	if err != nil {
		t.Fatalf("WriteSchemaless: %v", err)
	}
	if got.Affected != 2 {
		t.Errorf("Affected = %d, want the 2 the server reported", got.Affected)
	}
	// Total is the offered line count, which the fake derives from the payload the same way
	// the C client does, so a batch that joined with the wrong separator shows up here.
	if got.Total != 2 {
		t.Errorf("Total = %d, want 2 lines: data was not joined with newlines", got.Total)
	}

	args := f.insertArgs()
	for field, want := range map[string]any{
		"protocol": float64(1),
		// Microseconds are "u" on this action, the unit's TDengine duration suffix. The
		// spelling is asserted here because a "us" request is refused by the server with a
		// message about timestamp ranges, not about the field.
		"precision":      "u",
		"ttl":            float64(7),
		"table_name_key": "tbl",
		"data":           "cpu,host=a usage=55 1000\ncpu,host=b usage=56 1001",
	} {
		if v, ok := args[field]; !ok {
			t.Errorf("insert args have no %q field: %v", field, args)
		} else if !jsonEqual(v, want) {
			t.Errorf("insert %s = %#v, want %#v", field, v, want)
		}
	}
	if id, ok := args["req_id"].(float64); !ok || id == 0 {
		t.Errorf("insert args carry req_id %#v, want a nonzero number", args["req_id"])
	}
}

// TestWriteSchemalessRefusesBeforeTheWire covers the arguments whose only outcome on the
// server is a refusal with a message about line counts: an unset protocol is the C enum's
// zero value, and an empty batch is what a filtered slice leaves behind.
func TestWriteSchemalessRefusesBeforeTheWire(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)

	cases := []struct {
		name string
		w    Write
		// want is the sentinel the caller is expected to match, or wantMsg the word the
		// message has to carry when there is no sentinel of its own.
		want    error
		wantMsg string
	}{
		{"unset protocol", Write{Lines: []string{"m f=1 1"}}, ErrBadProtocol, ""},
		{"unknown protocol", Write{Lines: []string{"m f=1 1"}, Protocol: 9}, ErrBadProtocol, ""},
		{"no lines", Write{Protocol: Line}, ErrNoLines, ""},
		{"blank lines", Write{Protocol: Line, Lines: []string{"", "  "}}, ErrNoLines, ""},
		{"unknown precision", Write{Protocol: Line, Lines: []string{"m f=1 1"},
			Precision: types.UnknownPrecision}, nil, "precision"},
	}
	for _, tc := range cases {
		_, err := c.WriteSchemaless(context.Background(), tc.w)
		if err == nil {
			t.Errorf("%s: WriteSchemaless succeeded, want a refusal", tc.name)
			continue
		}
		if tc.want != nil && !errors.Is(err, tc.want) {
			t.Errorf("%s: WriteSchemaless = %v, want it to be %v", tc.name, err, tc.want)
		}
		if tc.wantMsg != "" && !strings.Contains(err.Error(), tc.wantMsg) {
			t.Errorf("%s: WriteSchemaless = %v, want it to name the %s", tc.name, err, tc.wantMsg)
		}
		var ae *Error
		if errors.As(err, &ae) {
			t.Errorf("%s: error %v came from the adapter, want a client-side refusal", tc.name, err)
		}
	}
	if frames := f.receivedText(); len(frames) != 1 {
		t.Fatalf("adapter saw %d frames, want only the handshake: %v", len(frames), frames)
	}
}

// TestWriteSchemalessReportsTheServersRefusal keeps an insert that the adapter rejects -- a
// line whose measurement collides with an existing table of another schema, say -- as the
// server's error rather than as a transport surprise, because a caller deciding whether to
// retry needs the code.
func TestWriteSchemalessReportsTheServersRefusal(t *testing.T) {
	f := newFake(t)
	c := dial(t, f)
	f.set(func(s *fakeState) {
		s.insertCode = 9731
		s.insertMsg = "Table does not exist"
	})

	_, err := c.WriteSchemaless(context.Background(), Write{Lines: []string{"m f=1 1"}, Protocol: Telnet})
	if err == nil {
		t.Fatal("WriteSchemaless accepted a refusal")
	}
	var ae *Error
	if !errors.As(err, &ae) {
		t.Fatalf("error %v is not a *wsx.Error", err)
	}
	if ae.Action != actionInsert {
		t.Errorf("error action = %q, want %q", ae.Action, actionInsert)
	}
	if ae.Code != 9731 {
		t.Errorf("error code = %d, want 9731", ae.Code)
	}
}

// TestJoinLines covers the joining rule the adapter's line counter depends on.
func TestJoinLines(t *testing.T) {
	got, err := joinLines([]string{"a", "b\nc", "d"})
	if err != nil {
		t.Fatalf("joinLines: %v", err)
	}
	if want := "a\nb\nc\nd"; got != want {
		t.Errorf("joinLines = %q, want %q", got, want)
	}
}

// TestSchemalessPrecisionSpellings pins the unit names the insert action accepts, measured
// against both adapter generations: ms, u, ns. "us" is what a result's precision is called, and
// this action refuses it.
func TestSchemalessPrecisionSpellings(t *testing.T) {
	for _, tc := range []struct {
		p    types.Precision
		want string
	}{
		{types.Milli, "ms"},
		{types.Micro, "u"},
		{types.Nano, "ns"},
		// An unset field is milliseconds, which is the same default the reference driver's
		// callers pass.
		{0, "ms"},
	} {
		if got := smlPrecision(tc.p); got != tc.want {
			t.Errorf("smlPrecision(%s) = %q, want %q", tc.p, got, tc.want)
		}
	}
}

// jsonEqual compares two decoded JSON values, where a number is always a float64 and the
// only interesting shapes here are scalars.
func jsonEqual(got, want any) bool {
	gb, _ := json.Marshal(got)
	wb, _ := json.Marshal(want)
	return string(gb) == string(wb)
}
