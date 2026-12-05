package wsx

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/live"
	"github.com/maczh/td-go/v2/types"
)

// These tests talk to real taosadapter instances in front of real taosd servers. Start
// them with
//
//	docker compose -f testdata/docker/compose.yaml up -d
//
// and run with TD_LIVE=1. The fakes in fake_test.go can say anything; only these say
// whether the layouts in binary.go and the offsets measured against 3.3.6.0 and
// 3.4.4.2 are what those servers actually produce.

func liveDial(t *testing.T, ep live.Endpoint, db string) *Client {
	t.Helper()
	c, err := Dial(context.Background(), Config{
		Addr:     live.Addr(t, ep),
		User:     live.User(),
		Password: live.Pass(),
		DB:       db,
		App:      live.App,
	})
	if err != nil {
		t.Fatalf("dial %s: %v", ep.Name, err)
	}
	return c
}

// liveSession is a database of its own, dropped afterwards, so a live run cannot
// disturb a server somebody is using by hand.
func liveSession(t *testing.T, ep live.Endpoint) (*Client, string) {
	t.Helper()
	db := live.DBName("wsx")
	bootstrap := liveDial(t, ep, "")
	if _, err := bootstrap.Exec(context.Background(),
		fmt.Sprintf("create database if not exists %s vgroups 1", db)); err != nil {
		bootstrap.Close()
		t.Fatalf("create database: %v", err)
	}
	bootstrap.Close()

	c := liveDial(t, ep, db)
	t.Cleanup(func() {
		c.Close()
		drop := liveDial(t, ep, "")
		if _, err := drop.Exec(context.Background(), "drop database if exists "+db); err != nil {
			t.Errorf("drop database %s: %v", db, err)
		}
		drop.Close()
	})
	return c, db
}

func TestLiveHandshake(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c := liveDial(t, ep, "")
			defer c.Close()

			// Either shape is acceptable -- 3.4 puts the version in the conn answer and
			// 3.3 makes us ask -- but one of them has to produce it.
			v := c.ServerVersion()
			if !strings.HasPrefix(v, ep.VerWant) {
				t.Errorf("ServerVersion = %q, want it to start with %s", v, ep.VerWant)
			}
			if c.IsClosed() {
				t.Errorf("client is dead right after the handshake: %v", c.Err())
			}
			t.Logf("adapter %s reported %q, dropped %d frames", ep.DefAddr, v, c.Dropped())
		})
	}
}

// TestLiveAdapterHA measures what a community taosadapter does with a handshake that asks for
// its peers, which is the whole basis for honouring the adapterHa DSN parameter: a client that
// sends the field must still connect, and the answer says whether there is anything to fail
// over to. A single-instance deployment reports an empty list, and that is the honest result for
// the compose file rather than a defect.
func TestLiveAdapterHA(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, err := Dial(context.Background(), Config{
				Addr:          live.Addr(t, ep),
				User:          live.User(),
				Password:      live.Pass(),
				App:           live.App,
				ListInstances: true,
			})
			if err != nil {
				t.Fatalf("a handshake that asks for the peer list must still connect: %v", err)
			}
			defer c.Close()
			ins := c.Instances()
			t.Logf("adapter %s reported %d instances %v", ep.DefAddr, len(ins), ins)
		})
	}
}

func TestLiveWrongPassword(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			_, err := Dial(context.Background(), Config{
				Addr:     live.Addr(t, ep),
				User:     live.User(),
				Password: "definitely-not-the-password",
			})
			if err == nil {
				t.Fatal("the adapter accepted a wrong password")
			}
			// The point of errs.FromAdapter: the 16-bit number on this wire has to
			// arrive as the code the native transport would have reported.
			if !errors.Is(err, errs.MndAuthFailure) {
				t.Errorf("error = %v, want it to match TSDB_CODE_MND_AUTH_FAILURE", err)
			}
		})
	}
}

// TestLiveRead is the whole read path against a server: metadata in JSON, blocks in
// binary, one fetch round trip each, and the block header agreeing with the bytes that
// arrived.
func TestLiveRead(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep)
			ctx := context.Background()

			must := func(sql string) {
				t.Helper()
				if _, err := c.Exec(ctx, sql); err != nil {
					t.Fatalf("exec %q: %v", sql, err)
				}
			}
			must(fmt.Sprintf("create table %s.m (ts timestamp, i int, d double, s nchar(16))", db))
			base := time.Now().Truncate(time.Millisecond).UnixMilli()
			for i := 0; i < 5; i++ {
				must(fmt.Sprintf("insert into %s.m values (%d, %d, %f, 'row %d')", db, base+int64(i), i, float64(i)/2, i))
			}

			res, err := c.Query(ctx, fmt.Sprintf("select ts, i, d, s from %s.m order by ts", db))
			if err != nil {
				t.Fatalf("query: %v", err)
			}
			defer res.Close()

			if len(res.Fields) != 4 {
				t.Fatalf("%d fields, want 4: %+v", len(res.Fields), res.Fields)
			}
			wantTypes := []types.Type{types.Timestamp, types.Int, types.Double, types.NChar}
			for i, wt := range wantTypes {
				if res.Fields[i].Type != wt {
					t.Errorf("field %d type = %s, want %s", i, res.Fields[i].Type, wt)
				}
			}
			// The adapter reports NCHAR widths in characters while the block counts
			// bytes; reading the declared length here documents which one a caller gets.
			if res.Fields[3].Length != 16 {
				t.Errorf("nchar declared length = %d, want the 16 characters of the column", res.Fields[3].Length)
			}

			var rows, blocks int
			for {
				b, done, err := res.NextBlock(ctx)
				if err != nil {
					t.Fatalf("next block: %v", err)
				}
				if done {
					break
				}
				blocks++
				// The block carries its own total length, which is the one piece of the
				// framing that can be checked without the decoder that comes next.
				if len(b) < 16 {
					t.Fatalf("block of %d bytes has no header", len(b))
				}
				if v := int32(binary.LittleEndian.Uint32(b[0:])); v != 1 {
					t.Errorf("block version = %d, want 1", v)
				}
				if n := int32(binary.LittleEndian.Uint32(b[4:])); int(n) != len(b) {
					t.Errorf("block declares %d bytes, frame carried %d", n, len(b))
				}
				rows += int(int32(binary.LittleEndian.Uint32(b[8:])))
				if cols := int32(binary.LittleEndian.Uint32(b[12:])); int(cols) != len(res.Fields) {
					t.Errorf("block has %d columns, metadata said %d", cols, len(res.Fields))
				}
			}
			if blocks == 0 {
				t.Fatal("a table with 5 rows produced no blocks")
			}
			if rows != 5 {
				t.Errorf("%d rows across %d blocks, want 5", rows, blocks)
			}
			t.Logf("%s: %d rows in %d blocks, handle %d", ep.Name, rows, blocks, res.ID)
		})
	}
}

// TestLivePayloadLength feeds the adapter a statement longer than the header, which is
// the only way to catch a query frame whose declared payload length does not match the
// bytes after it.
func TestLivePayloadLength(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, _ := liveSession(t, ep)
			defer c.Close()

			pad := strings.Repeat("x", 20000)
			res, err := c.Query(context.Background(), "select 1 as a /* "+pad+" */")
			if err != nil {
				t.Fatalf("a %d byte statement was refused: %v", len(pad)+24, err)
			}
			defer res.Close()

			var rows int
			for {
				b, done, err := res.NextBlock(context.Background())
				if err != nil {
					t.Fatalf("next block: %v", err)
				}
				if done {
					break
				}
				rows += int(int32(binary.LittleEndian.Uint32(b[8:])))
			}
			if rows != 1 {
				t.Errorf("%d rows, want the one the padded statement selects", rows)
			}
		})
	}
}

func TestLiveServerError(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep)
			defer c.Close()
			ctx := context.Background()

			if _, err := c.Query(ctx, fmt.Sprintf("select * from %s.nosuchtable", db)); err == nil {
				t.Fatal("a missing table returned a result")
			} else {
				// Both the parser error and the parameter check have a TDengine code; a
				// 65535 here would mean the bridge lost the number.
				var we *Error
				if !errors.As(err, &we) {
					t.Fatalf("error is %T (%v), want *wsx.Error", err, err)
				}
				if !we.Known {
					t.Errorf("code %d came back unmapped: %v", we.Code, we.Msg)
				}
				t.Logf("%s: %v", ep.Name, err)
			}

			if _, err := c.Exec(ctx, "this is not sql"); err == nil {
				t.Error("the adapter accepted a statement it cannot parse")
			}
		})
	}
}

// TestLiveConcurrent multiplexes callers onto one adapter connection, which is the
// property that makes a pool of these worth having.
func TestLiveConcurrent(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			c, db := liveSession(t, ep)
			defer c.Close()
			ctx := context.Background()
			if _, err := c.Exec(ctx, fmt.Sprintf("create table %s.t (ts timestamp, i int)", db)); err != nil {
				t.Fatalf("create table: %v", err)
			}
			if _, err := c.Exec(ctx, fmt.Sprintf("insert into %s.t values (now, 7)", db)); err != nil {
				t.Fatalf("insert: %v", err)
			}

			const callers = 16
			var wg sync.WaitGroup
			fail := make([]error, callers)
			for i := 0; i < callers; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					res, err := c.Query(ctx, fmt.Sprintf("select i from %s.t", db))
					if err != nil {
						fail[i] = err
						return
					}
					for {
						_, done, err := res.NextBlock(ctx)
						if err != nil {
							fail[i] = err
							break
						}
						if done {
							break
						}
					}
					if err := res.Close(); err != nil {
						fail[i] = err
					}
				}(i)
			}
			wg.Wait()
			for i, err := range fail {
				if err != nil {
					t.Errorf("caller %d: %v", i, err)
				}
			}
			// The adapter does not answer free_result, and Close does not wait for one, so
			// a notification the server replies to would land here as a dropped frame.
			// Logging rather than failing keeps this honest across releases; the unit test
			// against the fake is where exact routing is asserted.
			t.Logf("%s: %d frames dropped", ep.Name, c.Dropped())
			if c.IsClosed() {
				t.Errorf("connection died: %v", c.Err())
			}
		})
	}
}
