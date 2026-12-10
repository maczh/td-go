package td

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/maczh/td-go/v2/internal/live"
)

// The harness stops the first endpoint after "FAILOVER_READY", starts it after
// "FAILOVER_SWITCHED", and creates the replicated test table beforehand.
func TestLiveNativeManagementFailover(t *testing.T) {
	first := os.Getenv("TD_P5_FAILOVER_FIRST")
	if first == "" {
		t.Skip("set TD_P5_FAILOVER_FIRST in an isolated replicated test cluster")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	c, err := Open(ctx, Config{
		Native: []string{first}, NativeVersion: live.Env("TD_P5_FAILOVER_VERSION", "3.3.6.0"), DB: "p5_failover",
		User: live.User(), Password: live.Pass(), NativeHeartbeat: 200 * time.Millisecond,
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	base := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	write := func(ctx context.Context, stamp time.Time, val int) error {
		n, err := c.WriteRows(ctx, "", Batch{Table: "samples", Rows: []Row{{stamp, val}}})
		if err != nil || n != 1 {
			return fmt.Errorf("affected %d: %w", n, err)
		}
		return nil
	}
	if err := write(ctx, base, 1); err != nil {
		t.Fatal(err)
	}
	t.Log("FAILOVER_READY")
	var switched string
	for switched == "" {
		c.native.mu.Lock()
		if m := c.native.mnode; m != nil && !m.IsClosed() && m.Addr() != first {
			switched = m.Addr()
		}
		c.native.mu.Unlock()
		if switched == "" {
			select {
			case <-ctx.Done():
				t.Fatal("management connection never switched:", ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	second := base.Add(time.Millisecond)
	for {
		attempt, finish := context.WithTimeout(ctx, 3*time.Second)
		err = write(attempt, second, 2)
		finish()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("write after switching management connection to %s: %v", switched, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Log("FAILOVER_SWITCHED", switched)
	r := fmt.Sprintf("select val from samples where ts >= %d order by ts", base.UnixMilli())
	var got []int64
	scan(t, c, r, func(_ int, rows *Rows) {
		v, err := rows.Int(0)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
	})
	if len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("rows across failover: %v", got)
	}
}
