package td

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/maczh/td-go/v3/internal/live"
)

// TestLiveTimeSeriesQueryMatrix exercises the SQL grammar most often used by
// time-series applications against both supported server generations. It is
// intentionally adapter-routed: this matrix measures server SQL compatibility,
// while native planner coverage is tested separately by native_sql_live_test.go.
func TestLiveTimeSeriesQueryMatrix(t *testing.T) {
	live.SkipUnless(t)
	for _, ep := range live.Adapters {
		t.Run(ep.Name, func(t *testing.T) {
			_, sql, db := liveNative(t, ep, "")
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			mustExec(t, sql, fmt.Sprintf("create stable %s.ts_matrix (ts timestamp, v int, f double) tags (site int)", db))
			base := time.Now().Add(-time.Hour).Truncate(time.Second)
			var b strings.Builder
			fmt.Fprintf(&b, "insert into %s.ts_matrix_1 using %s.ts_matrix tags (1) values", db, db)
			for i := 0; i < 100; i++ {
				if i > 0 {
					b.WriteString(",")
				}
				fmt.Fprintf(&b, " (%d,%d,%.1f)", base.Add(time.Duration(i)*time.Second).UnixMilli(), i, float64(i)/10)
			}
			mustExec(t, sql, b.String())
			queries := []string{
				"select count(*),sum(v),avg(v),min(v),max(v),first(v),last(v),spread(v) from %s.ts_matrix_1",
				"select _wstart,_wend,count(*) from %s.ts_matrix_1 interval(10s)",
				"select _wstart,count(*) from %s.ts_matrix_1 partition by site interval(10s)",
				"select diff(v) from %s.ts_matrix_1",
				"select derivative(v,1s,0) from %s.ts_matrix_1",
				"select twa(v) from %s.ts_matrix_1",
				"select irate(v) from %s.ts_matrix_1",
				"select percentile(v,50),apercentile(v,50),stddev(v),leastsquares(v,1,0) from %s.ts_matrix_1",
				"select top(v,3) from %s.ts_matrix_1",
				"select bottom(v,3) from %s.ts_matrix_1",
				"select elapsed(ts,1s) from %s.ts_matrix_1",
				"select last_row(ts,v,f) from %s.ts_matrix_1",
			}
			for _, tmpl := range queries {
				q := fmt.Sprintf(tmpl, db)
				r, err := sql.Query(ctx, q)
				if err != nil {
					t.Errorf("query rejected: %s: %v", q, err)
					continue
				}
				if !r.Next(ctx) && r.Err() != nil {
					t.Errorf("query failed while fetching: %s: %v", q, r.Err())
				}
				if err := r.Close(); err != nil {
					t.Errorf("close query %s: %v", q, err)
				}
			}
		})
	}
}
