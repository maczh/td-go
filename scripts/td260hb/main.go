// Command td260hb verifies the ported 2.x native heartbeat keep-alive against
// a live TDengine 2.6.0.12: CONNECT, then periodic CM_HEARTBEAT(103) on the
// same session, decoding the SHeartBeatRsp (dnodes + mgmt epSet).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6330", "td260 rpc address")
	user := flag.String("user", "root", "user")
	pass := flag.String("pass", "taosdata", "password")
	n := flag.Int("n", 3, "number of heartbeats")
	interval := flag.Duration("interval", 5*time.Second, "gap between heartbeats")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*n+1)*(*interval+10*time.Second))
	defer cancel()

	c, err := proto.DialLegacyAuth(ctx, *addr, *user, *pass)
	if err != nil {
		fmt.Fprintln(os.Stderr, "dial:", err)
		os.Exit(1)
	}
	defer c.Close()

	rsp, err := c.ConnectLegacy(ctx, proto.LegacyConnectReq{ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "td260hb", PID: int32(os.Getpid())})
	if err != nil {
		fmt.Fprintln(os.Stderr, "connect:", err)
		os.Exit(1)
	}
	fmt.Printf("CONNECT OK: connId=%d\n", rsp.ConnID)

	for i := 0; i < *n; i++ {
		hb, err := c.Heartbeat(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "heartbeat %d: %v\n", i+1, err)
			os.Exit(1)
		}
		fmt.Printf("HB %d: dnodes %d/%d kill=%v connId=%d queryId=%d streamId=%d epset=", i+1, hb.OnlineDnodes, hb.TotalDnodes, hb.KillConnection, hb.ConnID, hb.QueryID, hb.StreamID)
		for _, ep := range hb.EpSet {
			fmt.Printf(" %s:%d", ep.FQDN, ep.Port)
		}
		fmt.Println()
		if i+1 < *n {
			time.Sleep(*interval)
		}
	}

	// The session must still be usable after the heartbeats.
	if _, err := c.Show(ctx, 4, "", ""); err != nil { // TSDB_MGMT_TABLE_DNODE=4
		fmt.Fprintln(os.Stderr, "post-hb show:", err)
		os.Exit(1)
	}
	fmt.Println("SESSION ALIVE after heartbeats")
}
