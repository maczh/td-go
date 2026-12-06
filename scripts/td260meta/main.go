// Command td260meta dumps the 2.x TABLE_META response for the live
// tdgo_ins.d3 child table, the wire-level view behind the auto-create path.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/maczh/td-go/v2/proto"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := proto.DialLegacyAuth(ctx, "127.0.0.1:6330", "root", "taosdata")
	if err != nil {
		fmt.Println("dial:", err)
		os.Exit(1)
	}
	defer c.Close()
	_, err = c.ConnectLegacy(ctx, proto.LegacyConnectReq{ClientVersion: "2.6.0.12", MsgVersion: "2.6.0.12", AppName: "meta", PID: int32(os.Getpid())})
	if err != nil {
		fmt.Println("connect:", err)
		os.Exit(1)
	}
	m, err := c.TableMeta(ctx, "0.tdgo_ins.d3", false, nil)
	if err != nil {
		fmt.Println("meta:", err)
		os.Exit(1)
	}
	fmt.Printf("%+v\n", m)
}
