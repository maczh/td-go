// Command td260protocols tests all three protocol families against a
// TDengine 2.6 server, with a 3.3 positive control so a "fail" means
// incompatibility rather than a broken test:
//
//	native 3.x  proto.DialConfig (TRANS_VER framing + SConnectMsg)
//	native 2.x  proto.DialLegacy (SRpcHead framing + SConnectMsg legacy layout)
//	ws          driver adapter session (td.Open with Endpoints)
//	rest        POST /rest/sql
//
// Environment:
//
//	TD260_NATIVE   2.6 taosd, default 127.0.0.1:6330
//	TD336_NATIVE   3.3 taosd control, default 127.0.0.1:6130
//	TD260_WS       2.6 adapter, default 127.0.0.1:6341
//	TD260_REST     2.6 adapter REST base, default http://127.0.0.1:6341
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/transport"
	"github.com/maczh/td-go/v2/wsx"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	nat26 := env("TD260_NATIVE", "127.0.0.1:6330")
	nat33 := env("TD336_NATIVE", "127.0.0.1:6130")
	ws26 := env("TD260_WS", "127.0.0.1:6341")
	rest := env("TD260_REST", "http://127.0.0.1:6341")

	fmt.Println("========== native: driver 3.x handshake (proto.DialConfig) ==========")

	// Positive control: the same call path must succeed against 3.3.
	conn, rsp, err := proto.DialConfig(ctx, nat33, proto.ConnectReq{
		ConnType:      proto.ConnTypeQuery,
		User:          "root",
		Password:      "taosdata",
		ServerVersion: "3.3.6.0",
		App:           "td260protocols",
	}, transport.Config{})
	if err != nil {
		fmt.Printf("CONTROL 3.3.6.0 @ %s FAILED (test invalid): %v\n", nat33, err)
	} else {
		fmt.Printf("CONTROL 3.3.6.0 @ %s OK: acctID=%d connID=%d server=%s\n",
			nat33, rsp.AcctID, rsp.ConnID, rsp.Version)
		conn.Close()
	}

	conn, rsp, err = proto.DialConfig(ctx, nat26, proto.ConnectReq{
		ConnType:      proto.ConnTypeQuery,
		User:          "root",
		Password:      "taosdata",
		ServerVersion: "2.6.0.12",
		App:           "td260protocols",
	}, transport.Config{})
	if err != nil {
		fmt.Printf("3.x-handshake -> 2.6.0.12 @ %s FAILED as expected: %v\n", nat26, err)
	} else {
		fmt.Printf("3.x-handshake -> 2.6.0.12 @ %s UNEXPECTEDLY OK: acctID=%d server=%s\n",
			nat26, rsp.AcctID, rsp.Version)
		conn.Close()
	}

	fmt.Println("========== native: driver 2.x legacy stack (proto.DialLegacy) ==========")
	lc, err := proto.DialLegacyAuth(ctx, nat26, "root", "taosdata")
	if err != nil {
		fmt.Printf("legacy dial %s FAILED: %v\n", nat26, err)
	} else {
		req := proto.LegacyConnectReq{
			ClientVersion: "2.6.0.12",
			MsgVersion:    "2.6.0.12",
			AppName:       "td260protocols",
			PID:           int32(os.Getpid()),
		}
		h, body, err2 := lc.Do(ctx, proto.LegacyRequest{
			MsgType: proto.LegacyMsgConnect,
			Body:    proto.EncodeLegacyConnectReq(req),
		})
		if err2 != nil {
			fmt.Printf("legacy CONNECT %s FAILED: %v\n", nat26, err2)
		} else {
			fmt.Printf("legacy CONNECT rsp header: msgType=%d msgLen=%d code=%d spi=%d ver=%d tran=%d\n", h.MsgType, h.MsgLen, h.Code, h.SPI, h.MsgVer, h.TranID)
			r, derr := proto.DecodeLegacyConnectRsp(body)
			if derr != nil {
				fmt.Printf("legacy CONNECT rsp decode FAILED: %v (body %d bytes)\n", derr, len(body))
			} else {
				fmt.Printf("legacy CONNECT OK: acctID=%q server=%q connID=%d inUse=%d fqdn0=%q port0=%d\n",
					r.AccountID, r.ServerVersion, r.ConnID, r.Endpoints.InUse, r.Endpoints.FQDN[0], r.Endpoints.Ports[0])
			}
		}
		lc.Close()
	}

	fmt.Println("========== ws: driver adapter session ==========")
	c, err := wsx.Dial(ctx, wsx.Config{Addr: ws26, Path: "/rest/ws", User: "root", Password: "taosdata"})
	if err != nil {
		fmt.Printf("WS session -> %s FAILED as expected: %v\n", ws26, err)
	} else {
		fmt.Printf("WS session -> %s handshake OK, probing SQL\n", ws26)
		res, qerr := c.Query(ctx, "select server_version()")
		if qerr != nil {
			fmt.Printf("WS SQL on 2.6 FAILED: %v\n", qerr)
		} else {
			blk, done, nerr := res.NextBlock(ctx)
			fmt.Printf("WS SQL on 2.6: done=%v block=%d bytes err=%v\n", done, len(blk), nerr)
			res.Close()
		}
		c.Close()
	}

	fmt.Println("========== rest: POST /rest/sql ==========")
	out, err := restSQL(rest, "", "select server_version()")
	if err != nil {
		fmt.Printf("REST FAILED: %v\n", err)
	} else {
		fmt.Printf("REST OK: %s\n", out)
	}
}

func restSQL(base, db, stmt string) (string, error) {
	url := base + "/rest/sql" + ("/" + db)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewBufferString(stmt))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("root:taosdata")))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		return "", err
	}
	var pretty map[string]any
	if jerr := json.Unmarshal(buf.Bytes(), &pretty); jerr == nil {
		out, _ := json.Marshal(pretty)
		return string(out), nil
	}
	return buf.String(), nil
}
