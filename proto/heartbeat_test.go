package proto

import (
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/maczh/td-go/v3/transport"
	"github.com/maczh/td-go/v3/wire"
)

// The heartbeat goldens below come from ./gen/golden_hb.py, a transcription of tSerializeSClientHbReq,
// tSerializeSClientHbBatchReq, tSerializeSClientHbRsp and tSerializeSClientHbBatchRsp (tmsg.c:410, :755,
// :658, :821) with their readers, written without reading this package. Agreement means two transcriptions
// of the C agree rather than that one bug matches another. Refresh them with `make golden`.

const goldHbBatchEmpty = "140000006300000000000000000000000000000000000000" // 24 bytes

const goldHbBatchOne336 = "13010000611e00000000000001000000907856341200000001efcdab00000000" +
	"00921000000b74642d676f2d64656d6f007b68e5cf8b01000011000000000000" +
	"00d084000000000000dc0000000000000080ea0d000000000000000000000000" +
	"000f000000000000000100000000000000140000000000000002000000000000" +
	"00010000000d0c0b0a010000001573656c656374202a2066726f6d206d657465" +
	"727300e7030000000000003930000000000000c868e5cf8b0100003700000000" +
	"0000000100066e6f646531000100000001000000070000000000000005657865" +
	"6300020000000200000003000000030102030800000008000000089210000000" +
	"0000000100007f076c6f61646572000500000000000000" // 279 bytes

const goldHbBatchOne344 = "65010000611e000000000000010000004d010000907856341200000001efcdab" +
	"0000000000921000000b74642d676f2d64656d6f007b68e5cf8b010000110000" +
	"0000000000d084000000000000dc0000000000000080ea0d0000000000000000" +
	"00000000000f0000000000000001000000000000001400000000000000020000" +
	"0000000000010000000d0c0b0a010000001573656c656374202a2066726f6d20" +
	"6d657465727300e7030000000000003930000000000000c868e5cf8b01000037" +
	"000000000000000100066e6f6465310001000000010000000700000000000000" +
	"056578656300fa68e5cf8b010000030000000469e5cf8b010000020000000200" +
	"0000030000000301020308000000080000000892100000000000000100007f07" +
	"6c6f616465720000000100000a00ffffff08332e342e342e32001a74642d676f" +
	"20302e312e3020286c696e757820616d643634290005726f6f74000100030000" +
	"000500000000000000" // 361 bytes

const goldHbBatchTmq = "60010000621e0000000000000100000048010000907856341200000002efcdab" +
	"0000000000921000000b74642d676f2d64656d6f007b68e5cf8b010000110000" +
	"0000000000d084000000000000dc0000000000000080ea0d0000000000000000" +
	"00000000000f0000000000000001000000000000001400000000000000020000" +
	"0000000000010000000d0c0b0a010000001573656c656374202a2066726f6d20" +
	"6d657465727300e7030000000000003930000000000000c868e5cf8b01000037" +
	"000000000000000100066e6f6465310001000000010000000700000000000000" +
	"056578656300fa68e5cf8b010000030000000469e5cf8b010000010000000400" +
	"00000f0000000f05746d712d68622d7061796c6f61640100007f076c6f616465" +
	"720000000100000a00ffffff08332e342e342e32001a74642d676f20302e312e" +
	"3020286c696e757820616d643634290005726f6f740001000300000000000000" +
	"00000000" // 356 bytes

const goldHbBatchTmq336 = "45000000651e0000000000000100000090785634120000000201000000040000" +
	"000f0000000f05746d712d68622d7061796c6f61640100007f076c6f61646572" +
	"000000000000000000" // 73 bytes

const goldHbBatchUdf336 = "2d000000631e0000000000000100000090785634120000000300000000010000" +
	"7f076c6f61646572000000000000000000" // 49 bytes

const goldHbBatchUdf344 = "6b000000631e0000000000000100000053000000907856341200000003000000" +
	"000100007f076c6f616465720000000100000a00ffffff08332e342e342e3200" +
	"1a74642d676f20302e312e3020286c696e757820616d643634290005726f6f74" +
	"000100030000000000000000000000" // 111 bytes

const goldHbBatchV6 = "2a010000641e0000000000000100000012010000907856341200000001efcdab" +
	"0000000000921000000b74642d676f2d64656d6f007b68e5cf8b010000110000" +
	"0000000000d084000000000000dc0000000000000080ea0d0000000000000000" +
	"00000000000f0000000000000001000000000000001400000000000000020000" +
	"0000000000010000000d0c0b0a010000001573656c656374202a2066726f6d20" +
	"6d657465727300e7030000000000003930000000000000c868e5cf8b01000037" +
	"000000000000000100066e6f6465310001000000010000000700000000000000" +
	"056578656300fa68e5cf8b010000030000000469e5cf8b010000000000000100" +
	"007f0100010100000000000080fe210000000000000040000000010001000100" +
	"0100ffffffff0000000000000000" // 302 bytes

const goldHbBatchLong = "360b0000661e000000000000010000001e0b0000907856341200000001efcdab" +
	"000000000092100000186170702d787878787878787878787878787878787878" +
	"78007b68e5cf8b0100001100000000000000d084000000000000dc0000000000" +
	"000080ea0d000000000000000000000000000f00000000000000010000000000" +
	"000014000000000000000200000000000000010000000d0c0b0a010000008010" +
	"73656c6563742071717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717171" +
	"7171717171717171717171717171717171717171717171717171717171717100" +
	"e7030000000000003930000000000000c868e5cf8b0100003700000000000000" +
	"010080016e6f64652d6666666666666666666666666666666666666666666666" +
	"6666666666666666666666666666666666666666666666666666666666666666" +
	"6666666666666666666666666666666666666666666666666666666666666666" +
	"6666666666666666666666666666666666666666666666666666666666666666" +
	"66666600010000000100000007000000000000002072756e6e696e672d727272" +
	"727272727272727272727272727272727272727200fa68e5cf8b010000030000" +
	"000469e5cf8b0100000200000002000000030000000301020308000000080000" +
	"000892100000000000000100007f186c6f616465722d79797979797979797979" +
	"7979797979790000000100000a00ffffff20332e342e342e322d767676767676" +
	"767676767676767676767676767676767600800274642d676f20636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"6363636363636363636363636363636363636363636363636363636363636363" +
	"636363636363636363636363636363636363630018726f6f742d757575757575" +
	"7575757575757575757575750020746f6b2d7474747474747474747474747474" +
	"7474747474747474747474747400030000000000000000000000" // 2874 bytes

const goldHbRsp336 = "c5050000611e000000000000621e00000000000000f153650100000090785634" +
	"120000000100000000010000000d0c0b0a000000000000000003000000030000" +
	"000100018e17810174642d310000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000810100000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000081010000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000008101000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000810100000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000010000" +
	"0009000000000198178101716e6f64652d310000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000810100000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000081010000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000008101000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000810100" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"2a00000000000000010000000400000009000000090761737369676e656401f4" +
	"010000050000003c0000000a0000000000000013696e666f726d6174696f6e5f" +
	"736368656d61000001" // 1481 bytes

const goldHbRsp344 = "c9050000611e000000000000621e00000000000000f153650100000090785634" +
	"120000000100000000010000000d0c0b0a000000000000000003000000030000" +
	"000100018e17810174642d310000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000810100000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000081010000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000008101000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000810100000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000010000" +
	"0009000000000198178101716e6f64652d310000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000810100000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000081010000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000008101000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000810100" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"0000000000000000000000000000000000000000000000000000000000000000" +
	"2a00000000000000010000000400000009000000090761737369676e656401f4" +
	"010000050000003c0000000a0000000000000013696e666f726d6174696f6e5f" +
	"736368656d6100000100010205" // 1485 bytes

// The reports the request goldens describe. Each is the Go value the Python fixture was built from, so
// encoding it has to reproduce those bytes and decoding those bytes has to reproduce it.

func hbQueryReport() HbReq {
	return HbReq{
		Key: HbConnKey{TscRid: 0x1234567890, Conn: ConnTypeQuery},
		App: HbApp{
			ID: 0xABCDEF, PID: 4242, Name: "td-go-demo", StartTime: 1700000000123,
			Summary: HbSummary{
				Inserts: 17, InsertRows: 34000, InsertElapsed: 220, InsertBytes: 912000,
				FetchBytes: 0, QueryElapsed: 15, SlowQueries: 1, TotalReqs: 20, CurrentReqs: 2,
			},
		},
		Query: &HbQueryReq{
			ConnID: 0x0A0B0C0D,
			Descs: []HbQueryDesc{{
				SQL: "select * from meters", QueryID: 999, Useconds: 12345,
				StartTime: 1700000000200, ReqRid: 55, Stable: true, FQDN: "node1",
				SubPlans:   []HbSubDesc{{TID: 7, Status: "exec", StartTs: 1700000000250}},
				ExecPhase:  3,
				PhaseStart: 1700000000260,
			}},
		},
		Info: []HbKV{
			{Key: HbInfoDB, Value: []byte{1, 2, 3}},
			// The transaction-keepalive entry carries the app's pid, which is what the C puts there.
			{Key: HbInfoTxnAlive, Value: []byte{0x92, 0x10, 0, 0, 0, 0, 0, 0}},
		},
		UserIP:    0x7F000001,
		UserApp:   "loader",
		DualIP:    HbIPRange{IP: 0x0A000001, Mask: 0xFFFFFF00},
		ServerVer: "3.4.4.2",
		ConnInfo:  "td-go 0.1.0 (linux amd64)",
		User:      "root",
		PassVer:   3,
	}
}

// hbTMQReport is the same connection seen as a consumer. The topic's own state travels as an opaque info
// entry, which is the point: this package moves it, the TMQ code reads it.
func hbTMQReport() HbReq {
	r := hbQueryReport()
	r.Key.Conn = ConnTypeTMQ
	r.Info = []HbKV{{Key: HbInfoTMQ, Value: []byte("\x05tmq-hb-payload")}}
	return r
}

func hbUDFReport() HbReq {
	r := hbQueryReport()
	r.Key.Conn = ConnTypeUDF
	r.Query = nil
	r.Info = nil
	return r
}

// hbV6Report is a host with nothing to say except its address: no info entries, no reported password
// version, and a dual-stack range instead of the IPv4 one.
func hbV6Report() HbReq {
	r := hbQueryReport()
	r.UserApp = ""
	r.Info = nil
	r.DualIP = HbIPRange{V6: true, Neg: true, Addr: [2]uint64{0xFE80000000000000, 0x21}, Mask: 64}
	r.ServerVer = ""
	r.ConnInfo = ""
	r.User = ""
	r.PassVer = -1
	return r
}

// hbLongReport overflows every string field, which puts the truncation rule on the wire instead of in a
// comment.
func hbLongReport() HbReq {
	r := hbQueryReport()
	r.App.Name = "app-" + strings.Repeat("x", 60)
	r.UserApp = "loader-" + strings.Repeat("y", 60)
	r.ServerVer = "3.4.4.2-" + strings.Repeat("v", 60)
	r.ConnInfo = "td-go " + strings.Repeat("c", 600)
	r.User = "root-" + strings.Repeat("u", 60)
	r.Token = "tok-" + strings.Repeat("t", 60)
	d := &r.Query.Descs[0]
	d.SQL = "select " + strings.Repeat("q", 4000)
	d.FQDN = "node-" + strings.Repeat("f", 300)
	d.SubPlans[0].Status = "running-" + strings.Repeat("r", 90)
	return r
}

func hbBatch(req HbReq, id, whiteVer int64) *HbBatchReq {
	return &HbBatchReq{ReqID: id, Reqs: []HbReq{req}, IPWhiteListVer: whiteVer}
}

// hb336 subtracts what a 3.3.6.0 report cannot carry, so decoding the older generation's bytes can be
// compared against a value. Those fields are absent there rather than zero by choice: connReportsApp says a
// TMQ connection filed no application block at all in that generation, and nothing past userApp exists.
func hb336(r HbReq) HbReq {
	out := HbReq{Key: r.Key, Info: r.Info, UserIP: r.UserIP, UserApp: r.UserApp, PassVer: -1}
	if !connReportsApp(r.Key.Conn, false) {
		return out
	}
	out.App = r.App
	if r.Query == nil {
		return out
	}
	q := &HbQueryReq{ConnID: r.Query.ConnID}
	for _, d := range r.Query.Descs {
		short := HbQueryDesc{SQL: d.SQL, QueryID: d.QueryID, Useconds: d.Useconds, StartTime: d.StartTime,
			ReqRid: d.ReqRid, Stable: d.Stable, SubQuery: d.SubQuery, FQDN: d.FQDN}
		for _, s := range d.SubPlans {
			short.SubPlans = append(short.SubPlans, HbSubDesc{TID: s.TID, Status: s.Status})
		}
		q.Descs = append(q.Descs, short)
	}
	out.Query = q
	return out
}

// hbNoApp is what a report of a connection type that files no application block reads back as: the key, the
// info entries and the strings, with the app left as the mnode never saw it.
func hbNoApp(r HbReq) HbReq {
	out := r
	out.App = HbApp{}
	out.Query = nil
	out.Info = nil
	return out
}

// TestEncodeHbBatchReq is the byte-level claim: the frame td-go builds is the frame libtaos builds, for
// either generation, from the same connection state.
func TestEncodeHbBatchReq(t *testing.T) {
	for _, tc := range []struct {
		name  string
		batch *HbBatchReq
		tail  bool
		want  string
	}{
		{"empty", &HbBatchReq{ReqID: 99}, true, goldHbBatchEmpty},
		{"query 3.4", hbBatch(hbQueryReport(), 7777, 5), true, goldHbBatchOne344},
		{"query 3.3", hbBatch(hbQueryReport(), 7777, 5), false, goldHbBatchOne336},
		{"tmq 3.4", hbBatch(hbTMQReport(), 7778, 0), true, goldHbBatchTmq},
		{"tmq 3.3", hbBatch(hbTMQReport(), 7781, 0), false, goldHbBatchTmq336},
		{"udf 3.4", hbBatch(hbUDFReport(), 7779, 0), true, goldHbBatchUdf344},
		{"udf 3.3", hbBatch(hbUDFReport(), 7779, 0), false, goldHbBatchUdf336},
		{"ipv6", hbBatch(hbV6Report(), 7780, 0), true, goldHbBatchV6},
		{"overflowed strings", hbBatch(hbLongReport(), 7782, 0), true, goldHbBatchLong},
	} {
		got, err := tc.batch.Encode(tc.tail)
		if err != nil {
			t.Errorf("%s: Encode: %v", tc.name, err)
			continue
		}
		want := mustHex(t, tc.want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %d encoded bytes, want %d\ngot  %s\nwant %s",
				tc.name, len(got), len(want), hex.EncodeToString(got), hex.EncodeToString(want))
		}
	}
}

func TestDecodeHbBatchReq(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixture string
		tail    bool
		want    HbBatchReq
	}{
		{"empty", goldHbBatchEmpty, true, HbBatchReq{ReqID: 99}},
		{"query 3.4", goldHbBatchOne344, true, *hbBatch(hbQueryReport(), 7777, 5)},
		{"query 3.3", goldHbBatchOne336, false, *hbBatch(hb336(hbQueryReport()), 7777, 5)},
		{"tmq 3.4", goldHbBatchTmq, true, *hbBatch(hbTMQReport(), 7778, 0)},
		{"tmq 3.3", goldHbBatchTmq336, false, *hbBatch(hb336(hbTMQReport()), 7781, 0)},
		{"udf 3.4", goldHbBatchUdf344, true, *hbBatch(hbNoApp(hbUDFReport()), 7779, 0)},
		{"udf 3.3", goldHbBatchUdf336, false, *hbBatch(hb336(hbUDFReport()), 7779, 0)},
		{"ipv6", goldHbBatchV6, true, *hbBatch(hbV6Report(), 7780, 0)},
	} {
		body := mustHex(t, tc.fixture)
		got, err := DecodeHbBatchReq(body, tc.tail)
		if err != nil {
			t.Errorf("%s: DecodeHbBatchReq: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(got, &tc.want) {
			t.Errorf("%s: decoded report mismatch\n got %+v\nwant %+v", tc.name, got.Reqs, tc.want.Reqs)
			continue
		}
		// The decoded value has to write the frame it came from, field for field. A report that lost a
		// query's phase or the sign of a dual-stack address would still decode; it would not round trip.
		back, err := got.Encode(tc.tail)
		if err != nil {
			t.Errorf("%s: re-encode: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(back, body) {
			t.Errorf("%s: re-encoded %d of the %d bytes it arrived as\ngot  %s\nwant %s",
				tc.name, len(back), len(body), hex.EncodeToString(back), hex.EncodeToString(body))
		}
	}
}

// TestDecodeHbBatchReqClamped records what a report whose strings overflowed looks like on the way back: the
// server stored the first size-1 characters, and so does the frame the C client would have sent.
func TestDecodeHbBatchReqClamped(t *testing.T) {
	got, err := DecodeHbBatchReq(mustHex(t, goldHbBatchLong), true)
	if err != nil {
		t.Fatalf("DecodeHbBatchReq: %v", err)
	}
	if len(got.Reqs) != 1 {
		t.Fatalf("%d reports, want 1", len(got.Reqs))
	}
	r := got.Reqs[0]
	desc := r.Query.Descs[0]
	for _, tc := range []struct {
		field string
		got   string
		size  int
	}{
		{"app name", r.App.Name, hbAppLen},
		{"user app", r.UserApp, hbAppLen},
		{"server version", r.ServerVer, hbVerLen},
		{"connector info", r.ConnInfo, hbInfoLen},
		{"user", r.User, hbUserLen},
		{"token", r.Token, hbTokenLen},
		{"query sql", desc.SQL, hbSqlLen},
		{"query fqdn", desc.FQDN, hbFqdnLen},
		{"sub status", desc.SubPlans[0].Status, hbStatusLen},
	} {
		if len(tc.got) != tc.size-1 {
			t.Errorf("%s reached %d characters, the field holds %d", tc.field, len(tc.got), tc.size-1)
		}
	}

	// The head of each string, and nothing else changed: tstrncpy leaves the first size-1 characters in the
	// array (osString.h:82-87), which is all the wire can carry for it.
	want := hbLongReport()
	want.App.Name = want.App.Name[:hbAppLen-1]
	want.UserApp = want.UserApp[:hbAppLen-1]
	want.ServerVer = want.ServerVer[:hbVerLen-1]
	want.ConnInfo = want.ConnInfo[:hbInfoLen-1]
	want.User = want.User[:hbUserLen-1]
	want.Token = want.Token[:hbTokenLen-1]
	w := &want.Query.Descs[0]
	w.SQL = w.SQL[:hbSqlLen-1]
	w.FQDN = w.FQDN[:hbFqdnLen-1]
	w.SubPlans[0].Status = w.SubPlans[0].Status[:hbStatusLen-1]
	if !reflect.DeepEqual(r, want) {
		t.Errorf("the report did not read back as the truncated frame: got %+v", r)
	}
}

// TestHbBatchReqGenerationMatters is protocol gate 5: the two generations disagree about whether a report
// begins with a scope length, so neither reads the other's frame. A driver that guessed would file a
// heartbeat the mnode refuses, which is why the version has to reach the encoder.
func TestHbBatchReqGenerationMatters(t *testing.T) {
	for _, tc := range []struct {
		fixture string
		tail    bool
		other   bool
	}{
		{goldHbBatchOne344, true, false},
		{goldHbBatchOne336, false, true},
		{goldHbBatchUdf344, true, false},
		{goldHbBatchUdf336, false, true},
		{goldHbBatchTmq336, false, true},
	} {
		right, err := DecodeHbBatchReq(mustHex(t, tc.fixture), tc.tail)
		if err != nil {
			t.Fatalf("a frame does not decode for the generation that wrote it: %v", err)
		}
		wrong, err := DecodeHbBatchReq(mustHex(t, tc.fixture), tc.other)
		if err == nil && reflect.DeepEqual(wrong, right) {
			t.Errorf("reading %s as the other generation changed nothing", headOf(tc.fixture))
		}
	}
}

func headOf(fixture string) string {
	if i := strings.IndexByte(fixture, '"'); i >= 0 && len(fixture) > i+17 {
		return fixture[i+1:i+17] + "..."
	}
	return fixture
}

// TestDecodeHbReqShortReportIn34Frame holds the asymmetry the other way: the groups 3.4 appended after the
// info entries sit behind !tDecodeIsEnd tests (tmsg.c:527-548), so a report that stops where 3.3.6.0 stops
// still reads on the newer generation. The query block is not like that -- 3.4 reads a sub-task's start time
// and a description's phase unconditionally -- so a 3.3 report of a *query* connection is refused instead,
// which the second half of this test pins down.
func TestDecodeHbReqShortReportIn34Frame(t *testing.T) {
	wrap := func(report []byte) []byte {
		e := wire.NewEncoder()
		e.Start()
		e.I64(7777)
		e.I32(1)
		e.U32(uint32(len(report))) // the scope a 3.4 batch would put on it
		e.Raw(report)
		e.I64(5)
		e.End()
		return e.Bytes()
	}
	// Lift the unscoped reports out of their 3.3 frames: four scope bytes, an int64 and an int32 in front,
	// and the int64 white-list version behind.
	udf := mustHex(t, goldHbBatchUdf336)
	query := mustHex(t, goldHbBatchOne336)

	got, err := DecodeHbBatchReq(wrap(udf[16:len(udf)-8]), true)
	if err != nil {
		t.Fatalf("DecodeHbBatchReq: %v", err)
	}
	if !reflect.DeepEqual(got.Reqs[0], hb336(hbUDFReport())) {
		t.Fatalf("the short report decoded as %+v", got.Reqs[0])
	}
	if _, err := DecodeHbBatchReq(wrap(query[16:len(query)-8]), true); err == nil {
		t.Error("a 3.3 query report read as 3.4 decoded without complaint")
	}
}

func TestEncodeHbBatchReqChecks(t *testing.T) {
	bad := hbQueryReport()
	bad.Key.Conn = ConnType(9)
	if _, err := hbBatch(bad, 1, 0).Encode(true); !errors.Is(err, ErrBadHbReq) {
		t.Errorf("conn type 9: %v, want ErrBadHbReq", err)
	}
	// CONN_TYPE__UNKNOW is inside the mnode's own bound (tmsg.c:493 tests the range, not a whitelist) and
	// reports no application block, so a driver may file one.
	unknown := hbQueryReport()
	unknown.Key.Conn = ConnType(0)
	unknown.Query = nil
	if _, err := hbBatch(unknown, 1, 0).Encode(true); err != nil {
		t.Errorf("conn type 0: %v", err)
	}
}

// TestDecodeHbBatchReqBounds covers a report count the bytes cannot hold, which is the allocation the C
// performs before it reads a single report (tmsg.c:771).
func TestDecodeHbBatchReqBounds(t *testing.T) {
	full := mustHex(t, goldHbBatchOne344)
	// reqNum sits after the batch scope and the request id.
	if got := int32(binaryLE32(full[12:])); got != 1 {
		t.Fatalf("the request count is not where this test thinks it is: %d", got)
	}
	for _, n := range []int32{-1, 0x7fffffff} {
		liar := append([]byte(nil), full...)
		putLE32(liar[12:], uint32(n))
		if _, err := DecodeHbBatchReq(liar, true); !errors.Is(err, ErrBadHbReq) {
			t.Errorf("reqNum %d: %v, want ErrBadHbReq", n, err)
		}
	}

	// Every cut, including one that lands inside a varint: the scope lengths make a truncated heartbeat
	// refuse rather than decode as a shorter report.
	for cut := 0; cut < len(full); cut++ {
		if _, err := DecodeHbBatchReq(full[:cut], true); err == nil {
			t.Errorf("truncating to %d bytes decoded without error", cut)
		}
	}
}

// TestDecodeHbBatchReqRefusesContradictions covers the three places a frame can lie about itself in ways the
// server acts on: a connection type it rejects, an SKv whose two lengths disagree, and a query whose
// sub-plan count does not match the sub-tasks beside it (tmsg.c:590).
func TestDecodeHbBatchReqRefusesContradictions(t *testing.T) {
	report := func(head func(*wire.Encoder)) []byte {
		e := wire.NewEncoder()
		e.Start() // batch scope
		e.I64(1)  // reqId
		e.I32(1)  // reqNum
		e.Start() // report scope, the 3.4 shape
		e.I64(0x1234567890)
		head(e)
		e.End()
		e.I64(0) // ipWhiteListVer
		e.End()
		return e.Bytes()
	}
	cases := []struct {
		name string
		head func(*wire.Encoder)
	}{
		{"conn type", func(e *wire.Encoder) {
			e.I8(9)
			e.I32(0)
			e.U32(0)
			e.CStr("")
		}},
		{"skv lengths", func(e *wire.Encoder) {
			e.I8(int8(ConnTypeUDF))
			e.I32(1)
			e.I32(HbInfoDB)
			e.I32(3)
			e.Binary([]byte{1, 2, 3, 4, 5}) // five bytes behind a promise of three
			e.U32(0)
			e.CStr("")
		}},
		{"negative skv length", func(e *wire.Encoder) {
			e.I8(int8(ConnTypeUDF))
			e.I32(1)
			e.I32(HbInfoDB)
			e.I32(-1)
			e.U32v(0)
			e.U32(0)
			e.CStr("")
		}},
		{"sub-plan count", func(e *wire.Encoder) {
			e.I8(int8(ConnTypeQuery))
			e.I64(1) // appId
			e.I32(2) // pid
			e.CStr("app")
			e.I64(3) // startTime
			for i := 0; i < 9; i++ {
				e.U64(0) // the summary
			}
			e.I32(1) // a query block follows
			e.U32(4) // connId
			e.I32(1) // one description
			e.CStr("select 1")
			e.U64(5)
			e.I64(6)
			e.I64(7)
			e.I64(8)
			e.I8(0)
			e.I8(0)
			e.CStr("node")
			e.I32(2) // subPlanNum
			e.I32(0) // and the array length the C requires to match
			e.U32(0)
			e.CStr("")
		}},
	}
	for _, tc := range cases {
		if _, err := DecodeHbBatchReq(report(tc.head), true); !errors.Is(err, ErrBadHbReq) {
			t.Errorf("%s: %v, want ErrBadHbReq", tc.name, err)
		}
	}
}

// hbQnodeCountOffset is where the first connection answer of a reply puts its query-node count: the batch
// scope, reqId, rspId, svrTimestamp, the answer count, the answer's key, status and query flag, then the
// query block's connId, killRid, dnode tallies and kill byte, then its endpoint set.
const hbQnodeCountOffset = 4 + 8 + 8 + 4 + 4 + 9 + 4 + 4 + 4 + 8 + 4 + 4 + 1 + transport.EpSetLen

// TestDecodeHbBatchRspRefusesOverdrawnCount is the response-side counterpart of the request bound: a reply
// that promises query nodes it does not carry must not start a loop over nothing.
func TestDecodeHbBatchRspRefusesOverdrawnCount(t *testing.T) {
	rsp := hbBatchRsp(true)
	rsp.Rsps[0].Query.Qnodes = nil
	body, err := EncodeHbBatchRsp(&rsp, true)
	if err != nil {
		t.Fatalf("EncodeHbBatchRsp: %v", err)
	}
	if got := int32(binaryLE32(body[hbQnodeCountOffset:])); got != 0 {
		t.Fatalf("the query node count is not at %d: %d", hbQnodeCountOffset, got)
	}
	liar := append([]byte(nil), body...)
	putLE32(liar[hbQnodeCountOffset:], 64)
	if _, err := DecodeHbBatchRsp(liar); !errors.Is(err, ErrBadHbRsp) {
		t.Errorf("64 query nodes over the bytes left: %v, want ErrBadHbRsp", err)
	}
}

// hbBatchRsp mirrors hb_batch_rsp in the generator: one connection answered with a kill order, the cluster's
// endpoints, a query node, a TMQ assignment and the monitoring block.
func hbBatchRsp(tail bool) HbBatchRsp {
	rsp := HbBatchRsp{
		ReqID: 7777, RspID: 7778, SvrTimestamp: 1700000000,
		Rsps: []HbRsp{{
			Key:    HbConnKey{TscRid: 0x1234567890, Conn: ConnTypeQuery},
			Status: 0,
			Query: &HbQueryRsp{
				ConnID: 0x0A0B0C0D, TotalDnodes: 3, OnlineDnodes: 3, Kill: KillConn,
				EpSet: transport.EpSet{InUse: 0, Eps: []transport.Ep{{FQDN: "td-1", Port: 6030}}},
				Qnodes: []HbQnodeLoad{{
					NodeID: 9, Load: 42,
					EpSet: transport.EpSet{InUse: 0, Eps: []transport.Ep{{FQDN: "qnode-1", Port: 6040}}},
				}},
			},
			Info: []HbKV{{Key: HbInfoTMQ, Value: []byte("\x07assigned")}},
		}},
		Monitor: HbMonitorParas{
			Enable: true, Interval: 500, SlowLogScope: 5, SlowLogMaxLen: 60,
			SlowLogThresh: 10, SlowLogExceptDB: "information_schema",
		},
		HasMonitor:       true,
		EnableStrongPass: 1,
	}
	if tail {
		rsp.EnableAuditInsert = 1
		rsp.AuditLevel = 2
		rsp.Flags = 0b101
	}
	return rsp
}

func TestDecodeHbBatchRsp(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixture string
		tail    bool
	}{
		{"3.4", goldHbRsp344, true},
		{"3.3", goldHbRsp336, false},
	} {
		body := mustHex(t, tc.fixture)
		got, err := DecodeHbBatchRsp(body)
		if err != nil {
			t.Errorf("%s: DecodeHbBatchRsp: %v", tc.name, err)
			continue
		}
		want := hbBatchRsp(tc.tail)
		if !reflect.DeepEqual(got, &want) {
			t.Errorf("%s: decoded reply mismatch\n got %+v\nwant %+v", tc.name, *got, want)
			continue
		}
		back, err := EncodeHbBatchRsp(got, tc.tail)
		if err != nil {
			t.Errorf("%s: re-encode: %v", tc.name, err)
			continue
		}
		if !reflect.DeepEqual(back, body) {
			t.Errorf("%s: re-encoded reply differs from the %d bytes it arrived as", tc.name, len(body))
		}
	}
}

// TestDecodeHbBatchRspShortReply covers the shape a reply takes when the mnode wrote none of the fields
// after the connection answers, which the reader must not report as a failure -- and which the encoder has
// to reproduce, or HasMonitor would not survive a round trip.
func TestDecodeHbBatchRspShortReply(t *testing.T) {
	// A reply that stops after the connection answers carries no flags either: the reader's tests are
	// sequential, so once the monitoring block is missing there is nothing left to read (tmsg.c:905-928).
	rsp := hbBatchRsp(true)
	rsp.HasMonitor = false
	rsp.Monitor = HbMonitorParas{}
	rsp.EnableAuditDelete, rsp.EnableStrongPass = 0, 0
	rsp.EnableAuditSelect, rsp.EnableAuditInsert, rsp.AuditLevel, rsp.Flags = 0, 0, 0, 0
	body, err := EncodeHbBatchRsp(&rsp, true)
	if err != nil {
		t.Fatalf("EncodeHbBatchRsp: %v", err)
	}
	got, err := DecodeHbBatchRsp(body)
	if err != nil {
		t.Fatalf("DecodeHbBatchRsp: %v", err)
	}
	if !reflect.DeepEqual(got, &rsp) {
		t.Errorf("a reply with no monitoring block decoded as %+v, want %+v", *got, rsp)
	}
	if got.ReqID != rsp.ReqID || len(got.Rsps) != 1 || got.Rsps[0].Query.Kill != KillConn {
		t.Errorf("the connection answer was lost: %+v", *got)
	}
}

func TestDecodeHbBatchRspBounds(t *testing.T) {
	full := mustHex(t, goldHbRsp344)
	// The connection-answer count follows reqId, rspId and svrTimestamp inside the scope.
	if got := int32(binaryLE32(full[24:])); got != 1 {
		t.Fatalf("the answer count is not where this test thinks it is: %d", got)
	}
	for _, n := range []int32{-1, 0x7fffffff} {
		liar := append([]byte(nil), full...)
		putLE32(liar[24:], uint32(n))
		if _, err := DecodeHbBatchRsp(liar); !errors.Is(err, ErrBadHbRsp) {
			t.Errorf("rspNum %d: %v, want ErrBadHbRsp", n, err)
		}
	}
	for cut := 0; cut < len(full); cut++ {
		if _, err := DecodeHbBatchRsp(full[:cut]); err == nil {
			t.Errorf("truncating to %d bytes decoded without error", cut)
		}
	}
}

func binaryLE32(b []byte) uint32 {
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
}

func putLE32(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}
