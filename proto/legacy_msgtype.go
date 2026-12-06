package proto

// TDengine 2.6.0.12 message identifiers from taosmsg.h. Each
// TAOS_DEFINE_MESSAGE_TYPE expands to a request enumerator immediately followed
// by its response enumerator, so the request types are odd and the response is
// request+1.
const (
	LegacyMsgSubmit     uint8 = 1
	LegacyMsgSubmitRsp  uint8 = 2
	LegacyMsgQuery      uint8 = 3
	LegacyMsgQueryRsp   uint8 = 4
	LegacyMsgFetch      uint8 = 5
	LegacyMsgFetchRsp   uint8 = 6
	LegacyMsgUpdateTag  uint8 = 7
	LegacyMsgCreateDb   uint8 = 61
	LegacyMsgCreateFunc uint8 = 63
	LegacyMsgDropDb     uint8 = 65
	LegacyMsgDropFunc   uint8 = 67
	LegacyMsgUseDb      uint8 = 69
	LegacyMsgAlterDb    uint8 = 71
	LegacyMsgCreateTb   uint8 = 75
	LegacyMsgDropTb     uint8 = 77
	LegacyMsgAlterTb    uint8 = 79
	LegacyMsgTableMeta  uint8 = 81
	LegacyMsgTablesMeta uint8 = 87 // CM_TABLES_META batched meta + stable vgroup list
	LegacyMsgShow       uint8 = 91
	LegacyMsgRetrieve   uint8 = 93
	LegacyMsgKillQuery  uint8 = 95
	LegacyMsgKillConn   uint8 = 99
	LegacyMsgHeartbeat  uint8 = 103
	LegacyMsgConnect    uint8 = 43
	LegacyMsgConnectRsp uint8 = 44
)

// legacyProbeMsg starts the 2.6.0.12 TCP liveness probe (PROBE_CONN). The
// server answers with PROBE_CONN_RSP before any authenticated message.
const (
	legacyProbeMsg    uint8 = 141
	legacyProbeRspMsg uint8 = 142
)
