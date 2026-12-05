package proto

// TDengine 2.x message identifiers from taosmsg.h. The enum assigns a request
// value followed immediately by its response value.
const (
	LegacyMsgSubmit     uint8 = 1
	LegacyMsgSubmitRsp  uint8 = 2
	LegacyMsgQuery      uint8 = 3
	LegacyMsgQueryRsp   uint8 = 4
	LegacyMsgFetch      uint8 = 5
	LegacyMsgFetchRsp   uint8 = 6
	LegacyMsgConnect    uint8 = 15
	LegacyMsgConnectRsp uint8 = 16
)
