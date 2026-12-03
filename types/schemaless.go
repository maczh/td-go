// The schemaless protocols are constants of the server's language rather than of one
// transport, so they sit beside the column types: taos.h defines them next to the
// TSDB_DATA_TYPE_* values, and the number chosen here is the number the C API and
// taosadapter's insert action both send. What happens after that differs -- the C client
// parses the text into ordinary submit rows, the adapter parses it server-side -- so the
// route td-go takes, and why, is written on wsx.WriteSchemaless.

package types

import "strconv"

// Protocol is a TSDB_SML_PROTOCOL_TYPE value: the text format whose lines the server parses
// into rows, creating the tables they need.
//
// The numbers are the ones in include/client/taos.h, written as the C #defines rather than
// counted from zero, because 0 is the server's own "unknown protocol" answer and a driver that
// renumbered them would send a valid-looking request that means something else.
type Protocol uint8

const (
	// LineProtocol is InfluxDB line protocol: measurement,tags fields timestamp.
	LineProtocol Protocol = 1
	// TelnetProtocol is OpenTSDB telnet: put metric timestamp value tag=value...
	TelnetProtocol Protocol = 2
	// JSONProtocol is OpenTSDB JSON, one document holding an array of points.
	JSONProtocol Protocol = 3
)

func (p Protocol) String() string {
	switch p {
	case LineProtocol:
		return "influxdb line"
	case TelnetProtocol:
		return "opentsdb telnet"
	case JSONProtocol:
		return "opentsdb json"
	default:
		return "PROTOCOL(" + strconv.Itoa(int(p)) + ")"
	}
}

// Valid reports one of the three dialects a server has a parser for. Zero is the C client's
// TSDB_SML_UNKNOWN_PROTOCOL, which it refuses rather than guesses at, so an unset field has to
// be caught here instead of shipped.
func (p Protocol) Valid() bool { return p >= LineProtocol && p <= JSONProtocol }
