package main

import (
	"fmt"
	"strconv"
	"strings"
)

// workloads lists every route the bench times, in the order it runs them. The CGO pair goes first so
// the baseline is settled before the td-go routes, and so a machine without libtaos still produces the
// td-go numbers rather than failing.
//
// Each name is what -only matches on.
var workloads = []workload{
	{name: "cgo-stmt2", cgo: true, prepare: cgoStmt2},
	{name: "cgo-sqltext", cgo: true, prepare: cgoSQLText},
	{name: "tdgo-stmt2", prepare: tdgoStmt2, gate: true},
	{name: "tdgo-batch", prepare: tdgoBatch, gate: true},
	{name: "tdgo-sqltext", prepare: tdgoSQLText},
}

// splitAddr turns "127.0.0.1:6030" into the host and port the CGO connector wants, which is the shape
// TaosConnect takes rather than an address string.
func splitAddr(addr string) (host string, port int, err error) {
	host, rest, ok := strings.Cut(addr, ":")
	if !ok {
		return addr, 0, nil
	}
	port, err = strconv.Atoi(rest)
	if err != nil {
		return "", 0, fmt.Errorf("port in %q: %w", addr, err)
	}
	return host, port, nil
}

// sqlText renders a batch as one insert statement, tags included: the USING clause makes TDengine create
// the child table, so the text route needs no DDL of its own and writes exactly what the prepared routes
// write.
//
// Timestamps carry milliseconds, which is what the database was created with and what the reference
// driver's own benchmark sends, so the comparison holds against published numbers.
func sqlText(c config, b batch) string {
	var sb strings.Builder
	sb.Grow(len(b.points)*44 + 96)
	fmt.Fprintf(&sb, "insert into %s using %s tags (%d, '%s') values", b.table, c.stable, b.groupID, b.location)
	for _, p := range b.points {
		fmt.Fprintf(&sb, " ('%s', %s, %d, %s)", p.ts.Format("2006-01-02 15:04:05.000"),
			strconv.FormatFloat(float64(p.current), 'f', 4, 32), p.voltage,
			strconv.FormatFloat(float64(p.phase), 'f', 6, 32))
	}
	return sb.String()
}
