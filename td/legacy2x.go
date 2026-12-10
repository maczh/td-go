package td

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/internal/par"
	"github.com/maczh/td-go/v2/proto"
	"github.com/maczh/td-go/v2/types"
)

// Config2x configures a TDengine 2.x native session. The 2.x server speaks a
// different RPC and planner protocol than 3.x, so this route is a dedicated
// client rather than a mode of Client.
type Config2x struct {
	// Addr is the taosd RPC address, "host:6030" (docker maps often differ).
	Addr string
	User string
	// Password doubles as the RPC MD5 secret: TDengine 2.x digests the
	// cleartext password into the SRpcHead auth field.
	Password string
	// DB is the initial database, like Config.DB.
	DB  string
	App string
}

// Client2x is one connected TDengine 2.6 native session: CONNECT at Open,
// CM_HEARTBEAT for Ping, and the ported DDL/INSERT/SELECT message paths for
// the rest. It is not safe for concurrent use; the 2.x RPC correlation is a
// 16-bit transaction id on one socket, so one session serves one worker.
type Client2x struct {
	conn      legacy2xNativeConn
	acctID    string
	serverVer string
	db        string
	closed    bool
}

type legacy2xNativeConn interface {
	Close() error
	CreateDB(context.Context, proto.LegacyCreateDBReq) error
	DropDB(context.Context, string, bool) error
	UseDB(context.Context, string) error
	CreateTable(context.Context, string, []proto.LegacyField, []proto.LegacyField, bool, string) error
	DropTable(context.Context, string, bool, bool) error
	Heartbeat(context.Context) (proto.LegacyHeartbeatRsp, error)
	Submit(context.Context, int32, [][]byte) (proto.LegacySubmitRsp, error)
	TableMeta(context.Context, string, bool, []byte) (proto.LegacyTableMeta, error)
	TablesMeta(context.Context, []string) ([]proto.LegacyTableMeta, []proto.LegacyStableVgroups, error)
	QueryLegacy(context.Context, []byte) (proto.LegacyQueryRsp, error)
	FetchLegacy(context.Context, int32, uint64, bool) (proto.LegacyRetrieveRsp, error)
}

// legacyClientVersion is the build the 2.6 mnode accepts on the wire: the
// CONNECT and query messages carry it verbatim.
const legacyClientVersion = "2.6.0.12"

// Err2xOutsideSubset reports SQL the native 2.x statement subset does not
// cover; unlike a server error it will never succeed on retry.
var Err2xOutsideSubset = errors.New("td: statement is outside the TDengine 2.x native subset")

// Err2xWireFormat fires when a 2.x server payload does not match the wire
// layout the driver decodes.
var Err2xWireFormat = errors.New("td: unexpected TDengine 2.x wire payload")

const (
	legacy2xModeMaxRows  = 10_000
	legacy2xModeMaxBytes = 1 << 20
)

func legacy2xModePartialBytes(valueBytes int32) int32 {
	if valueBytes < 0 || int64(valueBytes) > int64(legacy2xModeMaxBytes)-4 {
		return legacy2xModeMaxBytes
	}
	n := int64(4) + int64(legacy2xModeMaxRows)*(8+int64(valueBytes))
	if n > legacy2xModeMaxBytes {
		return legacy2xModeMaxBytes
	}
	return int32(n)
}

// Open2x dials, authenticates and (when cfg.DB is set) selects the database.
func Open2x(ctx context.Context, cfg Config2x) (*Client2x, error) {
	if cfg.User == "" {
		cfg.User = "root"
	}
	app := cfg.App
	if app == "" {
		app = "td-go"
	}
	conn, err := proto.DialLegacyAuth(ctx, cfg.Addr, cfg.User, cfg.Password)
	if err != nil {
		return nil, err
	}
	rsp, err := conn.ConnectLegacy(ctx, proto.LegacyConnectReq{
		ClientVersion: legacyClientVersion, MsgVersion: legacyClientVersion,
		AppName: app, PID: int32(os.Getpid()),
	})
	if err != nil {
		return nil, errors.Join(err, conn.Close())
	}
	c := &Client2x{conn: conn, acctID: rsp.AccountID, serverVer: rsp.ServerVersion, db: cfg.DB}
	if cfg.DB != "" {
		if err := c.Use(ctx, cfg.DB); err != nil {
			return nil, errors.Join(err, conn.Close())
		}
	}
	return c, nil
}

// Close shuts the TCP session. Idempotent.
func (c *Client2x) Close() error {
	if c == nil || c.conn == nil || c.closed {
		return nil
	}
	c.closed = true
	return c.conn.Close()
}

// Err reports when the TCP session can no longer carry a request.
func (c *Client2x) Err() error {
	if c == nil || c.conn == nil || c.closed {
		return ErrClosed
	}
	if conn, ok := c.conn.(interface{ Connected() bool }); ok && !conn.Connected() {
		return ErrClosed
	}
	return nil
}

// AccountID is the account string the mnode returned at CONNECT; 2.x names on
// the wire are "acctId.dbName.tblName".
func (c *Client2x) AccountID() string {
	if c == nil {
		return ""
	}
	return c.acctID
}

// ServerVersion is the version string from the CONNECT response.
func (c *Client2x) ServerVersion() string {
	if c == nil {
		return ""
	}
	return c.serverVer
}

// DB is the current database, as set by Config2x.DB or Use.
func (c *Client2x) DB() string {
	if c == nil {
		return ""
	}
	return c.db
}

// Ping issues the CM_HEARTBEAT keep-alive: the call the C client's activity
// timer repeats, and what keeps SHOW CONNECTIONS honest about this session.
func (c *Client2x) Ping(ctx context.Context) error {
	if err := c.Err(); err != nil {
		return err
	}
	rsp, err := c.conn.Heartbeat(ctx)
	if err == nil && rsp.KillConnection {
		return errors.Join(errs.TscDisconnected, c.Close())
	}
	return err
}

// Use switches the session database so unqualified names resolve against it.
func (c *Client2x) Use(ctx context.Context, db string) error {
	if err := c.Err(); err != nil {
		return err
	}
	if err := c.conn.UseDB(ctx, c.qualifyDB(db)); err != nil {
		return err
	}
	c.db = db
	return nil
}

// qualifyDB turns "db" into the 2.x full name "acctId.db".
func (c *Client2x) qualifyDB(db string) string {
	if c.acctID == "" || strings.HasPrefix(db, c.acctID+".") {
		return db
	}
	return c.acctID + "." + db
}

// qualifyTable turns "tbl" or "db.tbl" into "acctId.db.tbl", taking the
// unqualified form from the session database.
func (c *Client2x) qualifyTable(db, table string) (string, error) {
	if c == nil {
		return "", ErrClosed
	}
	if table == "" {
		return "", errors.New("td: empty table name")
	}
	if db == "" {
		i := strings.IndexByte(table, '.')
		if i < 0 {
			if c.db == "" {
				return "", errors.New("td: native SELECT needs a database: qualify the table, set Config2x.DB, or Use one")
			}
			db = c.db
		} else {
			db, table = table[:i], table[i+1:]
		}
	}
	return c.acctID + "." + db + "." + table, nil
}

// Exec runs a write in the 2.x native subset and returns the affected row
// count. This includes timestamp-range DELETE for tables and supertables.
func (c *Client2x) Exec(ctx context.Context, sql string) (int64, error) {
	if err := c.Err(); err != nil {
		return 0, err
	}
	switch {
	case par.IsDatabaseStatement(sql):
		stmt, err := par.ParseDatabaseStatement(sql)
		if err != nil {
			return 0, fmt.Errorf("td: 2.x DDL parse: %w", err)
		}
		switch stmt.Op {
		case par.CreateDatabase:
			if stmt.Vgroups > 0 {
				return 0, fmt.Errorf("td: CREATE DATABASE VGROUPS: %w", Err2xOutsideSubset)
			}
			return 0, c.conn.CreateDB(ctx, proto.LegacyCreateDBReq{DB: c.qualifyDB(stmt.Name), IgnoreExists: stmt.IfNotExists})
		case par.DropDatabase:
			return 0, c.conn.DropDB(ctx, c.qualifyDB(stmt.Name), stmt.IfExists)
		}
		return 0, Err2xOutsideSubset

	case par.IsDropTableStatement(sql):
		stmt, err := par.ParseDropTable(sql)
		if err != nil {
			return 0, fmt.Errorf("td: 2.x DROP parse: %w", err)
		}
		for _, t := range stmt.Targets {
			full, err := c.qualifyTable(t.Database, t.Table)
			if err != nil {
				return 0, err
			}
			if err := c.conn.DropTable(ctx, full, false, stmt.IfExists); err != nil {
				return 0, err
			}
		}
		return 0, nil

	case par.IsDeleteStatement(sql):
		return c.execDelete(ctx, sql)

	case par.IsInsertStatement(sql):
		return c.execInsert(ctx, sql)
	}
	return 0, fmt.Errorf("td: 2.x native Exec: %w", Err2xOutsideSubset)
}

// execInsert turns an INSERT template into one CM_SUBMIT batch: schema from
// CM_TABLE_META (auto-creating the child table through the stable when the
// statement uses USING ... TAGS), rows via the ported SMemRow encoder.
func (c *Client2x) execInsert(ctx context.Context, sql string) (int64, error) {
	t, err := par.ParseInsert(sql)
	if err != nil {
		return 0, fmt.Errorf("td: 2.x INSERT parse: %w", err)
	}
	if t.TableIsParam {
		return 0, Err2xOutsideSubset
	}
	for _, col := range t.Columns {
		if strings.EqualFold(col, "tbname") {
			return 0, fmt.Errorf("td: tbname pseudo-column: %w", Err2xOutsideSubset)
		}
	}
	full, err := c.qualifyTable(t.Database, t.Table)
	if err != nil {
		return 0, err
	}

	var tagData []byte
	if t.AutoCreate() {
		sfull, err := c.qualifyTable(t.StableDatabase, t.Stable)
		if err != nil {
			return 0, err
		}
		smeta, err := c.conn.TableMeta(ctx, sfull, false, nil)
		if err != nil {
			return 0, err
		}
		vals, err := c.bindFields(smeta.Tags, t.TagNames, t.TagValues, smeta.Precision)
		if err != nil {
			return 0, err
		}
		kv, err := proto.EncodeLegacyKVRow(smeta.Tags, vals)
		if err != nil {
			return 0, err
		}
		tagData = proto.EncodeLegacyTagData(sfull, kv)
	}

	meta, err := c.conn.TableMeta(ctx, full, t.AutoCreate(), tagData)
	if err != nil {
		return 0, err
	}

	var rows [][]byte
	for _, fields := range t.Rows {
		vals, err := c.bindFields(meta.Columns, t.Columns, fields, meta.Precision)
		if err != nil {
			return 0, err
		}
		ts, ok := vals[0].(int64)
		if !ok {
			if vals[0] != nil {
				return 0, fmt.Errorf("td: the timestamp column needs an integer or now")
			}
			ts = nowTicks(meta.Precision)
		}
		r, err := proto.EncodeLegacyMemRow(meta.Columns, meta.SVersion, ts, vals[1:])
		if err != nil {
			return 0, err
		}
		rows = append(rows, r)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	if _, err := c.conn.Submit(ctx, meta.VGroupID, [][]byte{proto.EncodeLegacySubmitBlk(meta.Uid, meta.Tid, meta.SVersion, rows)}); err != nil {
		return 0, err
	}
	return int64(len(rows)), nil
}

// bindFields converts par values into the Go values EncodeLegacyMemRow
// expects: one entry per schema column, unwritten columns NULL, values placed
// at their schema position whether the statement named columns or not.
func (c *Client2x) bindFields(cols []proto.LegacyField, names []string, fields []par.Field, precision uint8) ([]any, error) {
	if len(names) > 0 && len(names) != len(fields) {
		return nil, fmt.Errorf("td: %d values for %d columns", len(fields), len(names))
	}
	if len(fields) > len(cols) {
		return nil, fmt.Errorf("td: %d values for a %d column table", len(fields), len(cols))
	}
	vals := make([]any, len(cols))
	for i, f := range fields {
		col, pos := cols[i], i
		if len(names) > 0 {
			found := -1
			for j, cd := range cols {
				if strings.EqualFold(cd.Name, names[i]) {
					col, found = cd, j
					break
				}
			}
			if found < 0 {
				return nil, fmt.Errorf("td: value for unknown column %q: %w", names[i], Err2xOutsideSubset)
			}
			pos = found
		}
		v, err := legacyFieldValue(col, f, precision)
		if err != nil {
			return nil, err
		}
		vals[pos] = v
	}
	return vals, nil
}

func legacyFieldValue(col proto.LegacyField, f par.Field, precision uint8) (any, error) {
	switch f.Kind {
	case par.FieldNull:
		return nil, nil
	case par.FieldBool:
		return f.Text == "true", nil
	case par.FieldInt:
		if col.Type == proto.LegacyTypeUTinyInt || col.Type == proto.LegacyTypeUSmallInt ||
			col.Type == proto.LegacyTypeUInt || col.Type == proto.LegacyTypeUBigInt {
			n, err := legacyParseUintAuto(f.Text)
			if err != nil {
				return nil, fmt.Errorf("td: unsigned integer value %q: %w", f.Text, err)
			}
			max := uint64(math.MaxUint64 - 1)
			switch col.Type {
			case proto.LegacyTypeUTinyInt:
				max = math.MaxUint8 - 1
			case proto.LegacyTypeUSmallInt:
				max = math.MaxUint16 - 1
			case proto.LegacyTypeUInt:
				max = math.MaxUint32 - 1
			}
			if n > max {
				return nil, fmt.Errorf("td: unsigned integer value %q overflows column type %d", f.Text, col.Type)
			}
			return n, nil
		}
		n, err := parseIntAuto(f.Text)
		if err != nil {
			return nil, fmt.Errorf("td: integer value %q: %w", f.Text, err)
		}
		return n, nil
	case par.FieldFloat:
		n, err := strconv.ParseFloat(f.Text, 64)
		if err != nil {
			return nil, fmt.Errorf("td: float value %q: %w", f.Text, err)
		}
		return n, nil
	case par.FieldStr, par.FieldDur:
		return f.Text, nil
	case par.FieldNow, par.FieldToday:
		if f.Offset != "" {
			return nil, fmt.Errorf("td: now offset %q: %w", f.Offset, Err2xOutsideSubset)
		}
		if col.Type != proto.LegacyTypeTime {
			return nil, fmt.Errorf("td: now is only valid for a timestamp column")
		}
		return nowTicks(precision), nil
	case par.FieldParam:
		return nil, Err2xOutsideSubset
	}
	return nil, Err2xOutsideSubset
}

// legacyParseUintAuto follows the INSERT scanner's decimal, hexadecimal, and
// binary token kinds while preserving the full uint64 range.
func legacyParseUintAuto(text string) (uint64, error) {
	body := text
	if strings.HasPrefix(body, "+") {
		body = body[1:]
	}
	base := 10
	switch {
	case strings.HasPrefix(body, "0x"):
		base, body = 16, body[2:]
	case strings.HasPrefix(body, "0b"):
		base, body = 2, body[2:]
	}
	if body == "" {
		return 0, fmt.Errorf("empty unsigned integer")
	}
	return strconv.ParseUint(body, base, 64)
}

func nowTicks(precision uint8) int64 {
	switch precision {
	case 1:
		return time.Now().UnixMicro()
	case 2:
		return time.Now().UnixNano()
	}
	return time.Now().UnixMilli()
}

// legacyDurationTicks reproduces the 2.6 getDuration (os/src/detail/osTime.c:
// 429): a run of digits followed by a unit letter converts to tick counts of
// the database precision. 'n'/'y' stay calendar months/years (the C keeps the
// raw number and the planner decides), 'a' is milliseconds, 'u' microseconds,
// and 'b' nanoseconds. Fixed units first land in milliseconds before precision
// conversion.
func legacyDurationTicks(dur string, precision types.Precision) (int64, byte, error) {
	if len(dur) < 2 {
		return 0, 0, fmt.Errorf("duration %q needs digits and a unit letter", dur)
	}
	unit := dur[len(dur)-1]
	n, err := strconv.ParseInt(dur[:len(dur)-1], 10, 64)
	if err != nil || n < 0 {
		return 0, 0, fmt.Errorf("bad duration %q", dur)
	}
	switch unit {
	case 'n', 'y':
		return n, unit, nil
	case 'a':
		ticks, err := legacyDurationConvertTicks(n, types.Milli, precision)
		return ticks, unit, err
	case 'u':
		ticks, err := legacyDurationConvertTicks(n, types.Micro, precision)
		return ticks, unit, err
	case 'b':
		ticks, err := legacyDurationConvertTicks(n, types.Nano, precision)
		return ticks, unit, err
	case 's':
		return legacyDurationFromUnit(n, 1000, unit, precision)
	case 'm':
		return legacyDurationFromUnit(n, 60000, unit, precision)
	case 'h':
		return legacyDurationFromUnit(n, 3600000, unit, precision)
	case 'd':
		return legacyDurationFromUnit(n, 86400000, unit, precision)
	case 'w':
		return legacyDurationFromUnit(n, 604800000, unit, precision)
	default:
		return 0, 0, fmt.Errorf("invalid duration unit %q", string(unit))
	}
}

// legacyDurationFromUnit converts a fixed-duration SQL unit through the 2.6
// millisecond intermediate, checking both the unit multiplication and the
// subsequent precision expansion.
func legacyDurationFromUnit(n, millisPerUnit int64, unit byte, precision types.Precision) (int64, byte, error) {
	if n > math.MaxInt64/millisPerUnit {
		return 0, unit, fmt.Errorf("duration %q overflows milliseconds: %w", strconv.FormatInt(n, 10)+string(unit), Err2xOutsideSubset)
	}
	ticks, err := legacyDurationConvertTicks(n*millisPerUnit, types.Milli, precision)
	return ticks, unit, err
}

// legacyDurationConvertTicks preserves integer truncation while rejecting
// precision expansions that would wrap the timestamp/duration domain.
func legacyDurationConvertTicks(v int64, from, to types.Precision) (int64, error) {
	factor := int64(1)
	switch {
	case from == types.Milli && to == types.Micro:
		factor = 1000
	case from == types.Milli && to == types.Nano:
		factor = 1000000
	case from == types.Micro && to == types.Nano:
		factor = 1000
	}
	if factor > 1 && v > math.MaxInt64/factor {
		return 0, fmt.Errorf("duration overflows %v precision: %w", to, Err2xOutsideSubset)
	}
	return legacyConvertTicks(v, from, to), nil
}

// legacyConvertTicks is the C convertTimePrecision: integer division (C
// truncation) between milli/micro/nano.
func legacyConvertTicks(v int64, from, to types.Precision) int64 {
	if from == to {
		return v
	}
	switch to {
	case types.Milli:
		if from == types.Micro {
			return v / 1000
		}
		return v / 1000000
	case types.Micro:
		if from == types.Milli {
			return v * 1000
		}
		return v / 1000
	default: // Nano
		if from == types.Milli {
			return v * 1000000
		}
		return v * 1000
	}
}

// resolveStmtTsBounds turns the parser's quoted-datetime ts bounds into
// precision ticks, mirroring the 2.6 client: strToTime parses the literal in
// the client's local timezone at millisecond resolution, convertTimePrecision
// rescales to the table unit, and strict >/< move the bound one table tick.
func resolveStmtTsBounds(stmt *par.SelectStatement, precision types.Precision) error {
	if stmt.StartTextSet {
		t, err := legacyTsLiteralTicks(stmt.StartText, precision)
		if err != nil {
			return err
		}
		if stmt.StartStrict {
			if t == math.MaxInt64 {
				return fmt.Errorf("td: strict quoted timestamp lower bound overflows int64: %w", Err2xOutsideSubset)
			}
			t++
		}
		stmt.StartKey = &t
	}
	if stmt.EndTextSet {
		t, err := legacyTsLiteralTicks(stmt.EndText, precision)
		if err != nil {
			return err
		}
		if stmt.EndStrict {
			if t == math.MinInt64 {
				return fmt.Errorf("td: strict quoted timestamp upper bound overflows int64: %w", Err2xOutsideSubset)
			}
			t--
		}
		stmt.EndKey = &t
	}
	return nil
}

func legacyTsLiteralTicks(text string, precision types.Precision) (int64, error) {
	t, err := time.ParseInLocation("2006-01-02 15:04:05.000", text, time.Local)
	if err != nil {
		if t, err = time.ParseInLocation("2006-01-02 15:04:05", text, time.Local); err != nil {
			return 0, fmt.Errorf("td: bad quoted ts bound %q: %w", text, Err2xOutsideSubset)
		}
	}
	millis := t.UnixMilli()
	var factor int64
	switch precision {
	case types.Micro:
		factor = 1000
	case types.Nano:
		factor = 1000000
	}
	if factor != 0 && (millis > math.MaxInt64/factor || millis < math.MinInt64/factor) {
		return 0, fmt.Errorf("td: quoted timestamp %q overflows %v precision: %w", text, precision, Err2xOutsideSubset)
	}
	return legacyConvertTicks(millis, types.Milli, precision), nil
}

// legacyFillSlot converts one FILL entry to the int64 slot the 2.6 client
// keeps in pQueryInfo->fillVal. NULL stores the setNullN width sentinel as
// a little-endian write into the calloc'd slot (upper bytes stay zero);
// VALUE reproduces tVariantDump: convertToInteger accepts only
// (typeMin, typeMax] — the minimum collides with the null sentinel — and
// truncates into the target width, while the float targets store IEEE bits.
func legacyFillSlot(fillType int16, resultType int16, v int64) (int64, error) {
	if fillType == 1 {
		switch resultType {
		case int16(proto.LegacyTypeTinyInt):
			return 0x80, nil
		case int16(proto.LegacyTypeSmallInt):
			return 0x8000, nil
		case int16(proto.LegacyTypeInt):
			return 0x80000000, nil
		case int16(proto.LegacyTypeBigInt), int16(proto.LegacyTypeTime):
			return -1 << 63, nil
		case int16(proto.LegacyTypeFloat):
			return 0x7FF00000, nil
		case int16(proto.LegacyTypeDouble):
			return 0x7FFFFF0000000000, nil
		}
		return 0, fmt.Errorf("td: FILL over a %d-typed result column needs the vardata null form outside the native subset: %w", resultType, Err2xOutsideSubset)
	}
	switch resultType {
	case int16(proto.LegacyTypeTinyInt):
		if v <= math.MinInt8 || v > math.MaxInt8 {
			return 0, fmt.Errorf("td: fill value overflows tinyint (illegal value or data overflow)")
		}
		return int64(uint8(int8(v))), nil
	case int16(proto.LegacyTypeSmallInt):
		if v <= math.MinInt16 || v > math.MaxInt16 {
			return 0, fmt.Errorf("td: fill value overflows smallint (illegal value or data overflow)")
		}
		return int64(uint16(int16(v))), nil
	case int16(proto.LegacyTypeInt):
		if v <= math.MinInt32 || v > math.MaxInt32 {
			return 0, fmt.Errorf("td: fill value overflows int (illegal value or data overflow)")
		}
		return int64(uint32(int32(v))), nil
	case int16(proto.LegacyTypeBigInt), int16(proto.LegacyTypeTime):
		if v == math.MinInt64 {
			return 0, fmt.Errorf("td: fill value overflows bigint (illegal value or data overflow)")
		}
		return v, nil
	case int16(proto.LegacyTypeFloat):
		return int64(math.Float32bits(float32(v))), nil
	case int16(proto.LegacyTypeDouble):
		return int64(math.Float64bits(float64(v))), nil
	}
	return 0, fmt.Errorf("td: FILL over a %d-typed result column needs the vardata null form outside the native subset: %w", resultType, Err2xOutsideSubset)
}

func legacyFillPlan(stmt *par.SelectStatement, win *proto.LegacyQueryWindow, fields []Field) (int16, []int64, error) {
	if win == nil || !stmt.FillSet || stmt.FillMode == "none" {
		return 0, nil, nil
	}
	var fillType int16
	switch stmt.FillMode {
	case "null":
		fillType = 1
	case "value":
		fillType = 2
	case "prev":
		fillType = 4
	case "next":
		fillType = 5
	default:
		return 0, nil, fmt.Errorf("td: fill mode %q: %w", stmt.FillMode, Err2xOutsideSubset)
	}
	fillVals := make([]int64, len(fields))
	var value int64
	if fillType == 2 {
		parsed, err := strconv.ParseInt(stmt.FillValue, 10, 64)
		if err != nil {
			return 0, nil, fmt.Errorf("td: illegal value or data overflow")
		}
		value = parsed
	}
	if fillType == 1 || fillType == 2 {
		for i := 1; i < len(fields); i++ {
			slot, err := legacyFillSlot(fillType, int16(fields[i].Type), value)
			if err != nil {
				return 0, nil, err
			}
			fillVals[i] = slot
		}
	}
	return fillType, fillVals, nil
}

// CreateTable issues CM_CREATE_TABLE for a normal table. 2.x CREATE TABLE SQL
// has no parser in this driver yet, so schema-based creation is structured.
func (c *Client2x) CreateTable(ctx context.Context, table string, cols []proto.LegacyField) error {
	if err := c.Err(); err != nil {
		return err
	}
	full, err := c.qualifyTable("", table)
	if err != nil {
		return err
	}
	return c.conn.CreateTable(ctx, full, cols, nil, false, "")
}

// Query streams rows from the 2.x native SELECT and SHOW subsets. Read to
// the end or call Close. A normal or child table SELECT uses one vnode query.
// Stable queries fan out to the table's vgroups. Ordered scans use a global
// timestamp merge, and grouped aggregates merge per-vgroup partial rows before
// exposing their results. Query start and pre-first-row topology errors may
// refresh metadata and retry within a bounded budget.
func (c *Client2x) Query(ctx context.Context, sql string) (*Rows2x, error) {
	if err := c.Err(); err != nil {
		return nil, err
	}
	if par.IsShowStatement(sql) {
		return c.queryShow(ctx, sql)
	}
	stmt, err := par.ParseSimpleSelect(sql)
	if err != nil {
		if errors.Is(err, par.ErrOutsideNativeSubset) {
			return nil, fmt.Errorf("td: 2.x SELECT parse: %w (%v)", Err2xOutsideSubset, err)
		}
		return nil, fmt.Errorf("td: 2.x SELECT parse: %w", err)
	}
	full, err := c.qualifyTable(stmt.Database, stmt.Table)
	if err != nil {
		return nil, err
	}
	return c.querySelectRetry(ctx, sql, stmt, full, 0)
}

func (c *Client2x) querySelectRetry(ctx context.Context, sql string, stmt *par.SelectStatement, full string, startAttempt int) (*Rows2x, error) {
	for attempt := startAttempt; ; attempt++ {
		meta, err := c.conn.TableMeta(ctx, full, false, nil)
		if err == nil {
			var rows *Rows2x
			rows, err = c.querySelect(ctx, sql, stmt, full, meta, nil, false)
			if err == nil {
				rows.retryAttempt = attempt
				rows.retry = func(ctx context.Context, nextAttempt int) (*Rows2x, error) {
					return c.querySelectRetry(ctx, sql, stmt, full, nextAttempt)
				}
				return rows, nil
			}
		}
		if attempt >= legacy2xQueryRetryLimit || !legacy2xQueryRetryable(err) {
			return nil, err
		}
		if err := legacy2xQueryRetryWait(ctx, attempt); err != nil {
			return nil, errors.Join(err, ctx.Err())
		}
	}
}

const legacy2xQueryRetryLimit = 2

func legacy2xQueryRetryable(err error) bool {
	var rpcErr *proto.LegacyRPCError
	if !errors.As(err, &rpcErr) {
		return false
	}
	switch rpcErr.Code {
	case int32(errs.VndInvalidVgroupId), int32(errs.TdbInvalidTableId), int32(errs.TdbTableReconfigure):
		return true
	default:
		return false
	}
}

func legacy2xQueryRetryWait(ctx context.Context, attempt int) error {
	delay := time.Duration(attempt+1) * 25 * time.Millisecond
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// legacyStateWindowTypeSupported mirrors validateStateWindowNode in the 2.6
// client: state values may be bool/integer, but not timestamp, float, or varlen.
func legacyStateWindowTypeSupported(t uint8) bool {
	switch t {
	case proto.LegacyTypeBool, proto.LegacyTypeTinyInt, proto.LegacyTypeSmallInt,
		proto.LegacyTypeInt, proto.LegacyTypeBigInt, proto.LegacyTypeUTinyInt,
		proto.LegacyTypeUSmallInt, proto.LegacyTypeUInt, proto.LegacyTypeUBigInt:
		return true
	default:
		return false
	}
}

// legacyStateWindowFunctionSupported is the mapped subset of functions the
// 2.6 client permits with STATE_WINDOW. C separately rejects CSUM/MAVG and
// STATE_COUNT/STATE_DURATION; other functions remain gated until their plan
// and result shapes are covered.
func legacyStateWindowFunctionSupported(name string) bool {
	switch name {
	case "count", "sum", "avg", "stddev", "min", "max", "first", "last", "spread", "twa", "diff", "derivative", "elapsed", "rate", "irate", "percentile", "apercentile", "mode", "hyperloglog", "leastsquares", "top", "bottom":
		return true
	default:
		return false
	}
}

// legacyStateWindowAggregateSupported is kept as the narrow aggregate-name
// predicate used by the legacy planner tests and callers. Row/selectivity
// functions have their own planner checks; this helper intentionally exposes
// only the aggregate subset accepted directly by STATE_WINDOW.
func legacyStateWindowAggregateSupported(name string) bool {
	switch name {
	case "count", "sum", "avg", "min", "max", "first", "last", "spread":
		return true
	default:
		return false
	}
}

func (c *Client2x) legacySelectVgroups(ctx context.Context, full string) ([]proto.LegacyVgroup, error) {
	_, tables, err := c.conn.TablesMeta(ctx, []string{full})
	if err != nil {
		return nil, err
	}
	for _, table := range tables {
		if strings.EqualFold(table.Name, full) {
			return table.VGroups, nil
		}
	}
	return nil, nil
}

// stddevMean marks the internal AVG round, which uses the caller's vgroups
// and preserves an empty result.
func (c *Client2x) querySelect(ctx context.Context, sql string, stmt *par.SelectStatement, full string, meta proto.LegacyTableMeta, vgroups []proto.LegacyVgroup, stddevMean bool) (result *Rows2x, retErr error) {
	stable := meta.TableType == proto.LegacyTableSuper
	if stmt.Scalar != nil && (stable || len(stmt.Aggs) > 0 || len(stmt.GroupBy) > 0 || stmt.AllColumns ||
		stmt.IntervalSet || stmt.SessionGap != "" || stmt.StateWindowColumn != "" || stmt.FillSet) {
		return nil, fmt.Errorf("td: scalar arithmetic projections require a single normal-table projection without windows: %w", Err2xOutsideSubset)
	}
	if stmt.Scalar != nil && stmt.OrderBy && !strings.EqualFold(stmt.OrderColumn, "ts") {
		return nil, fmt.Errorf("td: scalar arithmetic ORDER BY must use ts: %w", Err2xOutsideSubset)
	}
	var stateGroup []proto.LegacyGroupCol
	var groupCols []proto.LegacyGroupCol
	var groupOrder int16
	var stateReadCol proto.LegacyQueryCol
	var stateGroupOrder int16
	var scalarReadCols []proto.LegacyQueryCol
	if len(stmt.GroupBy) > 0 {
		if len(stmt.Aggs) == 0 || stmt.IntervalSet || stmt.SessionGap != "" || stmt.StateWindowColumn != "" {
			return nil, fmt.Errorf("td: GROUP BY is supported only for aggregate queries without windows: %w", Err2xOutsideSubset)
		}
		if stmt.OrderBy {
			found := false
			for _, key := range stmt.GroupBy {
				if strings.EqualFold(stmt.OrderColumn, key) {
					found = true
					break
				}
			}
			if !found {
				return nil, fmt.Errorf("td: GROUP BY ORDER BY must name a group key: %w", Err2xOutsideSubset)
			}
		}
		groupHidden := len(stmt.Columns) == 0 && !stmt.AllColumns
		// The 2.6 server adds an invisible group projection when the SQL omits
		// the key. Keep it in the fetch/merge rows and strip it after global
		// ordering and pagination; stable TAG groups also retain the protocol's
		// duplicate tag-results tail.
		if len(stmt.Columns) != len(stmt.GroupBy) && !groupHidden {
			return nil, fmt.Errorf("td: GROUP BY requires explicit key projection in the native 2.x subset: %w", Err2xOutsideSubset)
		}
		if !groupHidden {
			for i := range stmt.GroupBy {
				if !strings.EqualFold(stmt.Columns[i], stmt.GroupBy[i]) {
					return nil, fmt.Errorf("td: GROUP BY projection must match group key %q: %w", stmt.GroupBy[i], Err2xOutsideSubset)
				}
			}
		}
		for _, name := range stmt.GroupBy {
			field, index, isTag, found := legacyGroupField(meta, name)
			if !found {
				return nil, fmt.Errorf("td: GROUP BY column %q does not exist: %w", name, Err2xOutsideSubset)
			}
			if index > int(^uint16(0)>>1) || field.ColId < 0 {
				return nil, fmt.Errorf("td: GROUP BY column %q has invalid legacy index: %w", name, Err2xOutsideSubset)
			}
			flag := int16(0)
			if isTag {
				flag = 1 // TSDB_COL_TAG in SColIndex
			}
			groupCols = append(groupCols, proto.LegacyGroupCol{ColID: field.ColId, ColIdx: int16(index), Flag: flag, Name: field.Name})
		}
		groupOrder = 1 // GROUP BY defaults to TSDB_ORDER_ASC for normal and tag keys.
		if stmt.OrderBy && stmt.OrderDesc {
			groupOrder = 2 // TSDB_ORDER_DESC
		}
	}
	if stmt.StateWindowColumn != "" {
		if stable {
			return nil, fmt.Errorf("td: STATE_WINDOW is not supported on super tables: %w", Err2xOutsideSubset)
		}
		if len(stmt.Aggs) == 0 {
			return nil, fmt.Errorf("td: STATE_WINDOW projection queries are rejected by the 2.6 client: %w", Err2xOutsideSubset)
		}
		for i, col := range meta.Columns {
			if strings.EqualFold(col.Name, stmt.StateWindowColumn) {
				if !legacyStateWindowTypeSupported(col.Type) {
					return nil, fmt.Errorf("td: STATE_WINDOW column %q has unsupported type %d: %w", col.Name, col.Type, Err2xOutsideSubset)
				}
				stateGroup = []proto.LegacyGroupCol{{ColID: col.ColId, ColIdx: int16(i)}}
				stateReadCol = proto.LegacyQueryCol{ColID: col.ColId, Type: int16(col.Type), Bytes: int32(col.Bytes)}
				stateGroupOrder = 1 // validateStateWindowNode stores TSDB_ORDER_ASC.
				break
			}
		}
		if len(stateGroup) == 0 {
			return nil, fmt.Errorf("td: STATE_WINDOW column %q does not exist: %w", stmt.StateWindowColumn, Err2xOutsideSubset)
		}
		if stmt.OrderBy || stmt.FillSet {
			return nil, fmt.Errorf("td: STATE_WINDOW with ORDER BY or FILL is outside the captured 2.6 subset: %w", Err2xOutsideSubset)
		}
		for _, agg := range stmt.Aggs {
			if !legacyStateWindowFunctionSupported(agg.Func) {
				return nil, fmt.Errorf("td: STATE_WINDOW aggregate %s: %w", agg.Func, Err2xOutsideSubset)
			}
		}
	}
	if err := resolveStmtTsBounds(stmt, types.Precision(meta.Precision)); err != nil {
		return nil, err
	}
	windowed := stmt.IntervalSet || stmt.SessionGap != ""
	// The captured sw window goldens cover tbname only in the single
	// first/last fan-out form (the CLI prints the winner's child table).
	tbnameAgg := stable && windowed && len(stmt.Aggs) == 1 && len(stmt.Columns) == 1 &&
		strings.EqualFold(stmt.Columns[0], "tbname") &&
		(stmt.Aggs[0].Func == "first" || stmt.Aggs[0].Func == "last")
	stableGroupOrder := len(stmt.GroupBy) > 0 && stmt.OrderBy
	if stable && len(stmt.Aggs) > 0 && ((stmt.OrderBy && !stableGroupOrder) || (stmt.LimitSet && !windowed)) {
		return nil, fmt.Errorf("td: super table aggregate ORDER BY/LIMIT-without-INTERVAL has no captured 2.6 fan-out plan: %w", Err2xOutsideSubset)
	}
	if !stable && stmt.OffsetSet && !stmt.LimitSet {
		return nil, fmt.Errorf("td: 2.6 grammar requires OFFSET together with LIMIT: %w", Err2xOutsideSubset)
	}
	groupHidden := len(stmt.GroupBy) > 0 && len(stmt.Columns) == 0 && !stmt.AllColumns
	groupProjection := len(stmt.GroupBy) > 0 && !stmt.AllColumns &&
		(groupHidden || len(stmt.Columns) == len(stmt.GroupBy))
	if len(stmt.Aggs) > 0 && (len(stmt.Columns) > 0 || stmt.AllColumns) && !tbnameAgg && !groupProjection {
		return nil, fmt.Errorf("td: the 2.6 client rejects mixing selectivity functions with plain columns: %w", Err2xOutsideSubset)
	}
	// INTERVAL/SESSION windows: the captured 2.6 goldens cover the single
	// normal/child-table plan with selectivity functions only (count, sum,
	// avg, min, max, first, last, twa) and the super-table INTERVAL fan-out
	// legs (tdgo_sw sw). Every other windowed shape takes a different
	// operator/tsBuf plan with no wire golden to verify against.
	var win *proto.LegacyQueryWindow
	if windowed {
		if stable && stmt.SessionGap != "" {
			return nil, fmt.Errorf("td: a SESSION window on a super table is rejected by the 2.6 server and has no captured plan: %w", Err2xOutsideSubset)
		}
		if len(stmt.Aggs) == 0 {
			return nil, fmt.Errorf("td: a window over projected columns keeps the tsBuf scan plan outside the native subset: %w", Err2xOutsideSubset)
		}
		if !stable && (stmt.OrderBy || stmt.LimitSet || stmt.OffsetSet) {
			return nil, fmt.Errorf("td: a window query with ORDER BY/LIMIT has no captured 2.6 plan: %w", Err2xOutsideSubset)
		}
		if stable && (stmt.StartKey != nil || stmt.EndKey != nil) && !stmt.FillSet {
			// The ts bounds collapse into the window skey/ekey that every
			// fan-out leg also stamps as its STableIdInfo progress key; only
			// the single-table legs are golden-captured.
			return nil, fmt.Errorf("td: a super table window leg with a ts condition has no captured 2.6 fan-out plan: %w", Err2xOutsideSubset)
		}
		for _, a := range stmt.Aggs {
			switch a.Func {
			case "count", "sum", "avg", "min", "max", "first", "last", "twa":
			case "spread", "stddev":
				// The spread fan-out partial merge is captured on the stable
				// window plan; the single-table window form has no golden.
				if !stable {
					return nil, fmt.Errorf("td: window query with aggregate %q has no captured 2.6 plan: %w", a.Func, Err2xOutsideSubset)
				}
			default:
				return nil, fmt.Errorf("td: window query with aggregate %q has no captured 2.6 plan: %w", a.Func, Err2xOutsideSubset)
			}
		}
		win = &proto.LegacyQueryWindow{}
		if stmt.SessionGap != "" {
			gap, unit, derr := legacyDurationTicks(stmt.SessionGap, types.Precision(meta.Precision))
			if derr != nil {
				return nil, fmt.Errorf("td: %w in session gap: %w", derr, Err2xOutsideSubset)
			}
			if unit == 'n' || unit == 'y' {
				return nil, fmt.Errorf("td: a session gap needs a fixed time window: %w", Err2xOutsideSubset)
			}
			if gap == 0 {
				return nil, fmt.Errorf("td: the session gap converts to zero ticks: %w", Err2xOutsideSubset)
			}
			win.SessionGap = gap
		} else {
			iv, unit, derr := legacyDurationTicks(stmt.Interval, types.Precision(meta.Precision))
			if derr != nil {
				return nil, fmt.Errorf("td: %w in interval: %w", derr, Err2xOutsideSubset)
			}
			if unit == 'n' || unit == 'y' {
				return nil, fmt.Errorf("td: a natural month/year interval has no captured 2.6 plan: %w", Err2xOutsideSubset)
			}
			if iv <= 0 {
				return nil, fmt.Errorf("td: interval value is too small: %w", Err2xOutsideSubset)
			}
			microInterval, cerr := legacyDurationConvertTicks(iv, types.Precision(meta.Precision), types.Micro)
			if cerr != nil {
				return nil, fmt.Errorf("td: interval precision conversion: %w", cerr)
			}
			if microInterval < 1 {
				return nil, fmt.Errorf("td: interval cannot be less than 1 us: %w", Err2xOutsideSubset)
			}
			win.Interval, win.IntervalUnit = iv, unit
			if stmt.IntervalOffset != "" {
				of, ou, oerr := legacyDurationTicks(stmt.IntervalOffset, types.Precision(meta.Precision))
				if oerr != nil {
					return nil, fmt.Errorf("td: %w in interval offset: %w", oerr, Err2xOutsideSubset)
				}
				if ou == 'n' || ou == 'y' {
					return nil, fmt.Errorf("td: a natural month/year offset has no captured 2.6 plan: %w", Err2xOutsideSubset)
				}
				if of >= iv {
					return nil, fmt.Errorf("td: interval offset should be shorter than interval: %w", Err2xOutsideSubset)
				}
				win.Offset, win.OffsetUnit = of, ou
			} else {
				win.OffsetUnit = unit
			}
			if stmt.Sliding != "" {
				sl, su, serr := legacyDurationTicks(stmt.Sliding, types.Precision(meta.Precision))
				if serr != nil {
					return nil, fmt.Errorf("td: %w in sliding: %w", serr, Err2xOutsideSubset)
				}
				if su == 'n' || su == 'y' {
					return nil, fmt.Errorf("td: sliding is not supported with a natural month/year interval: %w", Err2xOutsideSubset)
				}
				if sl < legacyConvertTicks(10, types.Milli, types.Precision(meta.Precision)) {
					return nil, fmt.Errorf("td: sliding value is too small: %w", Err2xOutsideSubset)
				}
				if sl > iv {
					return nil, fmt.Errorf("td: sliding value no larger than the interval value: %w", Err2xOutsideSubset)
				}
				if iv/sl > 100 {
					return nil, fmt.Errorf("td: sliding value cannot be less than 1%% of the interval value: %w", Err2xOutsideSubset)
				}
				win.Sliding, win.SlidingUnit = sl, su
			} else {
				win.Sliding, win.SlidingUnit = iv, unit
			}
		}
		if stmt.FillSet {
			// validateFillNode + checkQueryRangeForFill: the captured wts
			// goldens pin the single-table INTERVAL branch (the SESSION and
			// fan-out plans never carry OP_Fill) and every FILL mode needs a
			// bounded window, else the range/interval test trips the CLI
			// "start(end) time of query range required or time range too
			// large" invalid-operation error before the message is built.
			if stmt.SessionGap != "" {
				return nil, fmt.Errorf("td: the 2.6 SESSION window never adds the fill operator: %w", Err2xOutsideSubset)
			}
			switch stmt.FillMode {
			case "none", "null", "value", "prev", "next":
			default:
				return nil, fmt.Errorf("td: fill mode %q has no captured 2.6 plan: %w", stmt.FillMode, Err2xOutsideSubset)
			}
			if stmt.StartKey == nil || stmt.EndKey == nil {
				return nil, fmt.Errorf("td: start(end) time of query range required or time range too large")
			}
			fillStep := win.Interval
			if win.Sliding > 0 {
				fillStep = win.Sliding
			}
			if legacyFillRangeTooLarge(*stmt.StartKey, *stmt.EndKey, fillStep) {
				return nil, fmt.Errorf("td: start(end) time of query range required or time range too large")
			}
		}
	}
	var withTbname bool
	var cols []proto.LegacyQueryCol
	var fields []Field
	var err error
	if len(stmt.Aggs) > 0 {
		withTbname = tbnameAgg
		cols, fields, err = select2xAggs(stmt, meta)
		if err != nil {
			return nil, err
		}
		if groupProjection {
			keys := make([]proto.LegacyQueryCol, 0, len(stmt.GroupBy))
			keyFields := make([]Field, 0, len(stmt.GroupBy))
			for _, name := range stmt.GroupBy {
				col, index, tag, found := legacyGroupField(meta, name)
				if found {
					fn := int16(0)
					if stable && tag {
						fn = proto.LegacyFuncTag
					}
					keys = append(keys, proto.LegacyQueryCol{ColID: col.ColId, Type: int16(col.Type), Bytes: int32(col.Bytes), Tag: tag, TagIndex: int16(index), GroupKey: true, Fn: fn})
					keyFields = append(keyFields, Field{Name: col.Name, Type: legacyTypeOf(col.Type), Bytes: int64(col.Bytes)})
				}
			}
			if len(keys) != len(stmt.GroupBy) {
				return nil, fmt.Errorf("td: GROUP BY projection metadata mismatch: %w", Err2xOutsideSubset)
			}
			cols = append(keys, cols...)
			if !groupHidden {
				fields = append(keyFields, fields...)
			}
			if stable {
				// 2.6 stable GROUP BY carries the grouped tag values once as
				// selected expressions and again in its tag-results tail.
				for i, key := range keys {
					if !key.Tag {
						continue
					}
					key.GroupKey = false
					key.Fn = proto.LegacyFuncTag
					cols = append(cols, key)
					fields = append(fields, keyFields[i])
				}
			}
		}
		if windowed {
			// addPrimaryTsColumnForTimeWindowQuery: every windowed plan gains
			// the TS func16 output expression (the window start ts) as its
			// first column.
			cols = append([]proto.LegacyQueryCol{{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8,
				Agg: true, Fn: proto.LegacyFuncTs, ColType: int16(proto.LegacyTypeTime), ColBytes: 8}}, cols...)
			fields = append([]Field{{Name: "ts", Type: legacyTypeOf(proto.LegacyTypeTime), Bytes: 8}}, fields...)
			if withTbname {
				// The encoder inserts the tbname expression right after the
				// window ts (captured sw/16).
				fields = append(fields[:1], append([]Field{{Name: "tbname", Type: types.Binary, Bytes: 195}}, fields[1:]...)...)
			}
		}
	} else if stmt.Scalar != nil {
		if stmt.Scalar.Expr != nil {
			tree, reads, err := buildLegacyScalarExpr(stmt.Scalar.Expr, meta)
			if err != nil {
				return nil, err
			}
			scalarReadCols = reads
			cols = []proto.LegacyQueryCol{{
				ColID: -5000, ColIndex: 0, ColIndexSet: true,
				Type: int16(proto.LegacyTypeDouble), Bytes: 8,
				ColType: int16(proto.LegacyTypeTime), ColBytes: 8,
				Fn: proto.LegacyFuncScalarExpr, ScalarExpr: tree,
			}}
			fields = []Field{{Name: stmt.Scalar.Alias, Type: types.Double, Bytes: 8}}
		} else {
			operand, err := aggOperand(stmt.Scalar.Column, meta)
			if err != nil {
				return nil, err
			}
			if !legacyNumericColType(operand.Type) {
				return nil, fmt.Errorf("td: scalar arithmetic over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			scalarReadCols = []proto.LegacyQueryCol{
				{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8},
				{ColID: operand.ColId, Type: int16(operand.Type), Bytes: int32(operand.Bytes)},
			}
			var rightOperand proto.LegacyField
			if stmt.Scalar.RightColumn != "" {
				rightOperand, err = aggOperand(stmt.Scalar.RightColumn, meta)
				if err != nil {
					return nil, err
				}
				if !legacyNumericColType(rightOperand.Type) {
					return nil, fmt.Errorf("td: scalar arithmetic over a %d right column: %w", rightOperand.Type, Err2xOutsideSubset)
				}
				scalarReadCols = append(scalarReadCols, proto.LegacyQueryCol{ColID: rightOperand.ColId, Type: int16(rightOperand.Type), Bytes: int32(rightOperand.Bytes)})
			}
			var op uint8
			switch stmt.Scalar.Operator {
			case "+":
				op = proto.LegacyArithmeticAdd
			case "-":
				op = proto.LegacyArithmeticSub
			case "*":
				op = proto.LegacyArithmeticMul
			case "/":
				op = proto.LegacyArithmeticDiv
			default:
				return nil, fmt.Errorf("td: scalar arithmetic operator %q: %w", stmt.Scalar.Operator, Err2xOutsideSubset)
			}
			var right *proto.LegacyExprNode
			if stmt.Scalar.RightColumn != "" {
				right = &proto.LegacyExprNode{Col: &proto.LegacyExprCol{
					ColID: rightOperand.ColId, Type: rightOperand.Type, Bytes: uint16(rightOperand.Bytes), Name: rightOperand.Name,
				}}
			} else {
				var value *proto.LegacyExprVal
				if integer, err := strconv.ParseInt(stmt.Scalar.Literal, 10, 64); err == nil {
					value = &proto.LegacyExprVal{NType: uint32(proto.LegacyTypeBigInt), I64: integer}
				} else if number, err := strconv.ParseFloat(stmt.Scalar.Literal, 64); err == nil {
					value = &proto.LegacyExprVal{NType: uint32(proto.LegacyTypeDouble), I64: int64(math.Float64bits(number))}
				} else {
					return nil, fmt.Errorf("td: scalar arithmetic literal %q: %w", stmt.Scalar.Literal, Err2xOutsideSubset)
				}
				right = &proto.LegacyExprNode{Val: value}
			}
			tree, err := proto.EncodeLegacyExprTree(&proto.LegacyExprNode{
				Op: op,
				Left: &proto.LegacyExprNode{Col: &proto.LegacyExprCol{
					ColID: operand.ColId, Type: operand.Type, Bytes: uint16(operand.Bytes), Name: operand.Name,
				}},
				Right: right, ResultType: uint16(proto.LegacyTypeDouble), ResultBytes: 8, HasResult: true,
			})
			if err != nil {
				return nil, err
			}
			name := stmt.Scalar.Column + stmt.Scalar.Operator + stmt.Scalar.Literal
			if stmt.Scalar.RightColumn != "" {
				name = stmt.Scalar.Column + stmt.Scalar.Operator + stmt.Scalar.RightColumn
			}
			if stmt.Scalar.Alias != "" {
				name = stmt.Scalar.Alias
			}
			cols = []proto.LegacyQueryCol{{
				ColID: -5000, ColIndex: 0, ColIndexSet: true,
				Type: int16(proto.LegacyTypeDouble), Bytes: 8,
				ColType: int16(proto.LegacyTypeTime), ColBytes: 8,
				Fn: proto.LegacyFuncScalarExpr, ScalarExpr: tree,
			}}
			fields = []Field{{Name: name, Type: types.Double, Bytes: 8}}
		}
	} else {
		var selected []proto.LegacyField
		selected, withTbname, err = select2xColumns(stmt, meta)
		if err != nil {
			return nil, err
		}
		cols = make([]proto.LegacyQueryCol, len(selected))
		fields = make([]Field, len(selected))
		for i, col := range selected {
			cols[i] = proto.LegacyQueryCol{ColID: col.ColId, Type: int16(col.Type), Bytes: int32(col.Bytes), Tag: isTagCol(meta, col.ColId)}
			fields[i] = Field{Name: col.Name, Type: legacyTypeOf(col.Type), Bytes: int64(col.Bytes)}
		}
		if withTbname {
			fields = append([]Field{{Name: "tbname", Type: types.Binary, Bytes: 195}}, fields...)
		}
	}
	colCond, tagCond, extraCols, condTags, err := queryCondOf(stmt, meta)
	if err != nil {
		return nil, err
	}
	var readCols []proto.LegacyQueryCol
	if stmt.Scalar != nil {
		readCols = append(readCols, scalarReadCols...)
		readCols = append(readCols, extraCols...)
		seen := make(map[int16]struct{}, len(readCols))
		unique := readCols[:0]
		for _, col := range readCols {
			if _, ok := seen[col.ColID]; ok {
				continue
			}
			seen[col.ColID] = struct{}{}
			unique = append(unique, col)
		}
		readCols = unique
		// Scalar expression evaluation addresses source columns by schema
		// order; keep its explicit vnode read set in that same order even when
		// the left operand follows the right operand in the table schema.
		sort.SliceStable(readCols, func(i, j int) bool { return readCols[i].ColID < readCols[j].ColID })
	}
	if stable && len(groupCols) > 0 {
		// The 2.6 C plan scans the first ordinary data column for stable
		// COUNT(*) GROUP BY, even though the count expression reads timestamps.
		for _, col := range meta.Columns {
			if col.ColId > 0 {
				extraCols = append(extraCols, proto.LegacyQueryCol{ColID: col.ColId, Type: int16(col.Type), Bytes: int32(col.Bytes)})
				break
			}
		}
	}
	if len(stateGroup) != 0 {
		extraCols = append(extraCols, stateReadCol)
	}
	var meanAggs []par.AggItem
	var meanColIDs []int16
	if stable {
		seen := make(map[int16]struct{})
		aggCols := cols
		if windowed && len(stmt.Aggs) > 0 {
			aggCols = cols[1:] // omit the window timestamp expression
		}
		for i, col := range aggCols {
			if col.Fn == proto.LegacyFuncStddevDst {
				if _, exists := seen[col.ColID]; exists {
					continue
				}
				seen[col.ColID] = struct{}{}
				meanAggs = append(meanAggs, par.AggItem{Func: "avg", Col: stmt.Aggs[i].Col})
				meanColIDs = append(meanColIDs, col.ColID)
			}
		}
	}
	stddevRound := len(meanAggs) != 0
	if stable && len(stmt.Aggs) > 0 && stmt.OffsetSet && !stddevRound && !(win != nil && stmt.FillSet) {
		return nil, fmt.Errorf("td: super table aggregate OFFSET has no captured 2.6 fan-out plan: %w", Err2xOutsideSubset)
	}
	if len(stmt.Aggs) > 0 && tagCond != nil && !stddevRound && !stddevMean {
		// The captured 2.6 plan sends top/bottom with a tagCond in one
		// fan-out stage (hasTagResults stays 0); the stable INTERVAL window
		// legs carry the tagCond the same single-stage way (captured sw/06).
		// The remaining selectivity functions take the two-stage form that is
		// outside this subset.
		tbOnly := true
		for _, a := range stmt.Aggs {
			if a.Func != "top" && a.Func != "bottom" {
				tbOnly = false
			}
		}
		if !tbOnly && !(stable && windowed) {
			return nil, fmt.Errorf("td: aggregate query with a tag condition needs the 2.x two-stage merge: %w", Err2xOutsideSubset)
		}
	}
	tagCols := tagColsOf(cols, condTags)
	if stmt.LimitSet && stmt.Limit == 0 {
		// LIMIT 0 is completed client-side by the 2.6 client for every query
		// shape; the wire header's zero limit means "unlimited" instead.
		return &Rows2x{fields: fields, precision: types.Precision(meta.Precision), row: -1, done: true}, nil
	}
	var prevResult []byte
	if stddevRound {
		vgroups, err = c.legacySelectVgroups(ctx, full)
		if err != nil {
			return nil, err
		}
		meanStmt := *stmt
		meanStmt.Aggs = meanAggs
		meanStmt.LimitSet = false // the second round applies the user-visible limit
		meanStmt.Limit = 0
		meanStmt.OffsetSet = false
		meanStmt.Offset = 0
		meanStmt.FillSet = false // tscHandleFirstRoundStableQuery disables fill for the internal means pass.
		// The vnode executes the serialized expressions and conditions.
		// Keep the original SQL text for query diagnostics in both rounds.
		first, err := c.querySelect(ctx, sql, &meanStmt, full, meta, vgroups, true)
		if err != nil {
			return nil, fmt.Errorf("td: stddev mean round: %w", err)
		}
		defer first.Close()
		var means []proto.LegacyStddevMean
		if !windowed {
			means = make([]proto.LegacyStddevMean, 0, len(meanColIDs))
		}
		meanBodyBytes := int64(10) // group count, tag length, and column count
		seenMeanCols := make(map[int16]struct{}, len(meanColIDs))
		for _, id := range meanColIDs {
			if _, exists := seenMeanCols[id]; exists {
				continue
			}
			seenMeanCols[id] = struct{}{}
			meanBodyBytes += 6 // column id and row count
		}
		for first.Next(ctx) {
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("td: stddev mean round: %w", err)
			}
			values := first.Values()
			var windowStart *int64
			if windowed {
				if len(values) != len(meanColIDs)+1 {
					return nil, fmt.Errorf("td: stddev window mean round returned %d columns: %w", len(values), Err2xWireFormat)
				}
				key, ok := values[0].(int64)
				if !ok {
					return nil, fmt.Errorf("td: stddev mean round returned window key %T", values[0])
				}
				windowStart = &key
				values = values[1:]
			}
			if len(values) != len(meanColIDs) {
				return nil, fmt.Errorf("td: stddev mean round returned %d columns: %w", len(values), Err2xWireFormat)
			}
			rowBytes := 16 * int64(len(meanColIDs)) // value + window key (or unwindowed key)
			if rowBytes > proto.LegacyQueryBodyLimit-meanBodyBytes {
				return nil, fmt.Errorf("td: stddev means exceed the 16 MiB legacy query body limit")
			}
			meanBodyBytes += rowBytes
			for i, value := range values {
				mean := proto.LegacyStddevMean{ColID: meanColIDs[i], Null: value == nil, WindowStart: windowStart}
				if value != nil {
					var ok bool
					mean.Value, ok = value.(float64)
					if !ok {
						return nil, fmt.Errorf("td: stddev mean round returned %T", value)
					}
				}
				means = append(means, mean)
			}
		}
		if err := first.Err(); err != nil {
			return nil, fmt.Errorf("td: stddev mean round: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("td: stddev mean round: %w", err)
		}
		if len(means) == 0 {
			return &Rows2x{fields: fields, precision: types.Precision(meta.Precision), row: -1, done: true}, nil
		}
		prevResult, err = proto.EncodeLegacyStddevMeansChecked(means)
		if err != nil {
			return nil, fmt.Errorf("td: stddev means: %w", err)
		}
	}
	order := int16(1)
	if stmt.OrderDesc {
		order = 2
	}
	var skey, ekey int64
	skeySet, ekeySet := stmt.StartKey != nil, stmt.EndKey != nil
	if stmt.StartKey != nil {
		skey = *stmt.StartKey
	}
	if stmt.EndKey != nil {
		ekey = *stmt.EndKey
	}
	fillType, fillVals, err := legacyFillPlan(stmt, win, fields)
	if err != nil {
		return nil, err
	}
	if stable && stmt.FillSet && withTbname {
		return nil, fmt.Errorf("td: stable window FILL with tbname projection is outside the native subset: %w", Err2xOutsideSubset)
	}
	var subs []legacy2xSub
	// Until a streaming Rows2x takes ownership, release live legs on early
	// planner or aggregate-fetch failure.
	defer func() {
		if retErr != nil && len(subs) != 0 {
			cleanupErr := (&Rows2x{conn: c.conn, subs: subs}).releaseActive()
			retErr = errors.Join(retErr, cleanupErr)
		}
	}()
	// tscCreateSTableSubquery rewrites the ordered fan-out window: every vnode
	// gets limit+offset rows and no offset; the client skips offset globally.
	var subLimit int64
	if stable && len(stmt.Aggs) == 0 && stmt.OrderBy {
		if stmt.LimitSet {
			// Each vnode must return enough rows to cover the global offset
			// and limit. Keep this addition in the signed wire domain: a
			// wrapped value would become a negative per-vnode LIMIT and could
			// silently truncate the globally merged result.
			var err error
			subLimit, err = legacy2xFanoutLimit(stmt.Limit, stmt.Offset)
			if err != nil {
				return nil, fmt.Errorf("td: super table LIMIT plus OFFSET exceeds the legacy wire range: %w", Err2xOutsideSubset)
			}
		}
	}
	if stable {
		if !stddevRound && !stddevMean {
			vgroups, err = c.legacySelectVgroups(ctx, full)
			if err != nil {
				return nil, err
			}
		}
		if len(vgroups) == 0 {
			if stddevMean {
				return &Rows2x{fields: fields, precision: types.Precision(meta.Precision), row: -1, done: true}, nil
			}
			return nil, fmt.Errorf("td: mnode returned no vgroup list for %q", full)
		}
		if len(stmt.Aggs) == 0 && !stmt.OrderBy && stmt.LimitSet {
			// tscBuildQueryMsg sequential form (captured: m6 limit 3/7 and
			// limit 4 offset 3, plus the same with a leading tbname): the
			// client queries the vgroups one by one. The first vnode
			// receives the SQL limit and offset verbatim; each later leg
			// gets only the rows still missing from the SQL limit with the
			// offset dropped (the vnode already applied it), and dispatch
			// stops as soon as the limit is satisfied. The tag sections are
			// not part of the captured form.
			if len(tagCols) > 0 || len(tagCond) > 0 {
				return nil, fmt.Errorf("td: super table LIMIT-only is captured without tag columns or conditions: %w", Err2xOutsideSubset)
			}
			vgs := make([]int32, 0, len(vgroups))
			for _, vg := range vgroups {
				vgs = append(vgs, vg.ID)
			}
			seqCols := cols
			if withTbname {
				seqCols = append([]proto.LegacyQueryCol{{ColID: -1, Type: int16(proto.LegacyTypeBinary), Bytes: 195}}, cols...)
			}
			return &Rows2x{
				conn: c.conn, cols: seqCols, fields: fields,
				precision: types.Precision(meta.Precision), row: -1,
				seq: &legacy2xSeq{
					in: proto.LegacyQueryInput{UID: meta.Uid, Cols: cols, FilterCols: extraCols,
						ColCond: colCond, SQL: sql, Skey: skey, Ekey: ekey, SkeySet: skeySet, EkeySet: ekeySet, Order: order,
						IncludeTbname: withTbname, StableScan: true},
					vgs: vgs, limit: stmt.Limit, firstOffset: stmt.Offset,
				},
			}, nil
		}
		// The captured stable INTERVAL legs carry the SQL LIMIT verbatim in
		// every leg (OP_Limit after OP_MultiTableTimeInterval); the ordered
		// projection rewrite is the subLimit = limit+offset form.
		fanLimit := subLimit
		if len(groupCols) > 0 {
			fanLimit = 0 // grouped stable legs must return all groups for local merge
		}
		if stable && win != nil && stmt.LimitSet && !stddevRound && !stmt.FillSet {
			fanLimit = stmt.Limit
		}
		if stable && win != nil && stmt.FillSet {
			// Fill is a global-merge operator. Every partial window must reach
			// the client before the global LIMIT/OFFSET is applied.
			fanLimit = 0
		}
		for _, vg := range vgroups {
			// tscBuildQueryMsg for a subgroup: the stable uid with tid 0, one
			// identical message per vgroup except the vgroup id.
			body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
				VGroupId: vg.ID, UID: meta.Uid, Cols: cols, FilterCols: extraCols, ColCond: colCond, SQL: sql,
				TagCols: tagCols, TagCond: tagCond, Aggregate: len(stmt.Aggs) > 0,
				GroupCols: groupCols, GroupByColumn: legacyGroupByColumn(groupCols), GroupOrderType: groupOrder,
				Skey: skey, Ekey: ekey, SkeySet: skeySet, EkeySet: ekeySet, Order: order, Window: win,
				OrderBy: len(stmt.Aggs) == 0 && stmt.OrderBy, Limit: fanLimit,
				IncludeTbname: withTbname, StableScan: true, FillType: fillType, FillVals: fillVals,
				PrevResult: prevResult,
			})
			if err != nil {
				return nil, err
			}
			rsp, err := c.conn.QueryLegacy(ctx, body)
			if err != nil {
				return nil, err
			}
			subs = append(subs, legacy2xSub{vgroup: vg.ID, qhandle: rsp.QHandle})
		}
	} else {
		rowScan := false
		twInterpo := false
		for _, c := range cols {
			if c.Agg && (c.Fn == proto.LegacyFuncTwa || c.Fn == proto.LegacyFuncElapsed) {
				twInterpo = true // timeWindowInterpoRequired
			}
			if !c.Agg && c.Fn != 0 && c.Fn != proto.LegacyFuncTsDummy && c.Fn != proto.LegacyFuncScalarExpr {
				rowScan = true
			}
		}
		body, err := proto.EncodeLegacyQuery(proto.LegacyQueryInput{
			VGroupId: meta.VGroupID, UID: meta.Uid, TID: meta.Tid, Cols: cols, ReadCols: readCols, FilterCols: extraCols, ColCond: colCond, SQL: sql,
			TagCols: tagCols, TagCond: tagCond, Aggregate: len(stmt.Aggs) > 0 && !rowScan, RowScan: rowScan,
			Skey: skey, Ekey: ekey, SkeySet: skeySet, EkeySet: ekeySet, Order: order,
			Limit: limitOf(stmt), Offset: stmt.Offset, TimeWindowInterpo: twInterpo, Window: win,
			FillType: fillType, FillVals: fillVals,
			StateWindow: len(stateGroup) != 0, GroupCols: append(groupCols, stateGroup...), GroupOrderType: func() int16 {
				if groupOrder != 0 {
					return groupOrder
				}
				return stateGroupOrder
			}(), GroupByColumn: len(groupCols) != 0,
		})
		if err != nil {
			return nil, err
		}
		rsp, err := c.conn.QueryLegacy(ctx, body)
		if err != nil {
			return nil, err
		}
		subs = []legacy2xSub{{vgroup: meta.VGroupID, qhandle: rsp.QHandle}}
	}
	decodeCols := cols
	if withTbname {
		tbCol := proto.LegacyQueryCol{ColID: -1, Type: int16(proto.LegacyTypeBinary), Bytes: 195}
		if win != nil && len(cols) > 0 {
			// The window plan orders the expressions [ts, tbname, ...].
			decodeCols = append([]proto.LegacyQueryCol{cols[0], tbCol}, cols[1:]...)
		} else {
			decodeCols = append([]proto.LegacyQueryCol{tbCol}, cols...)
		}
	}
	if stable && len(stmt.Aggs) > 0 {
		// tscMergeSubqueryRes for a selectivity fan-out: every vgroup returns
		// one partial row; count/sum add up, avg merges the SAvgInfo partials,
		// min/max pick off the value+flag partials, first/last keep the row at
		// the extreme timestamp of their SFirstLastInfo partials. Those partial
		// cells are raw struct bytes in the BINARY slot, not VARSTR strings.
		partCols := make([]proto.LegacyQueryCol, len(decodeCols))
		copy(partCols, decodeCols)
		for i := range partCols {
			c := &partCols[i]
			if c.Agg && (c.Type == int16(proto.LegacyTypeBinary) || // BINARY partials: avg/min/max/spread/first_dst/last_dst/top/bottom, windowed sum
				c.Fn == proto.LegacyFuncAvg || c.Fn == proto.LegacyFuncMin || c.Fn == proto.LegacyFuncMax ||
				c.Fn == proto.LegacyFuncStddevDst ||
				c.Fn == proto.LegacyFuncLastRow || c.Fn == proto.LegacyFuncFirstDst || c.Fn == proto.LegacyFuncLastDst ||
				c.Fn == proto.LegacyFuncTop || c.Fn == proto.LegacyFuncBottom || c.Fn == proto.LegacyFuncSpread ||
				c.Fn == proto.LegacyFuncRate) {
				c.Raw = true
			}
		}
		tbIdx := -1
		for i := range cols {
			if cols[i].Agg && (cols[i].Fn == proto.LegacyFuncTop || cols[i].Fn == proto.LegacyFuncBottom) {
				tbIdx = i
			}
		}
		if win != nil {
			// tscMergeSubqueryRes for a windowed fan-out: each vgroup returns
			// one partial row per window. The client groups the leg rows by
			// window start ts, merges each group through the same per-function
			// partial accumulators as the simpleAgg fan-out, and emits the
			// windows in ascending ts order (the LIMIT cut applies after the
			// merge, matching the CLI window sequence). The tbname form takes
			// the child table of the extreme first/last partial.
			var aggIdxs []int
			for i := range decodeCols {
				c := &decodeCols[i]
				if c.ColID >= 0 && c.Agg && c.Fn != proto.LegacyFuncTs {
					aggIdxs = append(aggIdxs, i)
				}
			}
			winTbIdx := -1
			for i := range decodeCols {
				if decodeCols[i].ColID < 0 {
					winTbIdx = i
					break
				}
			}
			winSrcIdx := -1
			for _, i := range aggIdxs {
				if decodeCols[i].Fn == proto.LegacyFuncFirstDst || decodeCols[i].Fn == proto.LegacyFuncLastDst {
					winSrcIdx = i
					break
				}
			}
			type swGroup struct {
				accs []legacy2xAggAcc
				tb   any
				bt   int64
				bset bool
			}
			groups := map[int64]*swGroup{}
			var tss []int64
			fetches := 0
			legRows := make([][]proto.LegacyTableRow, len(subs))
			for i := range subs {
				s := &subs[i]
				for {
					rsp, err := c.conn.FetchLegacy(ctx, s.vgroup, s.qhandle, false)
					if err != nil {
						return nil, err
					}
					fetches++
					s.done = rsp.Completed != 0
					rows, _, err := proto.DecodeLegacyProjectionRows(rsp, partCols)
					if err != nil {
						return nil, err
					}
					legRows[i] = append(legRows[i], rows...)
					if rsp.Completed != 0 {
						break
					}
				}
			}
			rowOrder, err := legacy2xWindowMergeOrder(legRows)
			if err != nil {
				return nil, err
			}
			for _, ref := range rowOrder {
				row := legRows[ref.leg][ref.row]
				ts := row[0].(int64) // validated by legacy2xWindowMergeOrder
				g := groups[ts]
				if g == nil {
					// Every mean window adds one 16-byte (mean, key)
					// pair per aggregate in the second-round query body.
					if stddevMean && (int64(len(groups))+1)*int64(len(aggIdxs))*16 > proto.LegacyQueryBodyLimit {
						return nil, fmt.Errorf("td: stddev window means exceed the 16 MiB legacy query body limit")
					}
					g = &swGroup{accs: make([]legacy2xAggAcc, len(decodeCols))}
					for _, i := range aggIdxs {
						g.accs[i].col = decodeCols[i]
					}
					groups[ts] = g
					tss = append(tss, ts)
				}
				for _, i := range aggIdxs {
					if err := g.accs[i].add(row[i]); err != nil {
						return nil, err
					}
				}
				if winTbIdx >= 0 && winSrcIdx >= 0 {
					b, err := partialBytes(row[winSrcIdx])
					if err != nil {
						return nil, err
					}
					n := int(decodeCols[winSrcIdx].ColBytes)
					if len(b) >= n+16 && b[n] == ',' {
						pt := int64(binary.LittleEndian.Uint64(b[n+8:]))
						better := !g.bset ||
							(decodeCols[winSrcIdx].Fn == proto.LegacyFuncFirstDst && pt < g.bt) ||
							(decodeCols[winSrcIdx].Fn == proto.LegacyFuncLastDst && pt > g.bt)
						if better {
							g.tb, g.bt, g.bset = row[winTbIdx], pt, true
						}
					}
				}
			}
			sort.Slice(tss, func(i, j int) bool { return tss[i] < tss[j] })
			if stddevRound && stmt.OffsetSet && !stmt.FillSet {
				tss = tss[min(stmt.Offset, int64(len(tss))):]
			}
			if stmt.LimitSet && int64(len(tss)) > stmt.Limit && !stmt.FillSet {
				tss = tss[:stmt.Limit]
			}
			wbuf := make([]proto.LegacyTableRow, 0, len(tss))
			for _, ts := range tss {
				g := groups[ts]
				r := make(proto.LegacyTableRow, len(decodeCols))
				r[0] = ts
				if winTbIdx >= 0 {
					r[winTbIdx] = g.tb
				}
				for _, i := range aggIdxs {
					r[i] = g.accs[i].finish()
				}
				wbuf = append(wbuf, r)
			}
			if stable && stmt.FillSet {
				wbuf, err = legacy2xFillWindows(wbuf, decodeCols, fields, stmt, win,
					*stmt.StartKey, *stmt.EndKey, types.Precision(meta.Precision))
				if err != nil {
					return nil, err
				}
			}
			return &Rows2x{
				conn: c.conn, cols: decodeCols, fields: fields,
				precision: types.Precision(meta.Precision),
				buf:       wbuf, row: -1, done: true, fetch: fetches,
			}, nil
		}
		if len(groupCols) > 0 {
			keyIndexes := make([]int, len(groupCols))
			for i := range keyIndexes {
				keyIndexes[i] = i
			}
			aggCols := cols[len(groupCols) : len(groupCols)+len(stmt.Aggs)]
			merger := newLegacyGroupedPartialMerger(keyIndexes, aggCols)
			fetches := 0
			for i := range subs {
				s := &subs[i]
				for {
					rsp, err := c.conn.FetchLegacy(ctx, s.vgroup, s.qhandle, false)
					if err != nil {
						return nil, err
					}
					fetches++
					s.done = rsp.Completed != 0
					rows, _, err := proto.DecodeLegacyProjectionRows(rsp, partCols)
					if err != nil {
						return nil, err
					}
					for _, row := range rows {
						if stable {
							need := len(groupCols) + len(stmt.Aggs)
							if len(row) < need {
								return nil, fmt.Errorf("td: stable grouped partial has %d columns, need %d: %w", len(row), need, Err2xWireFormat)
							}
							row = row[:need]
						}
						if err := merger.Add(row); err != nil {
							return nil, err
						}
					}
					if s.done {
						break
					}
				}
			}
			merged := merger.Rows()
			if stable {
				for rowIndex, row := range merged {
					for i := range groupCols {
						if groupCols[i].Flag == 1 {
							merged[rowIndex] = append(merged[rowIndex], row[i])
						}
					}
				}
			}
			if err := sortLegacyGroupedRows(merged, keyIndexes, stmt.OrderBy && stmt.OrderDesc); err != nil {
				return nil, err
			}
			if stmt.OffsetSet {
				off := min(stmt.Offset, int64(len(merged)))
				merged = merged[off:]
			}
			if stmt.LimitSet && int64(len(merged)) > stmt.Limit {
				merged = merged[:stmt.Limit]
			}
			if groupHidden {
				for i, row := range merged {
					merged[i] = row[len(groupCols):]
				}
			}
			return &Rows2x{conn: c.conn, cols: decodeCols, fields: fields,
				precision: types.Precision(meta.Precision), buf: merged, row: -1, done: true, fetch: fetches}, nil
		}
		var accs []legacy2xAggAcc
		var tbPairs []legacy2xTopPair
		hasPartialRows := false
		if tbIdx < 0 {
			accs = make([]legacy2xAggAcc, len(cols))
			for i := range accs {
				accs[i].col = cols[i]
			}
		}
		fetches := 0
		for i := range subs {
			s := &subs[i]
			for {
				rsp, err := c.conn.FetchLegacy(ctx, s.vgroup, s.qhandle, false)
				if err != nil {
					return nil, err
				}
				fetches++
				s.done = rsp.Completed != 0
				rows, _, err := proto.DecodeLegacyProjectionRows(rsp, partCols)
				if err != nil {
					return nil, err
				}
				hasPartialRows = hasPartialRows || len(rows) > 0
				for _, row := range rows {
					if tbIdx >= 0 {
						ps, perr := parseLegacyTopBotPartial(row[tbIdx], cols[tbIdx])
						if perr != nil {
							return nil, perr
						}
						tbPairs = append(tbPairs, ps...)
						continue
					}
					for i, v := range row {
						if err := accs[i].add(v); err != nil {
							return nil, err
						}
					}
				}
				if rsp.Completed != 0 {
					break
				}
			}
		}
		if tbIdx >= 0 {
			// tscTopBotFinalize equivalent: every vgroup contributed up to k
			// (timestamp, value) pairs; the global winner set is the extreme k
			// values, returned as one row per pair in ascending value order.
			final := legacy2xTopBotSelect(tbPairs, cols[tbIdx])
			buf := make([]proto.LegacyTableRow, 0, len(final))
			for _, p := range final {
				r := make(proto.LegacyTableRow, len(cols))
				r[0] = p.ts // the TS expression column
				r[tbIdx] = p.val
				buf = append(buf, r)
			}
			return &Rows2x{
				conn: c.conn, cols: decodeCols, fields: fields,
				precision: types.Precision(meta.Precision),
				buf:       buf, row: -1, done: true, fetch: fetches,
			}, nil
		}
		// tscMergeSubqueryRes returns no row when every vnode leg completed
		// without a partial result (for example COUNT(*) over an empty stable
		// filter). Do not synthesize a row of nil aggregate cells.
		if !hasPartialRows {
			return &Rows2x{fields: fields, precision: types.Precision(meta.Precision), row: -1, done: true, fetch: fetches}, nil
		}
		merged := make(proto.LegacyTableRow, len(cols))
		for i := range accs {
			merged[i] = accs[i].finish()
		}
		return &Rows2x{
			conn: c.conn, cols: decodeCols, fields: fields,
			precision: types.Precision(meta.Precision),
			buf:       []proto.LegacyTableRow{merged}, row: -1, done: true, fetch: fetches,
		}, nil
	}
	if stable && len(stmt.Aggs) == 0 && stmt.OrderBy {
		// The ordered fan-out legs are individually sorted by the vnode's
		// OP_Order; the client then consumes the vgroup streams with a
		// multi-way merge, applying the SQL offset and limit after the merge.
		tsIdx := -1
		for i, col := range decodeCols {
			if col.ColID == 0 && col.Type == int16(proto.LegacyTypeTime) {
				tsIdx = i
				break
			}
		}
		if tsIdx < 0 {
			return nil, fmt.Errorf("td: super table ORDER BY merge needs ts among the projected columns: %w", Err2xOutsideSubset)
		}
		legs := make([]legacy2xMergeLeg, len(subs))
		for i, s := range subs {
			legs[i] = legacy2xMergeLeg{vgroup: s.vgroup, qhandle: s.qhandle}
		}
		subs = nil
		limit := int64(-1)
		if stmt.LimitSet {
			limit = stmt.Limit
		}
		return &Rows2x{
			conn: c.conn, cols: decodeCols, fields: fields,
			precision: types.Precision(meta.Precision), row: -1,
			merge: &legacy2xMerge{
				legs: legs, cols: decodeCols, tsIdx: tsIdx,
				desc: stmt.OrderDesc, skip: stmt.Offset, limit: limit,
			},
		}, nil
	}
	rows := &Rows2x{
		conn: c.conn, subs: subs, cols: decodeCols,
		fields: fields, precision: types.Precision(meta.Precision), row: -1,
		hiddenPrefix: func() int {
			if groupHidden {
				return len(groupCols)
			}
			return 0
		}(),
	}
	subs = nil
	return rows, nil
}

// legacyFillRangeTooLarge mirrors the 2.6 fill-window guard: ABS(skey-ekey)
// must be non-zero and cover fewer than 10,000,000 intervals. Unsigned math
// avoids overflow when bounds span most of the int64 timestamp domain.
func legacyFillRangeTooLarge(start, end, interval int64) bool {
	if interval <= 0 {
		return true
	}
	// Unsigned subtraction represents the exact absolute distance even when
	// the signed endpoints straddle zero or include MinInt64.
	var span uint64
	if end >= start {
		span = uint64(end) - uint64(start)
	} else {
		span = uint64(start) - uint64(end)
	}
	return span == 0 || span/uint64(interval) >= 10000000
}

// legacy2xFillWindows reproduces the 2.6 global-merge order for stable
// interval queries: merge partials by window start, synthesize missing
// windows, then apply the SQL offset and limit.
func legacy2xFillWindows(rows []proto.LegacyTableRow, cols []proto.LegacyQueryCol, fields []Field,
	stmt *par.SelectStatement, win *proto.LegacyQueryWindow, start, end int64, precision types.Precision,
) ([]proto.LegacyTableRow, error) {
	applyPage := func(in []proto.LegacyTableRow) []proto.LegacyTableRow {
		if stmt.Offset > 0 {
			if stmt.Offset >= int64(len(in)) {
				return nil
			}
			in = in[int(stmt.Offset):]
		}
		if stmt.LimitSet && stmt.Limit >= 0 && int64(len(in)) > stmt.Limit {
			in = in[:int(stmt.Limit)]
		}
		return in
	}
	if stmt.FillMode == "none" {
		return applyPage(rows), nil
	}
	if win == nil || win.SessionGap > 0 || win.Interval <= 0 || win.Sliding <= 0 {
		return nil, fmt.Errorf("td: stable FILL needs a fixed INTERVAL window: %w", Err2xOutsideSubset)
	}
	if len(cols) != len(fields) || len(cols) == 0 || cols[0].Type != int16(proto.LegacyTypeTime) {
		return nil, fmt.Errorf("td: stable FILL result shape is inconsistent: %w", Err2xWireFormat)
	}
	if start > end {
		return nil, nil
	}
	first, err := legacy2xWindowStart(start, win, precision)
	if err != nil {
		return nil, err
	}
	last, err := legacy2xWindowStart(end, win, precision)
	if err != nil {
		return nil, err
	}
	if last < first {
		return nil, nil
	}
	span := uint64(last) - uint64(first)
	count := span/uint64(win.Sliding) + 1
	if count >= 10000000 {
		return nil, fmt.Errorf("td: stable FILL range exceeds 10000000 windows")
	}
	actual := make(map[int64]proto.LegacyTableRow, len(rows))
	keys := make([]int64, 0, len(rows))
	for _, row := range rows {
		if len(row) != len(fields) {
			return nil, fmt.Errorf("td: stable FILL row has %d columns, want %d: %w", len(row), len(fields), Err2xWireFormat)
		}
		ts, ok := row[0].(int64)
		if !ok {
			return nil, fmt.Errorf("td: stable FILL window key is %T: %w", row[0], Err2xWireFormat)
		}
		if ts < first || ts > last {
			continue
		}
		if _, exists := actual[ts]; !exists {
			keys = append(keys, ts)
		}
		actual[ts] = row
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	fillValues := make([]any, len(fields))
	if stmt.FillMode == "value" {
		value, parseErr := strconv.ParseInt(stmt.FillValue, 10, 64)
		if parseErr != nil {
			return nil, fmt.Errorf("td: illegal value or data overflow")
		}
		for i := 1; i < len(fields); i++ {
			slot, slotErr := legacyFillSlot(2, int16(fields[i].Type), value)
			if slotErr != nil {
				return nil, slotErr
			}
			fillValues[i], err = legacy2xValueFromFillSlot(int16(fields[i].Type), slot)
			if err != nil {
				return nil, err
			}
		}
	}
	merged := make([]proto.LegacyTableRow, 0, int(count))
	prev := make([]any, len(fields))
	key := first
	for n := uint64(0); n < count; n++ {
		row, exists := actual[key]
		out := make(proto.LegacyTableRow, len(fields))
		out[0] = key
		if exists {
			copy(out[1:], row[1:])
			for i := 1; i < len(fields); i++ {
				isEmpty := out[i] == nil || (cols[i].Fn == 0 && legacy2xZero(out[i]))
				if isEmpty {
					switch stmt.FillMode {
					case "value":
						out[i] = fillValues[i]
					case "prev":
						out[i] = prev[i]
					case "next":
						out[i] = legacy2xNextValue(actual, keys, key, i)
					}
				} else {
					prev[i] = out[i]
				}
			}
		} else {
			for i := 1; i < len(fields); i++ {
				switch stmt.FillMode {
				case "value":
					out[i] = fillValues[i]
				case "prev":
					out[i] = prev[i]
				case "next":
					out[i] = legacy2xNextValue(actual, keys, key, i)
				}
			}
		}
		merged = append(merged, out)
		if n+1 < count {
			var ok bool
			key, ok = legacy2xAddTicks(key, win.Sliding)
			if !ok {
				return nil, fmt.Errorf("td: stable FILL window timestamp overflows int64: %w", Err2xOutsideSubset)
			}
		}
	}
	return applyPage(merged), nil
}

func legacy2xNextValue(rows map[int64]proto.LegacyTableRow, keys []int64, key int64, col int) any {
	idx := sort.Search(len(keys), func(i int) bool { return keys[i] > key })
	if idx >= len(keys) {
		return nil
	}
	return rows[keys[idx]][col]
}

func legacy2xZero(v any) bool {
	switch x := v.(type) {
	case int64:
		return x == 0
	case int32:
		return x == 0
	case int:
		return x == 0
	}
	return false
}

func legacy2xValueFromFillSlot(typ int16, slot int64) (any, error) {
	switch uint8(typ) {
	case proto.LegacyTypeTinyInt:
		return int8(uint8(slot)), nil
	case proto.LegacyTypeSmallInt:
		return int16(uint16(slot)), nil
	case proto.LegacyTypeInt:
		return int32(uint32(slot)), nil
	case proto.LegacyTypeBigInt, proto.LegacyTypeTime:
		return slot, nil
	case proto.LegacyTypeFloat:
		return math.Float32frombits(uint32(slot)), nil
	case proto.LegacyTypeDouble:
		return math.Float64frombits(uint64(slot)), nil
	default:
		return nil, fmt.Errorf("td: FILL value over a %d-typed result column: %w", typ, Err2xOutsideSubset)
	}
}

func legacy2xWindowStart(ts int64, win *proto.LegacyQueryWindow, precision types.Precision) (int64, error) {
	if win.IntervalUnit == 'n' || win.IntervalUnit == 'y' || win.SlidingUnit == 'n' || win.SlidingUnit == 'y' {
		return 0, fmt.Errorf("td: calendar INTERVAL FILL is outside the native subset: %w", Err2xOutsideSubset)
	}
	start, ok := legacy2xAddTicks(ts, -win.Interval)
	if !ok {
		return 0, fmt.Errorf("td: stable FILL window timestamp overflows int64: %w", Err2xOutsideSubset)
	}
	start, ok = legacy2xAddTicks(start, win.Sliding)
	if !ok {
		return 0, fmt.Errorf("td: stable FILL window timestamp overflows int64: %w", Err2xOutsideSubset)
	}
	shift := int64(0)
	if win.IntervalUnit == 'd' || win.IntervalUnit == 'w' {
		perSecond := int64(1000)
		switch precision {
		case types.Micro:
			perSecond = 1_000_000
		case types.Nano:
			perSecond = 1_000_000_000
		}
		seconds := start / perSecond
		remainder := start % perSecond
		nanos := remainder * (1_000_000_000 / perSecond)
		_, east := time.Unix(seconds, nanos).In(time.Local).Zone()
		shift = int64(east) * perSecond
	}
	shifted, ok := legacy2xAddTicks(start, shift)
	if !ok {
		return 0, fmt.Errorf("td: stable FILL timezone adjustment overflows int64: %w", Err2xOutsideSubset)
	}
	remainder := shifted % win.Sliding
	start, ok = legacy2xAddTicks(start, -remainder)
	if !ok {
		return 0, fmt.Errorf("td: stable FILL window timestamp overflows int64: %w", Err2xOutsideSubset)
	}
	if win.Offset > 0 {
		start, ok = legacy2xAddTicks(start, win.Offset)
		if !ok {
			return 0, fmt.Errorf("td: stable FILL offset overflows int64: %w", Err2xOutsideSubset)
		}
		if start > ts {
			start, ok = legacy2xAddTicks(start, -win.Interval)
			if !ok {
				return 0, fmt.Errorf("td: stable FILL offset overflows int64: %w", Err2xOutsideSubset)
			}
		}
	}
	return start, nil
}

func legacy2xAddTicks(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

// legacy2xAccum adds one partial aggregate cell (int64 or float64, nil for
// SQL NULL) into the merged result.
func legacy2xAccum(dst *any, v any) error {
	switch x := v.(type) {
	case nil:
		return nil
	case int64:
		switch cur := (*dst).(type) {
		case nil:
			*dst = x
		case int64:
			sum, ok := legacy2xAddTicks(cur, x)
			if !ok {
				return fmt.Errorf("td: integer aggregate partial overflow: %w", Err2xWireFormat)
			}
			*dst = sum
		case float64:
			*dst = cur + float64(x)
		default:
			return fmt.Errorf("td: aggregate partial accumulator has type %T: %w", cur, Err2xWireFormat)
		}
	case float64:
		switch cur := (*dst).(type) {
		case nil:
			*dst = x
		case int64:
			*dst = float64(cur) + x
		case float64:
			*dst = cur + x
		default:
			return fmt.Errorf("td: aggregate partial accumulator has type %T: %w", cur, Err2xWireFormat)
		}
	default:
		return fmt.Errorf("td: aggregate partial cell holds %T, expected int64, float64, or NULL: %w", v, Err2xWireFormat)
	}
	return nil
}

// legacy2xAggAcc merges the per-vgroup partial row of one selectivity
// function of a super-table fan-out. The partial wire cell is the raw BINARY
// payload written by the vnode: SAvgInfo (double sum + int64 count) for avg,
// value+DATA_SET_FLAG for min/max, and value+SFirstLastInfo (hasResult byte,
// timestamp) for the FIRST_DST/LAST_DST forms. count and sum stay additive.
type legacy2xAggAcc struct {
	col       proto.LegacyQueryCol
	num       any              // count/sum running total
	sum       float64          // avg partial sums
	cnt       int64            // avg partial counts
	best      any              // min/max running winner
	hll       []byte           // HYPERLOGLOG register-wise maximum
	mode      map[string]int64 // MODE counts merged from variable-length BINARY partials
	modeOrder []string         // preserves partial insertion order for 2.6 tie breaking
	rateInfo  []byte           // SRateInfo copied by the 2.6 stable RATE merge function
	smin      float64          // spread running minimum
	smax      float64          // spread running maximum
	raw       []byte           // first/last winning value bytes
	ts        int64            // first/last winning timestamp
	set       bool             // first/last has a winner
}

func (ac *legacy2xAggAcc) add(v any) error {
	lo := binary.LittleEndian
	switch ac.col.Fn {
	case 0: // COUNT: additive numeric partial
		if v != nil {
			n, ok := v.(int64)
			if !ok || n < 0 {
				return fmt.Errorf("td: count partial has invalid value %T(%v): %w", v, v, Err2xWireFormat)
			}
		}
		if err := legacy2xAccum(&ac.num, v); err != nil {
			return err
		}
	case 1: // SUM: numeric in the simpleAgg fan-out, an SSumInfo partial on a window plan
		if ac.col.Type != int16(proto.LegacyTypeBinary) {
			if err := legacy2xAccum(&ac.num, v); err != nil {
				return err
			}
			break
		}
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		if err != nil || len(b) < 9 {
			return fmt.Errorf("td: sum partial is %d bytes: %w", len(b), Err2xWireFormat)
		}
		if b[8] != 0 && b[8] != ',' {
			return fmt.Errorf("td: sum partial has invalid result flag %d: %w", b[8], Err2xWireFormat)
		}
		if b[8] == 0 {
			return nil
		}
		if ac.col.ColType == int16(proto.LegacyTypeFloat) || ac.col.ColType == int16(proto.LegacyTypeDouble) {
			legacy2xAccum(&ac.num, math.Float64frombits(binary.LittleEndian.Uint64(b)))
		} else {
			legacy2xAccum(&ac.num, int64(binary.LittleEndian.Uint64(b)))
		}
	case 2: // AVG: SAvgInfo partial
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		if err != nil || len(b) < 16 {
			return fmt.Errorf("td: avg partial is %d bytes: %w", len(b), Err2xWireFormat)
		}
		n := int64(lo.Uint64(b[8:]))
		if n < 0 || n > math.MaxInt64-ac.cnt {
			return fmt.Errorf("td: avg partial has invalid count %d: %w", n, Err2xWireFormat)
		}
		ac.sum += math.Float64frombits(lo.Uint64(b))
		ac.cnt += n
	case proto.LegacyFuncStddevDst: // SStddevdstInfo {num, sum of squared deviations}
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		if err != nil {
			return err
		}
		p, err := proto.DecodeLegacyStddevDstPartial(b)
		if err != nil {
			return fmt.Errorf("td: stddev partial: %w", err)
		}
		if p.Num < 0 || math.IsNaN(p.Res) || p.Res < 0 || p.Num > math.MaxInt64-ac.cnt {
			return fmt.Errorf("td: invalid stddev partial values: %w", proto.ErrBadLegacyStddevPartial)
		}
		ac.cnt += p.Num
		ac.sum += p.Res
	case proto.LegacyFuncHyperLogLog:
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		if err != nil {
			return err
		}
		if len(b) != legacy2xHLLBuckets {
			return fmt.Errorf("td: HYPERLOGLOG partial is %d bytes, want %d: %w", len(b), legacy2xHLLBuckets, Err2xWireFormat)
		}
		if ac.hll == nil {
			ac.hll = make([]byte, len(b))
		}
		for i, rank := range b {
			if rank > 51 {
				return fmt.Errorf("td: HYPERLOGLOG register %d has invalid rank %d: %w", i, rank, Err2xWireFormat)
			}
			if rank > ac.hll[i] {
				ac.hll[i] = rank
			}
		}
	case proto.LegacyFuncMode:
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		if err != nil || len(b) < 4 {
			return fmt.Errorf("td: mode partial header is %d bytes: %w", len(b), Err2xWireFormat)
		}
		n := int(int32(lo.Uint32(b)))
		valueBytes := int(ac.col.ColBytes)
		stride := 8 + valueBytes // ModeUnit {int64 count; fixed-width value}
		if n < 0 || valueBytes < 1 || n > (len(b)-4)/stride {
			return fmt.Errorf("td: invalid mode partial: entries=%d valueBytes=%d payload=%d: %w", n, valueBytes, len(b), Err2xWireFormat)
		}
		if ac.mode == nil {
			ac.mode = make(map[string]int64)
		}
		for i := 0; i < n; i++ {
			o := 4 + i*stride
			count := int64(lo.Uint64(b[o:]))
			key := string(b[o+8 : o+stride])
			if count < 0 || ac.mode[key] > math.MaxInt64-count {
				return fmt.Errorf("td: invalid mode partial count: %w", Err2xWireFormat)
			}
			if _, ok := ac.mode[key]; !ok {
				ac.modeOrder = append(ac.modeOrder, key)
			}
			ac.mode[key] += count
		}
	case proto.LegacyFuncRate:
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		if err != nil || len(b) != 48 {
			return fmt.Errorf("td: rate partial is %T with %d bytes, want raw 48-byte SRateInfo: %w", v, len(b), Err2xWireFormat)
		}
		if b[41] != 0 { // the 2.6 client rejects stable IRATE
			return fmt.Errorf("td: stable IRATE partial is outside the 2.6 client subset: %w", Err2xOutsideSubset)
		}
		// tscGlobalmerge's rate_func_copy overwrites the output with each
		// incoming SRateInfo; retain the latest partial in the same leg order.
		ac.rateInfo = append(ac.rateInfo[:0], b...)
	case 3, 4: // MIN, MAX: value + DATA_SET_FLAG partial
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		n := int(ac.col.ColBytes)
		if err != nil {
			return err
		}
		if n < 0 || len(b) < n+1 {
			return fmt.Errorf("td: min/max partial is %d bytes, want at least %d: %w", len(b), n+1, Err2xWireFormat)
		}
		if b[n] != ',' {
			return nil
		}
		x, err := partialScalar(b[:n], ac.col.ColType)
		if err != nil {
			return err
		}
		if !ac.set || (ac.col.Fn == 3 && legacy2xCompare(x, ac.best) < 0) || (ac.col.Fn == 4 && legacy2xCompare(x, ac.best) > 0) {
			ac.best, ac.set = x, true
		}
	case 13: // SPREAD: SSpreadInfo {min, max, hasResult} partial
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		if err != nil {
			return err
		}
		if len(b) < 17 {
			return fmt.Errorf("td: spread partial is %d bytes, want at least 17: %w", len(b), Err2xWireFormat)
		}
		if b[16] == 0 {
			return nil
		}
		lo0, hi0 := math.Float64frombits(lo.Uint64(b)), math.Float64frombits(lo.Uint64(b[8:]))
		if !ac.set {
			ac.smin, ac.smax, ac.set = lo0, hi0, true
		} else {
			ac.smin = math.Min(ac.smin, lo0)
			ac.smax = math.Max(ac.smax, hi0)
		}
	case 10, 25, 26: // LAST_ROW (stable partial), FIRST_DST, LAST_DST: value + SFirstLastInfo partial
		if v == nil {
			return nil
		}
		b, err := partialBytes(v)
		n := int(ac.col.ColBytes)
		if err != nil || len(b) < n+16 {
			return fmt.Errorf("td: first/last partial is %d bytes, want %d: %w", len(b), n+16, Err2xWireFormat)
		}
		if b[n] != ',' {
			return nil
		}
		ts := int64(lo.Uint64(b[n+8:]))
		if !ac.set || (ac.col.Fn == 25 && ts < ac.ts) || (ac.col.Fn == 26 && ts > ac.ts) || (ac.col.Fn == 10 && ts > ac.ts) {
			ac.raw, ac.ts, ac.set = append(ac.raw[:0], b[:n]...), ts, true
		}
	default:
		return fmt.Errorf("td: aggregate fn %d has no fan-out merge: %w", ac.col.Fn, Err2xOutsideSubset)
	}
	return nil
}

func (ac *legacy2xAggAcc) finish() any {
	switch ac.col.Fn {
	case 0, 1:
		return ac.num
	case 2:
		if ac.cnt == 0 {
			return nil
		}
		return ac.sum / float64(ac.cnt)
	case proto.LegacyFuncStddevDst:
		if ac.cnt == 0 {
			return nil
		}
		return math.Sqrt(ac.sum / float64(ac.cnt))
	case proto.LegacyFuncHyperLogLog:
		if ac.hll == nil {
			return uint64(0)
		}
		return legacy2xHLLCount(ac.hll)
	case proto.LegacyFuncMode:
		if ac.col.Type == int16(proto.LegacyTypeBinary) {
			// 2.6's generic stable merge leaves MODE's BINARY partial without
			// a typed final value; taos CLI returns NULL even when each vnode
			// partial has a mode candidate.
			return nil
		}
		if len(ac.modeOrder) == 0 {
			return nil
		}
		winner, maxCount := "", int64(-1)
		for _, key := range ac.modeOrder {
			if count := ac.mode[key]; count >= maxCount {
				winner, maxCount = key, count
			}
		}
		value, err := partialScalar([]byte(winner), ac.col.ColType)
		if err != nil {
			return nil
		}
		return value
	case proto.LegacyFuncRate:
		if len(ac.rateInfo) != 48 || ac.rateInfo[40] != ',' {
			return nil
		}
		firstKey := int64(binary.LittleEndian.Uint64(ac.rateInfo[16:]))
		lastKey := int64(binary.LittleEndian.Uint64(ac.rateInfo[32:]))
		if firstKey == math.MinInt64 || lastKey == math.MinInt64 || firstKey >= lastKey {
			return float64(0)
		}
		firstValue := math.Float64frombits(binary.LittleEndian.Uint64(ac.rateInfo[8:]))
		lastValue := math.Float64frombits(binary.LittleEndian.Uint64(ac.rateInfo[24:]))
		diff := math.Float64frombits(binary.LittleEndian.Uint64(ac.rateInfo)) + lastValue - firstValue
		if diff <= 0 {
			return float64(0)
		}
		tickPerSecond := float64(1000) // zero precision is milliseconds in 2.6
		switch ac.col.ParamK {
		case 1:
			tickPerSecond = 1e6
		case 2:
			tickPerSecond = 1e9
		}
		return diff / (float64(lastKey-firstKey) / tickPerSecond)
	case 3, 4:
		if !ac.set {
			return nil
		}
		return ac.best
	case 13:
		if !ac.set {
			return nil
		}
		return ac.smax - ac.smin
	case 10, 25, 26:
		if !ac.set {
			return nil
		}
		v, err := partialScalar(ac.raw, ac.col.ColType)
		if err != nil {
			return nil
		}
		return v
	}
	return nil
}

func partialBytes(v any) ([]byte, error) {
	switch x := v.(type) {
	case string:
		return []byte(x), nil
	case []byte:
		return x, nil
	}
	return nil, fmt.Errorf("td: aggregate partial cell holds %T, expected raw bytes: %w", v, Err2xWireFormat)
}

// partialScalar decodes a fixed-width operand value the way the result block
// decoder presents it (int8/int16/int32/int64/float32/float64, VARSTR for
// BINARY and UCS-4 VARSTR for NCHAR).
func partialScalar(b []byte, typ int16) (any, error) {
	lo := binary.LittleEndian
	switch uint8(typ) {
	case proto.LegacyTypeBool:
		return b[0] != 0, nil
	case proto.LegacyTypeTinyInt:
		return int8(b[0]), nil
	case proto.LegacyTypeSmallInt:
		return int16(lo.Uint16(b)), nil
	case proto.LegacyTypeInt:
		return int32(lo.Uint32(b)), nil
	case proto.LegacyTypeBigInt, proto.LegacyTypeTime:
		return int64(lo.Uint64(b)), nil
	case proto.LegacyTypeFloat:
		return math.Float32frombits(lo.Uint32(b)), nil
	case proto.LegacyTypeDouble:
		return math.Float64frombits(lo.Uint64(b)), nil
	case proto.LegacyTypeBinary, proto.LegacyTypeJSON:
		if len(b) < 2 {
			return nil, fmt.Errorf("td: varstr partial is %d bytes: %w", len(b), Err2xWireFormat)
		}
		ln := int(int16(lo.Uint16(b)))
		if ln < 0 || 2+ln > len(b) {
			return nil, fmt.Errorf("td: varstr partial length %d over %d bytes: %w", ln, len(b), Err2xWireFormat)
		}
		return string(b[2 : 2+ln]), nil
	case proto.LegacyTypeNChar:
		if len(b) < 2 {
			return nil, fmt.Errorf("td: nchar partial is %d bytes: %w", len(b), Err2xWireFormat)
		}
		ln := int(int16(lo.Uint16(b)))
		if ln < 0 || 2+ln > len(b) || ln%4 != 0 {
			return nil, fmt.Errorf("td: nchar partial length %d over %d bytes: %w", ln, len(b), Err2xWireFormat)
		}
		runes := make([]rune, 0, ln/4)
		for i := 0; i+4 <= ln; i += 4 {
			runes = append(runes, rune(lo.Uint32(b[2+i:])))
		}
		return string(runes), nil
	}
	return nil, fmt.Errorf("td: partial value of type %d: %w", typ, Err2xOutsideSubset)
}

// legacy2xCompare orders two partial scalars of the same operand type.
func legacy2xCompare(x, y any) int {
	switch xa := x.(type) {
	case int8:
		return cmpOrdered(xa, y.(int8))
	case int16:
		return cmpOrdered(xa, y.(int16))
	case int32:
		return cmpOrdered(xa, y.(int32))
	case int64:
		return cmpOrdered(xa, y.(int64))
	case float32:
		return cmpOrdered(xa, y.(float32))
	case float64:
		return cmpOrdered(xa, y.(float64))
	}
	return 0
}

func cmpOrdered[T int8 | int16 | int32 | int64 | float32 | float64](a, b T) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// legacy2xTopPair is one (timestamp, value) entry of a STopBotInfo partial.
type legacy2xTopPair struct {
	ts  int64
	val any
}

// parseLegacyTopBotPartial unpacks one vgroup's STopBotInfo BINARY cell:
// int32 num @0, the res pointer @8, the k-slot result-pointer array @16 (the
// C client rebuilds those pointers, so only the sizes matter here), then num
// 32-byte tValuePairs at 16+8k of {tVariant nType/nLen/union, timestamp,
// pTags}. The union widens FLOAT operands to a double (tVariant dKey) and
// sign-extends every integer into int64, mirroring tVariantCreateFromBinary.
func parseLegacyTopBotPartial(v any, col proto.LegacyQueryCol) ([]legacy2xTopPair, error) {
	b, err := partialBytes(v)
	if err != nil {
		return nil, err
	}
	lo := binary.LittleEndian
	if len(b) < 16 {
		return nil, fmt.Errorf("td: top/bottom partial is %d bytes: %w", len(b), Err2xWireFormat)
	}
	num := int(int32(lo.Uint32(b)))
	if num < 0 {
		return nil, fmt.Errorf("td: top/bottom partial has negative pair count %d: %w", num, Err2xWireFormat)
	}
	if num == 0 {
		return nil, nil
	}
	base := 16 + 8*int(col.ParamK)
	if num > int(col.ParamK) || len(b) < base+32*num {
		return nil, fmt.Errorf("td: top/bottom partial holds %d pairs of k=%d in %d bytes: %w", num, col.ParamK, len(b), Err2xWireFormat)
	}
	pairs := make([]legacy2xTopPair, 0, num)
	for i := 0; i < num; i++ {
		p := b[base+32*i:]
		i64 := int64(lo.Uint64(p[8:]))
		var val any
		switch uint8(col.ColType) {
		case proto.LegacyTypeTinyInt:
			val = int8(i64)
		case proto.LegacyTypeSmallInt:
			val = int16(i64)
		case proto.LegacyTypeInt:
			val = int32(i64)
		case proto.LegacyTypeBigInt, proto.LegacyTypeTime:
			val = i64
		case proto.LegacyTypeFloat:
			val = float32(math.Float64frombits(uint64(i64)))
		case proto.LegacyTypeDouble:
			val = math.Float64frombits(uint64(i64))
		default:
			return nil, fmt.Errorf("td: top/bottom operand of type %d: %w", col.ColType, Err2xOutsideSubset)
		}
		pairs = append(pairs, legacy2xTopPair{ts: int64(lo.Uint64(p[16:])), val: val})
	}
	return pairs, nil
}

// legacy2xTopBotSelect keeps the global extreme k pairs of the merged
// partials and orders them ascending by value, matching the finalizer's
// resDataAsc/resDataDescComparFn behaviour the CLI shows (top(vol,2) prints
// the two largest values in ascending order).
func legacy2xTopBotSelect(pairs []legacy2xTopPair, col proto.LegacyQueryCol) []legacy2xTopPair {
	k := int(col.ParamK)
	if k <= 0 || len(pairs) == 0 {
		return nil
	}
	isTop := col.Fn == proto.LegacyFuncTop
	byValue := func(a, b legacy2xTopPair, extremeFirst bool) bool {
		c := legacy2xCompare(a.val, b.val)
		if c == 0 {
			return a.ts < b.ts
		}
		if extremeFirst {
			return c > 0
		}
		return c < 0
	}
	sort.SliceStable(pairs, func(i, j int) bool { return byValue(pairs[i], pairs[j], isTop) })
	if len(pairs) > k {
		pairs = pairs[:k]
	}
	sort.SliceStable(pairs, func(i, j int) bool { return byValue(pairs[i], pairs[j], false) })
	return pairs
}

func limitOf(stmt *par.SelectStatement) int64 {
	if stmt.LimitSet {
		return stmt.Limit
	}
	return 0
}

// legacy2xFanoutLimit returns the per-vgroup cap used by ordered stable
// scans. The client merges those streams and applies the original limit and
// offset globally, so each leg needs at most limit+offset rows.
func legacy2xFanoutLimit(limit, offset int64) (int64, error) {
	if limit < 0 || offset < 0 || limit > math.MaxInt64-offset {
		return 0, Err2xOutsideSubset
	}
	return limit + offset, nil
}

// queryCondOf serializes the WHERE conditions of a parsed SELECT into
// the two 2.x expr-tree blobs the C client pushes down: getColQueryCondExpr
// for stored columns (colCond) and the tag-qualifying tree for super-table
// tags (tagCond, over the tag column ids). Conditions use SQL AND-before-OR
// precedence; literals keep their written type
// (integers BIGINT, decimals DOUBLE, strings BINARY, bools BOOL), and every
// referenced stored column joins the vnode read set even when the projection
// does not return it.
func queryCondOf(stmt *par.SelectStatement, meta proto.LegacyTableMeta) (colCond, tagCond []byte, extra []proto.LegacyQueryCol, condTags []proto.LegacyField, err error) {
	if len(stmt.ColConds) == 0 {
		return nil, nil, nil, nil, nil
	}
	type filterNode struct {
		tag  bool
		or   bool
		node *proto.LegacyExprNode
	}
	var filters []filterNode
	hasCol, hasTag, hasOr := false, false, false
	for _, c := range stmt.ColConds {
		col, tag := -1, false
		for i, cd := range meta.Columns {
			if strings.EqualFold(cd.Name, c.Col) {
				col, tag = i, false
				break
			}
		}
		if col < 0 {
			for i, tg := range meta.Tags {
				if strings.EqualFold(tg.Name, c.Col) {
					if meta.TableType != proto.LegacyTableSuper {
						// The 2.6 C client rejects this outright: "filter on
						// tag not supported for normal table".
						return nil, nil, nil, nil, fmt.Errorf("td: condition on tag %q of a non-super table: %w", c.Col, Err2xOutsideSubset)
					}
					col, tag = i, true
					break
				}
			}
		}
		if col < 0 {
			return nil, nil, nil, nil, fmt.Errorf("td: condition column %q is not in the table schema: %w", c.Col, Err2xOutsideSubset)
		}
		var field proto.LegacyField
		if tag {
			field = meta.Tags[col]
		} else {
			field = meta.Columns[col]
		}
		if c.Op == par.CondLike && (c.Val.Kind != par.FieldStr ||
			(field.Type != proto.LegacyTypeBinary && field.Type != proto.LegacyTypeNChar)) {
			return nil, nil, nil, nil, fmt.Errorf("td: LIKE needs a string column and pattern: %w", Err2xOutsideSubset)
		}
		var op uint8
		if c.Op != par.CondIn && c.Op != par.CondBetween {
			op, err = legacyRelOp(c.Op)
			if err != nil {
				return nil, nil, nil, nil, err
			}
		}
		var node *proto.LegacyExprNode
		colNode := func() *proto.LegacyExprNode {
			return &proto.LegacyExprNode{Col: &proto.LegacyExprCol{ColID: field.ColId, Type: field.Type, Bytes: uint16(field.Bytes), Name: field.Name}}
		}
		if c.Op == par.CondIn {
			if len(c.Values) == 0 {
				return nil, nil, nil, nil, fmt.Errorf("td: empty IN list: %w", Err2xOutsideSubset)
			}
			for _, item := range c.Values {
				val, err := legacyCondVal(field, item)
				if err != nil {
					return nil, nil, nil, nil, err
				}
				eq := &proto.LegacyExprNode{Op: proto.LegacyRelEqual, Left: colNode(), Right: val}
				if node == nil {
					node = eq
				} else {
					node = &proto.LegacyExprNode{Op: proto.LegacyRelationOr, Left: node, Right: eq}
				}
			}
		} else if c.Op == par.CondBetween {
			if len(c.Values) != 2 {
				return nil, nil, nil, nil, fmt.Errorf("td: BETWEEN condition has %d bounds: %w", len(c.Values), Err2xOutsideSubset)
			}
			low, err := legacyCondVal(field, c.Values[0])
			if err != nil {
				return nil, nil, nil, nil, err
			}
			high, err := legacyCondVal(field, c.Values[1])
			if err != nil {
				return nil, nil, nil, nil, err
			}
			node = &proto.LegacyExprNode{Op: proto.LegacyRelationAnd,
				Left:  &proto.LegacyExprNode{Op: proto.LegacyRelGreaterEq, Left: colNode(), Right: low},
				Right: &proto.LegacyExprNode{Op: proto.LegacyRelLessEqual, Left: colNode(), Right: high},
			}
		} else {
			val, err := legacyCondVal(field, c.Val)
			if err != nil {
				return nil, nil, nil, nil, err
			}
			node = &proto.LegacyExprNode{Op: op, Left: colNode(), Right: val}
		}
		filters = append(filters, filterNode{tag: tag, or: c.Or, node: node})
		hasTag = hasTag || tag
		hasCol = hasCol || !tag
		hasOr = hasOr || c.Or
		if tag {
			known := false
			for _, t := range condTags {
				if t.ColId == field.ColId {
					known = true
				}
			}
			if !known {
				condTags = append(condTags, field)
			}
			continue
		}
		inProj := false
		for _, sc := range stmt.Columns {
			if strings.EqualFold(sc, field.Name) {
				inProj = true
				break
			}
		}
		if !stmt.AllColumns && !inProj && !containsColID(extra, field.ColId) {
			extra = append(extra, proto.LegacyQueryCol{ColID: field.ColId, Type: int16(field.Type), Bytes: int32(field.Bytes)})
		}
	}
	if hasOr && hasTag && hasCol {
		return nil, nil, nil, nil, fmt.Errorf("td: OR across stored columns and tags has no captured 2.6 plan: %w", Err2xOutsideSubset)
	}
	buildRoot := func(tag bool) *proto.LegacyExprNode {
		var root, run *proto.LegacyExprNode
		for _, filter := range filters {
			if filter.tag != tag {
				continue
			}
			if run == nil {
				run = filter.node
			} else if filter.or {
				if root == nil {
					root = run
				} else {
					root = &proto.LegacyExprNode{Op: proto.LegacyRelationOr, Left: root, Right: run}
				}
				run = filter.node
			} else {
				run = &proto.LegacyExprNode{Op: proto.LegacyRelationAnd, Left: run, Right: filter.node}
			}
		}
		if root == nil {
			return run
		}
		return &proto.LegacyExprNode{Op: proto.LegacyRelationOr, Left: root, Right: run}
	}
	colRoot, tagRoot := buildRoot(false), buildRoot(true)
	if colRoot != nil {
		if colCond, err = proto.EncodeLegacyExprTree(colRoot); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("td: 2.x colCond: %w", err)
		}
	}
	if tagRoot != nil {
		if tagCond, err = proto.EncodeLegacyExprTree(tagRoot); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("td: 2.x tagCond: %w", err)
		}
	}
	return colCond, tagCond, extra, condTags, nil
}

// isTagCol reports whether a schema field id belongs to the tag section.
func isTagCol(meta proto.LegacyTableMeta, colID int16) bool {
	for _, tg := range meta.Tags {
		if tg.ColId == colID {
			return true
		}
	}
	return false
}

// tagColsOf is the numOfTags section: every tag the query touches, projected
// tags in expression order first, then tags only the tagCond filters on.
func tagColsOf(cols []proto.LegacyQueryCol, condTags []proto.LegacyField) []proto.LegacyQueryCol {
	var out []proto.LegacyQueryCol
	for _, c := range cols {
		if c.Tag {
			if !containsColID(out, c.ColID) {
				out = append(out, proto.LegacyQueryCol{ColID: c.ColID, Type: c.Type, Bytes: c.Bytes})
			}
		}
	}
	for _, t := range condTags {
		dup := false
		for _, o := range out {
			if o.ColID == t.ColId {
				dup = true
				break
			}
		}
		if !dup {
			out = append(out, proto.LegacyQueryCol{ColID: t.ColId, Type: int16(t.Type), Bytes: int32(t.Bytes)})
		}
	}
	return out
}

func containsColID(cols []proto.LegacyQueryCol, id int16) bool {
	for _, c := range cols {
		if c.ColID == id {
			return true
		}
	}
	return false
}

func legacyRelOp(op par.CondOp) (uint8, error) {
	switch op {
	case par.CondLt:
		return proto.LegacyRelLess, nil
	case par.CondGt:
		return proto.LegacyRelGreater, nil
	case par.CondEq:
		return proto.LegacyRelEqual, nil
	case par.CondLe:
		return proto.LegacyRelLessEqual, nil
	case par.CondGe:
		return proto.LegacyRelGreaterEq, nil
	case par.CondLike:
		return proto.LegacyRelLike, nil
	}
	return 0, fmt.Errorf("td: condition operator %d: %w", op, Err2xOutsideSubset)
}

func legacyCondVal(col proto.LegacyField, f par.Field) (*proto.LegacyExprNode, error) {
	switch col.Type {
	case proto.LegacyTypeBinary, proto.LegacyTypeNChar:
		if f.Kind != par.FieldStr {
			return nil, fmt.Errorf("td: string column condition needs a string literal: %w", Err2xOutsideSubset)
		}
	case proto.LegacyTypeBool:
		if f.Kind != par.FieldBool {
			return nil, fmt.Errorf("td: BOOL condition needs a boolean literal: %w", Err2xOutsideSubset)
		}
	case proto.LegacyTypeTinyInt, proto.LegacyTypeSmallInt, proto.LegacyTypeInt, proto.LegacyTypeBigInt,
		proto.LegacyTypeUTinyInt, proto.LegacyTypeUSmallInt, proto.LegacyTypeUInt, proto.LegacyTypeUBigInt,
		proto.LegacyTypeFloat, proto.LegacyTypeDouble, proto.LegacyTypeTime:
		if f.Kind != par.FieldInt && f.Kind != par.FieldFloat {
			return nil, fmt.Errorf("td: numeric column condition needs a numeric literal: %w", Err2xOutsideSubset)
		}
	default:
		return nil, fmt.Errorf("td: condition on column type %d is outside the native subset: %w", col.Type, Err2xOutsideSubset)
	}
	variant := &proto.LegacyExprVal{}
	switch f.Kind {
	case par.FieldInt:
		n, err := parseIntAuto(f.Text)
		if err != nil {
			return nil, fmt.Errorf("td: integer condition value %q: %w", f.Text, err)
		}
		variant.NType, variant.I64 = uint32(proto.LegacyTypeBigInt), n
	case par.FieldFloat:
		v, err := strconv.ParseFloat(f.Text, 64)
		if err != nil {
			return nil, fmt.Errorf("td: float condition value %q: %w", f.Text, err)
		}
		variant.NType, variant.I64 = uint32(proto.LegacyTypeDouble), int64(math.Float64bits(v))
	case par.FieldStr:
		switch col.Type {
		case proto.LegacyTypeBinary:
			variant.NType, variant.Text = uint32(proto.LegacyTypeBinary), f.Text
		case proto.LegacyTypeNChar:
			// 2.6 NCHAR literals travel as UCS-4 (wchar_t) code points.
			runes := []rune(f.Text)
			buf := make([]byte, 4*len(runes))
			for i, r := range runes {
				binary.LittleEndian.PutUint32(buf[4*i:], uint32(r))
			}
			variant.NType, variant.Text = uint32(proto.LegacyTypeNChar), string(buf)
		default:
			return nil, fmt.Errorf("td: string condition on a %d column: %w", col.Type, Err2xOutsideSubset)
		}
	case par.FieldBool:
		if col.Type != proto.LegacyTypeBool {
			return nil, fmt.Errorf("td: bool condition on a %d column: %w", col.Type, Err2xOutsideSubset)
		}
		variant.NType = uint32(proto.LegacyTypeBool)
		if f.Text == "true" {
			variant.I64 = 1
		}
	default:
		return nil, fmt.Errorf("td: condition value kind %d: %w", f.Kind, Err2xOutsideSubset)
	}
	return &proto.LegacyExprNode{Val: variant}, nil
}

// select2xAggs plans selectivity-function projections the way
// setSelectivityFunc and getResultDataInfo do: count answers BIGINT, sum
// BIGINT over signed integers and DOUBLE over floating columns, avg DOUBLE,
// min/max/first/last take the operand column type. On a super-table fan-out
// the wire columns become the partial forms the vnodes emit: avg and min/max
// switch to BINARY SAvgInfo / value+DATA_SET_FLAG payloads, first/last to the
// FIRST_DST/LAST_DST forms carrying the SFirstLastInfo tail, and last_row
// keeps funcId 10 with the same SFirstLastInfo-typed BINARY partial; the
// client then merges the per-vgroup partial rows into the single final row.
// last_row only plans its window-free form: the 2.6 parser rewrites
// last_row-with-a-time-range-or-colCond into last (TD-14196), a conversion
// this subset refuses instead of guessing the resulting plan.
func select2xAggs(stmt *par.SelectStatement, meta proto.LegacyTableMeta) ([]proto.LegacyQueryCol, []Field, error) {
	stable := meta.TableType == proto.LegacyTableSuper
	for _, a := range stmt.Aggs {
		if (a.Func == "top" || a.Func == "bottom") &&
			(len(stmt.Aggs) != 1 || stmt.OrderDesc || stmt.LimitSet) {
			return nil, nil, fmt.Errorf("td: the 2.6 server plans top/bottom only as the single selectivity function, without ORDER BY/LIMIT here: %w", Err2xOutsideSubset)
		}
	}
	cols := make([]proto.LegacyQueryCol, 0, len(stmt.Aggs))
	fields := make([]Field, 0, len(stmt.Aggs))
	anyRowFn := false
	for _, a := range stmt.Aggs {
		isRowFn := false
		operand := proto.LegacyField{ColId: 0, Type: proto.LegacyTypeTime, Bytes: 8}
		numeric := operand.Type >= proto.LegacyTypeTinyInt && operand.Type <= proto.LegacyTypeDouble
		if a.Func != "count" || a.Col != "*" {
			col, err := aggOperand(a.Col, meta)
			if err != nil {
				return nil, nil, err
			}
			operand = col
			numeric = operand.Type >= proto.LegacyTypeTinyInt && operand.Type <= proto.LegacyTypeDouble
		}
		var fn int16
		var res int16 = int16(proto.LegacyTypeBigInt)
		var resBytes int32 = 8
		var finT uint8 = proto.LegacyTypeBigInt
		var finB int32 = 8
		var name string
		var percentD, percentD2 float64
		var paramK, paramK2 int64
		var stateUnit int64
		switch a.Func {
		case "count":
			fn = 0
			name = "count(" + a.Col + ")"
		case "sum":
			fn = 1
			if !numeric {
				return nil, nil, fmt.Errorf("td: sum over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			if operand.Type == proto.LegacyTypeFloat || operand.Type == proto.LegacyTypeDouble {
				res, finT = int16(proto.LegacyTypeDouble), proto.LegacyTypeDouble
			}
			if stable && (stmt.IntervalSet || stmt.SessionGap != "") {
				res, resBytes = int16(proto.LegacyTypeBinary), 16 // SSumInfo window partial
			}
			name = "sum(" + a.Col + ")"
		case "stddev":
			if !numeric {
				return nil, nil, fmt.Errorf("td: stddev over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			if stable {
				for _, other := range stmt.Aggs {
					switch other.Func {
					case "stddev", "count", "sum", "avg", "min", "max", "spread":
					default:
						return nil, nil, fmt.Errorf("td: super-table stddev mixed with %s: %w", other.Func, Err2xOutsideSubset)
					}
				}
				fn = proto.LegacyFuncStddevDst
				res, resBytes, finT = int16(proto.LegacyTypeBinary), 16, proto.LegacyTypeDouble
			} else {
				fn = proto.LegacyFuncStddev
				res, finT = int16(proto.LegacyTypeDouble), proto.LegacyTypeDouble
			}
			name = "stddev(" + a.Col + ")"
		case "twa":
			// tscMultiRoundQuery... no: 2.6 bars twa on a super table outright.
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects twa on a super table directly: %w", Err2xOutsideSubset)
			}
			if operand.Type != proto.LegacyTypeFloat && operand.Type != proto.LegacyTypeDouble {
				// The captured window golden (ivg3/rq1) plans twa over an INT
				// operand with a DOUBLE result; the non-window integer form has
				// no wire golden.
				if !(stmt.IntervalSet || stmt.SessionGap != "") || !numeric {
					return nil, nil, fmt.Errorf("td: twa over a %d column: %w", operand.Type, Err2xOutsideSubset)
				}
			}
			fn = proto.LegacyFuncTwa
			res, finT = int16(proto.LegacyTypeDouble), proto.LegacyTypeDouble
			name = "twa(" + a.Col + ")"
		case "diff":
			// tscSQLParser.c:2999: row functions plan on normal/child tables
			// only; the 2.6 client bars them on super tables.
			isRowFn = true
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects diff on a super table directly: %w", Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: diff over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncDiff
			res, resBytes = int16(operand.Type), int32(operand.Bytes)
			finT, finB = operand.Type, int32(operand.Bytes)
			name = "diff(" + a.Col + ")"
		case "csum":
			isRowFn = true
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects csum on a super table directly: %w", Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: csum over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncCsum
			res, resBytes = int16(proto.LegacyTypeBigInt), 8
			finT, finB = proto.LegacyTypeBigInt, 8
			name = "csum(" + a.Col + ")"
		case "mavg":
			isRowFn = true
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects mavg on a super table directly: %w", Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: mavg over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			if !a.KSet {
				return nil, nil, fmt.Errorf("td: mavg needs its integer window argument: %w", Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncMavg
			res, resBytes = int16(proto.LegacyTypeDouble), 8
			finT, finB = proto.LegacyTypeDouble, 8
			name = "mavg(" + a.Col + "," + strconv.FormatInt(a.K, 10) + ")"
		case "elapsed":
			// Elapsed is the selectivity form: one result row, simpleAgg set,
			// and it timeWindowInterpos like twa (tscUtil.c:558).
			if operand.ColId != 0 || operand.Type != proto.LegacyTypeTime {
				return nil, nil, fmt.Errorf("td: elapsed plans only over the primary timestamp column: %w", Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncElapsed
			res, resBytes = int16(proto.LegacyTypeDouble), 8
			finT, finB = proto.LegacyTypeDouble, 8
			name = "elapsed(" + a.Col + ")"
		case "percentile", "apercentile":
			// tscSelectChecker: the 2.6 client rejects both functions for
			// super table queries with "functions not support for super
			// table query".
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects percentile functions on a super table query: %w", Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: %s over a %d column: %w", a.Func, operand.Type, Err2xOutsideSubset)
			}
			if !a.PercentSet {
				return nil, nil, fmt.Errorf("td: %s needs a , <percent> argument: %w", a.Func, Err2xOutsideSubset)
			}
			if a.Func == "percentile" {
				fn = proto.LegacyFuncPercentile
			} else {
				fn = proto.LegacyFuncAPerct
			}
			res, finT = int16(proto.LegacyTypeDouble), proto.LegacyTypeDouble
			percentD = a.Percent
			name = a.Func + "(" + a.Col + "," + strconv.FormatFloat(a.Percent, 'g', -1, 64) + ")"
		case "mode":
			// Stable mode emits a variable-length BINARY frequency table. The
			// 2.6 client sizes it using MAX_MODE_INNER_RESULT_SIZE (1 MiB), then
			// exposes NULL after the generic stable global merge; preserve that
			// observed result while still validating each vnode partial.
			// mode(ts) is barred client-side (tscSQLParser.c msg29).
			if operand.ColId == 0 && operand.Type == proto.LegacyTypeTime {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects mode over the primary timestamp: %w", Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncMode
			res, resBytes = int16(operand.Type), int32(operand.Bytes)
			if stable {
				res, resBytes = int16(proto.LegacyTypeBinary), legacy2xModePartialBytes(int32(operand.Bytes))
			}
			finT, finB = operand.Type, int32(operand.Bytes)
			name = "mode(" + a.Col + ")"
		case "hyperloglog":
			// Stable HLL is accepted by the 2.6 C client and emits a fixed-size
			// BINARY register sketch; the global reducer merges each bucket by max.
			fn = proto.LegacyFuncHyperLogLog
			res, resBytes = int16(proto.LegacyTypeUBigInt), 8
			finT, finB = proto.LegacyTypeUBigInt, 8
			if stable {
				res, resBytes = int16(proto.LegacyTypeBinary), int32(legacy2xHLLBuckets)
			}
			name = "hyperloglog(" + a.Col + ")"
		case "leastsquares":
			// tscSelectChecker bars leastsquares on super table queries
			// ("functions not support for super table query"); the
			// single-table final form returns the formatted BINARY string.
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects leastsquares on a super table query: %w", Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: leastsquares over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			if !a.LSSet {
				return nil, nil, fmt.Errorf("td: leastsquares needs a , <start>, <step> pair: %w", Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncLeastSquares
			res, resBytes = int16(proto.LegacyTypeBinary), 128
			finT, finB = proto.LegacyTypeBinary, 128
			percentD = a.LSStart
			percentD2 = a.LSStep
			name = "leastsquares(" + a.Col + "," + a.LSArgs + ")"
		case "rate", "irate":
			// Stable rate is accepted by the 2.6 C client and emits a BINARY
			// SRateInfo partial consumed by rate_func_copy plus rate_finalizer.
			// IRate remains rejected by the C client on stables.
			if stable && a.Func == "irate" {
				return nil, nil, fmt.Errorf("td: super table %s needs the 2.x tscMultiRoundQuery BINARY-partial merge: %w", a.Func, Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: %s over a %d column: %w", a.Func, operand.Type, Err2xOutsideSubset)
			}
			if a.Func == "rate" {
				fn = proto.LegacyFuncRate
				if stable {
					res, resBytes = int16(proto.LegacyTypeBinary), 48
					paramK = int64(meta.Precision) // local finalizer uses the database tick scale
				}
			} else {
				// tscSQLParser.c:3046 adds the raw database precision as the
				// single BIGINT param.
				fn = proto.LegacyFuncIRate
				paramK = int64(meta.Precision)
			}
			if !stable {
				res, resBytes = int16(proto.LegacyTypeDouble), 8
			}
			finT, finB = proto.LegacyTypeDouble, 8
			name = a.Func + "(" + a.Col + ")"
		case "derivative":
			// fn32 is the diff-family row function; the C client converts the
			// microsecond delta and bars anything under a second of ticks.
			isRowFn = true
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects derivative on a super table directly: %w", Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: derivative over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			if !a.DeltaSet {
				return nil, nil, fmt.Errorf("td: derivative needs a , <delta>, <ignore> pair: %w", Err2xOutsideSubset)
			}
			// The input delta is microseconds; tscSQLParser.c:3064 converts it
			// to database ticks and bars anything under one second.
			tick := a.Delta
			var tickPerSec int64 = 1_000_000
			switch meta.Precision {
			case 0: // milli: the microsecond input becomes ms ticks
				tickPerSec = 1_000
				tick /= 1_000_000
			case 1: // micro
				tickPerSec = 1_000_000
				tick /= 1_000
			case 2: // nano
				tickPerSec = 1_000_000_000
			}
			if tick < tickPerSec {
				return nil, nil, fmt.Errorf("td: derivative duration should be greater than 1 Second: %w", Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncDerivative
			res, resBytes = int16(proto.LegacyTypeDouble), 8
			finT, finB = proto.LegacyTypeDouble, 8
			paramK = tick
			paramK2 = a.IgnoreChange
			name = "derivative(" + a.Col + "," + a.DerivArgs + ")"
		case "statecount", "stateduration":
			// fn42/43 are row functions the 2.6 client bars on super tables
			// (aAggs stableFuncId INVALID); the plan prefixes two TSDB_FUNC_
			// PRJ expressions instead of the diff-family TS_DUMMY.
			if stable {
				return nil, nil, fmt.Errorf("td: the 2.6 client rejects state functions on a super table directly: %w", Err2xOutsideSubset)
			}
			if !numeric {
				return nil, nil, fmt.Errorf("td: %s over a %d column: %w", a.Func, operand.Type, Err2xOutsideSubset)
			}
			if !a.StateSet {
				return nil, nil, fmt.Errorf("td: %s needs a , <oper>, <threshold> pair: %w", a.Func, Err2xOutsideSubset)
			}
			if a.Func == "statecount" {
				fn = proto.LegacyFuncStateCount
			} else {
				fn = proto.LegacyFuncStateDuration
				// tscSQLParser.c:3134: the default unit is one second of
				// database ticks (TSDB_TICK_PER_SECOND(NANO) divided by the
				// precision factor).
				switch meta.Precision {
				case 0:
					stateUnit = 1_000
				case 1:
					stateUnit = 1_000_000
				case 2:
					stateUnit = 1_000_000_000
				}
			}
			res, resBytes = int16(proto.LegacyTypeBigInt), 8
			finT, finB = proto.LegacyTypeBigInt, 8
			name = a.Func + "(" + a.Col + "," + a.StateArgs + ")"
		case "spread":
			// setExprInfoForFunctions only bars VAR and BOOL operands.
			if operand.Type == proto.LegacyTypeBool || operand.Type == proto.LegacyTypeBinary ||
				operand.Type == proto.LegacyTypeNChar || operand.Type == proto.LegacyTypeJSON {
				return nil, nil, fmt.Errorf("td: spread over a %d column: the 2.6 server rejects var/bool operands: %w", operand.Type, Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncSpread
			res, finT = int16(proto.LegacyTypeDouble), proto.LegacyTypeDouble
			if stable {
				res, resBytes = int16(proto.LegacyTypeBinary), 24 // SSpreadInfo partial
			}
			name = operand.Name // 2.6 exposes the source column name for SPREAD.
		case "avg":
			fn = 2
			if !numeric {
				return nil, nil, fmt.Errorf("td: avg over a %d column: %w", operand.Type, Err2xOutsideSubset)
			}
			res, finT = int16(proto.LegacyTypeDouble), proto.LegacyTypeDouble
			if stable {
				res, resBytes = int16(proto.LegacyTypeBinary), 16 // SAvgInfo partial
			}
			name = "avg(" + a.Col + ")"
		case "min", "max":
			if !numeric {
				return nil, nil, fmt.Errorf("td: %s over a %d column: the 2.6 server rejects non-numeric operands: %w", a.Func, operand.Type, Err2xOutsideSubset)
			}
			if a.Func == "min" {
				fn = 3
			} else {
				fn = 4
			}
			res, resBytes = int16(operand.Type), int32(operand.Bytes)
			finT, finB = operand.Type, int32(operand.Bytes)
			if stable {
				res, resBytes = int16(proto.LegacyTypeBinary), int32(operand.Bytes)+4 // value + DATA_SET_FLAG
			}
			name = a.Func + "(" + a.Col + ")"
		case "last_row":
			if stmt.StartKey != nil || stmt.EndKey != nil || len(stmt.ColConds) > 0 {
				return nil, nil, fmt.Errorf("td: last_row with a time range or column filter becomes last() in 2.6: %w", Err2xOutsideSubset)
			}
			fn = proto.LegacyFuncLastRow
			res, resBytes = int16(operand.Type), int32(operand.Bytes)
			finT, finB = operand.Type, int32(operand.Bytes)
			if stable {
				res, resBytes = int16(proto.LegacyTypeBinary), int32(operand.Bytes)+16 // value + SFirstLastInfo
			}
			name = operand.Name
		case "first", "last":
			fn = 8
			if a.Func == "last" {
				fn = 9
			}
			res, resBytes = int16(operand.Type), int32(operand.Bytes)
			finT, finB = operand.Type, int32(operand.Bytes)
			if stable {
				fn += 17 // TSDB_FUNC_FIRST_DST / TSDB_FUNC_LAST_DST
				res, resBytes = int16(proto.LegacyTypeBinary), int32(operand.Bytes)+16
			}
			name = operand.Name // the CLI titles first/last by the column name
		case "top", "bottom":
			if !numeric {
				return nil, nil, fmt.Errorf("td: %s over a %d column: the 2.6 server rejects non-numeric operands: %w", a.Func, operand.Type, Err2xOutsideSubset)
			}
			if a.Func == "top" {
				fn = proto.LegacyFuncTop
			} else {
				fn = proto.LegacyFuncBottom
			}
			res, resBytes = int16(operand.Type), int32(operand.Bytes)
			finT, finB = operand.Type, int32(operand.Bytes)
			if stable {
				// STopBotInfo partial: header + k slots + k tValuePairs.
				res, resBytes = int16(proto.LegacyTypeBinary), int32(16+40*a.K)
			}
			name = a.Func + "(" + a.Col + "," + strconv.FormatInt(a.K, 10) + ")"
		default:
			return nil, nil, fmt.Errorf("td: aggregate %q has no 2.x plan mapping: %w", a.Func, Err2xOutsideSubset)
		}
		if a.Alias != "" {
			name = a.Alias
		}
		if fn == proto.LegacyFuncStateCount || fn == proto.LegacyFuncStateDuration {
			// tscSQLParser.c:3010: the state plan prepends a ts projection
			// (resColId 0, interBytes 8) and an operand projection (numbered
			// intermediate) instead of the TS_DUMMY the diff family uses.
			anyRowFn = true
			cols = append(cols,
				proto.LegacyQueryCol{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8, Fn: proto.LegacyFuncPrj,
					ColType: int16(proto.LegacyTypeTime), ColBytes: 8, RowInterBytes: 8, ResColZero: true},
				proto.LegacyQueryCol{ColID: operand.ColId, Type: int16(operand.Type), Bytes: int32(operand.Bytes), Fn: proto.LegacyFuncPrj,
					ColType: int16(operand.Type), ColBytes: int32(operand.Bytes)},
				proto.LegacyQueryCol{ColID: operand.ColId, Type: res, Bytes: 8, Fn: fn,
					ColType: int16(operand.Type), ColBytes: int32(operand.Bytes),
					StateOper: a.StateOper, StateThreshI: a.StateThreshI, StateThreshF: a.StateThreshF,
					StateThreshInt: a.StateThreshInt, StateUnitTicks: stateUnit})
			fields = append(fields,
				Field{Name: "ts", Type: legacyTypeOf(proto.LegacyTypeTime), Bytes: 8},
				Field{Name: operand.Name, Type: legacyTypeOf(operand.Type), Bytes: int64(operand.Bytes)},
				Field{Name: name, Type: legacyTypeOf(finT), Bytes: int64(finB)})
			continue
		}
		if fn == proto.LegacyFuncTop || fn == proto.LegacyFuncBottom {
			// The 2.6 top/bottom plan materializes an explicit TS expression
			// as expr0 (resColId 0, not a numbered intermediate column).
			cols = append(cols, proto.LegacyQueryCol{
				ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8, Agg: true, Fn: proto.LegacyFuncTs,
				ColType: int16(proto.LegacyTypeTime), ColBytes: 8,
			})
			fields = append(fields, Field{Name: "ts", Type: legacyTypeOf(proto.LegacyTypeTime), Bytes: 8})
		}
		paramKFinal := a.K
		if fn == proto.LegacyFuncIRate || fn == proto.LegacyFuncDerivative || (stable && fn == proto.LegacyFuncRate) {
			paramKFinal = paramK
		}
		cols = append(cols, proto.LegacyQueryCol{
			ColID: operand.ColId, Type: res, Bytes: resBytes, Agg: !isRowFn, Fn: fn,
			ColType: int16(operand.Type), ColBytes: int32(operand.Bytes), ParamK: paramKFinal,
			ParamK2: paramK2, ParamD: percentD, ParamD2: percentD2,
		})
		fields = append(fields, Field{Name: name, Type: legacyTypeOf(finT), Bytes: int64(finB)})
		if isRowFn {
			// tscSQLParser.c:2999 prepends the TS_DUMMY ts expression to
			// diff/derivative/csum plans (the mavg variant carries interBytes 0).
			anyRowFn = true
			inter := int32(8)
			if fn == proto.LegacyFuncMavg {
				inter = 0
			}
			cols = append([]proto.LegacyQueryCol{{
				ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8, Fn: proto.LegacyFuncTsDummy,
				ColType: int16(proto.LegacyTypeTime), ColBytes: 8, RowInterBytes: inter,
			}}, cols...)
			fields = append([]Field{{Name: "ts", Type: legacyTypeOf(proto.LegacyTypeTime), Bytes: 8}}, fields...)
		}
	}
	if anyRowFn && len(stmt.Aggs) > 1 {
		return nil, nil, fmt.Errorf("td: row functions have no captured mixed-aggregate 2.6 plan: %w", Err2xOutsideSubset)
	}
	if anyRowFn && (stmt.OrderBy || stmt.LimitSet) {
		return nil, nil, fmt.Errorf("td: row functions with ORDER BY/LIMIT have no captured 2.6 plan: %w", Err2xOutsideSubset)
	}
	for _, a := range stmt.Aggs {
		for _, b := range stmt.Aggs {
			if (a.Func == "last_row") != (b.Func == "last_row") {
				return nil, nil, fmt.Errorf("td: mixing last_row with other selectivity functions has no captured 2.6 plan: %w", Err2xOutsideSubset)
			}
		}
	}
	return cols, fields, nil
}

// aggOperand resolves a function argument against the stored columns; tag
// arguments (count(tag) as count(tbname)) are outside the planned subset.
func aggOperand(name string, meta proto.LegacyTableMeta) (proto.LegacyField, error) {
	for _, col := range meta.Columns {
		if strings.EqualFold(col.Name, name) {
			return col, nil
		}
	}
	for _, tg := range meta.Tags {
		if strings.EqualFold(tg.Name, name) {
			return proto.LegacyField{}, fmt.Errorf("td: aggregate over tag %q takes the count(tbname) form: %w", name, Err2xOutsideSubset)
		}
	}
	return proto.LegacyField{}, fmt.Errorf("td: aggregate operand %q is not in the table schema: %w", name, Err2xOutsideSubset)
}

// select2xColumns resolves the projection against the table schema. SELECT *
// is the column list, matching what the 2.x C client builds for a child table.
// On a super table the tbname pseudo-column is accepted only as the first
// projected name, mirroring the wire: the fan-out message materializes it as
// the first output expression, so any other position would reorder rows.
func select2xColumns(stmt *par.SelectStatement, meta proto.LegacyTableMeta) ([]proto.LegacyField, bool, error) {
	if stmt.AllColumns {
		return append([]proto.LegacyField(nil), meta.Columns...), false, nil
	}
	names := stmt.Columns
	tbname := false
	if meta.TableType == proto.LegacyTableSuper && len(names) > 0 && strings.EqualFold(names[0], "tbname") {
		tbname, names = true, names[1:]
	}
	out := make([]proto.LegacyField, 0, len(names))
	for _, name := range names {
		if meta.TableType == proto.LegacyTableSuper && strings.EqualFold(name, "tbname") {
			return nil, false, fmt.Errorf("td: tbname must precede the other columns in a super table projection: %w", Err2xOutsideSubset)
		}
		found := false
		for _, col := range meta.Columns {
			if strings.EqualFold(col.Name, name) {
				out = append(out, col)
				found = true
				break
			}
		}
		if !found {
			for _, tg := range meta.Tags {
				if strings.EqualFold(tg.Name, name) {
					out = append(out, tg)
					found = true
					break
				}
			}
		}
		if !found {
			return nil, false, fmt.Errorf("td: column %q is not in the table schema: %w", name, Err2xOutsideSubset)
		}
	}
	return out, tbname, nil
}

// legacyGroupField resolves both stored columns and stable tags. The wire
// group descriptor indexes the combined column/tag schema, while a tag key is
// materialized through the query's tag expression section.
func legacyGroupField(meta proto.LegacyTableMeta, name string) (proto.LegacyField, int, bool, bool) {
	for i, col := range meta.Columns {
		if strings.EqualFold(col.Name, name) {
			return col, i, false, true
		}
	}
	for i, tag := range meta.Tags {
		if strings.EqualFold(tag.Name, name) {
			return tag, i, true, true
		}
	}
	return proto.LegacyField{}, 0, false, false
}

func legacyNumericColType(typ uint8) bool {
	switch typ {
	case proto.LegacyTypeTinyInt, proto.LegacyTypeSmallInt, proto.LegacyTypeInt, proto.LegacyTypeBigInt,
		proto.LegacyTypeUTinyInt, proto.LegacyTypeUSmallInt, proto.LegacyTypeUInt, proto.LegacyTypeUBigInt,
		proto.LegacyTypeFloat, proto.LegacyTypeDouble:
		return true
	default:
		return false
	}
}

func buildLegacyScalarExpr(root *par.ScalarExprNode, meta proto.LegacyTableMeta) ([]byte, []proto.LegacyQueryCol, error) {
	readCols := []proto.LegacyQueryCol{{ColID: 0, Type: int16(proto.LegacyTypeTime), Bytes: 8}}
	seen := map[int16]struct{}{0: {}}
	var build func(*par.ScalarExprNode) (*proto.LegacyExprNode, error)
	build = func(node *par.ScalarExprNode) (*proto.LegacyExprNode, error) {
		if node == nil {
			return nil, fmt.Errorf("td: nil scalar expression node: %w", Err2xOutsideSubset)
		}
		if node.Column != "" {
			if node.Literal != "" || node.Op != "" || node.Left != nil || node.Right != nil {
				return nil, fmt.Errorf("td: malformed scalar column node: %w", Err2xOutsideSubset)
			}
			field, err := aggOperand(node.Column, meta)
			if err != nil {
				return nil, err
			}
			if !legacyNumericColType(field.Type) {
				return nil, fmt.Errorf("td: scalar arithmetic over a %d column: %w", field.Type, Err2xOutsideSubset)
			}
			if _, ok := seen[field.ColId]; !ok {
				seen[field.ColId] = struct{}{}
				readCols = append(readCols, proto.LegacyQueryCol{ColID: field.ColId, Type: int16(field.Type), Bytes: int32(field.Bytes)})
			}
			return &proto.LegacyExprNode{Col: &proto.LegacyExprCol{
				ColID: field.ColId, Type: field.Type, Bytes: uint16(field.Bytes), Name: field.Name,
			}}, nil
		}
		if node.Literal != "" {
			if node.Column != "" || node.Op != "" || node.Left != nil || node.Right != nil {
				return nil, fmt.Errorf("td: malformed scalar literal node: %w", Err2xOutsideSubset)
			}
			value := &proto.LegacyExprVal{}
			if integer, err := strconv.ParseInt(node.Literal, 10, 64); err == nil {
				value.NType, value.I64 = uint32(proto.LegacyTypeBigInt), integer
			} else if number, err := strconv.ParseFloat(node.Literal, 64); err == nil {
				value.NType, value.I64 = uint32(proto.LegacyTypeDouble), int64(math.Float64bits(number))
			} else {
				return nil, fmt.Errorf("td: scalar arithmetic literal %q: %w", node.Literal, Err2xOutsideSubset)
			}
			return &proto.LegacyExprNode{Val: value}, nil
		}
		if node.Column != "" || node.Literal != "" {
			return nil, fmt.Errorf("td: malformed scalar operator node: %w", Err2xOutsideSubset)
		}
		var op uint8
		switch node.Op {
		case "+":
			op = proto.LegacyArithmeticAdd
		case "-":
			op = proto.LegacyArithmeticSub
		case "*":
			op = proto.LegacyArithmeticMul
		case "/":
			op = proto.LegacyArithmeticDiv
		default:
			return nil, fmt.Errorf("td: scalar arithmetic operator %q: %w", node.Op, Err2xOutsideSubset)
		}
		left, err := build(node.Left)
		if err != nil {
			return nil, err
		}
		right, err := build(node.Right)
		if err != nil {
			return nil, err
		}
		return &proto.LegacyExprNode{Op: op, Left: left, Right: right,
			ResultType: uint16(proto.LegacyTypeDouble), ResultBytes: 8, HasResult: true}, nil
	}
	tree, err := build(root)
	if err != nil {
		return nil, nil, err
	}
	if len(readCols) > 2 {
		sort.SliceStable(readCols[1:], func(i, j int) bool { return readCols[1+i].ColID < readCols[1+j].ColID })
	}
	encoded, err := proto.EncodeLegacyExprTree(tree)
	if err != nil {
		return nil, nil, err
	}
	return encoded, readCols, nil
}

func legacyGroupByColumn(cols []proto.LegacyGroupCol) bool {
	for _, col := range cols {
		if col.Flag == 0 {
			return true
		}
	}
	return false
}

// legacyTypeOf maps a 2.x TAOS_FIELD type id onto types.Type; the two agree
// on 1..10 (BOOL..NCHAR), and anything else reads as NULL.
func legacyTypeOf(t uint8) types.Type {
	if t >= 1 && t <= 10 {
		return types.Type(t)
	}
	return types.Null
}

// legacy2xSub is one vgroup leg of a 2.x projection result: a normal-table
// query has a single leg; a super-table fan-out has one per vnode group,
// streamed to completion in order exactly as the C client serializes its
// subquery results on the shared connection.
type legacy2xSub struct {
	vgroup  int32
	qhandle uint64
	done    bool
}

// Rows2x walks a 2.x projection result. Each Next pulls the buffered vnode
// block, fetching the next one when it runs out and advancing to the next
// vgroup leg when the current one completes. The vnode frees completed
// handles, and Close requests release for handles that are still active.
type legacy2xFetcher interface {
	QueryLegacy(context.Context, []byte) (proto.LegacyQueryRsp, error)
	FetchLegacy(context.Context, int32, uint64, bool) (proto.LegacyRetrieveRsp, error)
}

type Rows2x struct {
	show      *legacyShowRows
	conn      legacy2xFetcher
	subs      []legacy2xSub
	sub       int
	cols      []proto.LegacyQueryCol
	fields    []Field
	precision types.Precision
	// hiddenPrefix is the number of leading wire-only columns to omit from
	// rows whose SQL projection does not expose the GROUP BY key.
	hiddenPrefix int

	// merge switches iteration to the ordered super-table multi-way merge.
	merge *legacy2xMerge

	// seq switches iteration to the super-table LIMIT-only sequential form.
	seq *legacy2xSeq

	buf          []proto.LegacyTableRow
	row          int
	done         bool
	fetch        int
	err          error
	closed       bool
	delivered    int
	retryAttempt int
	retry        func(context.Context, int) (*Rows2x, error)
}

// Fetches is the number of FETCH requests issued so far. A result that spanned
// more server-side blocks than the initial query response carried shows up as
// a count above zero; it exists so callers can observe the block streaming.
func (r *Rows2x) Fetches() int { return r.fetch }

// Fields are the projected columns, ts first.
func (r *Rows2x) Fields() []Field { return r.fields }

// Precision is the timestamp unit of the source table.
func (r *Rows2x) Precision() types.Precision { return r.precision }

// Next advances to the next row, fetching more blocks as needed and rolling
// over completed vgroup legs.
func (r *Rows2x) Next(ctx context.Context) bool {
	if r.err != nil || r.closed {
		return false
	}
	if err := ctx.Err(); err != nil {
		return r.fail(ctx, err)
	}
	ok := r.next(ctx)
	if ok {
		r.delivered++
	}
	return ok
}

func (r *Rows2x) next(ctx context.Context) bool {
	if r.merge != nil {
		return r.nextMerged(ctx)
	}
	if r.seq != nil {
		return r.nextSeq(ctx)
	}
	for {
		if r.row+1 < len(r.buf) {
			r.row++
			return true
		}
		if r.done {
			return false
		}
		if r.show != nil {
			rsp, err := r.show.conn.ShowRows(ctx, r.show.handle)
			if err != nil {
				return r.fail(ctx, err)
			}
			r.fetch++
			r.done = rsp.Completed != 0
			if rsp.Rows == 0 && !r.done {
				// Profile SHOW may estimate rows from the connection count
				// even when no connections have queries or streams.
				r.err = r.releaseActive()
				r.done = true
				r.buf = nil
				r.row = -1
				return false
			}
			rows, err := proto.DecodeLegacyShowRows(rsp.Data, r.show.columns, rsp.Rows)
			if err != nil {
				return r.fail(ctx, err)
			}
			r.buf = r.buf[:0]
			for _, row := range rows {
				r.buf = append(r.buf, proto.LegacyTableRow(row))
			}
			r.row = -1
			continue
		}
		for r.sub < len(r.subs) && r.subs[r.sub].done {
			r.sub++
		}
		if r.sub >= len(r.subs) {
			r.done = true
			return false
		}
		s := &r.subs[r.sub]
		rsp, err := r.conn.FetchLegacy(ctx, s.vgroup, s.qhandle, false)
		if err != nil {
			return r.fail(ctx, err)
		}
		r.fetch++
		s.done = rsp.Completed != 0
		rows, _, err := proto.DecodeLegacyProjectionRows(rsp, r.cols)
		if err != nil {
			return r.fail(ctx, err)
		}
		if r.hiddenPrefix > 0 {
			for i, row := range rows {
				if len(row) < r.hiddenPrefix {
					return r.fail(ctx, fmt.Errorf("td: grouped row has %d columns, cannot omit %d hidden keys: %w", len(row), r.hiddenPrefix, Err2xWireFormat))
				}
				rows[i] = row[r.hiddenPrefix:]
			}
		}
		r.buf, r.row = rows, -1
	}
}

// legacy2xSeq is the sequential super-table LIMIT-only state: vgroup legs
// are issued one at a time, each with only the rows still missing from the
// SQL limit, mirroring how tscBuildQueryMsg shrinks the per-leg limit.
type legacy2xSeq struct {
	in proto.LegacyQueryInput
	// firstOffset is the SQL OFFSET the first leg's vnode applies; later
	// legs run with the offset already consumed.
	firstOffset int64
	vgs         []int32
	next        int
	vgroup      int32
	qhandle     uint64
	legDone     bool
	limit       int64
	emitted     int64
}

func (r *Rows2x) nextSeq(ctx context.Context) bool {
	s := r.seq
	if r.done {
		return false
	}
	for {
		if s.emitted >= s.limit {
			r.done = true
			r.buf = nil
			r.err = r.releaseActive()
			return false
		}
		if r.row+1 < len(r.buf) {
			r.row++
			s.emitted++
			return true
		}
		if s.next > 0 && !s.legDone {
			rsp, err := r.conn.FetchLegacy(ctx, s.vgroup, s.qhandle, false)
			if err != nil {
				return r.fail(ctx, err)
			}
			r.fetch++
			s.legDone = rsp.Completed != 0
			rows, _, err := proto.DecodeLegacyProjectionRows(rsp, r.cols)
			if err != nil {
				return r.fail(ctx, err)
			}
			r.buf, r.row = rows, -1
			continue
		}
		if s.next >= len(s.vgs) {
			r.done = true
			return false
		}
		vg := s.vgs[s.next]
		s.next++
		in := s.in
		in.VGroupId = vg
		in.Limit = s.limit - s.emitted
		in.Offset = s.firstOffset
		s.firstOffset = 0
		body, err := proto.EncodeLegacyQuery(in)
		if err != nil {
			return r.fail(ctx, err)
		}
		qr, err := r.conn.QueryLegacy(ctx, body)
		if err != nil {
			return r.fail(ctx, err)
		}
		s.vgroup, s.qhandle, s.legDone = vg, qr.QHandle, false
	}
}

// legacy2xMergeLeg is one vgroup stream's merge cursor: the per-subquery
// fetch is kept alive independently of the other legs.
type legacy2xMergeLeg struct {
	vgroup  int32
	qhandle uint64
	queue   []proto.LegacyTableRow
	done    bool
}

// legacy2xMerge is the ordered super-table state: every vgroup leg is
// individually sorted by its OP_Order plan, so the client pops the global
// extreme head row per step, then applies the SQL offset and limit.
type legacy2xMerge struct {
	legs    []legacy2xMergeLeg
	cols    []proto.LegacyQueryCol
	tsIdx   int
	desc    bool
	skip    int64
	limit   int64 // -1 for no SQL LIMIT
	emitted int64
}

func (r *Rows2x) nextMerged(ctx context.Context) bool {
	m := r.merge
	if r.done {
		return false
	}
	if err := ctx.Err(); err != nil {
		return r.fail(ctx, err)
	}
	if m.limit >= 0 && m.emitted >= m.limit {
		r.done = true
		r.buf = nil
		r.err = r.releaseActive()
		return false
	}
	for {
		if err := ctx.Err(); err != nil {
			return r.fail(ctx, err)
		}
		for i := range m.legs {
			l := &m.legs[i]
			for !l.done && len(l.queue) == 0 {
				rsp, err := r.conn.FetchLegacy(ctx, l.vgroup, l.qhandle, false)
				if err != nil {
					return r.fail(ctx, err)
				}
				r.fetch++
				l.done = rsp.Completed != 0
				rows, _, err := proto.DecodeLegacyProjectionRows(rsp, m.cols)
				if err != nil {
					return r.fail(ctx, err)
				}
				l.queue = append(l.queue, rows...)
			}
		}
		best := -1
		var bestTS int64
		for i := range m.legs {
			if len(m.legs[i].queue) == 0 {
				continue
			}
			row := m.legs[i].queue[0]
			ts, err := legacy2xMergeTs(row, m.tsIdx)
			if err != nil {
				return r.fail(ctx, err)
			}
			if best < 0 {
				best, bestTS = i, ts
				continue
			}
			if (m.desc && ts > bestTS) || (!m.desc && ts < bestTS) {
				best = i
				bestTS = ts
			}
		}
		if best < 0 {
			r.done = true
			return false
		}
		row := m.legs[best].queue[0]
		m.legs[best].queue = m.legs[best].queue[1:]
		if m.skip > 0 {
			m.skip--
			continue
		}
		m.emitted++
		r.buf, r.row = []proto.LegacyTableRow{row}, 0
		return true
	}
}

func legacy2xMergeTs(row proto.LegacyTableRow, index int) (int64, error) {
	if index < 0 || index >= len(row) {
		return 0, fmt.Errorf("td: ordered fan-out row has %d columns, timestamp index %d: %w", len(row), index, Err2xWireFormat)
	}
	ts, ok := row[index].(int64)
	if !ok {
		return 0, fmt.Errorf("td: ordered fan-out row has non-timestamp sort key %T: %w", row[index], Err2xWireFormat)
	}
	return ts, nil
}

// Values returns the current row: values follow Fields order, with NULL
// columns as nil. The slice is the stored row; do not mutate it.
func (r *Rows2x) Values() []any {
	if r.row < 0 || r.row >= len(r.buf) {
		return nil
	}
	return r.buf[r.row]
}

// Err is why iteration stopped: nil once the result ended on its own.
func (r *Rows2x) Err() error {
	if r.err != nil {
		return r.err
	}
	if r.closed {
		return ErrClosed
	}
	return nil
}

// fail records an iteration error and releases any query handles that were
// still active when FETCH, query dispatch, or block decoding failed.
func (r *Rows2x) fail(ctx context.Context, err error) bool {
	r.err = err
	cleanupErr := r.releaseActive()
	if cleanupErr != nil {
		r.err = errors.Join(err, cleanupErr)
	}
	if cleanupErr == nil && ctx.Err() == nil && r.delivered == 0 && r.retry != nil &&
		r.retryAttempt < legacy2xQueryRetryLimit && legacy2xQueryRetryable(err) {
		fetches := r.fetch
		nextAttempt := r.retryAttempt + 1
		next, retryErr := r.retry(ctx, nextAttempt)
		if retryErr == nil && next != nil {
			*r = *next
			r.fetch += fetches
			r.retryAttempt = nextAttempt
			return r.next(ctx)
		}
		if retryErr != nil {
			r.err = errors.Join(err, retryErr)
		}
	}
	return false
}

// Close ends iteration and releases any vnode handles that did not complete.
// It also discards prefetched fan-out rows. Close is safe to call twice; a
// release failure is returned and remains available through Err.
func (r *Rows2x) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.buf = nil
	// Drop buffered fan-out rows immediately; a caller may close after
	// reading only a prefix of a large result and should not retain every
	// already-fetched row until the Rows2x object is garbage-collected.
	if r.merge != nil {
		for i := range r.merge.legs {
			r.merge.legs[i].queue = nil
		}
	}
	// releaseActive must run before merge/seq are cleared: those structures
	// contain the handles for fan-out and sequential queries.
	err := r.releaseActive()
	r.done = true
	if err != nil {
		r.err = errors.Join(r.err, err)
		return err
	}
	r.merge = nil
	r.seq = nil
	return nil
}

func (r *Rows2x) releaseActive() error {
	if r.show != nil {
		show := r.show
		r.show = nil
		if r.done || show.handle == 0 {
			return nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return show.conn.FreeShow(ctx, show.handle)
	}
	var active []legacy2xSub
	seen := make(map[[2]uint64]struct{})
	add := func(s legacy2xSub) {
		if s.done || s.qhandle == 0 {
			return
		}
		key := [2]uint64{uint64(uint32(s.vgroup)), s.qhandle}
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		active = append(active, s)
	}
	for _, s := range r.subs {
		add(s)
	}
	if r.seq != nil && !r.seq.legDone && r.seq.qhandle != 0 {
		add(legacy2xSub{vgroup: r.seq.vgroup, qhandle: r.seq.qhandle})
	}
	if r.merge != nil {
		for _, leg := range r.merge.legs {
			add(legacy2xSub{vgroup: leg.vgroup, qhandle: leg.qhandle, done: leg.done})
		}
	}
	r.subs, r.seq, r.merge = nil, nil, nil
	if len(active) == 0 {
		return nil
	}
	if r.conn == nil {
		return fmt.Errorf("td: release query handles: %w", ErrClosed)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var result error
	for _, s := range active {
		if ctx.Err() != nil {
			return errors.Join(result, ctx.Err())
		}
		if _, err := r.conn.FetchLegacy(ctx, s.vgroup, s.qhandle, true); err != nil {
			result = errors.Join(result, fmt.Errorf("td: release vgroup %d query: %w", s.vgroup, err))
			var rpcErr *proto.LegacyRPCError
			if !errors.As(err, &rpcErr) {
				return result // Do has already discarded a failed transport stream.
			}
		}
	}
	return result
}
