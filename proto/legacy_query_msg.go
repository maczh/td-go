package proto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
)

// LegacyQueryInput describes the minimal 2.x vnode projection query:
// select <cols> from <table> [where ts range and/or column/tag conditions]
// [order] [limit/offset]. It mirrors the sections tscBuildQueryMsg serializes
// for a single-table TSDB_FUNC_PRJ plan plus the super-table tag sections;
// anything beyond that (group-by, fill, tsBuf rows, UDFs, second-stage
// output) is fixed to the empty form. Column conditions ride the colCond
// expr-tree blob between tableCols and the expression blocks; tag columns and
// their tagCond blob follow the STableIdInfo block.
type LegacyQueryInput struct {
	VGroupId int32
	UID      uint64
	TID      int32
	Cols     []LegacyQueryCol
	SQL      string

	// Skey/Ekey bound the scan window. The Set flags distinguish an explicit
	// epoch-zero bound from the zero-value meaning of an unbounded endpoint.
	Skey    int64
	Ekey    int64
	SkeySet bool
	EkeySet bool
	// TzOffsetSeconds is the SInterval.tz timezone offset the C client embeds.
	TzOffsetSeconds int32
	// Order is the wire order flag (TSDB_ORDER_ASC=1, TSDB_ORDER_DESC=2);
	// OrderColId selects the ts column (0).
	Order      int16
	OrderColId int16
	// RowScan marks a row-function plan (diff/csum/mavg): the vnode scans with
	// OP_RowDataScan instead of OP_TableScan.
	RowScan bool
	// TimeWindowInterpo mirrors timeWindowInterpoRequired: the plan holds
	// TWA/INTERP/ELAPSED and the vnode must interpolate window edge rows.
	TimeWindowInterpo bool
	// Limit/Offset are the SQL semantics: 0 means "no limit" (wire -1).
	Limit  int64
	Offset int64
	// OrderBy marks an explicit ORDER BY ts clause: the super-table fan-out
	// plan inserts OP_Order between the projection and the limit operator so
	// each vnode pre-sorts its partial stream for the client merge. Single
	// table plans never carry it (captured child DESC+LIMIT has [OP_Project,
	// OP_Limit] only).
	OrderBy bool
	// IncludeTbname adds the tbname pseudo-column as the first output
	// expression (super-table scan): one SQueryTableMsg per vgroup carries it
	// and the vnode materializes the column in the fetch payload.
	IncludeTbname bool
	// StableScan marks the message as a super-table fan-out subquery: the
	// vnode receives SUBQUERY|STABLE_QUERY in queryType instead of the
	// single-table TABLE_QUERY form.
	StableScan bool
	// ReadCols is an explicit tableCols section (used by the wire goldens);
	// when nil the encoder derives it: ts first, then every non-tag projected
	// column (an aggregate contributes its operand column), plus FilterCols.
	ReadCols []LegacyQueryCol
	// FilterCols are columns only the ColCond filter references, appended to
	// the derived tableCols read set.
	FilterCols []LegacyQueryCol
	// ColCond is the serialized condition tree (EncodeLegacyExprTree) pushed
	// to the vnode; empty means no column filter.
	ColCond []byte
	// TagCols are the tag columns the C client lists in the numOfTags section
	// (between the STableIdInfo block and the tagCond blob): every tag that is
	// projected or filtered, in expression order.
	TagCols []LegacyQueryCol
	// TagCond is the expr-tree blob filtering on tag column ids; written
	// after TagCols, empty means no tag filter.
	TagCond []byte
	// Aggregate marks a selectivity-function plan: the queryType loses
	// PROJECTION_QUERY and gains STABLE_SUBQUERY on the fan-out form.
	Aggregate bool
	// GroupByColumn marks tscSQLParser's groupbyColumn flag. It is distinct
	// from numOfGroupCols: vnode uses it to select the column-group operator.
	GroupByColumn bool
	// Window carries the INTERVAL/SESSION time-window attributes; nil means
	// the plan has no window. In 2.6 the second INTERVAL argument is the
	// offset and SLIDING is a separate clause (sliding defaults to interval).
	Window *LegacyQueryWindow
	// StateWindow selects OP_StateWindow in the execution plan. GroupCols
	// carries the state column's schema ID and table column index.
	StateWindow    bool
	GroupCols      []LegacyGroupCol
	GroupOrderType int16
	// PrevResult holds the serialized first-round result for a multi-round query.
	PrevResult []byte
	// FillType is the wire TSDB_FILL_* code (NULL=1, SET_VALUE=2, PREV=4,
	// NEXT=5); 0 keeps the plan unfilled. A filled window plan appends
	// OP_Fill to the operator array and carries one be64 fill value per
	// stage-one output expression (captured wts/08..12).
	FillType int16
	// FillVals holds one entry per output expression, already converted the
	// way the C parser stores them in the int64 fillVal array: NULL fill
	// uses the typed null sentinel (INT64_MIN for BIGINT), VALUE uses the
	// SQL literal, PREV/NEXT stay zero.
	FillVals []int64
}

// LegacyQueryWindow mirrors SInterval plus the SSessionWindow tail of
// SQueryTableMsg. Interval/Sliding/Offset are tick counts for the database
// precision and their Unit bytes the trailing duration letters ('s', 'm', …);
// a session query sets only SessionGap and leaves the interval side zero.
type LegacyQueryWindow struct {
	Interval     int64
	IntervalUnit byte
	Sliding      int64
	SlidingUnit  byte
	Offset       int64
	OffsetUnit   byte
	SessionGap   int64
}

// LegacyGroupCol is one SColIndex appended after table metadata for GROUP BY
// and STATE_WINDOW plans.
type LegacyGroupCol struct {
	ColID  int16
	ColIdx int16
	Flag   int16
	Name   string
}

// LegacyQueryCol is one projected column: the same entry is written to the
// tableCols section and to the expression block. Tag columns appear in the
// expression (and tagCols) section only, selected with TSDB_COL_TAG, and a
// negative ColID selects the tbname pseudo-column.
type LegacyQueryCol struct {
	ColID int16
	Type  int16
	Bytes int32
	// ColIndex overrides the expression's source index. Scalar expressions
	// carry an intermediate ColID and preserve their primary-key source index.
	ColIndex    int16
	ColIndexSet bool
	// ScalarExpr is the serialized exprTreeToBinary payload carried as a
	// BINARY parameter by TSDB_FUNC_SCALAR_EXPR.
	ScalarExpr []byte
	// TagIndex is the column's relative position in the complete stable tag
	// schema. It differs from its position in the query's projected TagCols.
	TagIndex int16
	// Tag marks a super-table tag column: the expression becomes a TSDB_FUNC_
	// TAGPRJ node with the tag flag, mirroring how the C client projects city.
	Tag bool
	// Agg makes the expression a selectivity function (Fn: TSDB_FUNC_COUNT or
	// TSDB_FUNC_SUM): Type/Bytes describe the result (BIGINT/8, DOUBLE/8),
	// ColType/ColBytes the operand column the vnode reads.
	Agg bool
	// GroupKey marks the internal projection inserted by the C planner for a
	// GROUP BY normal column; it carries the projection parameter that limits
	// the grouped output column.
	GroupKey bool
	Fn       int16
	ColType  int16
	ColBytes int32
	// ParamD is the DOUBLE tVariant argument of percentile/apercentile.
	ParamD float64
	// ParamD2 is the second DOUBLE tVariant (start, step) of leastsquares.
	ParamD2 float64
	// RowInterBytes overrides the interResult width for the auto TS_DUMMY
	// expression (8 for diff/csum, 0 for mavg).
	RowInterBytes int32
	// ParamK is the row count of TSDB_FUNC_TOP/TSDB_FUNC_BOTTOM, serialized
	// and the row function window of TSDB_FUNC_MAVG; diff's optional ratio
	// argument rides here too (0 when the SQL omits it)
	// as the BIGINT tVariant param[0] the vnode's heap is sized with.
	ParamK int64
	// ParamK2 is derivative's second BIGINT tVariant: the ignore-change flag
	// (0/1) stored after the delta.
	ParamK2 int64
	// StateOper is state_count/state_duration's comparison-operator BINARY
	// tVariant (param[0], "ge" ...): nType 8, nLen = len, zero union; the C
	// client appends the raw string bytes after the last expression block.
	StateOper string
	// StateThresh is the state function's threshold param[1]: a BIGINT tVariant
	// when StateThreshInt, otherwise a DOUBLE one (mirroring the SQL literal).
	StateThreshI   int64
	StateThreshF   float64
	StateThreshInt bool
	// StateUnitTicks is state_duration's third BIGINT param: the default
	// duration unit in database ticks.
	StateUnitTicks int64
	// ResColZero pins the expression's resColId to 0: the state plan's ts
	// projection is a real output field, not a numbered intermediate.
	ResColZero bool
	// Raw makes a Binary/NChar fetch cell decode to the stride bytes verbatim
	// instead of a VARSTR string: the super-table fan-out partials of
	// avg/min/max/first/last carry SAvgInfo, value+DATA_SET_FLAG and
	// value+SFirstLastInfo structs written directly into the cell.
	Raw bool
}

const (
	// legacyQueryFixedLen is SQueryTableMsg.tableCols per the 2.6.0.12 DWARF.
	legacyQueryFixedLen  = 233
	legacyColumnInfoLen  = 18  // wire SColumnInfo: colId, type, bytes (u16 BE each), then zero flist
	legacyExprBlockLen   = 752 // wire sizeof(SSqlExpr)
	legacyTableIdInfoLen = 20  // wire STableIdInfo: uid(8) tid(4) key(8)
	// Stable GROUP BY's C client reserves the 454-byte tail of SGroupbyExpr
	// after the variable 71-byte descriptors (captured 2.6.0.12).
	legacyStableGroupTailLen = 454
	legacyQueryTLVLen        = 16 // META_VERSION TLV (10B) + END_MARK TLV (6B)
	legacyQueryVer           = "2.6.0.12"
	legacyQueryTypeTablePrj  = 0x08 | 0x40        // TSDB_QUERY_TYPE_TABLE_QUERY|PROJECTION_QUERY
	legacyQueryTypeStablePrj = 0x02 | 0x10 | 0x40 // SUBQUERY|STABLE_QUERY|PROJECTION_QUERY (fan-out per vgroup)
	// An ordered super-table projection fans out through
	// tscCreateSTableSubquery, which also tags the message
	// TSDB_QUERY_TYPE_STABLE_SUBQUERY (0x04).
	legacyQueryTypeStableSub = 0x04
	// Selectivity-function plans drop PROJECTION_QUERY; the fan-out form adds
	// STABLE_SUBQUERY (the mnode merges the per-vgroup partial results).
	legacyQueryTypeTableAgg  = 0x08
	legacyQueryTypeStableAgg = 0x02 | 0x04 | 0x10
	// Exported aliases so the td layer can plan partial-merge columns.
	LegacyFuncMode            = legacyFuncMode
	LegacyFuncHyperLogLog     = legacyFuncHll
	LegacyFuncPercentile      = legacyFuncPercentile
	LegacyFuncAPerct          = legacyFuncAPerct
	LegacyFuncLeastSquares    = legacyFuncLeastSqr
	LegacyFuncRate            = legacyFuncRate
	LegacyFuncIRate           = legacyFuncIRate
	LegacyFuncDerivative      = legacyFuncDerivative
	LegacyFuncStateCount      = legacyFuncStateCount
	LegacyFuncStateDuration   = legacyFuncStateDuration
	LegacyFuncScalarExpr      = legacyFuncScalarExpr
	LegacyFuncPrj             = legacyFuncPrj
	LegacyFuncDiff            = legacyFuncDiff
	LegacyFuncCsum            = legacyFuncCsum
	LegacyFuncMavg            = legacyFuncMavg
	LegacyFuncElapsed         = legacyFuncElapsed
	LegacyFuncTsDummy         = legacyFuncTsDummy
	LegacyFuncStddev          = legacyFuncStddev
	LegacyFuncStddevDst       = legacyFuncStddevDst
	LegacyFuncTag             = legacyFuncTag
	LegacyFuncSpread          = legacyFuncSpread
	LegacyFuncTwa             = legacyFuncTwa
	LegacyFuncAvg             = legacyFuncAvg
	LegacyFuncLastRow         = legacyFuncLastRow
	LegacyFuncMax             = legacyFuncMax
	LegacyFuncMin             = legacyFuncMin
	LegacyFuncFirstDst        = legacyFuncFirstDst
	LegacyFuncLastDst         = legacyFuncLastDst
	LegacyFuncTop             = legacyFuncTop
	LegacyFuncBottom          = legacyFuncBottom
	LegacyFuncTs              = legacyFuncTs
	legacyFuncCount           = 0  // TSDB_FUNC_COUNT
	legacyFuncSum             = 1  // TSDB_FUNC_SUM
	legacyFuncAvg             = 2  // TSDB_FUNC_AVG
	legacyFuncStddev          = 5  // TSDB_FUNC_STDDEV: single-table final form
	legacyFuncStddevDst       = 27 // TSDB_FUNC_STDDEV_DST: second-round super-table partial
	legacyFuncSpread          = 13 // TSDB_FUNC_SPREAD: same id in the fan-out partial
	legacyFuncTwa             = 14 // TSDB_FUNC_TWA: single-table only (2.6 bars it on stables)
	legacyFuncMin             = 3  // TSDB_FUNC_MIN
	legacyFuncMax             = 4  // TSDB_FUNC_MAX
	legacyFuncFirst           = 8  // TSDB_FUNC_FIRST, single-table form
	legacyFuncLast            = 9  // TSDB_FUNC_LAST, single-table form
	legacyFuncLastRow         = 10 // TSDB_FUNC_LAST_ROW: single-stage selectivity, no reverse scan
	legacyFuncFirstDst        = 25 // TSDB_FUNC_FIRST_DST: stable fan-out partial form
	legacyFuncLastDst         = 26 // TSDB_FUNC_LAST_DST: stable fan-out partial form
	legacyFuncTop             = 11 // TSDB_FUNC_TOP: k rows via the STopBotInfo partial
	legacyFuncBottom          = 12 // TSDB_FUNC_BOTTOM
	legacyFuncTs              = 16 // TSDB_FUNC_TS: the per-pair ts column top/bottom project
	legacyFuncMode            = 40 // TSDB_FUNC_MODE: stable plans use a BINARY frequency-table partial
	legacyFuncHll             = 50 // TSDB_FUNC_HYPERLOGLOG: single-table final form; stables take the 0x16 multi-round BINARY-partial plan
	legacyFuncPercentile      = 6  // TSDB_FUNC_PERCT: single-table final form (2.6 bars it on stables)
	legacyFuncAPerct          = 7  // TSDB_FUNC_APERCT: same
	legacyFuncLeastSqr        = 15 // TSDB_FUNC_LEASTSQR: single-table final form (2.6 bars it on stables)
	legacyFuncRate            = 29 // TSDB_FUNC_RATE: selectivity single-row DOUBLE on sub/normal tables; stables take the 0x16 multi-round
	legacyFuncIRate           = 30 // TSDB_FUNC_IRATE: same with the precision BIGINT param
	legacyFuncDerivative      = 32 // TSDB_FUNC_DERIVATIVE: row function, delta+ignore BIGINT params
	legacyFuncStateCount      = 42 // TSDB_FUNC_STATE_COUNT: row function, two PRJ exprs prepended
	legacyFuncStateDuration   = 43 // TSDB_FUNC_STATE_DURATION: same with the unit-tick BIGINT param
	legacyFuncDiff            = 24 // TSDB_FUNC_DIFF: row function, one output per input row
	legacyFuncCsum            = 33 // TSDB_FUNC_CSUM: row function
	legacyFuncMavg            = 34 // TSDB_FUNC_MAVG: row function with an int window param
	legacyFuncElapsed         = 37 // TSDB_FUNC_ELAPSED: selectivity form returning one row
	legacyFuncTsDummy         = 17 // TSDB_FUNC_TS_DUMMY: the ts column auto-prepended to row-function plans
	legacyFuncScalarExpr      = 23 // TSDB_FUNC_SCALAR_EXPR: serialized arithmetic expression
	legacyFuncPrj             = 21 // TSDB_FUNC_PRJ
	legacyFuncTagPrj          = 22 // TSDB_FUNC_TAGPRJ: tbname pseudo-column and real tag columns
	legacyOpProject           = 7  // OP_Project
	legacyOpAggregate         = 6  // OP_Aggregate, single-table selectivity plan
	legacyOpGroupBy           = 8  // OP_Groupby, normal-column GROUP BY
	legacyOpMultiTableAgg     = 14 // OP_MultiTableAggregate, stable fan-out in the trailing operator array
	legacyOpDataBlocksOptScan = 2  // OP_DataBlocksOptScan, the tableScanOperator when the scan is reversed
	legacyOpRowDataScan       = 3  // OP_RowDataScan, the tableScanOperator for row-function plans
	legacyOpLimit             = 9  // OP_Limit, required for the server to honor limit/offset
	legacyOpOrder             = 25 // OP_Order, the fan-out per-vnode presort for the client merge
	legacyOpTimeWindow        = 11 // OP_TimeWindow, the single operator of an INTERVAL plan
	legacyOpSessionWindow     = 12 // OP_SessionWindow, the single operator of a SESSION plan
	legacyOpStateWindow       = 22 // OP_StateWindow, state-value grouping in 2.6
	legacyOpFill              = 13 // OP_Fill, appended when the window plan has FILL
	// legacyOpStableTimeWindow is OP_MultiTableTimeInterval, the single
	// operator of a stable INTERVAL fan-out leg (captured sw/00).
	legacyOpStableTimeWindow = 15
	legacyFuncTagDummy       = 18 // TSDB_FUNC_TAG_DUMMY: tbname inside a window plan
	legacyFuncTag            = 20 // TSDB_FUNC_TAG: hidden tag key in grouped stable results
	// legacyDataSetFlag is 2.x's DATA_SET_FLAG (sizeof ','): the vnode writes
	// it beside an aggregate partial result to mark the value as set
	// (non-NULL). Observed live in the stable fan-out interResult regions of
	// sum/min/max on 2.6.0.12.
	legacyDataSetFlag = int32(',')
)

var ErrBadLegacyGroupColumn = errors.New("proto: invalid legacy group column")

// EncodeLegacyQuery serializes an SQueryTableMsg exactly as the 2.6.0.12 C
// client does on the wire (verified byte-for-byte against a tcpdump capture of
// `select * from tdgo_ins.d3;`, see testdata/legacy_query_select.bin).
func EncodeLegacyQuery(in LegacyQueryInput) ([]byte, error) {
	// Bound every variable section before deriving int offsets. This keeps the
	// multiplications below safe on both 32-bit and 64-bit platforms and avoids
	// narrowing oversized section counts into the wire fields.
	if len(in.Cols) > math.MaxUint16 || len(in.GroupCols) > math.MaxUint16 ||
		len(in.FilterCols) > int(LegacyQueryBodyLimit)/legacyColumnInfoLen ||
		len(in.Cols) > int(LegacyQueryBodyLimit)/legacyExprBlockLen ||
		len(in.TagCols) > int(LegacyQueryBodyLimit)/legacyColumnInfoLen ||
		len(in.GroupCols) > int(LegacyQueryBodyLimit)/71 ||
		len(in.ColCond) > int(LegacyQueryBodyLimit) || len(in.TagCond) > int(LegacyQueryBodyLimit) ||
		len(in.PrevResult) > int(LegacyQueryBodyLimit) {
		return nil, fmt.Errorf("proto: legacy query section exceeds 16 MiB or wire count limit")
	}
	if len(in.Cols) == 0 {
		return nil, fmt.Errorf("proto: legacy query needs at least one column")
	}
	if in.StateWindow {
		if in.Window != nil || in.FillType != 0 || in.StableScan {
			return nil, fmt.Errorf("proto: legacy state-window plan requires a single table without another window or fill")
		}
		if len(in.GroupCols) != 1 {
			return nil, fmt.Errorf("proto: legacy state-window query needs exactly one group column")
		}
		if in.GroupOrderType != 0 && in.GroupOrderType != 1 {
			return nil, fmt.Errorf("proto: legacy state-window group order must be ascending")
		}
	}
	if len(in.GroupCols) > 0 && in.GroupOrderType != 0 && in.GroupOrderType != 1 && in.GroupOrderType != 2 {
		return nil, fmt.Errorf("%w: order type %d is invalid", ErrBadLegacyGroupColumn, in.GroupOrderType)
	}
	for _, group := range in.GroupCols {
		if group.ColID < 0 || group.ColIdx < 0 {
			return nil, fmt.Errorf("%w: indexes must be non-negative", ErrBadLegacyGroupColumn)
		}
		if len(group.Name) > 64 {
			return nil, fmt.Errorf("%w: name too long: %d", ErrBadLegacyGroupColumn, len(group.Name))
		}
		if strings.IndexByte(group.Name, 0) >= 0 {
			return nil, fmt.Errorf("%w: name contains NUL", ErrBadLegacyGroupColumn)
		}
	}
	if len(in.SQL) > 1<<20 {
		return nil, fmt.Errorf("proto: legacy query sql too long: %d", len(in.SQL))
	}
	readCols := in.ReadCols
	if readCols == nil {
		// Tag columns are not part of the vnode read set; an aggregate
		// contributes its operand column (the C client always reads ts too).
		readCols = append(readCols, LegacyQueryCol{ColID: 0, Type: int16(LegacyTypeTime), Bytes: 8})
		for _, c := range in.Cols {
			if c.Tag {
				continue
			}
			if c.Agg {
				readCols = append(readCols, LegacyQueryCol{ColID: c.ColID, Type: c.ColType, Bytes: c.ColBytes})
			}
			if !c.Agg {
				if !c.Tag && c.Fn != 0 { // row function reads its operand schema column
					readCols = append(readCols, LegacyQueryCol{ColID: c.ColID, Type: c.ColType, Bytes: c.ColBytes})
				} else {
					readCols = append(readCols, c)
				}
			}
		}
		readCols = append(readCols, in.FilterCols...)
		seen := map[int16]bool{}
		filtered := readCols[:0]
		for _, c := range readCols {
			if !seen[c.ColID] {
				seen[c.ColID] = true
				filtered = append(filtered, c)
			}
		}
		readCols = filtered
	}
	if len(readCols) > int(LegacyQueryBodyLimit)/legacyColumnInfoLen {
		return nil, fmt.Errorf("proto: too many legacy query read columns: %d", len(readCols))
	}
	n := len(readCols)
	// The output expression list is the projection plus the tbname
	// pseudo-column (super-table scans only); tableCols is the read set.
	exprs := in.Cols
	if in.IncludeTbname {
		tb := LegacyQueryCol{ColID: -1, Type: int16(LegacyTypeBinary), Bytes: 195}
		if in.Window != nil && len(in.Cols) > 0 {
			// addPrimaryTsColumnForTimeWindowQuery prepends the window ts
			// expression after the tbname projection was added, so a window
			// plan orders the expressions [ts, tbname, ...] (captured sw/16).
			exprs = append([]LegacyQueryCol{in.Cols[0], tb}, in.Cols[1:]...)
		} else {
			exprs = append([]LegacyQueryCol{tb}, in.Cols...)
		}
	}
	if len(exprs) > math.MaxUint16 {
		return nil, fmt.Errorf("proto: too many legacy query output expressions: %d", len(exprs))
	}
	hasTagExpr := false
	for _, c := range in.Cols {
		if c.Tag {
			hasTagExpr = true
		}
	}
	limit := in.Limit
	if limit == 0 {
		limit = -1
	}
	// SQueryAttr.topBotQuery: any top/bottom output expression marks the plan
	// (both the single-table and the fan-out form, live capture q0/q6).
	topBot := false
	for _, c := range in.Cols {
		if c.Agg && (c.Fn == legacyFuncTop || c.Fn == legacyFuncBottom) {
			topBot = true
		}
	}
	// 2.x's SQL grammar rejects OFFSET without LIMIT (syntax error 534), so the
	// C planner can never build an OP_Limit with an unset limit.
	if in.Offset > 0 && in.Limit <= 0 {
		return nil, fmt.Errorf("proto: legacy query offset requires a limit")
	}
	// createExecOperatorPlan for a plain projection: OP_Project, plus OP_Order
	// for an ordered super-table fan-out and OP_Limit when a limit/offset is
	// set (captured stable ORDER BY ts [LIMIT] plans carry [7, 25, 9]).
	numOps := 1
	opOrder := in.OrderBy && in.StableScan && !in.Aggregate
	if opOrder {
		numOps++
	}
	// createExecOperatorPlan appends OP_Fill inside the INTERVAL branch only:
	// SESSION and the super-table fan-out never carry it (captured wts/08).
	opFill := in.Window != nil && in.Window.SessionGap == 0 && !in.StableScan && in.FillType != 0
	if opFill {
		numOps++
	}
	if in.Limit > 0 || in.Offset > 0 {
		numOps++
	}
	// section starts follow the client build cursor: tableCols, colCond,
	// numOfOutput SSqlExpr blocks, one STableIdInfo, the tagCols section and
	// tagCond blob (doSerializeTableInfo), the operator array, SQL, TLVs.
	offCols := legacyQueryFixedLen
	offCond := offCols + n*legacyColumnInfoLen
	offExpr := offCond + len(in.ColCond)
	// tscAdjustSqlExpr moves each state function's BINARY operator string to
	// the end of the expression region (captured stg6/q0: "ge" right before
	// the STableIdInfo block).
	stateOperLen := 0
	scalarExprLen := 0
	scalarExprCount := 0
	for _, c := range exprs {
		if !c.Agg && (c.Fn == legacyFuncStateCount || c.Fn == legacyFuncStateDuration) {
			if len(c.StateOper) > int(LegacyQueryBodyLimit)-stateOperLen {
				return nil, fmt.Errorf("proto: legacy state operator section exceeds 16 MiB")
			}
			stateOperLen += len(c.StateOper)
		}
		if len(c.ScalarExpr) > 0 {
			if len(c.ScalarExpr) > int(LegacyQueryBodyLimit)-scalarExprLen {
				return nil, fmt.Errorf("proto: scalar expression section exceeds 16 MiB")
			}
			scalarExprLen += len(c.ScalarExpr)
			scalarExprCount++
		}
	}
	if scalarExprCount > 1 {
		return nil, fmt.Errorf("proto: multiple scalar expression parameters are outside the captured 2.6 subset")
	}
	offTableId := offExpr + len(exprs)*legacyExprBlockLen + stateOperLen + scalarExprLen
	// tscBuildQueryMsg writes the int64 fillVal array between the table info
	// block and the tag column list whenever fillType != TSDB_FILL_NONE
	// (captured wts/08: [0, INT64_MIN] for fill(NULL) over a count column).
	fillValLen := 0
	if in.FillType != 0 {
		if len(in.FillVals) != len(exprs) {
			return nil, fmt.Errorf("proto: legacy query fill values need one entry per output expression")
		}
		fillValLen = 8 * len(exprs)
	}
	offGroup := offTableId + legacyTableIdInfoLen
	groupLen := len(in.GroupCols) * 71 // int16 colId/index/flag + 65-byte name
	if in.StableScan && len(in.GroupCols) > 0 {
		groupLen += legacyStableGroupTailLen
	}
	offFillVals := offGroup + groupLen
	offTagCols := offFillVals + fillValLen
	offTagCond := offTagCols + len(in.TagCols)*legacyColumnInfoLen
	offPrevResult := offTagCond + len(in.TagCond)
	// Reserve the operator array, SQL, and TLV before sizing the previous
	// result. Apply the same uncompressed body limit as QueryLegacy.
	fixedSize := int64(offPrevResult) + int64(numOps)*4 + int64(len(in.SQL)) +
		legacyQueryTLVLen
	if int64(len(in.PrevResult)) > LegacyQueryBodyLimit-fixedSize {
		return nil, fmt.Errorf("proto: legacy query body exceeds 16 MiB (previous result: %d bytes)", len(in.PrevResult))
	}
	offOperator := offPrevResult + len(in.PrevResult)
	offSQL := offOperator + 4*numOps
	// tscBuildQueryMsg copies strlen(sql) bytes without a NUL terminator.
	offTLV := offSQL + len(in.SQL)
	total := offTLV + legacyQueryTLVLen
	if int64(total) > LegacyQueryBodyLimit {
		return nil, fmt.Errorf("proto: legacy query body exceeds 16 MiB (%d bytes)", total)
	}

	b := make([]byte, total)
	be16 := func(o int, v int16) { binary.BigEndian.PutUint16(b[o:], uint16(v)) }
	be32 := func(o int, v int64) { binary.BigEndian.PutUint32(b[o:], uint32(v)) }
	be64 := func(o int, v int64) { binary.BigEndian.PutUint64(b[o:], uint64(v)) }

	binary.BigEndian.PutUint32(b[0:], uint32(total)) // SMsgHead.len
	binary.BigEndian.PutUint32(b[4:], uint32(in.VGroupId))
	b[8] = 1 // extend: enables the schema-version TLV tail
	copy(b[9:21], legacyQueryVer)
	if in.StableScan {
		b[21] = 1 // stableQuery
	}
	if in.GroupByColumn {
		b[24] = 1 // groupbyColumn
	}
	if in.StateWindow {
		b[34] = 1 // stateWindow
	}
	if topBot {
		b[22] = 1 // topBotQuery
	}
	if in.IncludeTbname || hasTagExpr {
		b[25] = 1 // hasTagResults: tags are materialized per row in the output
	}
	if in.TimeWindowInterpo {
		b[26] = 1 // timeWindowInterpo: the plan interpolates the window edge rows
	}
	if in.Aggregate && in.Window == nil {
		b[30] = 1 // simpleAgg: the plan is selectivity functions only
	}
	// tscNeedReverseScan applies to windowed plans too (captured ivg3/rq2):
	// last() wants the DESC block order, first() the opposite one when the
	// query already scans DESC.
	for _, c := range in.Cols {
		if !c.Agg {
			continue
		}
		if in.StableScan && c.Fn == legacyFuncStddevDst {
			b[28] = 1 // stabledev: vnode initializes its mean parameters
		}
		if (c.Fn == legacyFuncLast || c.Fn == legacyFuncLastDst) && in.Order != in.lastScanOrder() {
			b[33] = 1
		}
		if (c.Fn == legacyFuncFirst || c.Fn == legacyFuncFirstDst) && in.Order == 2 {
			b[33] = 1
		}
	}
	skey, ekey := in.Skey, in.Ekey
	if !in.SkeySet && skey == 0 {
		skey = -1 << 63
	}
	if !in.EkeySet && ekey == 0 {
		ekey = 1<<63 - 1
	}
	if in.Order == 2 { // TSDB_ORDER_DESC: tsc hands the vnode (high, low]
		skey, ekey = ekey, skey
	}
	be64(35, skey)
	be64(43, ekey)
	be64(51, -1<<63) // range: interval-only window, inactive
	be64(59, -1<<63)
	be32(67, 1) // numOfTables
	be16(71, in.Order)
	be16(73, in.OrderColId)
	be16(75, int16(n))
	binary.BigEndian.PutUint32(b[77:], uint32(in.TzOffsetSeconds)) // SInterval.tz
	if w := in.Window; w != nil {
		// SInterval sits @77..108: tz i32, then the three unit chars @81..83
		// (padding @84) and interval/sliding/offset i64s @85/93/101; the
		// SSessionWindow tail follows at gap @109 and primaryColId @117.
		b[81] = w.IntervalUnit
		b[82] = w.SlidingUnit
		b[83] = w.OffsetUnit
		be64(85, w.Interval)
		be64(93, w.Sliding)
		be64(101, w.Offset)
		be64(109, w.SessionGap)
		// sw.primaryColId = PRIMARYKEY_TIMESTAMP_COL_INDEX = 0 stays zero.
	} else {
		// interval units/intervals @81..108 and sliding window @109..124 stay
		// zero (sliding defaults to the whole window, primaryColId=0).
	}
	// tagCondLen@125 numOfGroupCols@133 orderByIdx@135
	// groupOrderType@137 vgroupLimit@139 prjOrder@147: zero.
	binary.BigEndian.PutUint32(b[125:], uint32(len(in.TagCond))) // tagCondLen
	binary.BigEndian.PutUint32(b[129:], uint32(len(in.ColCond))) // colCondLen
	binary.BigEndian.PutUint16(b[133:], uint16(len(in.GroupCols)))
	groupOrder := in.GroupOrderType
	if in.StateWindow && groupOrder == 0 {
		groupOrder = 1 // TSDB_ORDER_ASC, set by validateStateWindowNode
	}
	binary.BigEndian.PutUint16(b[137:], uint16(groupOrder))
	be64(149, limit)
	be64(157, in.Offset)
	qType := uint32(legacyQueryTypeTablePrj)
	if in.StableScan {
		qType = legacyQueryTypeStablePrj
	}
	if in.Aggregate {
		qType = legacyQueryTypeTableAgg
		if in.StableScan {
			qType = legacyQueryTypeStableAgg
		}
	} else if in.RowScan {
		qType = legacyQueryTypeTableAgg // row-function plans keep TABLE_QUERY alone
	}
	if in.StableScan && len(in.GroupCols) > 0 {
		// C CLI golden for stable tag GROUP BY carries SUBQUERY | STABLE_QUERY
		// | PROJECTION_QUERY (0x56), without STABLE_SUBQUERY.
		qType = legacyQueryTypeStablePrj
	}
	if opOrder {
		qType |= legacyQueryTypeStableSub // tscCreateSTableSubquery's type mark
	}
	if in.StableScan && len(in.GroupCols) > 0 {
		// tscCreateSTableSubquery marks grouped stable fan-out legs as a
		// stable subquery and disables vnode LIMIT/OFFSET; the client merges
		// all groups locally.
		qType |= legacyQueryTypeStableSub
	}
	if in.Window != nil && in.StableScan && in.IncludeTbname {
		// The sw/16 capture keeps PROJECTION_QUERY when the window plan
		// projects tbname alongside the aggregates.
		qType |= 0x40
	}
	binary.BigEndian.PutUint32(b[165:], qType)
	binary.BigEndian.PutUint16(b[169:], uint16(len(exprs))) // numOfOutput
	// fillType@171; the header fillVal union@173 and secondStageOutput@181
	// stay zero: the real values ride the fillVal section after the table id.
	binary.BigEndian.PutUint16(b[171:], uint16(in.FillType))
	binary.BigEndian.PutUint32(b[185:], uint32(offOperator)) // tsBuf.tsOffset
	// tsBuf len@189 blocks@193 order@197: zero.
	binary.BigEndian.PutUint32(b[201:], uint32(len(in.TagCols))) // numOfTags
	binary.BigEndian.PutUint32(b[205:], uint32(len(in.SQL)))     // sqlstrLen
	binary.BigEndian.PutUint32(b[209:], uint32(len(in.PrevResult)))
	binary.BigEndian.PutUint32(b[213:], uint32(numOps)) // numOfOperator
	// createTableScanPlan: a reverse scan switches to OP_DataBlocksOptScan.
	scanOp := uint32(1) // OP_TableScan
	if in.RowScan {
		scanOp = legacyOpRowDataScan
	}
	if b[33] == 1 {
		scanOp = legacyOpDataBlocksOptScan
	}
	binary.BigEndian.PutUint32(b[217:], scanOp) // tableScanOperator
	// udfNum@221 udfContentOffset@225 udfContentLen@229: zero.

	for i, c := range readCols {
		o := offCols + i*legacyColumnInfoLen
		be16(o, c.ColID)
		be16(o+2, c.Type)
		be16(o+4, int16(c.Bytes))
	}
	copy(b[offCond:], in.ColCond)

	resColSeq := 0
	for i, c := range exprs {
		o := offExpr + i*legacyExprBlockLen
		// aliasName@0..64 and token@65..129 stay zero (the client leaves the
		// calloc'ed SSqlExpr untouched except for the fields below).
		if len(c.ScalarExpr) > 0 {
			be16(o+130, c.ColID)
			colIndex := c.ColID
			if c.ColIndexSet {
				colIndex = c.ColIndex
			}
			be16(o+132, colIndex)
			binary.BigEndian.PutUint16(b[o+664:], uint16(legacyFuncScalarExpr))
		} else if c.ColID < 0 { // tbname pseudo-column
			be16(o+130, -1) // SColIndex.colId: -1 selects tbname
			be16(o+132, -1) // SColIndex.colIndex
			be16(o+134, 1)  // SColIndex.flag marks the pseudo-column
			tbFn := uint16(legacyFuncTagPrj)
			if in.Window != nil {
				// A window plan carries tbname as TSDB_FUNC_TAG_DUMMY
				// (captured sw/16).
				tbFn = legacyFuncTagDummy
			}
			binary.BigEndian.PutUint16(b[o+664:], tbFn)
		} else if c.Tag { // real tag column: TAGPRJ (or hidden TAG) with the TSDB_COL_TAG flag
			be16(o+130, c.ColID)
			if c.GroupKey || c.Fn == legacyFuncTag {
				be16(o+132, c.TagIndex)
			} else {
				for ti, t := range in.TagCols {
					if t.ColID == c.ColID {
						be16(o+132, int16(ti))
						break
					}
				}
			}
			be16(o+134, 1) // TSDB_COL_TAG
			fn := uint16(legacyFuncTagPrj)
			if c.Fn == legacyFuncTag {
				fn = legacyFuncTag
			}
			binary.BigEndian.PutUint16(b[o+664:], fn)
		} else if c.Agg { // selectivity function over an operand column
			be16(o+130, c.ColID)
			be16(o+132, c.ColID)
			binary.BigEndian.PutUint16(b[o+664:], uint16(c.Fn))
		} else if !c.Agg && c.Fn != 0 { // row function over an operand column
			be16(o+130, c.ColID)
			be16(o+132, c.ColID)
			binary.BigEndian.PutUint16(b[o+664:], uint16(c.Fn))
		} else {
			be16(o+130, c.ColID) // SColIndex.colId
			be16(o+132, c.ColID) // SColIndex.colIndex: index in the table schema
			// flag@134: TSDB_COL_NORMAL stays zero.
			binary.BigEndian.PutUint16(b[o+664:], legacyFuncPrj)
		}
		if c.GroupKey && !c.Tag {
			// Normal grouped projections carry output-row limit=1. TAG/TAGPRJ
			// expressions identify a group through the group descriptor itself.
			binary.BigEndian.PutUint16(b[o+680:], 1)
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeInt))
			binary.BigEndian.PutUint32(b[o+692:], 4)
			binary.BigEndian.PutUint64(b[o+696:], 1)
		}
		binary.BigEndian.PutUint64(b[o+656:], in.UID)
		binary.BigEndian.PutUint16(b[o+666:], uint16(c.Type))  // resType
		binary.BigEndian.PutUint16(b[o+668:], uint16(c.Bytes)) // resBytes
		// interBytes mirrors the C client's tscExprAppend interSize (see
		// legacyAggInterBytes below).
		interBytes := legacyAggInterBytes(c)
		binary.BigEndian.PutUint32(b[o+672:], uint32(interBytes))
		colType, colBytes := c.Type, c.Bytes
		if c.Agg || (!c.Tag && c.Fn != 0) {
			colType, colBytes = c.ColType, c.ColBytes // operand schema type
		}
		binary.BigEndian.PutUint16(b[o+676:], uint16(colType))  // colType
		binary.BigEndian.PutUint16(b[o+678:], uint16(colBytes)) // colBytes
		// numOfParams@680, param[3]@688..735, offset@736: zero unless the
		// expression is a scalar arithmetic tree carried as BINARY param[0].
		if len(c.ScalarExpr) > 0 {
			binary.BigEndian.PutUint16(b[o+680:], 1)
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeBinary))
			binary.BigEndian.PutUint32(b[o+692:], uint32(len(c.ScalarExpr)))
		}
		// setSelectivityFunc gives last() one tVariant parameter: the DESC
		// block order it needs to find the final row.
		if c.Agg && (c.Fn == legacyFuncLast || c.Fn == legacyFuncLastDst) {
			binary.BigEndian.PutUint16(b[o+680:], 1) // numOfParams
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeInt))
			binary.BigEndian.PutUint32(b[o+692:], 4) // nLen
			binary.BigEndian.PutUint64(b[o+696:], uint64(in.lastScanOrder()))
		}
		// percentile/apercentile carry the percentile as a DOUBLE tVariant.
		if c.Agg && (c.Fn == legacyFuncPercentile || c.Fn == legacyFuncAPerct) {
			binary.BigEndian.PutUint16(b[o+680:], 1) // numOfParams
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeDouble))
			binary.BigEndian.PutUint32(b[o+692:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+696:], math.Float64bits(c.ParamD))
		}
		// leastsquares carries the start/step pair as two DOUBLE tVariants.
		if c.Agg && c.Fn == legacyFuncLeastSqr {
			binary.BigEndian.PutUint16(b[o+680:], 2) // numOfParams
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeDouble))
			binary.BigEndian.PutUint32(b[o+692:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+696:], math.Float64bits(c.ParamD))
			binary.BigEndian.PutUint32(b[o+704:], uint32(LegacyTypeDouble))
			binary.BigEndian.PutUint32(b[o+708:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+712:], math.Float64bits(c.ParamD2))
		}
		// irate carries the database precision as a BIGINT tVariant
		// (captured rate2g/q1).
		if c.Agg && c.Fn == legacyFuncIRate {
			binary.BigEndian.PutUint16(b[o+680:], 1) // numOfParams
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeBigInt))
			binary.BigEndian.PutUint32(b[o+692:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+696:], uint64(c.ParamK))
		}
		// derivative stores the client-converted delta and the ignore-change
		// flag as two BIGINT tVariants (captured rate2g/q2/q3).
		if !c.Agg && c.Fn == legacyFuncDerivative {
			binary.BigEndian.PutUint16(b[o+680:], 2) // numOfParams
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeBigInt))
			binary.BigEndian.PutUint32(b[o+692:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+696:], uint64(c.ParamK))
			binary.BigEndian.PutUint32(b[o+704:], uint32(LegacyTypeBigInt))
			binary.BigEndian.PutUint32(b[o+708:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+712:], uint64(c.ParamK2))
		}
		// state_count/state_duration carry the operator as a BINARY tVariant
		// (zero union; the string rides after the expression blocks), the
		// threshold as BIGINT or DOUBLE per literal kind, and stateduration a
		// third BIGINT unit-tick param (captured stg6/q0..q3).
		if !c.Agg && (c.Fn == legacyFuncStateCount || c.Fn == legacyFuncStateDuration) {
			numP := 2
			if c.Fn == legacyFuncStateDuration {
				numP = 3
			}
			binary.BigEndian.PutUint16(b[o+680:], uint16(numP))
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeBinary))
			binary.BigEndian.PutUint32(b[o+692:], uint32(len(c.StateOper)))
			if c.StateThreshInt {
				binary.BigEndian.PutUint32(b[o+704:], uint32(LegacyTypeBigInt))
				binary.BigEndian.PutUint32(b[o+708:], 8) // nLen
				binary.BigEndian.PutUint64(b[o+712:], uint64(c.StateThreshI))
			} else {
				binary.BigEndian.PutUint32(b[o+704:], uint32(LegacyTypeDouble))
				binary.BigEndian.PutUint32(b[o+708:], 8) // nLen
				binary.BigEndian.PutUint64(b[o+712:], math.Float64bits(c.StateThreshF))
			}
			if numP == 3 {
				binary.BigEndian.PutUint32(b[o+720:], uint32(LegacyTypeBigInt))
				binary.BigEndian.PutUint32(b[o+724:], 8) // nLen
				binary.BigEndian.PutUint64(b[o+728:], uint64(c.StateUnitTicks))
			}
		}
		// diff carries its ratio argument (default 0) and mavg the window
		// count as a BIGINT tVariant (captured q0/q2).
		if !c.Agg && (c.Fn == legacyFuncDiff || c.Fn == legacyFuncMavg || c.Fn == legacyFuncElapsed) {
			binary.BigEndian.PutUint16(b[o+680:], 1) // numOfParams
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeBigInt))
			binary.BigEndian.PutUint32(b[o+692:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+696:], uint64(c.ParamK))
		}
		// tscExprAddParams stores the top/bottom row count as a BIGINT tVariant.
		if c.Agg && (c.Fn == legacyFuncTop || c.Fn == legacyFuncBottom) {
			binary.BigEndian.PutUint16(b[o+680:], 1) // numOfParams
			binary.BigEndian.PutUint32(b[o+688:], uint32(LegacyTypeBigInt))
			binary.BigEndian.PutUint32(b[o+692:], 8) // nLen
			binary.BigEndian.PutUint64(b[o+696:], uint64(c.ParamK))
		}
		// getNewResColId numbers intermediate columns from -5000 per
		// selectivity expression; the top/bottom TS expression is a real
		// output field (the result ts column) and keeps resColId 0, as does
		// the state plan's ts projection.
		resCol := int16(-5000 - resColSeq)
		if c.Fn == legacyFuncTs || c.Fn == legacyFuncTsDummy || c.ResColZero {
			resCol = 0 // the ts output column is a real field, not an intermediate
		} else {
			resColSeq++
		}
		binary.BigEndian.PutUint16(b[o+740:], uint16(resCol)) // resColId
		// flist.numOfFilters@742 = 0, filterInfo@744: zero.
	}
	// The state operator strings are appended after the expression blocks.
	operOff := offExpr + len(exprs)*legacyExprBlockLen
	for _, c := range exprs {
		if !c.Agg && (c.Fn == legacyFuncStateCount || c.Fn == legacyFuncStateDuration) && c.StateOper != "" {
			operOff += copy(b[operOff:], c.StateOper)
		}
	}
	for _, c := range exprs {
		if len(c.ScalarExpr) > 0 {
			operOff += copy(b[operOff:], c.ScalarExpr)
		}
	}

	binary.BigEndian.PutUint64(b[offTableId:], in.UID)
	binary.BigEndian.PutUint32(b[offTableId+8:], uint32(in.TID))
	// doSerializeTableInfo seeds the progress key with a double htobe64 of
	// window.skey (tscServer.c:940), so the wire carries the raw window skey
	// itself: INT64_MIN for an unbounded window, the WHERE bound otherwise
	// (captured wts/01: key == window.skey == 53s).
	tableKey := skey
	be64(offTableId+12, tableKey) // subscription progress key: the scan start

	if in.FillType != 0 {
		for i, v := range in.FillVals {
			// The legacy client stores fill values in an int64-sized union.  For
			// floating result expressions the active union member is a double,
			// even when the source column is FLOAT; integer expressions keep the
			// numeric value in the signed slot.  NULL's sentinel is already an
			// encoded int64 and must not be converted to a floating NaN.
			if v != -1<<63 && legacyFillUsesDouble(exprs[i]) {
				be64(offFillVals+i*8, int64(math.Float64bits(float64(v))))
			} else {
				be64(offFillVals+i*8, v)
			}
		}
	}

	for i, t := range in.TagCols {
		o := offTagCols + i*legacyColumnInfoLen
		be16(o, t.ColID)
		be16(o+2, t.Type)
		be16(o+4, int16(t.Bytes))
	}
	copy(b[offTagCond:], in.TagCond)
	groupOff := offGroup
	for _, g := range in.GroupCols {
		binary.BigEndian.PutUint16(b[groupOff:], uint16(g.ColID))
		binary.BigEndian.PutUint16(b[groupOff+2:], uint16(g.ColIdx))
		binary.BigEndian.PutUint16(b[groupOff+4:], uint16(g.Flag))
		copy(b[groupOff+6:groupOff+71], g.Name)
		groupOff += 71
	}

	// A selectivity-function plan replaces OP_Project with the aggregate
	// operator: OP_Aggregate for a single table, OP_MultiTableAggregate for
	// the per-vgroup fan-out the mnode merges. A time-window plan replaces it
	// with the single window operator instead (captured ivg/ivg3: interval →
	// [OP_TimeWindow], session → [OP_SessionWindow], no OP_Order/OP_Limit).
	op := uint32(legacyOpProject)
	if in.GroupByColumn {
		op = uint32(legacyOpGroupBy)
	} else if in.Aggregate {
		op = legacyOpAggregate
		if in.StableScan {
			op = legacyOpMultiTableAgg
		}
	}
	if in.Window != nil {
		op = uint32(legacyOpTimeWindow)
		if in.Window.SessionGap > 0 {
			op = uint32(legacyOpSessionWindow)
		} else if in.StableScan {
			// createMultiTableTimeIntervalOperator: the fan-out leg of an
			// INTERVAL plan over a super table (captured sw/00).
			op = legacyOpStableTimeWindow
		}
	} else if in.StateWindow {
		op = legacyOpStateWindow
	}
	binary.BigEndian.PutUint32(b[offOperator:], op)
	next := offOperator + 4
	if opFill {
		// createExecOperatorPlan pushes OP_Fill right after the interval
		// window operator (captured wts/08: [OP_TimeWindow, OP_Fill]).
		binary.BigEndian.PutUint32(b[next:], legacyOpFill)
		next += 4
	}
	if opOrder {
		binary.BigEndian.PutUint32(b[next:], legacyOpOrder) // OP_Order
	}
	// A window/state plan has no OP_Project, so OP_Limit lands in the second slot
	// (captured sw/12: [OP_MultiTableTimeInterval, OP_Limit]).
	if in.Limit > 0 || in.Offset > 0 {
		binary.BigEndian.PutUint32(b[offOperator+4*numOps-4:], legacyOpLimit) // OP_Limit
	}

	copy(b[offSQL:], in.SQL)
	copy(b[offPrevResult:offOperator], in.PrevResult)
	tlv := b[offTLV:]
	binary.BigEndian.PutUint16(tlv[0:], 1)       // TLV_TYPE_META_VERSION
	binary.BigEndian.PutUint32(tlv[2:], 4)       // len: sversion + tversion
	binary.BigEndian.PutUint16(tlv[6:], 0)       // sversion
	binary.BigEndian.PutUint16(tlv[8:], 0)       // tversion
	binary.BigEndian.PutUint16(tlv[10:], 0xFFFF) // TLV_TYPE_END_MARK
	binary.BigEndian.PutUint32(tlv[12:], 0)      // len
	return b, nil
}

func (in LegacyQueryInput) lastScanOrder() int16 {
	if in.StateWindow {
		return 1 // updateLastScanOrderIfNeeded keeps state-window scans ascending.
	}
	return 2
}

// legacyFillUsesDouble reports the result functions whose fill union member is
// a double in TDengine 2.x.  The server stores these bits, rather than the
// integer spelling used by the public input helper.
func legacyFillUsesDouble(c LegacyQueryCol) bool {
	switch c.Fn {
	case legacyFuncAvg, legacyFuncStddev, legacyFuncSpread, legacyFuncTwa,
		legacyFuncPercentile, legacyFuncAPerct, legacyFuncLeastSqr,
		legacyFuncRate, legacyFuncIRate:
		return true
	default:
		return false
	}
}

// LegacyTableRow is one decoded projection row: values follow the column
// order of the query (ts, then projected columns).
type LegacyTableRow []any

// LegacyTableIdKey is the STableIdInfo block returned with each vnode fetch:
// the resume key (last returned ts + 1) per table.
type LegacyTableIdKey struct {
	UID uint64
	TID int32
	Key int64
}

// legacyAggInterBytes is the per-row interResult width of an aggregate output
// column, mirroring the C client's tscExprAppend interSize: count carries its
// BIGINT result width, sum and avg the 16-byte SSumInfo / SAvgInfo, min/max
// the value plus the 4-byte DATA_SET_FLAG (sizeof ','), first/last the value
// plus the 16-byte SFirstLastInfo. Non-aggregate columns leave it zero.
func legacyAggInterBytes(c LegacyQueryCol) int32 {
	switch c.Fn {
	case legacyFuncTsDummy:
		return c.RowInterBytes
	case legacyFuncPrj:
		// The state plan's ts projection carries interBytes 8 (the operand
		// projection 0), per the explicit tscExprAppend interSize (stg6/q0).
		return c.RowInterBytes
	case legacyFuncStateCount, legacyFuncStateDuration:
		return 8 // sizeof(SStateInfo) {countPrev; durationStart} (stg6/q0)
	case legacyFuncDiff:
		return 16 // sizeof(SDiffInfo){tval, compRatio}
	case legacyFuncCsum:
		return 8 // sizeof(SCsumInfo)
	case legacyFuncMavg:
		return 64 // SMavgInfo{sumBuf[1000]? windowed ring} — captured value
	case legacyFuncElapsed:
		return 24 // sizeof(SSingleKeyResInfo)
	case legacyFuncDerivative:
		return 40 // sizeof(SDerivInfo), captured rate2g/q2
	}
	if !c.Agg {
		return 0
	}
	switch c.Fn {
	case legacyFuncCount:
		return 8
	case legacyFuncSum, legacyFuncAvg:
		return 16
	case legacyFuncStddevDst:
		return 16 // sizeof(SStddevdstInfo)
	case legacyFuncStddev:
		// sizeof(SStddevInfo) {avg, num, res, stage} rounded to 32.
		return 32
	case legacyFuncSpread:
		// sizeof(SSpreadInfo) {min, max, hasResult} rounded to 24.
		return 24
	case legacyFuncMode:
		// qAggMain.c:568: (sizeof(ModeUnit)+dataBytes)*10000 +
		// sizeof(SModeFuncInfo), capped at MAX_MODE_INNER_RESULT_SIZE 1MiB.
		size := (8+int64(c.ColBytes))*10000 + 4
		if size > 1048576 {
			size = 1048576
		}
		return int32(size)
	case legacyFuncHll:
		return 16384 // SHyperLogLogInfo register array
	case legacyFuncPercentile:
		return 40 // SPerctInfo without reservoir on the single-table final form
	case legacyFuncAPerct:
		return 9304 // SExtInfo + 1000-entry reservoir of apercentile
	case legacyFuncLeastSqr:
		// MAX(TSDB_AVG_FUNCTION_INTER_BUFFER_SIZE, sizeof(SLeastsquaresInfo));
		// the 128-byte struct wins on this build (captured q0).
		return 128
	case legacyFuncRate, legacyFuncIRate:
		return 48 // sizeof(SRateInfo), captured rate2g/q0/q1
	case legacyFuncTwa:
		// sizeof(STwaInfo) {hasResult, dOutput, SPoint1 p, STimeWindow win}.
		return 48
	case legacyFuncLastRow:
		// Both forms reserve exactly the result width: the single-table row
		// holds the final value, the fan-out partial the BINARY
		// value+SFirstLastInfo struct (operand bytes + 16).
		return c.Bytes
	case legacyFuncMin, legacyFuncMax:
		return c.ColBytes + 4
	case legacyFuncTop, legacyFuncBottom:
		// STopBotInfo {num, res} (16) plus k value pairs of
		// tValuePair (tVariant 16 + ts 8 + pTags 8) with the k-slot pointer
		// array (8 each) between them: 16 + 40k (extLength 0 without
		// group-by tags).
		return int32(16 + 40*c.ParamK)
	case legacyFuncFirst, legacyFuncLast, legacyFuncFirstDst, legacyFuncLastDst:
		return c.ColBytes + 16
	}
	return 0
}

// DecodeLegacyProjectionRows unpacks the uncompressed vnode fetch payload
// produced by doCopyQueryResultToMsg: per-column little-endian arrays, a
// big-endian table count, and 20-byte STableIdInfo entries (uid, tid, next
// key) for subscription resumption.
//
// Two data-region layouts exist on the 2.6.0.12 wire. A plain projection, a
// single-table aggregate, and a count fan-out write each output column's
// result value (Bytes per row). A super-table fan-out aggregate instead
// writes each aggregate column's interResult (legacyAggInterBytes per row) —
// sum's SSumInfo {sum, DATA_SET_FLAG}, avg's SAvgInfo {sum, num}, min/max's
// value+DATA_SET_FLAG — so tscMergeSubqueryRes can merge per-vgroup partial
// results (count's interResult happens to equal its result width, which is
// why only sum-family fan-outs change the payload). No response header flag
// marks the fan-out layout (probed live: the extend byte is 0 for every
// fetch shape), so the decoder infers it from the payload: the standard
// layout wins when its trailing table-info section parses and explains the
// whole remainder; otherwise the interResult layout is accepted when it
// parses exactly. The two candidates can only collide for a count-only
// column set, where the offsets coincide and either layout is correct.
func DecodeLegacyProjectionRows(rsp LegacyRetrieveRsp, cols []LegacyQueryCol) ([]LegacyTableRow, []LegacyTableIdKey, error) {
	if rsp.Compressed != 0 {
		data, err := decompressLegacyQueryColumns(rsp, cols)
		if err != nil {
			return nil, nil, err
		}
		rsp.Data = data
		rsp.CompLen = 0
		rsp.Compressed = 0
	}
	rows := int(rsp.Rows)
	if rows < 0 {
		return nil, nil, fmt.Errorf("proto: negative legacy row count %d", rsp.Rows)
	}
	sizes := make([]int, len(cols))
	var need int
	var aggExtraRow int
	for i, c := range cols {
		if c.Bytes <= 0 {
			return nil, nil, fmt.Errorf("proto: legacy fetch column %d has %d bytes", c.ColID, c.Bytes)
		}
		sizes[i] = int(c.Bytes)
		need += sizes[i] * rows
		// A fan-out aggregate writes interBytes instead of Bytes per row.
		// Functions the driver does not plan (unknown Fn → interBytes 0) and
		// widths that shrink the region are ignored, keeping aggNeed >= need.
		if c.Agg {
			if ib := int(legacyAggInterBytes(c)); ib > sizes[i] {
				aggExtraRow += ib - sizes[i]
			}
		}
	}
	aggNeed := need + rows*aggExtraRow

	// Layout selection, payload-shape based (see the function comment).
	aggLayout := false
	if aggExtraRow > 0 && rows > 0 && aggNeed <= len(rsp.Data) {
		n0, ok0 := legacyTableInfoCount(rsp.Data[need:])
		stdExact := ok0 && len(rsp.Data)-need == 4+n0*legacyTableIdInfoLen
		if !stdExact {
			if n1, ok1 := legacyTableInfoCount(rsp.Data[aggNeed:]); ok1 &&
				len(rsp.Data)-aggNeed == 4+n1*legacyTableIdInfoLen {
				aggLayout = true
			}
		}
	}
	region := need
	if aggLayout {
		region = aggNeed
	}
	if len(rsp.Data) < region+4 {
		return nil, nil, fmt.Errorf("proto: legacy fetch payload %d bytes, want at least %d", len(rsp.Data), region+4)
	}
	out := make([]LegacyTableRow, rows)
	for r := range out {
		out[r] = make(LegacyTableRow, len(cols))
	}
	cur := rsp.Data
	for ci, c := range cols {
		stride := sizes[ci] // a BINARY/NChar schema length already includes the 2-byte VARSTR header
		if aggLayout && c.Agg {
			if ib := int(legacyAggInterBytes(c)); ib > stride {
				stride = ib
			}
		}
		if len(cur) < stride*rows {
			return nil, nil, fmt.Errorf("proto: legacy fetch column %d block short: %d bytes, want %d", c.ColID, len(cur), stride*rows)
		}
		if err := legacyColumnValues(cur[:stride*rows], c, stride, ci, rows, out); err != nil {
			return nil, nil, err
		}
		// A fan-out partial result is NULL when the vnode left the
		// DATA_SET_FLAG word that follows the value unset (sum's SSumInfo,
		// min/max); the value itself is then zero, not the type's NULL
		// pattern, so the flag decides.
		if aggLayout && c.Agg && (c.Fn == legacyFuncSum || c.Fn == legacyFuncMin || c.Fn == legacyFuncMax) {
			for r := 0; r < rows; r++ {
				p := cur[r*stride:]
				if int32(binary.LittleEndian.Uint32(p[int(c.Bytes):])) != legacyDataSetFlag {
					out[r][ci] = nil
				}
			}
		}
		cur = cur[stride*rows:]
	}
	rest := rsp.Data[region:]
	nTables := int(int32(binary.BigEndian.Uint32(rest[:4])))
	if nTables < 0 || len(rest) < 4+nTables*legacyTableIdInfoLen {
		return nil, nil, fmt.Errorf("proto: legacy fetch table info section has %d bytes for %d tables", len(rest)-4, nTables)
	}
	tis := make([]LegacyTableIdKey, nTables)
	for i := range tis {
		o := 4 + i*legacyTableIdInfoLen
		tis[i] = LegacyTableIdKey{
			UID: binary.BigEndian.Uint64(rest[o:]),
			TID: int32(binary.BigEndian.Uint32(rest[o+8:])),
			Key: int64(binary.BigEndian.Uint64(rest[o+12:])),
		}
	}
	return out, tis, nil
}

// legacyTableInfoCount validates the leading table-info section header of a
// fetch payload remainder: a non-negative big-endian table count whose
// entries could fit in the remaining bytes. It never allocates; the caller
// uses it to choose between the two data-region layouts.
func legacyTableInfoCount(rest []byte) (nTables int, ok bool) {
	if len(rest) < 4 {
		return 0, false
	}
	nTables = int(int32(binary.BigEndian.Uint32(rest[:4])))
	if nTables < 0 || len(rest) < 4+nTables*legacyTableIdInfoLen {
		return 0, false
	}
	return nTables, true
}

// legacyColumnValues splits one column's little-endian contiguous block
// (stride = the schema length per row, VARSTR header included) into slot ci
// of each row. Fixed-type NULLs are the type's minimum value, VARSTR NULLs a
// 0x8000 length, mirroring tDataNullValueTypes and varDataLen in 2.6.
func legacyColumnValues(blk []byte, col LegacyQueryCol, stride, ci, rows int, out []LegacyTableRow) error {
	lo := binary.LittleEndian
	typ := col.Type
	for r := 0; r < rows; r++ {
		p := blk[r*stride:]
		var v any
		switch uint8(typ) {
		case LegacyTypeBool:
			if p[0] == 0x02 {
				v = nil
			} else {
				v = p[0] != 0
			}
		case LegacyTypeTinyInt:
			if x := int8(p[0]); x == math.MinInt8 {
				v = nil
			} else {
				v = x
			}
		case LegacyTypeSmallInt:
			if x := int16(lo.Uint16(p)); x == math.MinInt16 {
				v = nil
			} else {
				v = x
			}
		case LegacyTypeInt:
			if x := int32(lo.Uint32(p)); x == math.MinInt32 {
				v = nil
			} else {
				v = x
			}
		case LegacyTypeBigInt, LegacyTypeTime:
			if x := int64(lo.Uint64(p)); x == math.MinInt64 {
				v = nil
			} else {
				v = x
			}
		case LegacyTypeUTinyInt:
			// 2.6 null sentinels for unsigned are the type maxima.
			if x := p[0]; x == math.MaxUint8 {
				v = nil
			} else {
				v = uint64(x)
			}
		case LegacyTypeUSmallInt:
			if x := lo.Uint16(p); x == math.MaxUint16 {
				v = nil
			} else {
				v = uint64(x)
			}
		case LegacyTypeUInt:
			if x := lo.Uint32(p); x == math.MaxUint32 {
				v = nil
			} else {
				v = uint64(x)
			}
		case LegacyTypeUBigInt:
			// The hyperloglog final column arrives as UBIGINT.
			if x := lo.Uint64(p); x == math.MaxUint64 {
				v = nil
			} else {
				v = x
			}
		case LegacyTypeFloat:
			// isNull in ttype.h compares the exact TSDB_DATA_FLOAT_NULL /
			// TSDB_DATA_DOUBLE_NULL bit patterns (taosdef.h:69-70); the
			// query fill path writes those same sentinels into result cells.
			if bits := lo.Uint32(p); bits == 0x7FF00000 || bits == 0x80000000 {
				v = nil
			} else {
				v = math.Float32frombits(bits)
			}
		case LegacyTypeDouble:
			if bits := lo.Uint64(p); bits == 0x7FFFFF0000000000 || bits == 0x8000000000000000 {
				v = nil
			} else {
				v = math.Float64frombits(bits)
			}
		case LegacyTypeBinary, LegacyTypeNChar, LegacyTypeJSON:
			if col.Raw {
				out[r][ci] = append([]byte(nil), p[:stride]...)
				continue
			}
			ln := int(int16(lo.Uint16(p)))
			switch {
			case ln == math.MinInt16:
				v = nil
			case ln < 0 || ln > stride-2:
				return fmt.Errorf("proto: legacy fetch var column %d bad length %d (stride %d)", ci, ln, stride)
			case uint8(typ) == LegacyTypeNChar:
				runes := make([]rune, 0, ln/4)
				for i := 0; i+4 <= ln; i += 4 {
					runes = append(runes, rune(lo.Uint32(p[2+i:])))
				}
				v = string(runes)
			default:
				v = string(p[2 : 2+ln])
			}
		default:
			return fmt.Errorf("proto: legacy fetch unknown column type %d", typ)
		}
		out[r][ci] = v
	}
	return nil
}
