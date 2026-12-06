package par

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/maczh/td-go/v2/errs"
)

// SelectStatement is the first native read-plan shape: a projection of stored
// columns from one physical table, with no expression or filter nodes.
type SelectStatement struct {
	Database   string
	Table      string
	Columns    []string
	Aggs       []AggItem
	AllColumns bool
	StartKey   *int64
	EndKey     *int64
	ColConds   []ColCond
	OrderDesc  bool
	OrderBy    bool // any ORDER BY ts clause, ASC or DESC
	Limit      int64
	LimitSet   bool
	Offset     int64
	OffsetSet  bool
	// IntervalSet marks an INTERVAL clause; Interval/IntervalOffset hold the
	// two duration literals (in 2.6 the second argument is the offset, not
	// the sliding). Sliding is the optional SLIDING clause literal.
	IntervalSet    bool
	Interval       string
	IntervalOffset string
	Sliding        string
	// SessionGap marks a SESSION(ts, <dur>) clause, mutually exclusive with
	// INTERVAL in the 2.6 grammar.
	SessionGap string

	startSet, endSet bool
}

// AggItem is one selectivity-function projection item: `count(*)`,
// `count(col)`, `sum(col)` or the two-argument `top(col, k)` / `bottom(col, k)`.
type AggItem struct {
	Func string // lower-cased function name
	Col  string // "*" or the operand column name
	K    int64  // row count of top/bottom or mavg window, valid when KSet
	KSet bool
	// Percent is the (0, 100) bound of percentile/apercentile, valid when
	// PercentSet.
	Percent    float64
	PercentSet bool
	// LSStart/LSStep are the two numeric arguments of leastsquares, valid
	// when LSSet; LSArgs is their verbatim text for the result column title.
	LSStart float64
	LSStep  float64
	LSSet   bool
	LSArgs  string
	// Delta/IgnoreChange are derivative's numeric arguments (microseconds
	// and the 0/1 ignore-change flag), valid when DeltaSet; DerivArgs keeps
	// their source text for the result column title.
	Delta        int64
	IgnoreChange int64
	DeltaSet     bool
	DerivArgs    string
	// StateOper/StateThresh* are statecount/stateduration's arguments: the
	// comparison operator word and the numeric threshold (integer or float
	// literal kind is preserved for the tVariant encoding), valid when
	// StateSet; StateArgs keeps the source text for the result column title.
	StateOper      string
	StateThreshI   int64
	StateThreshF   float64
	StateThreshInt bool
	StateSet       bool
	StateArgs      string
}

// CondOp is a stored-column comparison operator of a WHERE condition.
type CondOp uint8

const (
	CondLt CondOp = iota + 1
	CondGt
	CondEq
	CondLe
	CondGe
	CondNe
)

// ColCond is one `column <op> literal` condition. Conditions joined by AND
// form a chain; the driver serializes the whole chain as one expr tree.
type ColCond struct {
	Col string
	Op  CondOp
	Val Field
}

func IsSelectStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	return s.tok == tokSelect
}

// ParseSimpleSelect accepts SELECT * or a comma-separated column list from one
// table. Clauses that need additional physical plan nodes are rejected, never
// silently dropped from the request.
func ParseSimpleSelect(sql string) (*SelectStatement, error) {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokSelect {
		return nil, s.err("expected SELECT")
	}
	s.next()
	stmt := &SelectStatement{}
	if s.tok == tokNkStar {
		stmt.AllColumns = true
		s.next()
	} else {
		for {
			name, ok := s.name()
			if !ok {
				return nil, s.err("expected a projected column")
			}
			s.next()
			if s.tok == tokNkLp {
				fn := strings.ToLower(name)
				switch fn {
				case "count", "sum", "avg", "stddev", "spread", "twa", "min", "max", "first", "last", "last_row", "top", "bottom", "diff", "csum", "mavg", "elapsed", "percentile", "apercentile", "hyperloglog", "mode", "leastsquares", "rate", "irate", "derivative", "statecount", "stateduration":
				default:
					return nil, fmt.Errorf("%w: aggregate %q is not planned natively at offset %d in %s",
						ErrOutsideNativeSubset, fn, s.pos, s.abbrev())
				}
				s.next()
				arg := ""
				if s.tok == tokNkStar {
					arg = "*"
					s.next()
				} else {
					col, ok := s.name()
					if !ok {
						return nil, s.err("expected a function argument")
					}
					arg = col
					s.next()
				}
				item := AggItem{Func: fn, Col: arg}
				if fn == "mavg" {
					if arg == "*" {
						return nil, s.err("mavg needs a column argument")
					}
					if s.tok != tokNkComma {
						return nil, s.err("mavg needs a , <window> argument")
					}
					s.next()
					if s.tok != tokNkInteger {
						return nil, s.err("expected mavg window integer")
					}
					n, err := strconv.ParseInt(s.word(), 10, 64)
					if err != nil || n < 1 || n > 1000 {
						return nil, s.err("mavg window out of range [1, 1000]")
					}
					item.K, item.KSet = n, true
					s.next()
					if s.tok != tokNkRp {
						return nil, s.err("expected ) after the mavg window")
					}
				} else if fn == "percentile" || fn == "apercentile" {
					if arg == "*" {
						return nil, s.err("percentile/apercentile needs a column argument")
					}
					if s.tok != tokNkComma {
						return nil, s.err("percentile/apercentile needs a , <percent> argument")
					}
					s.next()
					if s.tok != tokNkInteger && s.tok != tokNkFloat {
						return nil, s.err("expected percentile number")
					}
					v, perr := strconv.ParseFloat(s.word(), 64)
					if perr != nil || v <= 0 || v >= 100 {
						return nil, s.err("percentile out of range (0, 100)")
					}
					item.Percent, item.PercentSet = v, true
					s.next()
					if s.tok != tokNkRp {
						return nil, s.err("expected ) after the percentile")
					}
				} else if fn == "top" || fn == "bottom" {
					if arg == "*" {
						return nil, s.err("top/bottom needs a column argument")
					}
					if s.tok != tokNkComma {
						return nil, s.err("top/bottom needs a , <count> argument")
					}
					s.next()
					if s.tok != tokNkInteger {
						return nil, s.err("expected top/bottom count integer")
					}
					n, err := strconv.ParseInt(s.word(), 10, 64)
					if err != nil || n < 1 || n > 100 {
						return nil, s.err("top/bottom count out of range [1, 100]")
					}
					item.K, item.KSet = n, true
					s.next()
					if s.tok != tokNkRp {
						return nil, s.err("expected ) after the top/bottom count")
					}
				} else if fn == "leastsquares" {
					if arg == "*" {
						return nil, s.err("leastsquares needs a column argument")
					}
					if s.tok != tokNkComma {
						return nil, s.err("leastsquares needs a , <start>, <step> pair")
					}
					var vals [2]float64
					var words [2]string
					for i := range vals {
						s.next()
						if s.tok != tokNkInteger && s.tok != tokNkFloat {
							return nil, s.err("expected leastsquares number")
						}
						v, perr := strconv.ParseFloat(s.word(), 64)
						if perr != nil {
							return nil, s.err("bad leastsquares number")
						}
						vals[i], words[i] = v, s.word()
						s.next()
						if i == 0 && s.tok != tokNkComma {
							return nil, s.err("expected , between the leastsquares arguments")
						}
					}
					if s.tok != tokNkRp {
						return nil, s.err("expected ) after the leastsquares arguments")
					}
					item.LSStart, item.LSStep, item.LSSet = vals[0], vals[1], true
					item.LSArgs = words[0] + "," + words[1]
				} else if fn == "derivative" {
					if arg == "*" {
						return nil, s.err("derivative needs a column argument")
					}
					if s.tok != tokNkComma {
						return nil, s.err("derivative needs a , <delta>, <ignore> pair")
					}
					var nums [2]int64
					var words [2]string
					for i := range nums {
						s.next()
						if s.tok != tokNkInteger {
							return nil, s.err("expected derivative integer")
						}
						v, perr := strconv.ParseInt(s.word(), 10, 64)
						if perr != nil {
							return nil, s.err("bad derivative integer")
						}
						nums[i], words[i] = v, s.word()
						s.next()
						if i == 0 && s.tok != tokNkComma {
							return nil, s.err("expected , between the derivative arguments")
						}
					}
					if nums[1] != 0 && nums[1] != 1 {
						return nil, s.err("derivative ignore-change flag must be 0 or 1")
					}
					if s.tok != tokNkRp {
						return nil, s.err("expected ) after the derivative arguments")
					}
					item.Delta, item.IgnoreChange, item.DeltaSet = nums[0], nums[1], true
					item.DerivArgs = words[0] + "," + words[1]
				} else if fn == "statecount" || fn == "stateduration" {
					// tscSQLParser.c:3106: the operator is a bare TK_ID word
					// (isValidStateOper), the threshold an int/float literal;
					// stateduration's 4th unit argument has no captured golden.
					if arg == "*" {
						return nil, s.err("statecount/stateduration needs a column argument")
					}
					if s.tok != tokNkComma {
						return nil, s.err("statecount/stateduration needs a , <oper>, <threshold> pair")
					}
					s.next()
					oper, ok := s.name()
					if !ok {
						return nil, s.err("expected state comparison operator")
					}
					oper = strings.ToLower(oper)
					switch oper {
					case "lt", "gt", "le", "ge", "ne", "eq":
					default:
						return nil, s.err("state operator must be lt/gt/le/ge/ne/eq")
					}
					s.next()
					if s.tok != tokNkComma {
						return nil, s.err("expected , between the state operator and threshold")
					}
					s.next()
					if s.tok != tokNkInteger && s.tok != tokNkFloat {
						return nil, s.err("expected state threshold number")
					}
					threshWord := s.word()
					isInt := s.tok == tokNkInteger
					var ierr error
					var ferr error
					if isInt {
						item.StateThreshI, ierr = strconv.ParseInt(threshWord, 10, 64)
					} else {
						item.StateThreshF, ferr = strconv.ParseFloat(threshWord, 64)
					}
					if ierr != nil || ferr != nil {
						return nil, s.err("bad state threshold")
					}
					item.StateOper, item.StateThreshInt = oper, isInt
					s.next()
					if s.tok == tokNkComma {
						return nil, s.err("the stateduration unit argument has no captured 2.6 golden")
					}
					if s.tok != tokNkRp {
						return nil, s.err("expected ) after the state arguments")
					}
					item.StateSet = true
					item.StateArgs = oper + "," + threshWord
				} else if s.tok != tokNkRp {
					return nil, s.err("expected ) after the function argument")
				}
				s.next()
				stmt.Aggs = append(stmt.Aggs, item)
			} else {
				stmt.Columns = append(stmt.Columns, name)
			}
			if s.tok != tokNkComma {
				break
			}
			s.next()
		}
	}
	if s.tok != tokFrom {
		return nil, s.err("expected FROM after projected columns")
	}
	s.next()
	first, ok := s.name()
	if !ok {
		return nil, s.err("expected a table name")
	}
	stmt.Table = first
	s.next()
	if s.tok == tokNkDot {
		s.next()
		second, ok := s.name()
		if !ok {
			return nil, s.err("expected a table name after database qualifier")
		}
		stmt.Database, stmt.Table = first, second
		s.next()
	}
	if s.tok == tokWhere {
		s.next()
		for {
			if err := stmt.parseWhereCond(s); err != nil {
				return nil, err
			}
			if s.tok != tokAnd {
				break
			}
			s.next()
		}
	}
	if s.tok == tokSession {
		if err := stmt.parseSession(s); err != nil {
			return nil, err
		}
	} else if s.tok == tokInterval {
		if err := stmt.parseInterval(s); err != nil {
			return nil, err
		}
	}
	if s.tok == tokSliding {
		// The 2.6 grammar rejects SLIDING without INTERVAL outright.
		if !stmt.IntervalSet {
			return nil, s.err("SLIDING requires an INTERVAL clause")
		}
		s.next()
		if s.tok != tokNkLp {
			return nil, s.err("expected ( after SLIDING")
		}
		s.next()
		d, err := s.duration()
		if err != nil {
			return nil, err
		}
		stmt.Sliding = d
		s.next()
		if s.tok != tokNkRp {
			return nil, s.err("expected ) after the sliding duration")
		}
		s.next()
	}
	if s.tok == tokOrder {
		stmt.OrderBy = true
		s.next()
		if s.tok != tokBy {
			return nil, s.err("expected BY")
		}
		s.next()
		name, ok := s.name()
		if !ok || name != "ts" {
			return nil, s.err("ORDER BY only supports ts")
		}
		s.next()
		if s.tok == tokDesc {
			stmt.OrderDesc = true
			s.next()
		} else if s.tok == tokAsc {
			s.next()
		}
	}
	if s.tok == tokLimit {
		s.next()
		if s.tok != tokNkInteger {
			return nil, s.err("expected LIMIT integer")
		}
		n, err := strconv.ParseInt(s.word(), 10, 64)
		if err != nil || n < 0 {
			return nil, s.err("expected LIMIT integer")
		}
		stmt.Limit = n
		stmt.LimitSet = true
		s.next()
		// The 2.6 grammar takes both `LIMIT <off>, <cnt>` and
		// `LIMIT <cnt> OFFSET <off>` for the same window.
		if s.tok == tokNkComma {
			stmt.Offset = n
			s.next()
			if s.tok != tokNkInteger {
				return nil, s.err("expected LIMIT count integer after the offset")
			}
			m, cerr := strconv.ParseInt(s.word(), 10, 64)
			if cerr != nil || m < 0 {
				return nil, s.err("expected LIMIT count integer")
			}
			stmt.Limit = m
			s.next()
		} else if s.tok == tokOffset {
			s.next()
			if s.tok != tokNkInteger {
				return nil, s.err("expected OFFSET integer")
			}
			m, cerr := strconv.ParseInt(s.word(), 10, 64)
			if cerr != nil || m < 0 {
				return nil, s.err("expected OFFSET integer")
			}
			stmt.Offset = m
			s.next()
		}
		if stmt.Offset > 0 {
			stmt.OffsetSet = true
		}
	}
	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		return nil, fmt.Errorf("%w: native single-table SELECT does not yet support trailing clauses", errs.TscSqlSyntaxError)
	}
	if !stmt.AllColumns && len(stmt.Columns) == 0 && len(stmt.Aggs) == 0 {
		return nil, fmt.Errorf("%w: SELECT needs at least one column", errs.TscSqlSyntaxError)
	}
	return stmt, nil
}

// parseWhereCond consumes one ANDed WHERE condition: a ts bound goes to the
// scan window, every other `column <op> literal` to the ColConds chain the
// driver pushes down as the 2.x colCond expr tree.
func (stmt *SelectStatement) parseWhereCond(s *scanner) error {
	name, ok := s.name()
	if !ok {
		return s.err("expected a column name in WHERE")
	}
	s.next()
	var op CondOp
	switch s.tok {
	case tokNkLt:
		op = CondLt
	case tokNkGt:
		op = CondGt
	case tokNkEq:
		op = CondEq
	case tokNkLe:
		op = CondLe
	case tokNkGe:
		op = CondGe
	case tokNkNe, tokNkBangNe:
		op = CondNe
	default:
		return s.err("expected a comparison operator in WHERE")
	}
	s.next()
	f, err := s.field()
	if err != nil {
		return err
	}
	s.next()
	if strings.EqualFold(name, "ts") {
		if f.Kind != FieldInt {
			return s.err("expected timestamp integer")
		}
		n, perr := strconv.ParseInt(f.Text, 10, 64)
		if perr != nil {
			return s.err("expected timestamp integer")
		}
		switch op {
		case CondGe, CondGt, CondEq:
			if stmt.startSet {
				return s.err("duplicate ts lower bound")
			}
			lo := n
			if op == CondGt {
				lo++
			}
			stmt.StartKey = &lo
			stmt.startSet = true
			if op == CondEq {
				hi := n
				stmt.EndKey = &hi
				stmt.endSet = true
			}
		case CondLe, CondLt:
			if stmt.endSet {
				return s.err("duplicate ts upper bound")
			}
			hi := n
			if op == CondLt {
				hi--
			}
			stmt.EndKey = &hi
			stmt.endSet = true
		default:
			return s.err("ts does not support that operator")
		}
		return nil
	}
	if op == CondNe {
		return s.err("column != needs a plan node outside the native subset")
	}
	switch f.Kind {
	case FieldInt, FieldFloat, FieldStr, FieldBool:
	default:
		return s.err("WHERE value needs an integer, float, string, or bool literal")
	}
	stmt.ColConds = append(stmt.ColConds, ColCond{Col: name, Op: op, Val: f})
	return nil
}

// parseInterval consumes `INTERVAL(<dur>[, <dur>])`. The second argument of
// the 2.6 grammar is the window offset (tscSQLParser.c parseIntervalOffset
// reads it into intervalAttr.offset), not a sliding override.
func (stmt *SelectStatement) parseInterval(s *scanner) error {
	s.next()
	if s.tok != tokNkLp {
		return s.err("expected ( after INTERVAL")
	}
	s.next()
	d, err := s.duration()
	if err != nil {
		return err
	}
	stmt.Interval, stmt.IntervalSet = d, true
	s.next()
	if s.tok == tokNkComma {
		s.next()
		off, err := s.duration()
		if err != nil {
			return s.err("expected an offset duration like 1s")
		}
		stmt.IntervalOffset = off
		s.next()
	}
	if s.tok != tokNkRp {
		return s.err("expected ) after the interval durations")
	}
	s.next()
	return nil
}

// parseSession consumes `SESSION(ts, <dur>)`: only the primary timestamp
// column carries sessions, matching validateSessionNode.
func (stmt *SelectStatement) parseSession(s *scanner) error {
	s.next()
	if s.tok != tokNkLp {
		return s.err("expected ( after SESSION")
	}
	s.next()
	name, ok := s.name()
	if !ok || !strings.EqualFold(name, "ts") {
		return s.err("SESSION only supports the ts column")
	}
	s.next()
	if s.tok != tokNkComma {
		return s.err("SESSION needs a , <gap> argument")
	}
	s.next()
	d, err := s.duration()
	if err != nil {
		return s.err("expected a gap duration like 2s")
	}
	stmt.SessionGap = d
	s.next()
	if s.tok != tokNkRp {
		return s.err("expected ) after the session gap")
	}
	s.next()
	return nil
}

// duration reads one `2s` style time literal: decimal digits followed by a
// unit letter, the TK_NK_VARIABLE shape the tokenizer gives them.
func (s *scanner) duration() (string, error) {
	if s.tok != tokNkVariable {
		return "", s.err("expected a duration literal like 2s")
	}
	w := strings.ToLower(s.word())
	if len(w) < 2 {
		return "", s.err("duration needs digits and a unit letter")
	}
	for i := 0; i < len(w)-1; i++ {
		if w[i] < '0' || w[i] > '9' {
			return "", s.err("duration digits expected")
		}
	}
	switch w[len(w)-1] {
	case 'a', 'u', 'b', 's', 'm', 'h', 'd', 'w', 'y', 'n':
	default:
		return "", s.err("unknown duration unit")
	}
	return w, nil
}
