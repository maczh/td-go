package par

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/maczh/td-go/v2/errs"
)

// SelectStatement is the parsed input for the supported native 2.x SELECT
// plan shapes. The td planner validates each combination before encoding it.
type SelectStatement struct {
	Database   string
	Table      string
	Columns    []string
	Aggs       []AggItem
	Scalar     *ScalarProjection
	AllColumns bool
	StartKey   *int64
	EndKey     *int64
	// Quoted ts bounds (where ts >= 'YYYY-MM-DD HH:MM:SS.mmm') stay as text
	// until the td layer knows the table precision: the C client converts
	// with strto time at the table unit and applies strict >/ < as ±1 tick
	// there. StartStrictText/EndStrictText mark the exclusive `>`/`<` form.
	StartText    string
	StartStrict  bool
	StartTextSet bool
	EndText      string
	EndStrict    bool
	EndTextSet   bool
	ColConds     []ColCond
	GroupBy      []string
	PartitionBy  []string
	OrderDesc    bool
	OrderBy      bool // any ORDER BY clause, ASC or DESC
	OrderColumn  string
	Limit        int64
	LimitSet     bool
	Offset       int64
	OffsetSet    bool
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
	// StateWindowColumn records STATE_WINDOW(column) for the native 2.x planner.
	StateWindowColumn string
	// FillSet marks a FILL clause (only valid on a window query, see
	// validateFillNode); FillMode is the lower-cased mode word and
	// FillValue the integer literal text of fill(VALUE, <n>).
	FillSet   bool
	FillMode  string
	FillValue string

	startSet, endSet bool
}

// ScalarProjection is one numeric column operation with a literal or column
// operand, such as `voltage + 1` or `voltage + current`.
type ScalarProjection struct {
	Column      string
	Operator    string
	Literal     string
	RightColumn string
	Expr        *ScalarExprNode // non-nil for nested/multi-operator expressions
	Alias       string
}

// ScalarExprNode is a numeric scalar expression leaf or binary operator.
// Leaves set Column or Literal; operator nodes set Op and both children.
type ScalarExprNode struct {
	Column, Literal string
	Op              string
	Left, Right     *ScalarExprNode
}

func scalarOperator(tok Token) (string, int) {
	switch tok {
	case tokNkPlus:
		return "+", 1
	case tokMinus, tokNkMinus:
		return "-", 1
	case tokNkStar:
		return "*", 2
	case tokNkSlash:
		return "/", 2
	default:
		return "", 0
	}
}

func parseScalarExprRest(s *scanner, left *ScalarExprNode, minPrec int) (*ScalarExprNode, error) {
	for {
		op, prec := scalarOperator(s.tok)
		if prec < minPrec {
			return left, nil
		}
		s.next()
		right, err := parseScalarExprAtom(s)
		if err != nil {
			return nil, err
		}
		if _, nextPrec := scalarOperator(s.tok); nextPrec > prec {
			right, err = parseScalarExprRest(s, right, prec+1)
			if err != nil {
				return nil, err
			}
		}
		left = &ScalarExprNode{Op: op, Left: left, Right: right}
	}
}

func parseScalarExprAtom(s *scanner) (*ScalarExprNode, error) {
	sign := ""
	if s.tok == tokNkMinus || s.tok == tokNkPlus {
		sign = s.word()
		s.next()
	}
	switch s.tok {
	case tokNkInteger, tokNkFloat:
		literal := sign + s.word()
		if s.tok == tokNkInteger {
			if _, err := strconv.ParseInt(literal, 10, 64); err != nil {
				return nil, s.err("arithmetic integer literal is out of range")
			}
		} else if _, err := strconv.ParseFloat(literal, 64); err != nil {
			return nil, s.err("bad arithmetic float literal")
		}
		s.next()
		return &ScalarExprNode{Literal: literal}, nil
	case tokNkLp:
		if sign != "" {
			return nil, s.err("unary sign in scalar expressions must precede a numeric literal")
		}
		s.next()
		left, err := parseScalarExprAtom(s)
		if err != nil {
			return nil, err
		}
		left, err = parseScalarExprRest(s, left, 1)
		if err != nil {
			return nil, err
		}
		if s.tok != tokNkRp {
			return nil, s.err("expected ) in scalar expression")
		}
		s.next()
		return left, nil
	default:
		if sign != "" {
			return nil, s.err("unary sign in scalar expressions must precede a numeric literal")
		}
		column, ok := s.name()
		if !ok {
			return nil, s.err("expected numeric literal, column, or ( in scalar expression")
		}
		s.next()
		return &ScalarExprNode{Column: column}, nil
	}
}

func scalarProjectionOf(expr *ScalarExprNode) *ScalarProjection {
	if expr == nil || expr.Op == "" || expr.Left == nil || expr.Right == nil || expr.Left.Column == "" {
		return nil
	}
	p := &ScalarProjection{Column: expr.Left.Column, Operator: expr.Op}
	if expr.Right.Column != "" && expr.Right.Op == "" && expr.Right.Literal == "" {
		p.RightColumn = expr.Right.Column
		return p
	}
	if expr.Right.Op == "" && expr.Right.Literal != "" && expr.Right.Column == "" {
		p.Literal = expr.Right.Literal
		return p
	}
	return nil
}

// AggItem is one selectivity-function projection item: `count(*)`,
// `count(col)`, `sum(col)` or the two-argument `top(col, k)` / `bottom(col, k)`.
type AggItem struct {
	Func  string // lower-cased function name
	Col   string // "*" or the operand column name
	Alias string // explicit AS result name
	K     int64  // row count of top/bottom or mavg window, valid when KSet
	KSet  bool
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
	CondIn
	CondLike
	CondBetween
)

// ColCond is one `column <op> literal` condition with its join to the previous
// WHERE term. The planner builds AND-before-OR trees from this flat sequence.
type ColCond struct {
	Col    string
	Op     CondOp
	Val    Field
	Values []Field // set for IN; one condition whose alternatives are grouped
	// Or joins this condition to the previous WHERE condition with OR;
	// otherwise the join is AND.
	Or bool
}

func IsSelectStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	return s.tok == tokSelect
}

// ParseSimpleSelect parses the supported one-table SELECT subset, including
// filters, aggregates, windows and grouping clauses. Planner-only combinations
// are retained here and validated before a native request is sent.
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
			var name string
			var expr *ScalarExprNode
			if s.tok == tokNkLp {
				var err error
				expr, err = parseScalarExprAtom(s)
				if err != nil {
					return nil, err
				}
				expr, err = parseScalarExprRest(s, expr, 1)
				if err != nil {
					return nil, err
				}
			} else {
				var ok bool
				name, ok = s.name()
				if !ok {
					return nil, s.err("expected a projected column")
				}
				s.next()
			}
			if expr != nil || s.tok == tokNkPlus || s.tok == tokMinus || s.tok == tokNkMinus || s.tok == tokNkStar || s.tok == tokNkSlash {
				if stmt.Scalar != nil || len(stmt.Columns) != 0 || len(stmt.Aggs) != 0 || stmt.AllColumns {
					return nil, fmt.Errorf("%w: arithmetic projections currently require one scalar expression", ErrOutsideNativeSubset)
				}
				if expr == nil {
					var err error
					expr, err = parseScalarExprRest(s, &ScalarExprNode{Column: name}, 1)
					if err != nil {
						return nil, err
					}
				}
				projection := scalarProjectionOf(expr)
				if projection == nil {
					projection = &ScalarProjection{Column: name, Expr: expr}
					if projection.Column == "" {
						projection.Column = expr.Column
					}
				}
				stmt.Scalar = projection
				if s.tok == tokAs {
					s.next()
					alias, ok := s.name()
					if !ok || alias == "" {
						return nil, s.err("expected a scalar expression alias after AS")
					}
					stmt.Scalar.Alias = alias
					s.next()
				}
				if stmt.Scalar.Expr != nil && stmt.Scalar.Alias == "" {
					return nil, fmt.Errorf("%w: nested scalar expressions require an explicit alias", ErrOutsideNativeSubset)
				}
				if s.tok == tokNkComma {
					return nil, fmt.Errorf("%w: arithmetic projection cannot be mixed with other projections", ErrOutsideNativeSubset)
				}
				break
			}
			if name == "" {
				return nil, s.err("expected a projected column")
			}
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
				if s.tok == tokAs {
					s.next()
					alias, ok := s.name()
					if !ok || alias == "" {
						return nil, s.err("expected an aggregate alias after AS")
					}
					item.Alias = alias
					s.next()
				}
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
		joinOr := false
		for {
			before := len(stmt.ColConds)
			if err := stmt.parseWhereCond(s); err != nil {
				return nil, err
			}
			if len(stmt.ColConds) == before {
				if joinOr {
					return nil, fmt.Errorf("%w: OR mixed with timestamp bounds has no captured 2.6 plan", ErrOutsideNativeSubset)
				}
			} else {
				stmt.ColConds[len(stmt.ColConds)-1].Or = joinOr
			}
			if s.tok != tokAnd && s.tok != tokOr {
				break
			}
			joinOr = s.tok == tokOr
			if joinOr && (stmt.startSet || stmt.endSet || stmt.StartTextSet || stmt.EndTextSet) {
				return nil, fmt.Errorf("%w: OR mixed with timestamp bounds has no captured 2.6 plan", ErrOutsideNativeSubset)
			}
			s.next()
		}
	}
	if s.tok == tokGroup || s.tok == tokPartition {
		partition := s.tok == tokPartition
		clause := "GROUP BY"
		if partition {
			clause = "PARTITION BY"
		}
		s.next()
		if s.tok != tokBy {
			return nil, s.err("expected BY after " + clause[:len(clause)-3])
		}
		s.next()
		var names []string
		for {
			name, ok := s.name()
			if !ok {
				return nil, s.err("expected column after " + clause)
			}
			names = append(names, name)
			s.next()
			if s.tok != tokNkComma {
				break
			}
			s.next()
		}
		if partition {
			stmt.PartitionBy = names
			return nil, fmt.Errorf("%w: PARTITION BY is not implemented by the native 2.x planner", ErrOutsideNativeSubset)
		}
		stmt.GroupBy = names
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
	if s.tok == tokStateWindow {
		if stmt.IntervalSet || stmt.SessionGap != "" {
			return nil, s.err("STATE_WINDOW cannot be combined with INTERVAL or SESSION")
		}
		s.next()
		if s.tok != tokNkLp {
			return nil, s.err("expected ( after STATE_WINDOW")
		}
		s.next()
		name, ok := s.name()
		if !ok {
			return nil, s.err("STATE_WINDOW needs a column")
		}
		stmt.StateWindowColumn = name
		s.next()
		if s.tok != tokNkRp {
			return nil, s.err("expected ) after STATE_WINDOW column")
		}
		s.next()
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
	if s.tok == tokFill {
		if err := stmt.parseFill(s); err != nil {
			return nil, err
		}
	}
	if s.tok == tokOrder {
		stmt.OrderBy = true
		s.next()
		if s.tok != tokBy {
			return nil, s.err("expected BY")
		}
		s.next()
		name, ok := s.name()
		if !ok {
			return nil, s.err("expected an ORDER BY column")
		}
		groupKey := false
		for _, key := range stmt.GroupBy {
			if strings.EqualFold(name, key) {
				groupKey = true
				break
			}
		}
		if len(stmt.GroupBy) > 0 && !groupKey || len(stmt.GroupBy) == 0 && !strings.EqualFold(name, "ts") {
			return nil, s.err("ORDER BY only supports ts or a GROUP BY key")
		}
		stmt.OrderColumn = name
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
	if !stmt.AllColumns && len(stmt.Columns) == 0 && len(stmt.Aggs) == 0 && stmt.Scalar == nil {
		return nil, fmt.Errorf("%w: SELECT needs at least one column", errs.TscSqlSyntaxError)
	}
	return stmt, nil
}

// isLegacyTsLiteral checks the two shapes the 2.6 tokenizer accepts inside a
// quoted ts bound: "YYYY-MM-DD HH:MM:SS" and "YYYY-MM-DD HH:MM:SS.mmm".
func isLegacyTsLiteral(v string) bool {
	if len(v) != 19 && len(v) != 23 {
		return false
	}
	if v[4] != '-' || v[7] != '-' || v[10] != ' ' || v[13] != ':' || v[16] != ':' {
		return false
	}
	if len(v) == 23 && v[19] != '.' {
		return false
	}
	for i := 0; i < len(v); i++ {
		switch i {
		case 4, 7, 10, 13, 16, 19:
			continue
		}
		if v[i] < '0' || v[i] > '9' {
			return false
		}
	}
	return true
}

// parseWhereCond consumes one WHERE condition: a ts bound goes to the
// scan window — integer epoch literals collapse to StartKey/EndKey, quoted
// datetime literals stay as text for the td layer's precision-aware
// conversion — and every other `column <op> literal` goes to the ColConds
// chain the driver pushes down as the 2.x colCond expr tree.
func (stmt *SelectStatement) parseWhereCond(s *scanner) error {
	name, ok := s.name()
	if !ok {
		return s.err("expected a column name in WHERE")
	}
	s.next()
	if s.tok == tokBetween {
		if strings.EqualFold(name, "ts") {
			return fmt.Errorf("%w: timestamp BETWEEN has no captured 2.6 plan", ErrOutsideNativeSubset)
		}
		s.next()
		low, err := s.field()
		if err != nil {
			return err
		}
		s.next()
		if s.tok != tokAnd {
			return s.err("expected AND in BETWEEN range")
		}
		s.next()
		high, err := s.field()
		if err != nil {
			return err
		}
		s.next()
		stmt.ColConds = append(stmt.ColConds, ColCond{Col: name, Op: CondBetween, Values: []Field{low, high}})
		return nil
	}
	if s.tok == tokIn {
		if strings.EqualFold(name, "ts") {
			return fmt.Errorf("%w: timestamp IN has no captured 2.6 plan", ErrOutsideNativeSubset)
		}
		s.next()
		if s.tok != tokNkLp {
			return s.err("expected ( after IN")
		}
		var values []Field
		for {
			s.next()
			value, err := s.field()
			if err != nil {
				return err
			}
			values = append(values, value)
			s.next()
			if s.tok == tokNkRp {
				s.next()
				break
			}
			if s.tok != tokNkComma {
				return s.err("expected , or ) in IN list")
			}
		}
		stmt.ColConds = append(stmt.ColConds, ColCond{Col: name, Op: CondIn, Values: values})
		return nil
	}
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
	case tokLike:
		op = CondLike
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
		if f.Kind == FieldStr {
			// C strto time accepts only the epoch-milli forms
			// "YYYY-MM-DD HH:MM:SS[.mmm]"; the tick conversion and strict
			// ±1 belong to the td layer, which knows the table precision.
			if op != CondGe && op != CondGt && op != CondLe && op != CondLt {
				return s.err("quoted ts bound needs >=, >, <= or <")
			}
			if !isLegacyTsLiteral(f.Text) {
				return s.err("quoted ts bound needs YYYY-MM-DD HH:MM:SS[.mmm]")
			}
			switch op {
			case CondGe, CondGt:
				if stmt.startSet || stmt.StartTextSet {
					return s.err("duplicate ts lower bound")
				}
				stmt.StartText, stmt.StartStrict, stmt.StartTextSet = f.Text, op == CondGt, true
			case CondLe, CondLt:
				if stmt.endSet || stmt.EndTextSet {
					return s.err("duplicate ts upper bound")
				}
				stmt.EndText, stmt.EndStrict, stmt.EndTextSet = f.Text, op == CondLt, true
			}
			return nil
		}
		if f.Kind != FieldInt {
			return s.err("expected timestamp integer or quoted datetime")
		}
		n, perr := strconv.ParseInt(f.Text, 10, 64)
		if perr != nil {
			return s.err("expected timestamp integer")
		}
		if stmt.StartTextSet || stmt.EndTextSet {
			return s.err("cannot mix an epoch ts bound with a quoted datetime bound")
		}
		switch op {
		case CondGe, CondGt, CondEq:
			if stmt.startSet || op == CondEq && stmt.endSet {
				return s.err("duplicate ts bound")
			}
			lo := n
			if op == CondGt {
				if n == math.MaxInt64 {
					return s.err("strict timestamp lower bound overflows int64")
				}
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
				if n == math.MinInt64 {
					return s.err("strict timestamp upper bound overflows int64")
				}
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
		return fmt.Errorf("%w: column not-equal relation has no verified native query plan at offset %d in %s",
			ErrOutsideNativeSubset, s.pos, s.abbrev())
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

// parseFill consumes `FILL(<mode>[, <int>])` the way validateFillNode reads
// the token list: one mode word, plus VALUE literals. Only the single
// integer VALUE captured by the 2.6 goldens is accepted here; every other
// shape (multiple values, non-integer literals, LINEAR) stays a syntax
// error or a td-layer subset rejection.
func (stmt *SelectStatement) parseFill(s *scanner) error {
	// validateFillNode msg5: "fill only available for interval query".
	if !stmt.IntervalSet && stmt.SessionGap == "" {
		return s.err("FILL requires an INTERVAL or SESSION clause")
	}
	s.next()
	if s.tok != tokNkLp {
		return s.err("expected ( after FILL")
	}
	s.next()
	var mode string
	switch s.tok {
	case tokNone:
		mode = "none"
	case tokNull:
		mode = "null"
	case tokValue:
		mode = "value"
	case tokPrev:
		mode = "prev"
	case tokNext:
		mode = "next"
	case tokLinear:
		mode = "linear"
	default:
		return s.err("invalid fill option")
	}
	s.next()
	if mode == "value" {
		if s.tok != tokNkComma {
			return s.err("FILL VALUE needs a literal")
		}
		s.next()
		f, err := s.field()
		if err != nil {
			return err
		}
		if f.Kind != FieldInt {
			return s.err("FILL VALUE supports integer literals only")
		}
		stmt.FillValue = f.Text
		s.next()
	}
	if s.tok != tokNkRp {
		return s.err("expected ) after the FILL option")
	}
	s.next()
	stmt.FillMode, stmt.FillSet = mode, true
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
