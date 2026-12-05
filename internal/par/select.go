package par

import (
	"fmt"
	"strconv"

	"github.com/maczh/td-go/v2/errs"
)

// SelectStatement is the first native read-plan shape: a projection of stored
// columns from one physical table, with no expression or filter nodes.
type SelectStatement struct {
	Database   string
	Table      string
	Columns    []string
	AllColumns bool
	StartKey   *int64
	EndKey     *int64
	OrderDesc  bool
	Limit      int64
	LimitSet   bool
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
			stmt.Columns = append(stmt.Columns, name)
			s.next()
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
		name, ok := s.name()
		if !ok || name != "ts" {
			return nil, s.err("WHERE only supports ts")
		}
		s.next()
		if s.tok != tokNkGe && s.tok != tokNkGt {
			return nil, s.err("expected timestamp lower bound")
		}
		inclusive := s.tok == tokNkGe
		s.next()
		n, err := strconv.ParseInt(s.word(), 10, 64)
		if err != nil {
			return nil, s.err("expected timestamp integer")
		}
		if s.tok != tokNkInteger {
			return nil, s.err("expected timestamp integer")
		}
		stmt.StartKey = new(int64)
		*stmt.StartKey = n
		if !inclusive {
			*stmt.StartKey++
		}
		s.next()
		if s.tok == tokAnd {
			s.next()
			name, ok = s.name()
			if !ok || name != "ts" {
				return nil, s.err("WHERE only supports ts")
			}
			s.next()
			inclusive = s.tok == tokNkLe
			if s.tok != tokNkLe && s.tok != tokNkLt {
				return nil, s.err("expected timestamp upper bound")
			}
			s.next()
			if s.tok != tokNkInteger {
				return nil, s.err("expected timestamp integer")
			}
			n, err = strconv.ParseInt(s.word(), 10, 64)
			if err != nil {
				return nil, s.err("expected timestamp integer")
			}
			stmt.EndKey = new(int64)
			*stmt.EndKey = n
			if !inclusive {
				*stmt.EndKey--
			}
			s.next()
		}
	}
	if s.tok == tokOrder {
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
	}
	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		return nil, fmt.Errorf("%w: native single-table SELECT does not yet support trailing clauses", errs.TscSqlSyntaxError)
	}
	if !stmt.AllColumns && len(stmt.Columns) == 0 {
		return nil, fmt.Errorf("%w: SELECT needs at least one column", errs.TscSqlSyntaxError)
	}
	return stmt, nil
}
