package par

import (
	"fmt"

	"github.com/maczh/td-go/v3/errs"
)

type DropTableTarget struct {
	Database string
	Table    string
}

type DropTableStatement struct {
	IfExists bool
	Targets  []DropTableTarget
}

func IsDropTableStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokDrop {
		return false
	}
	s.next()
	return s.tok == tokTable
}

// ParseDropTable parses the native DROP TABLE target list used by execNativeDropTables.
func ParseDropTable(sql string) (*DropTableStatement, error) {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokDrop {
		return nil, s.err("expected DROP")
	}
	s.next()
	if s.tok != tokTable {
		return nil, s.err("expected TABLE")
	}
	s.next()
	stmt := &DropTableStatement{}
	if s.tok == tokIf {
		s.next()
		if s.tok != tokExists {
			return nil, s.err("expected EXISTS")
		}
		stmt.IfExists = true
		s.next()
	}
	for {
		first, ok := s.name()
		if !ok {
			return nil, s.err("expected a table name")
		}
		target := DropTableTarget{Table: first}
		s.next()
		if s.tok == tokNkDot {
			s.next()
			second, ok := s.name()
			if !ok {
				return nil, s.err("expected a table name after database qualifier")
			}
			target.Database, target.Table = first, second
			s.next()
		}
		stmt.Targets = append(stmt.Targets, target)
		if s.tok != tokNkComma {
			break
		}
		s.next()
	}
	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		return nil, fmt.Errorf("%w: expected end of DROP TABLE statement", errs.TscSqlSyntaxError)
	}
	return stmt, nil
}
