package par

import (
	"fmt"
	"strconv"

	"github.com/maczh/td-go/v3/errs"
)

// DatabaseOp is the native database DDL command represented by DatabaseStatement.
type DatabaseOp uint8

const (
	CreateDatabase DatabaseOp = iota + 1
	DropDatabase
)

// DatabaseStatement is the native subset of CREATE/DROP DATABASE translated in this package.
type DatabaseStatement struct {
	Op          DatabaseOp
	Name        string
	IfNotExists bool
	IfExists    bool
	Force       bool
	Vgroups     int32
}

// IsDatabaseStatement reports whether the first two significant tokens form CREATE/DROP DATABASE.
func IsDatabaseStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokCreate && s.tok != tokDrop {
		return false
	}
	s.next()
	return s.tok == tokDatabase
}

// ParseDatabaseStatement parses basic database DDL with optional IF [NOT] EXISTS, VGROUPS, and DROP FORCE.
// Unspecified database options stay server-defaulted by the native CREATE DATABASE message; an option this
// struct has no field for answers ErrOutsideNativeSubset, which is how the caller learns to route the
// statement somewhere that understands it instead of reporting a syntax error for valid SQL.
func ParseDatabaseStatement(sql string) (*DatabaseStatement, error) {
	s := &scanner{src: []byte(sql)}
	s.next()
	stmt := &DatabaseStatement{Vgroups: -1}
	switch s.tok {
	case tokCreate:
		stmt.Op = CreateDatabase
	case tokDrop:
		stmt.Op = DropDatabase
	default:
		return nil, s.err("expected CREATE or DROP")
	}
	s.next()
	if s.tok != tokDatabase {
		return nil, s.err("expected DATABASE")
	}
	s.next()
	if s.tok == tokIf {
		s.next()
		if stmt.Op == CreateDatabase {
			if s.tok != tokNot {
				return nil, s.err("expected NOT EXISTS")
			}
			s.next()
			if s.tok != tokExists {
				return nil, s.err("expected EXISTS")
			}
			stmt.IfNotExists = true
		} else {
			if s.tok != tokExists {
				return nil, s.err("expected EXISTS")
			}
			stmt.IfExists = true
		}
		s.next()
	}
	name, ok := s.name()
	if !ok {
		return nil, s.err("expected a database name")
	}
	stmt.Name = name
	s.next()
	for s.tok != tokEOF && s.tok != tokNkSemi {
		switch s.tok {
		case tokVgroups:
			if stmt.Op != CreateDatabase {
				return nil, s.err("VGROUPS only applies to CREATE DATABASE")
			}
			s.next()
			if s.tok != tokNkInteger {
				return nil, s.err("expected an integer after VGROUPS")
			}
			v, err := strconv.ParseInt(s.word(), 0, 32)
			if err != nil || v < 1 {
				return nil, fmt.Errorf("%w: invalid VGROUPS value %q", errs.TscSqlSyntaxError, s.word())
			}
			stmt.Vgroups = int32(v)
			s.next()
		case tokForce:
			if stmt.Op != DropDatabase {
				return nil, s.err("FORCE only applies to DROP DATABASE")
			}
			stmt.Force = true
			s.next()
		default:
			word := s.word()
			// Only a word can name an option, so a digit, a quote or a clause keyword here is a statement the
			// server would refuse too. A word is real SQL this struct simply has no field for: the caller runs
			// it through the adapter instead of hearing about a syntax error it did not make.
			if !isWord(word) || structural[s.tok] {
				return nil, s.err("expected a database option")
			}
			return nil, fmt.Errorf("%w: database option %q at offset %d in %s",
				ErrOutsideNativeSubset, word, s.pos, s.abbrev())
		}
	}
	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		return nil, s.err("expected end of database statement")
	}
	return stmt, nil
}
