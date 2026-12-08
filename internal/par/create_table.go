package par

import (
	"fmt"
	"strconv"

	"github.com/maczh/td-go/v2/errs"
	"github.com/maczh/td-go/v2/types"
)

type CreateTableColumn struct {
	Name  string
	Type  types.Type
	Bytes int32
}

type CreateTableStatement struct {
	Database    string
	Table       string
	IfNotExists bool
	Columns     []CreateTableColumn
}

func IsCreateTableStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokCreate {
		return false
	}
	s.next()
	return s.tok == tokTable
}

// ParseCreateTable accepts plain table definitions with scalar columns and an optional
// length on BINARY/VARCHAR/NCHAR/VARBINARY. Other CREATE TABLE clauses are left to adapters.
func ParseCreateTable(sql string) (*CreateTableStatement, error) {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokCreate {
		return nil, s.err("expected CREATE")
	}
	s.next()
	if s.tok != tokTable {
		return nil, s.err("expected TABLE")
	}
	s.next()
	stmt := &CreateTableStatement{}
	if s.tok == tokIf {
		s.next()
		if s.tok != tokNot {
			return nil, s.err("expected NOT EXISTS")
		}
		s.next()
		if s.tok != tokExists {
			return nil, s.err("expected EXISTS")
		}
		stmt.IfNotExists = true
		s.next()
	}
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
	if s.tok != tokNkLp {
		return nil, s.err("expected column list")
	}
	s.next()
	for {
		colName, ok := s.name()
		if !ok {
			return nil, s.err("expected a column name")
		}
		s.next()
		col, err := parseCreateColumnType(s)
		if err != nil {
			return nil, err
		}
		col.Name = colName
		stmt.Columns = append(stmt.Columns, col)
		if s.tok == tokNkRp {
			s.next()
			break
		}
		if s.tok != tokNkComma {
			return nil, s.err("expected ',' or ')' after column")
		}
		s.next()
	}
	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		if isWord(s.word()) && !structural[s.tok] {
			return nil, fmt.Errorf("%w: CREATE TABLE clause %q at offset %d in %s", ErrOutsideNativeSubset, s.word(), s.pos, s.abbrev())
		}
		return nil, fmt.Errorf("%w: expected end of CREATE TABLE statement", errs.TscSqlSyntaxError)
	}
	if len(stmt.Columns) < 2 || stmt.Columns[0].Type != types.Timestamp {
		return nil, fmt.Errorf("%w: CREATE TABLE requires a TIMESTAMP first column and at least one data column", errs.TscSqlSyntaxError)
	}
	return stmt, nil
}

func parseCreateColumnType(s *scanner) (CreateTableColumn, error) {
	var typ types.Type
	switch s.tok {
	case tokTimestamp:
		typ = types.Timestamp
	case tokBool:
		typ = types.Bool
	case tokTinyint:
		typ = types.TinyInt
	case tokSmallint:
		typ = types.SmallInt
	case tokInt, tokInteger:
		typ = types.Int
	case tokBigint:
		typ = types.BigInt
	case tokFloat:
		typ = types.Float
	case tokDouble:
		typ = types.Double
	case tokBinary, tokVarchar:
		typ = types.VarChar
	case tokNchar:
		typ = types.NChar
	case tokVarbinary:
		typ = types.VarBinary
	default:
		if isWord(s.word()) && !structural[s.tok] {
			return CreateTableColumn{}, fmt.Errorf("%w: column type %q", ErrOutsideNativeSubset, s.word())
		}
		return CreateTableColumn{}, s.err("expected a supported column type")
	}
	s.next()
	if s.tok == tokUnsigned {
		switch typ {
		case types.TinyInt:
			typ = types.UTinyInt
		case types.SmallInt:
			typ = types.USmallInt
		case types.Int:
			typ = types.UInt
		case types.BigInt:
			typ = types.UBigInt
		default:
			return CreateTableColumn{}, s.err("UNSIGNED only applies to integer types")
		}
		s.next()
	}
	width := int32(typ.Size())
	if typ.IsVarLen() {
		if s.tok != tokNkLp {
			return CreateTableColumn{}, s.err("expected a type length")
		}
		s.next()
		if s.tok != tokNkInteger {
			return CreateTableColumn{}, s.err("expected an integer type length")
		}
		n, err := strconv.ParseInt(s.word(), 0, 32)
		if err != nil || n < 1 {
			return CreateTableColumn{}, s.err("invalid type length")
		}
		s.next()
		if s.tok != tokNkRp {
			return CreateTableColumn{}, s.err("expected ')' after type length")
		}
		s.next()
		width = int32(n + 2)
		if typ == types.NChar {
			width = int32(n*4 + 2)
		}
	}
	return CreateTableColumn{Type: typ, Bytes: width}, nil
}
