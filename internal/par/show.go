package par

import "strings"

type ShowStatement struct {
	Kind, Database, Pattern string
	HasPattern              bool
}

func IsShowStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	return s.tok == tokShow
}

func ParseShow(sql string) (ShowStatement, error) {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokShow {
		return ShowStatement{}, s.err("expected SHOW")
	}
	s.next()
	start := *s
	db, ok := s.name()
	s.next()
	stmt := ShowStatement{}
	if ok && s.tok == tokNkDot {
		stmt.Database = db
		s.next()
	} else {
		*s = start
	}
	switch s.tok {
	case tokUsers, tokDatabases, tokTables, tokDnodes, tokMnodes, tokVgroups,
		tokStables, tokConnections, tokQueries, tokStreams:
		stmt.Kind = strings.ToLower(s.word())
	default:
		return ShowStatement{}, ErrOutsideNativeSubset
	}
	dbScoped := s.tok == tokTables || s.tok == tokStables || s.tok == tokVgroups
	allowLike := s.tok == tokTables || s.tok == tokStables
	if stmt.Database != "" && !dbScoped {
		return ShowStatement{}, ErrOutsideNativeSubset
	}
	s.next()
	if allowLike && s.tok == tokLike {
		s.next()
		if s.tok != tokNkString {
			return ShowStatement{}, s.err("expected a quoted SHOW pattern")
		}
		stmt.Pattern, stmt.HasPattern = unquote(s.word(), 0), true
		s.next()
	}
	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		return ShowStatement{}, ErrOutsideNativeSubset
	}
	return stmt, nil
}
