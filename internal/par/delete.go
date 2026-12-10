package par

func IsDeleteStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	return s.tok == tokDelete
}

// ParseTimestampDelete parses a DELETE limited to the primary timestamp.
// It uses the SELECT timestamp parser so exclusive bounds are interpreted
// consistently and rejects predicates that cannot be encoded as a range.
func ParseTimestampDelete(sql string) (*SelectStatement, error) {
	s := &scanner{src: []byte(sql)}
	s.next()
	if s.tok != tokDelete {
		return nil, s.err("expected DELETE")
	}
	s.next()
	if s.tok != tokFrom {
		return nil, s.err("expected FROM")
	}
	s.next()
	stmt := &SelectStatement{}
	var ok bool
	if stmt.Table, ok = s.name(); !ok {
		return nil, s.err("expected a table name")
	}
	s.next()
	if s.tok == tokNkDot {
		if stmt.Database, stmt.Table, ok = s.qualifiedName(stmt.Table); !ok {
			return nil, s.err("expected a qualified table name")
		}
		s.next()
	}
	if s.tok != tokWhere {
		return nil, ErrOutsideNativeSubset
	}
	for {
		s.next()
		if err := stmt.parseWhereCond(s); err != nil {
			return nil, err
		}
		if len(stmt.ColConds) != 0 || (stmt.startSet || stmt.endSet) && (stmt.StartTextSet || stmt.EndTextSet) {
			return nil, ErrOutsideNativeSubset
		}
		if s.tok != tokAnd {
			break
		}
	}
	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		return nil, ErrOutsideNativeSubset
	}
	return stmt, nil
}
