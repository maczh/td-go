package driver

import (
	"errors"
	"strings"
)

// ErrSQLRequiresAdapter reports a statement that only taosadapter can run, on a
// connection that does not have one. It is an error rather than driver.ErrSkip
// because there is nothing to skip: TDengine's native protocol carries a query plan,
// not SQL text, so the statement has no native form to fall back to. It matches with
// errors.Is.
var ErrSQLRequiresAdapter = errors.New("driver: statement needs taosadapter")

// Op is the kind of statement, which is the only thing routing is allowed to look at.
// Reading SQL text to guess a route is how a driver ends up sending an INSERT to a
// planner, so the classification is deliberately coarse: the leading keyword.
type Op int

const (
	// OpOther is anything this package does not name: an unfamiliar leading keyword, or
	// a statement that opens with punctuation, a digit or a literal, where the first word
	// is not something the server parsed as a keyword. It routes like a query, which is
	// the safe direction: the adapter runs whatever the server parses, while guessing
	// native would drop a statement on the floor.
	OpOther Op = iota
	OpSelect
	OpShow
	OpInsert
	OpDelete
	OpUpdate
	OpCreate
	OpDrop
	OpAlter
	OpUse
)

func (o Op) String() string {
	switch o {
	case OpSelect:
		return "select"
	case OpShow:
		return "show"
	case OpInsert:
		return "insert"
	case OpDelete:
		return "delete"
	case OpUpdate:
		return "update"
	case OpCreate:
		return "create"
	case OpDrop:
		return "drop"
	case OpAlter:
		return "alter"
	case OpUse:
		return "use"
	default:
		return "other"
	}
}

// opNames maps the leading keyword to the operation. TDengine has no CASE-insensitive
// keyword set to consult from the client side, and its parser accepts any case, so
// this table is keyed upper-case against an upper-cased first word.
var opNames = map[string]Op{
	"SELECT": OpSelect,
	"SHOW":   OpShow,
	"INSERT": OpInsert,
	"DELETE": OpDelete,
	"UPDATE": OpUpdate,
	"CREATE": OpCreate,
	"DROP":   OpDrop,
	"ALTER":  OpAlter,
	"USE":    OpUse,
}

// Classify reads the leading keyword of a statement, stepping over whitespace and
// comments. It never claims to understand the statement: an INSERT
// ... SELECT is still an insert, and the route that follows from that is a property of
// the first keyword, which is all the routing layer is allowed to depend on.
//
// When the native write paths land, this is the seam they go through: an INSERT ...
// VALUES becomes a stmt2 or a raw block submission and stops needing the adapter,
// while SELECT and SHOW keep needing it.
func Classify(sql string) Op {
	word := firstKeyword(sql)
	if word == "" {
		return OpOther
	}
	if op, ok := opNames[word]; ok {
		return op
	}
	return OpOther
}

// firstKeyword returns the upper-cased leading run of letters, or "" unless the statement
// opens with one. Whitespace and comments are stepped over; any other byte -- a
// parenthesis, a digit, a literal -- ends the search rather than being walked past, since
// a keyword reached through punctuation is not the keyword the server parsed first.
func firstKeyword(sql string) string {
	i := 0
	for i < len(sql) {
		switch {
		case sql[i] == '-' && i+1 < len(sql) && sql[i+1] == '-', sql[i] == '#':
			i = skipLine(sql, i)
		case sql[i] == '/' && i+1 < len(sql) && sql[i+1] == '*':
			i = skipBlockComment(sql, i)
		case isKeywordByte(sql[i]):
			start := i
			for i < len(sql) && isKeywordByte(sql[i]) {
				i++
			}
			return strings.ToUpper(sql[start:i])
		case sql[i] == ' ' || sql[i] == '\t' || sql[i] == '\n' || sql[i] == '\r' ||
			sql[i] == '\v' || sql[i] == '\f':
			i++
		default:
			return ""
		}
	}
	return ""
}

func isKeywordByte(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// skipLine returns the index after the newline that ends the line comment at i, or the
// end of the statement when there is none.
func skipLine(sql string, i int) int {
	for i < len(sql) && sql[i] != '\n' {
		i++
	}
	return i
}

// skipBlockComment returns the index past the */ that closes the comment at i. An
// unterminated comment runs to the end of the statement, which is how the server reads
// it too.
func skipBlockComment(sql string, i int) int {
	if end := strings.Index(sql[i+2:], "*/"); end >= 0 {
		return i + 2 + end + 2
	}
	return len(sql)
}

// skipQuoted returns the index past the closing delimiter q. It honours backslash
// escapes and a doubled delimiter, stops at a newline for a backquoted name (which
// TDengine does not let span lines), and treats an unterminated quote as running to the
// end of the statement.
func skipQuoted(sql string, i int, q byte) int {
	i++ // past the opening delimiter
	for i < len(sql) {
		switch {
		case sql[i] == '\\' && q != '`':
			i += 2
		case sql[i] == q:
			if i+1 < len(sql) && sql[i+1] == q {
				i += 2
				continue
			}
			return i + 1
		case sql[i] == '\n' && q == '`':
			return i
		default:
			i++
		}
	}
	return i
}
