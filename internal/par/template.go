package par

import (
	"errors"
	"fmt"
	"strings"

	"github.com/maczh/td-go/v3/errs"
)

// ErrOutsideNativeSubset reports a statement that is well-formed SQL but uses something this parser does not
// model, as opposed to s.err's shape for malformed input, which mirrors the server's own syntax refusal. The
// distinction is what lets td.Exec fall back to the adapter route for an option it has no message field for
// while still reporting a parse failure for a statement no server would accept. A parser returns it before
// any request leaves the client, so a fallback cannot repeat work.
var ErrOutsideNativeSubset = errors.New("outside the native SQL subset")

// FieldKind is what one value inside a TAGS(...) or VALUES(...) list spells. It is a shape, not a value:
// the text is kept as written and td's valueEncoder turns it into the column's type, which is where the
// width, range and timestamp-unit rules already live.
//
// The set mirrors checkAndTrimValue (parInsertSql.c:1751), the C's list of value tokens, with two forms
// taken out because both target generations refuse them in a live insert -- DEFAULT ("invalid data or
// symbol", it belongs to CREATE TABLE, not to a values list) and a dotted quad, which the scanner reports
// as one token (TK_NK_IPTOKEN) and the insert parser refuses. A quoted name is refused too, so a
// backticked word is never a value here.
type FieldKind uint8

const (
	// FieldParam is a '?', which the caller binds. A plain SQL client rejects this token in a values
	// list (parInsertSql.c:1752); a prepared template is the only place it means anything, which is why
	// this parser exists.
	FieldParam FieldKind = iota
	// FieldNull is the NULL keyword. A NULL tag gets no entry in the STag blob at all, which is the shape
	// proto's tag encoder already produces (parInsertSql.c:1703, :1720).
	FieldNull
	// FieldNow is the word now, FieldToday the word today. Both accept the call form, `now()`, and both
	// may carry a duration offset (`now-1s`), which Offset holds as text with its sign, because turning
	// it into nanoseconds needs the table's timestamp precision. Evaluated when the rows are encoded, not
	// when the template is parsed: one statement bound twice yields two timestamps, which is what the C
	// does, since parseTime calls taosGetTimestamp at parse time of each submit.
	FieldNow
	FieldToday
	// FieldBool is true or false -- the only words the scanner turns into a token of their own without
	// keywordTable listing them (parToken.h:29-37).
	FieldBool
	// FieldInt is an integer literal, with a 0x or 0b prefix kept so the base survives, and a leading
	// sign folded into the text.
	FieldInt
	// FieldFloat is a float literal, including the forms with no fractional part (1., 1e5).
	FieldFloat
	// FieldStr is a quoted string with its delimiters removed. Backslash escapes are left as written, and
	// a doubled delimiter stays doubled: nothing here turns text into a value, so the encoder sees the
	// same bytes the SQL did.
	FieldStr
	// FieldDur is a duration token such as 1s or 9b (TK_NK_VARIABLE). As a value it is a string for the
	// column, and as an offset it is a span; which one it is depends on the column type, so the parser
	// does not decide.
	FieldDur
)

func (k FieldKind) String() string {
	switch k {
	case FieldParam:
		return "param"
	case FieldNull:
		return "null"
	case FieldNow:
		return "now"
	case FieldToday:
		return "today"
	case FieldBool:
		return "bool"
	case FieldInt:
		return "int"
	case FieldFloat:
		return "float"
	case FieldStr:
		return "string"
	case FieldDur:
		return "duration"
	}
	return "unknown"
}

// Field is one value in a values list.
type Field struct {
	Kind FieldKind
	// Text is the token's own text: the digits of a number (with sign and radix prefix), the letters of a
	// boolean, the contents of a quoted string, or a duration such as "1s". Empty for NULL, now and today.
	Text string
	// Quote is the delimiter a FieldStr was written with, `'` or `"`, and zero for every other kind. The
	// contents are given with the delimiters removed, so a doubled delimiter -- which trimString
	// (parUtil.c:545) collapses to one -- can only be read back by a caller that knows which character
	// was doubled: the contents of `"a""b"` keep their two quotes when the string was single-quoted.
	Quote byte
	// Offset is the signed duration written after now or today: "now-1s" gives "-1s".
	Offset string
}

// Template is one parsed insert statement. It carries no resolved schema: the column and tag names are as
// written, and matching them to a table's columns and to the stable's tag order is td's job, because only
// a live description knows whether `insert into t values (?, ?)` names two columns or three.
//
// The grammar is TDengine's own insert grammar, taken from the value rules in parInsertSql.c and widened
// in two places that stmt2 needs and qPureParseInsert (parser.c:69) does not cover: the USING form, which
// that function refuses outright (parser.c:114), and more than one VALUES group. Every accepted shape was
// confirmed against both target generations with the statements listed in template_test.go.
//
// It is deliberately narrow elsewhere. One target per statement, no insert-select, no expressions beyond
// now plus or minus a duration, and no file form. Each of those comes back as an error the caller can act
// on rather than as a template that binds to the wrong thing.
type Template struct {
	// Database is the "db." prefix of the target, empty when the statement does not qualify it.
	Database string
	// Table is the target name as written, with any backquotes removed. Empty when TableIsParam.
	Table string
	// TableIsParam is the `insert into ? ...` form, where the child-table name arrives at bind time.
	TableIsParam bool
	// Stable is the USING target, empty when the statement does not create its table on write.
	Stable string
	// StableDatabase is the "db." prefix of the stable name, if written.
	StableDatabase string
	// TagNames is the optional `(t1, t2)` list after the stable name. Empty means the tag values are
	// positional, in the stable's own order.
	TagNames []string
	// TagValues is the TAGS(...) list, nil when the statement has none.
	TagValues []Field
	// Columns is the column list as written, including the word tbname when the statement names it. Empty
	// means the schema's own order applies.
	Columns []string
	// Rows holds one field slice per VALUES group, all of the same length.
	Rows [][]Field
}

// AutoCreate reports whether the statement creates its child table on write.
func (t *Template) AutoCreate() bool { return t.Stable != "" }

// NumParams counts the '?' placeholders, which is how many values a bind must supply in SQL order.
func (t *Template) NumParams() int {
	n := 0
	if t.TableIsParam {
		n++
	}
	for _, f := range t.TagValues {
		if f.Kind == FieldParam {
			n++
		}
	}
	for _, row := range t.Rows {
		for _, f := range row {
			if f.Kind == FieldParam {
				n++
			}
		}
	}
	return n
}

// structural lists the words this grammar consumes, so they cannot also be a table, column or tag name.
// Nothing else is reserved here, and the live grammar is why: TDengine 3.4.4.2 lexes 515 keywords against
// 341 in 3.3.6.0, so a generation-specific reserved list would refuse names both servers take. `insert into
// q (ts, count) values (now, 1)` succeeds on both -- while the same `count` needs backquotes in the CREATE
// TABLE that defines it. A name that is legal here and wrong in the schema is caught by that lookup.
var structural = map[Token]bool{
	tokInsert: true, tokInto: true, tokValues: true, tokUsing: true, tokTags: true,
	tokSelect: true, tokFrom: true, tokWhere: true, tokSet: true, tokUpdate: true, tokDelete: true,
}

// ParseInsert parses one insert statement into a Template. The text is scanned the way the C scans a
// string, so a NUL ends it and anything after an embedded NUL is not reached.
//
// What it decides is shape, and only shape. Two questions stay with the server because a client has no
// way to answer them: whether a name exists, and whether a value's text fits the column's type -- so
// `(v2) values (1)`, `(ts, v) values (now, true)` and `values (now)` against a four-column table all
// parse and then fail live. Arity is checked where both sides are visible, which is a column list against
// a row, or one row against another row of the same statement.
//
// One accepted statement is refused on purpose: the multi-table `values (...) c6 using ...` form is real
// SQL that a prepared template has no shape for. Every other verdict here is confirmed against both
// target generations by TestLiveInsertGrammarAgrees in the td package.
func ParseInsert(sql string) (*Template, error) {
	s := &scanner{src: []byte(sql)}
	t := &Template{}

	s.next()
	if s.tok != tokInsert {
		return nil, s.err("expected INSERT")
	}
	s.next()
	if s.tok != tokInto {
		return nil, s.err("expected INTO")
	}
	s.next()

	switch {
	case s.tok == tokNkQuestion:
		t.TableIsParam = true
		s.next()
	default:
		name, ok := s.name()
		if !ok {
			return nil, s.err("expected a table name or ?")
		}
		t.Table = name
		s.next()
		if s.tok == tokNkDot {
			if t.Database, t.Table, ok = s.qualifiedName(t.Table); !ok {
				return nil, s.err("expected a name after the dot")
			}
			s.next()
		}
	}

	if s.tok == tokUsing {
		s.next()
		name, ok := s.name()
		if !ok {
			return nil, s.err("expected a stable name after USING")
		}
		t.Stable = name
		s.next()
		if s.tok == tokNkDot {
			if t.StableDatabase, t.Stable, ok = s.qualifiedName(t.Stable); !ok {
				return nil, s.err("expected a name after the dot")
			}
			s.next()
		}
		if s.tok == tokNkLp {
			names, err := s.nameList("tag")
			if err != nil {
				return nil, err
			}
			t.TagNames = names
			s.next()
		}
		if s.tok == tokTags {
			s.next()
			fields, err := s.valueList("tag")
			if err != nil {
				return nil, err
			}
			t.TagValues = fields
			s.next()
		}
	}

	if s.tok == tokNkLp {
		names, err := s.nameList("column")
		if err != nil {
			return nil, err
		}
		t.Columns = names
		s.next()
	}

	if s.tok != tokValues {
		return nil, s.err("expected VALUES")
	}
	s.next()
	for {
		row, err := s.valueList("values")
		if err != nil {
			return nil, err
		}
		if len(t.Columns) > 0 && len(row) != len(t.Columns) {
			return nil, fmt.Errorf("%w: %d columns but %d values",
				errs.ParInvalidColumnsNum, len(t.Columns), len(row))
		}
		if len(t.Rows) > 0 && len(row) != len(t.Rows[0]) {
			return nil, fmt.Errorf("%w: row %d has %d values, row 1 has %d",
				errs.ParInvalidColumnsNum, len(t.Rows)+1, len(row), len(t.Rows[0]))
		}
		t.Rows = append(t.Rows, row)
		s.next()
		// Both separator forms are real: `values (1),(2)` and `values (1)(2)` each write two rows, because
		// the C's row loop only requires '(' to start a group.
		if s.tok == tokNkComma {
			s.next()
		}
		if s.tok != tokNkLp {
			break
		}
	}

	if s.tok == tokNkSemi {
		s.next()
	}
	if s.tok != tokEOF {
		return nil, s.err("expected the end of the statement")
	}
	return t, nil
}

// IsInsertStatement reports whether the first significant token is INSERT. It uses the same C-compatible
// scanner as ParseInsert, so leading comments and whitespace do not change dispatch.
func IsInsertStatement(sql string) bool {
	s := &scanner{src: []byte(sql)}
	s.next()
	return s.tok == tokInsert
}

// qualifiedName reads the half after a dot and returns database, name in that order. before is the name
// the caller already read, which a dot turns into the qualifier.
func (s *scanner) qualifiedName(before string) (string, string, bool) {
	if !s.next() {
		return "", "", false
	}
	n, ok := s.name()
	if !ok {
		return "", "", false
	}
	return before, n, true
}

// nameList reads "( a, b, c )": the tag-name or column-name list.
func (s *scanner) nameList(kind string) ([]string, error) {
	var names []string
	seen := map[string]bool{}
	s.next()
	for s.tok != tokNkRp {
		n, ok := s.name()
		if !ok {
			return nil, s.err("expected a " + kind + " name")
		}
		key := strings.ToUpper(n)
		if seen[key] {
			return nil, fmt.Errorf("%w: %s", errs.ParDuplicatedColumn, n)
		}
		seen[key] = true
		names = append(names, n)
		if !s.next() {
			return nil, s.err("unterminated " + kind + " list")
		}
		if s.tok != tokNkComma {
			break
		}
		s.next()
	}
	if s.tok != tokNkRp {
		return nil, s.err("expected , or ) in the " + kind + " list")
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("%w: empty %s list", errs.TscSqlSyntaxError, kind)
	}
	return names, nil
}

// valueList reads one "( v1, v2, ... )" group, which serves both the TAGS list and a VALUES row. The
// scanner is positioned on the opening paren.
func (s *scanner) valueList(kind string) ([]Field, error) {
	if s.tok != tokNkLp {
		return nil, s.err("expected ( before the " + kind)
	}
	s.next()
	var out []Field
	for s.tok != tokNkRp {
		f, err := s.field()
		if err != nil {
			return nil, err
		}
		out = append(out, f)
		if !s.next() {
			return nil, s.err("unterminated value list")
		}
		if s.tok != tokNkComma {
			break
		}
		s.next()
	}
	if s.tok != tokNkRp {
		return nil, s.err("expected , or ) in the value list")
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: empty value list", errs.TscSqlSyntaxError)
	}
	return out, nil
}

// field reads one value. A leading sign is absorbed here because the scanner has no signed-number token --
// `values (now, -5)` is two tokens, and both generations accept it.
func (s *scanner) field() (Field, error) {
	neg := false
	if s.tok == tokNkMinus || s.tok == tokNkPlus {
		neg = s.tok == tokNkMinus
		s.next()
		switch s.tok {
		case tokNkInteger, tokNkFloat, tokNkHex, tokNkBin, tokNkVariable:
		default:
			return Field{}, s.err("a sign must precede a number")
		}
	}
	f := Field{}
	if neg {
		f.Text = "-"
	}
	switch s.tok {
	case tokNkQuestion:
		f.Kind = FieldParam
	case tokNull:
		f.Kind = FieldNull
	case tokNow:
		f.Kind = FieldNow
	case tokToday:
		f.Kind = FieldToday
	case tokNkBool:
		// Kept as written rather than folded: a BOOL literal in a VARCHAR column stores the letters the
		// statement used, which a live 3.3.6.0 confirms with `values (now, true)` reading back "true".
		f.Kind, f.Text = FieldBool, s.word()
	case tokNkInteger, tokNkHex, tokNkBin:
		f.Kind, f.Text = FieldInt, f.Text+s.word()
	case tokNkFloat:
		f.Kind, f.Text = FieldFloat, f.Text+s.word()
	case tokNkVariable:
		f.Kind, f.Text = FieldDur, f.Text+s.word()
	case tokNkString:
		w := s.word()
		f.Kind, f.Text, f.Quote = FieldStr, unquote(w, 0), w[0]
	default:
		return Field{}, s.err("expected a value")
	}
	if f.Kind == FieldNow || f.Kind == FieldToday {
		f.Offset = s.timeOffset()
	}
	return f, nil
}

// timeOffset consumes `()` and then a signed duration after now or today, which is how the C's parseTime
// reaches taosGetTimestamp plus an interval (parInsertSql.c:462-505). It restores the cursor and returns
// "" when what follows is not that shape, leaving the caller to report the unexpected token -- which is
// also what the C does: it stops at anything that is not a sign.
//
// A bare number is not an offset. `now-1` fails on both target generations, because the C requires at
// least two characters there and then refuses an integer as the second operand.
func (s *scanner) timeOffset() string {
	save := *s
	s.next()
	if s.tok == tokNkLp {
		// The call form, `now()` and `today()`. Only an empty pair: an argument would be a different
		// function, and the insert path never reaches one.
		s.next()
		if s.tok != tokNkRp {
			*s = save
			return ""
		}
		// The pair belongs to the value now, so a later rollback has to land after it rather than on it.
		save = *s
		s.next()
	}
	var sign string
	switch s.tok {
	case tokNkMinus:
		sign = "-"
	case tokNkPlus:
		sign = "+"
	default:
		*s = save
		return ""
	}
	s.next()
	if s.tok != tokNkVariable {
		*s = save
		return ""
	}
	return sign + s.word()
}

// name reports whether the current token can serve as a table, column or tag name, and returns its text
// with any backquotes removed.
func (s *scanner) name() (string, bool) {
	switch s.tok {
	case tokNkId:
		return unquote(s.word(), '`'), true
	}
	if isWord(s.word()) && !structural[s.tok] {
		return s.word(), true
	}
	// A word containing a non-ASCII byte scans as TK_NK_ALIAS (parTokenizer.c:908), and the grammar keeps
	// that token for an `as` alias: `insert into db.设备 ...` is refused with PAR_SYNTAX_ERROR on both 3.3.6.0
	// and 3.4.4.2, while `insert into db.`设备` ...` -- a backquoted name, so TK_NK_ID -- works. Accepting the
	// alias here would push a template through that the server then rejects, which is the one thing a
	// client-side pre-parse is supposed to prevent.
	return "", false
}

// isWord reports whether text looks like an unquoted identifier: a letter or underscore, then only
// identifier bytes. A backquoted name never reaches this; it arrives as tokNkId with its delimiters on.
func isWord(text string) bool {
	if text == "" {
		return false
	}
	if b := text[0]; !(b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')) {
		return false
	}
	for i := 1; i < len(text); i++ {
		if !idChar(text[i]) {
			return false
		}
	}
	return true
}

// unquote strips a pair of delimiters from a token's text. The scanner keeps them because an unterminated
// quote and a terminated one must both be visible where the offset is reported, and the C's SToken
// carries the whole lexeme for the same reason.
func unquote(text string, delim byte) string {
	if text == "" {
		return text
	}
	q := text[0]
	if delim != 0 {
		q = delim
	}
	if len(text) >= 2 && text[len(text)-1] == q && (q == '`' || q == '\'' || q == '"') {
		return text[1 : len(text)-1]
	}
	return text
}

// tokEOF is the scanner's end-of-input marker, not a token tGetToken produces. The C's equivalent is
// TK_NK_NIL (ttokendef.h:44), which tStrGetToken assigns once the string is exhausted.
const tokEOF Token = 0xffff

// scanner walks a statement one token at a time. Unlike the C's SToken loop it skips space and comment
// tokens itself, since an insert template has no use for either and every caller would skip them.
type scanner struct {
	src []byte
	cur int // where the next token will start
	pos int // offset of the current token
	end int // one past it
	tok Token
}

// next advances to the following significant token and reports whether the input ran out. A zero length
// from GetToken means an illegal byte, which stays visible to the caller as tokNkIllegal.
func (s *scanner) next() bool {
	for s.cur < len(s.src) {
		tok, n := GetToken(s.src[s.cur:])
		if n == 0 && s.src[s.cur] == 0 {
			// The C reads a NUL-terminated string, so this byte is the end of the statement rather than
			// an illegal token. Anything written after an embedded NUL is not reached, which is what the
			// caller has to know before trusting a template it parsed from user text.
			break
		}
		if n == 0 {
			s.tok, s.pos, s.end = tokNkIllegal, s.cur, s.cur
			return true
		}
		start := s.cur
		s.cur += n
		if tok == tokNkSpace || tok == tokNkComment {
			continue
		}
		s.tok, s.pos, s.end = tok, start, s.cur
		return true
	}
	s.tok, s.pos, s.end = tokEOF, len(s.src), len(s.src)
	return false
}

func (s *scanner) word() string { return string(s.src[s.pos:s.end]) }

// err reports the offending token with its offset and the statement, which is what makes a mistake
// findable in a long generated SQL string. The code is the one the server's own insert parser returns for
// the same class of problem, so a template that fails here and a statement refused live read alike.
func (s *scanner) err(what string) error {
	if s.tok == tokEOF {
		return fmt.Errorf("%w: %s, but the statement ends at offset %d in %s",
			errs.TscSqlSyntaxError, what, s.pos, s.abbrev())
	}
	if s.tok == tokNkIllegal {
		at := s.pos
		if at >= len(s.src) {
			at = len(s.src) - 1
		}
		return fmt.Errorf("%w: unexpected byte %q at offset %d in %s",
			errs.TscSqlSyntaxError, s.src[at], s.pos, s.abbrev())
	}
	return fmt.Errorf("%w: %s at offset %d (token %v) in %s",
		errs.TscSqlSyntaxError, what, s.pos, s.tok, s.abbrev())
}

func (s *scanner) abbrev() string {
	const max = 60
	if len(s.src) <= max {
		return fmt.Sprintf("%q", string(s.src))
	}
	return fmt.Sprintf("%q...", string(s.src[:max]))
}
