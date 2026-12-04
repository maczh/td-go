// Package par ports the slice of TDengine's SQL parser that a native insert template needs. It is
// internal on purpose: the public surface is td.Stmt2, and a caller has no reason to depend on a
// scanner whose token numbers are this package's own.
//
// Two files make up the port. tokenizer.go is tGetToken
// (source/libs/parser/src/parTokenizer.c:612), the scanner the whole parser runs on; template.go is
// the insert-template grammar, whose shape comes from qPureParseInsert
// (source/libs/parser/src/parser.c:69) and from the insert path in parInsertSql.c. The keyword and
// identifier tables are generated from the C by gen/gen_token.py rather than retyped, because the set
// of reserved words decides which templates parse and hand-copying a 515-row table is how the golden
// frames used to pick up nibble errors.
//
// What this deliberately does not do is evaluate values. A template carries placeholders and the
// literal words the grammar recognises (now, today, NULL, a signed number, a quoted string); the
// values themselves arrive as Go arguments and are converted by td's valueEncoder, which already owns
// the width, range and timestamp-unit rules. Porting parseTagToken and parseSingleStrParam
// (parInsertSql.c:1443, :552) would reproduce text-to-value work td-go does on the bound side instead.
package par

// tokMaxKeyword is the length past which tKeywordCode stops looking anything up
// (parTokenizer.c:586-590: `char key[512]`, and the guard is `n > tListLen(key)`). A longer word is an
// identifier whatever it spells.
const tokMaxKeyword = 512

// idChar reports whether b continues an identifier, following isIdChar's callers: a byte with the high
// bit set is not consulted at all, because tGetToken tests it first and routes the token to
// tokNKAlias instead (parTokenizer.c:908, :935).
//
// One call site skips that test -- the duration-suffix check at :858 reads isIdChar[z[i+1]] for a byte
// that may be the middle of a UTF-8 sequence, past the end of a 128-entry table. This returns false
// there, which makes `1u` followed by a non-ASCII byte a variable token. Nothing else changes: that
// form is refused by the grammar either way, so the port does not inherit the overread.
func idChar(b byte) bool {
	return b < 0x80 && isIDChar[b]
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

// isSpaceByte is C isspace over the ASCII range, which is what tGetToken's whitespace run reaches for.
// The vertical tab is in it although the switch that opens a space token does not list it
// (parTokenizer.c:615-619): a run starting at '\v' is therefore an illegal token, and one that starts
// elsewhere and contains a '\v' absorbs it. Both quirks are reproduced, not smoothed over.
func isSpaceByte(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\v', '\f', '\r':
		return true
	}
	return false
}

// upperKeyword folds an ASCII letter to the case keywordToken is keyed by, matching the `z[j] & 0xDF`
// in tKeywordCode (:594). Non-ASCII bytes pass through, which is how a word with an accented letter
// ends up missing the table and so being an identifier.
func upperKeyword(b byte) byte {
	if b >= 'a' && b <= 'z' {
		return b & 0xDF
	}
	return b
}

// keywordCode is tKeywordCode: look the word up, upper-cased, and call anything not in the table an
// identifier.
func keywordCode(word []byte) Token {
	if len(word) > tokMaxKeyword {
		return tokNkId
	}
	var buf [64]byte
	key := buf[:0]
	for _, b := range word {
		key = append(key, upperKeyword(b))
	}
	if t, ok := keywordToken[string(key)]; ok {
		return t
	}
	return tokNkId
}

// GetToken classifies the token starting at z[0] and returns its length, so the next call begins at
// z[n:]. A zero length means the byte at z[0] starts no token, which is tokNkIllegal; that is how the
// parser's advance loop detects the end of input and garbage alike.
//
// The input is treated as a C string: a NUL ends it, so text after one is never reached, exactly as
// the C's loops stop at it.
func GetToken(z []byte) (tok Token, n int) {
	if len(z) == 0 {
		return tokNkIllegal, 0
	}
	if at := indexOfNUL(z); at >= 0 {
		z = z[:at]
	}
	if len(z) == 0 {
		return tokNkIllegal, 0
	}

	// at reads the byte at i, or 0 past the end, which is what the NUL terminator gives the C at every
	// one of these lookahead sites.
	at := func(i int) byte {
		if i < 0 || i >= len(z) {
			return 0
		}
		return z[i]
	}

	switch z[0] {
	case ' ', '\t', '\n', '\f', '\r':
		i := 1
		for isSpaceByte(at(i)) {
			i++
		}
		return tokNkSpace, i

	case ':':
		return tokNkColon, 1

	case '-':
		if at(1) == '-' {
			i := 2
			for at(i) != 0 && at(i) != '\n' {
				i++
			}
			return tokNkComment, i // the newline itself is not part of the token
		}
		if at(1) == '>' {
			return tokNkArrow, 2
		}
		return tokNkMinus, 1

	case '(':
		return tokNkLp, 1
	case ')':
		return tokNkRp, 1
	case ';':
		return tokNkSemi, 1
	case '+':
		return tokNkPlus, 1
	case '*':
		return tokNkStar, 1

	case '/':
		if at(1) != '*' || at(2) == 0 {
			return tokNkSlash, 1
		}
		hint := at(2) == '+'
		i := 3
		for at(i) != 0 && !(at(i) == '/' && at(i-1) == '*') {
			i++
		}
		if at(i) != 0 {
			i++
		}
		if hint {
			return tokNkHint, i
		}
		return tokNkComment, i

	case '%':
		if at(1) == '%' {
			return tokNkPh, 2
		}
		return tokNkRem, 1

	case '=':
		if at(1) == '=' {
			return tokNkEq, 2
		}
		return tokNkEq, 1

	case '<':
		switch at(1) {
		case '=':
			return tokNkLe, 2
		case '>':
			return tokNkNe, 2
		case '<':
			return tokNkLshift, 2
		}
		return tokNkLt, 1

	case '>':
		switch at(1) {
		case '=':
			return tokNkGe, 2
		case '>':
			return tokNkRshift, 2
		}
		return tokNkGt, 1

	case '!':
		if at(1) != '=' {
			return tokNkIllegal, 1
		}
		return tokNkBangNe, 2

	case '|':
		if at(1) != '|' {
			return tokNkBitor, 1
		}
		return tokNkConcat, 2

	case ',':
		return tokNkComma, 1
	case '&':
		return tokNkBitand, 1
	case '~':
		return tokNkBitnot, 1
	case '?':
		return tokNkQuestion, 1

	case '`', '\'', '"':
		delim := z[0]
		end := false
		i := 1
		for at(i) != 0 {
			// A backtick quotes a name and has no escapes; a quoted string does. 3.3.6.0 lacks the
			// bounds test at :760, so a string ending in a lone backslash read one byte past its NUL;
			// the C's own comment calls that out as the fix.
			if delim != '`' && at(i) == '\\' {
				if at(i+1) == 0 {
					break
				}
				i += 2
				continue
			}
			if at(i) == delim {
				if at(i+1) == delim {
					// Doubled, so it is content rather than the close. The C also reports which quote
					// char did this (dupQuoteChar, :769); a template parser never unescapes a literal,
					// so the port does not carry the third argument.
					i++
				} else {
					end = true
					break
				}
			}
			i++
		}
		if at(i) != 0 {
			i++
		}
		if end {
			if delim == '`' {
				return tokNkId, i
			}
			return tokNkString, i
		}
		return tokNkIllegal, 0 // unterminated

	case '.':
		if isDigit(at(1)) {
			i := 2
			for isDigit(at(i)) {
				i++
			}
			if (at(i) == 'e' || at(i) == 'E') &&
				(isDigit(at(i+1)) || ((at(i+1) == '+' || at(i+1) == '-') && isDigit(at(i+2)))) {
				i += 2
				for isDigit(at(i)) {
					i++
				}
			}
			return tokNkFloat, i
		}
		return tokNkDot, 1

	case '0':
		// The C's case '0' falls through to the digits when the second byte is not b or x, and breaks
		// to illegal when the radix prefix carries no digits at all.
		if at(1) == 'b' {
			i := 2
			for at(i) == '0' || at(i) == '1' {
				i++
			}
			if i == 2 {
				return tokNkIllegal, 0
			}
			return tokNkBin, i
		}
		if at(1) == 'x' {
			i := 2
			for isHexDigit(at(i)) {
				i++
			}
			if i == 2 {
				return tokNkIllegal, 0
			}
			return tokNkHex, i
		}
		return number(z, at)

	case '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return number(z, at)

	case 'T', 't', 'F', 'f':
		return identifier(z, at)

	default:
		// The guard is `(*z & 0x80) == 0 && !isIdChar[*z]`, so a byte with the high bit set skips the
		// test and reaches the scan: a word beginning with non-ASCII is an alias, not an illegal token.
		// Testing idChar alone would refuse it, which is a difference a UTF-8 table name would find.
		if z[0]&0x80 == 0 && !idChar(z[0]) {
			return tokNkIllegal, 0
		}
		return identifier(z, at)
	}
}

// number is the digit case, which a leading 0 reaches by falling through. The order of the checks is
// the C's: duration suffix, then dotted segments, then a trailing dot, then an exponent.
func number(z []byte, at func(int) byte) (Token, int) {
	tok := tokNkInteger
	i := 1
	for isDigit(at(i)) {
		i++
	}

	// A single trailing letter turns a number into a duration: 1s, 2m, 9y, and in 3.4 also 1q. The
	// second test is what stops `1abc` from reading as a duration, and it is the one site that indexes
	// isIdChar with an unchecked byte (see idChar).
	if isDurationUnit(at(i)) && !idChar(at(i+1)) {
		return tokNkVariable, i + 1
	}

	seg := 1
	for at(i) == '.' && isDigit(at(i+1)) {
		i += 2
		for isDigit(at(i)) {
			i++
		}
		tok = tokNkFloat
		seg++
	}
	switch {
	case seg == 4:
		return tokNkIptoken, i // four dotted groups is an address, not a number
	case seg > 2:
		return tokNkIllegal, 0 // three is neither
	}

	if at(i) == '.' && seg == 1 {
		tok = tokNkFloat
		i++
	}
	if (at(i) == 'e' || at(i) == 'E') &&
		(isDigit(at(i+1)) || ((at(i+1) == '+' || at(i+1) == '-') && isDigit(at(i+2)))) {
		i += 2
		for isDigit(at(i)) {
			i++
		}
		tok = tokNkFloat
	}
	return tok, i
}

// identifier scans a bare word. A word containing a byte with the high bit set is tokNKAlias rather
// than a name or a keyword, because the C only allows non-ASCII in an alias (:908, :935) -- and an
// alias is not what the insert grammar expects in a column list, which is the trap this records.
func identifier(z []byte, at func(int) byte) (Token, int) {
	nonASCII := false
	i := 1
	for {
		b := at(i)
		if b == 0 {
			break
		}
		if b&0x80 != 0 {
			nonASCII = true
		} else if !idChar(b) {
			break
		}
		i++
	}
	if nonASCII {
		return tokNkAlias, i
	}
	if isTrueStr(z, i) || isFalseStr(z, i) {
		return tokNkBool, i
	}
	return keywordCode(z[:i]), i
}

func isHexDigit(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

// isDurationUnit is the letter set at :854-857, both cases, which the C spells out rather than
// deriving: b u a s m h d n y w q.
func isDurationUnit(b byte) bool {
	switch b {
	case 'b', 'u', 'a', 's', 'm', 'h', 'd', 'n', 'y', 'w', 'q',
		'B', 'U', 'A', 'S', 'M', 'H', 'D', 'N', 'Y', 'W', 'Q':
		return true
	}
	return false
}

// isTrueStr and isFalseStr are the macros at parToken.h:29-37, which compare case-insensitively over
// the scanned length. They run before the keyword lookup and TRUE/FALSE are not in keywordTable, so a
// boolean token exists only because of them. The C applies the check in the T/t/F/f case and not in the
// default one; that omission decides nothing, because a word that spells true or false necessarily
// starts with t or f.
func isTrueStr(z []byte, n int) bool {
	return n == 4 && eqFold(z[:n], "TRUE")
}

func isFalseStr(z []byte, n int) bool {
	return n == 5 && eqFold(z[:n], "FALSE")
}

// eqFold compares a scanned word against an upper-cased want, folding each byte of got the way the
// macro unfolds its comparison. Passing a lower-case want here silently never matches, which is the
// whole bug the boolean cases in tokenizer_test.go exist to catch.
func eqFold(got []byte, want string) bool {
	for i := 0; i < len(got); i++ {
		if upperKeyword(got[i]) != want[i] {
			return false
		}
	}
	return true
}

func indexOfNUL(b []byte) int {
	for i, c := range b {
		if c == 0 {
			return i
		}
	}
	return -1
}
