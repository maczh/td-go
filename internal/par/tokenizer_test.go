package par

import (
	"strings"
	"testing"
)

// tokenCase is one scanner assertion: the input, the token GetToken must report, and how many bytes it
// must claim. cite names the branch in source/libs/parser/src/parTokenizer.c that the case comes from,
// so a failure points back at the C rather than at a guess about what the scanner "should" do.
//
// The n value matters as much as the token: the parser advances by n, so a length that is wrong in
// either direction turns a valid template into garbage or a malformed one into an infinite loop.
type tokenCase struct {
	name string
	src  string
	tok  Token
	n    int
}

func runTokenCases(t *testing.T, cite string, cases []tokenCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tok, n := GetToken([]byte(c.src))
			if tok != c.tok || n != c.n {
				t.Errorf("GetToken(%q) = %v, %d; want %v, %d (parTokenizer.c %s)",
					c.src, tok, n, c.tok, c.n, cite)
			}
			if n > 0 && n > len(c.src) {
				t.Errorf("GetToken(%q) claims %d bytes from a %d-byte input", c.src, n, len(c.src))
			}
		})
	}
}

// TestGetTokenShapes covers every branch of tGetToken's switch. Each group's cite is the C's line range
// for that case; the expectations were derived by walking that code, not by running the C, which is why
// the groups include the cases a casual port gets wrong: the vertical tab, a token that starts with a
// UTF-8 byte, an unterminated quote, and the number cases where the C deliberately returns zero length.
func TestGetTokenShapes(t *testing.T) {
	t.Run("whitespace:615", func(t *testing.T) {
		runTokenCases(t, ":615-620", []tokenCase{
			{"empty", "", tokNkIllegal, 0},
			{"space", " ", tokNkSpace, 1},
			{"list", " \t\n\f\r", tokNkSpace, 5},
			// The switch that opens a space token lists five bytes; isspace, which extends the run,
			// also knows '\v'. So a run that *starts* with a vertical tab is illegal.
			{"lead-vertical-tab", "\v", tokNkIllegal, 0},
			{"absorbed-vertical-tab", " \v ", tokNkSpace, 3},
			{"stop-before-letter", "  a", tokNkSpace, 2},
		})
	})

	t.Run("punctuation:621", func(t *testing.T) {
		runTokenCases(t, ":621-752", []tokenCase{
			{"colon", ":", tokNkColon, 1},
			{"colon-colon", "::", tokNkColon, 1},
			{"lparen", "(", tokNkLp, 1},
			{"rparen", ")", tokNkRp, 1},
			{"semi", ";", tokNkSemi, 1},
			{"plus", "+", tokNkPlus, 1},
			{"star", "*", tokNkStar, 1},
			{"comma", ",", tokNkComma, 1},
			{"amp", "&", tokNkBitand, 1},
			{"tilde", "~", tokNkBitnot, 1},
			{"question", "?", tokNkQuestion, 1},
			{"minus", "-", tokNkMinus, 1},
			{"arrow", "->", tokNkArrow, 2},
			{"minus-lt", "-<", tokNkMinus, 1},
			{"slash", "/", tokNkSlash, 1},
			{"slash-star-eof", "/*", tokNkSlash, 1},
			{"rem", "%", tokNkRem, 1},
			{"placeholder", "%%", tokNkPh, 2},
			{"placeholder-three", "%%%", tokNkPh, 2},
			{"eq", "=", tokNkEq, 1},
			{"eq-eq", "==", tokNkEq, 2},
			{"lt", "<", tokNkLt, 1},
			{"le", "<=", tokNkLe, 2},
			{"ne-angle", "<>", tokNkNe, 2},
			{"lshift", "<<", tokNkLshift, 2},
			{"lt-digit", "<3", tokNkLt, 1},
			{"gt", ">", tokNkGt, 1},
			{"ge", ">=", tokNkGe, 2},
			{"rshift", ">>", tokNkRshift, 2},
			{"bang-alone", "!", tokNkIllegal, 1},
			{"bang-eq", "!=", tokNkBangNe, 2},
			{"bang-eq-eq", "!==", tokNkBangNe, 2},
			{"bitor", "|", tokNkBitor, 1},
			{"concat", "||", tokNkConcat, 2},
			{"concat-three", "|||", tokNkConcat, 2},
			// The bracket case is commented out in the C, so a JSON path is not a token.
			{"lbracket", "[", tokNkIllegal, 0},
			{"dollar", "$", tokNkIllegal, 0},
			{"at", "@", tokNkIllegal, 0},
			{"hash", "#", tokNkIllegal, 0},
			{"del", "\x7f", tokNkIllegal, 0},
		})
	})

	t.Run("comments:655", func(t *testing.T) {
		runTokenCases(t, ":626-632, :655-671", []tokenCase{
			{"line", "--x", tokNkComment, 3},
			{"line-empty", "--", tokNkComment, 2},
			// The newline ends the scan without joining the token, so the caller sees it next.
			{"line-stops-at-newline", "-- x\ny", tokNkComment, 4},
			{"line-no-newline", "-- x", tokNkComment, 4},
			{"block", "/*a*/", tokNkComment, 5},
			{"block-empty", "/**/", tokNkComment, 4},
			// An unterminated block comment swallows the rest of the input rather than failing.
			{"block-unterminated", "/*/", tokNkComment, 3},
			{"hint", "/*+q*/", tokNkHint, 6},
			{"hint-unterminated", "/*+", tokNkHint, 3},
		})
	})

	t.Run("quotes:753", func(t *testing.T) {
		runTokenCases(t, ":753-789", []tokenCase{
			{"backtick", "`a`", tokNkId, 3},
			{"single", "'a'", tokNkString, 3},
			{"double", `"a"`, tokNkString, 3},
			{"single-empty", "''", tokNkString, 2},
			{"single-spaces", "'  '", tokNkString, 4},
			// A doubled delimiter is content, so the token runs to the real close.
			{"single-doubled-inner", "'a''b'", tokNkString, 6},
			{"backtick-doubled-inner", "`a``b`", tokNkId, 6},
			// A backslash escapes inside a quoted string but not inside a backtick name.
			{"single-escaped-quote", `'a\''`, tokNkString, 5},
			{"single-escaped-letter", `'a\b'`, tokNkString, 5},
			// So the delimiter right after the backslash closes the name, not the one at the end.
			{"backtick-backslash-literal", "\x60a\\\x60", tokNkId, 4},
			{"backtick-backslash-name", "\x60a\\\x60b\x60", tokNkId, 4},
			// The C's bounds test at :760 stops a trailing backslash from reading past the NUL; both
			// of these are what 3.3.6.0 got wrong.
			{"single-trailing-backslash", `'a\`, tokNkIllegal, 0},
			{"single-unterminated", "'ab", tokNkIllegal, 0},
			{"backtick-unterminated", "`ab", tokNkIllegal, 0},
			{"delim-alone", `"`, tokNkIllegal, 0},
			{"two-delims", "''''", tokNkString, 4},
		})
	})

	t.Run("dot:791", func(t *testing.T) {
		runTokenCases(t, ":791-811", []tokenCase{
			{"dot", ".", tokNkDot, 1},
			{"dot-dot", "..", tokNkDot, 1},
			{"dot-letter", ".a", tokNkDot, 1},
			{"leading-float", ".5", tokNkFloat, 2},
			{"leading-float-exp", ".5e3", tokNkFloat, 4},
			{"leading-float-stop", ".5x", tokNkFloat, 2},
		})
	})

	t.Run("numbers:813", func(t *testing.T) {
		runTokenCases(t, ":813-895", []tokenCase{
			{"zero", "0", tokNkInteger, 1},
			{"digits", "123", tokNkInteger, 3},
			{"leading-zero", "01", tokNkInteger, 2},
			{"octal-looking", "010", tokNkInteger, 3},
			// TK_NK_OCT exists in ttokendef.h:27 but tGetToken never assigns it, and there is no
			// TK_NK_HEX either without the 0x prefix: the scanner reports an integer, not a value.
			{"big", "9223372036854775808", tokNkInteger, 19},
			{"bin", "0b101", tokNkBin, 5},
			{"bin-digit-stop", "0b1x", tokNkBin, 3},
			{"bin-empty", "0b", tokNkIllegal, 0},
			{"bin-bad-digit", "0b2", tokNkIllegal, 0},
			{"hex", "0x1f", tokNkHex, 4},
			{"hex-upper-digits", "0x1F", tokNkHex, 4},
			{"hex-empty", "0x", tokNkIllegal, 0},
			{"hex-bad-digit", "0xg", tokNkIllegal, 0},
			// The radix prefixes are lowercase only, so this is an integer that stops after one digit.
			{"hex-upper-prefix", "0X1f", tokNkInteger, 1},
			{"float", "1.2", tokNkFloat, 3},
			{"float-trailing-dot", "1.", tokNkFloat, 2},
			// The trailing-dot rule needs seg == 1, so a second dot group leaves the dot unclaimed.
			{"float-two-dots", "1.2.", tokNkFloat, 3},
			{"float-exp", "1e5", tokNkFloat, 3},
			{"float-exp-upper", "1E5", tokNkFloat, 3},
			{"float-exp-plus", "1e+5", tokNkFloat, 4},
			{"float-exp-minus", "1.2e-3", tokNkFloat, 6},
			// An exponent with no digits is not an exponent: the token stops before the e.
			{"exp-no-digits", "1e", tokNkInteger, 1},
			{"exp-no-digits-after-sign", "1e+x", tokNkInteger, 1},
			{"ip", "1.2.3.4", tokNkIptoken, 7},
			{"ip-zero", "0.0.0.0", tokNkIptoken, 7},
			// Four groups is an address whatever follows, and five is neither an address nor a number.
			{"ip-trailing-junk", "1.2.3.4abc", tokNkIptoken, 7},
			{"three-segments", "1.2.3", tokNkIllegal, 0},
			{"five-segments", "1.2.3.4.5", tokNkIllegal, 0},
			// A single duration letter, and the second-letter test that keeps 1abc an integer.
			{"dur-s", "1s", tokNkVariable, 2},
			{"dur-b", "1b", tokNkVariable, 2},
			{"dur-q", "1q", tokNkVariable, 2},
			{"dur-upper", "9B", tokNkVariable, 2},
			{"dur-a", "1a", tokNkVariable, 2},
			{"dur-two-letters", "1bb", tokNkInteger, 1},
			{"dur-inside-word", "1ab", tokNkInteger, 1},
			// A duration suffix attaches only to an integer run; after a decimal point the C never
			// re-tests it, so `b` starts a new token.
			{"dur-after-float", "1.5b", tokNkFloat, 3},
		})
	})

	t.Run("words:902", func(t *testing.T) {
		runTokenCases(t, ":902-947", []tokenCase{
			{"id", "ab", tokNkId, 2},
			{"id-underscore", "a_b1", tokNkId, 4},
			{"id-stop-at-dot", "ab.c", tokNkId, 2},
			{"id-single", "q", tokNkId, 1},
			{"kw-lower", "insert", tokInsert, 6},
			{"kw-upper", "INSERT", tokInsert, 6},
			{"kw-mixed", "InSeRt", tokInsert, 6},
			{"kw-into", "into", tokInto, 4},
			{"kw-values", "VALUES", tokValues, 6},
			{"kw-using", "using", tokUsing, 5},
			{"kw-null", "null", tokNull, 4},
			{"kw-now", "now", tokNow, 3},
			{"kw-today", "TODAY", tokToday, 5},
			{"kw-select", "select", tokSelect, 6},
			{"kw-rowts", "_rowts", tokRowts, 6},
			{"kw-tbname", "tbname", tokTbname, 6},
			// A keyword loses its meaning the moment it is longer than the word.
			{"kw-prefixed", "insertx", tokNkId, 7},
			{"kw-prefixed-num", "insert1", tokNkId, 7},
			// TRUE and FALSE are not in keywordTable; IS_TRUE_STR is the only thing that makes them a
			// token, and it compares case-insensitively over the scanned length.
			{"bool-true", "true", tokNkBool, 4},
			{"bool-true-upper", "TRUE", tokNkBool, 4},
			{"bool-true-mixed", "TrUe", tokNkBool, 4},
			{"bool-false", "false", tokNkBool, 5},
			{"bool-longer", "truex", tokNkId, 5},
			{"bool-prefix", "tr", tokNkId, 2},
			{"true-for", "true_for", tokTrueFor, 8},
			// t/f words that are not booleans still come out of the keyword lookup.
			{"t-alone", "t", tokNkId, 1},
			{"f-alone", "f", tokNkId, 1},
			// A byte with the high bit set is allowed, but it makes the word an alias: only the alias
			// position accepts one, which the template parser has to know.
			{"utf8-only", "表", tokNkAlias, 3},
			{"utf8-trailing", "a表", tokNkAlias, 4},
			{"utf8-leading", "表a", tokNkAlias, 4},
			{"utf8-stop-at-dot", "表.b", tokNkAlias, 3},
			{"two-byte", "é", tokNkAlias, 2},
		})
	})
}

// TestGetTokenAtNUL documents that the scanner sees a C string: a NUL ends the input, so everything
// after one is unreachable. The template parser inherits this, which is what makes a caller-supplied
// string with an embedded NUL parse as truncated rather than as an error.
func TestGetTokenAtNUL(t *testing.T) {
	runTokenCases(t, ":612 (`switch (*z)`)", []tokenCase{
		{"leading", "\x00insert", tokNkIllegal, 0},
		{"after-word", "insert\x00into", tokInsert, 6},
		{"inside-string", "'a\x00b'", tokNkIllegal, 0},
		{"inside-comment", "--a\x00b", tokNkComment, 3},
		{"trailing", "a\x00", tokNkId, 1},
	})
}

// TestScanForward is the property the parser depends on: a well-formed template advances byte for byte
// and never reports a length past the text it was given.
func TestScanForward(t *testing.T) {
	sql := "INSERT INTO d.t (`a`,b) VALUES (?,now),(1.5e3,'x''y'),(NULL,DEFAULT)"
	want := []Token{
		tokInsert, tokInto, tokNkId, tokNkDot, tokNkId, tokNkLp, tokNkId, tokNkComma, tokNkId, tokNkRp,
		tokValues, tokNkLp, tokNkQuestion, tokNkComma, tokNow, tokNkRp, tokNkComma, tokNkLp, tokNkFloat,
		tokNkComma, tokNkString, tokNkRp, tokNkComma, tokNkLp, tokNull, tokNkComma, tokDefault, tokNkRp,
	}
	var got []Token
	for i := 0; i < len(sql); {
		tok, n := GetToken([]byte(sql[i:]))
		if n == 0 {
			t.Fatalf("stalled at offset %d (%q): %v", i, sql[i:], tok)
		}
		if i+n > len(sql) {
			t.Fatalf("overread at offset %d (%q): %d bytes from %d", i, sql[i:], n, len(sql)-i)
		}
		if tok != tokNkSpace {
			got = append(got, tok)
		}
		i += n
	}
	if len(got) != len(want) {
		t.Fatalf("scanned %d tokens %v, want %d %v", len(got), got, len(want), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("token %d = %v, want %v (from %v)", i, got[i], want[i], want)
		}
	}
}

// TestKeywordTable pins the invariants the generator relies on. The counts come from parTokenizer.c:33-553;
// a change upstream should make this say so rather than silently alter which templates parse.
func TestKeywordTable(t *testing.T) {
	if len(keywordToken) != 515 {
		t.Errorf("keywordTable has %d words, want 515", len(keywordToken))
	}
	seen := map[Token]string{}
	for word, tok := range keywordToken {
		if word != strings.ToUpper(word) {
			t.Errorf("keyword %q is not upper-cased, so keywordCode could never find it", word)
		}
		if tok == tokNkId {
			t.Errorf("keyword %q maps to TK_NK_ID, which makes it not a keyword", word)
		}
		if tok == 0 || int(tok) >= len(tokenName) || tokenName[tok] == "" {
			t.Errorf("keyword %q maps to token %d, which has no name", word, tok)
		}
		seen[tok] = word
	}
	// 514 tokens for 515 words: _C0 and _ROWTS both spell TK_ROWTS.
	if len(seen) != 514 {
		t.Errorf("keywordTable yields %d distinct tokens, want 514", len(seen))
	}
	if seen[tokRowts] != "_C0" && seen[tokRowts] != "_ROWTS" {
		t.Errorf("TK_ROWTS is reached from %q, want _C0 or _ROWTS", seen[tokRowts])
	}
}

// TestIDCharTable checks the identifier rule directly, since isIdChar is 128 hand-laid-out entries in
// the C and a shifted row would silently change which table names are legal.
func TestIDCharTable(t *testing.T) {
	// Letters, digits and underscore, and nothing else: index 95 is the only non-alphanumeric true.
	for _, b := range []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") {
		if !idChar(b) {
			t.Errorf("idChar(%q) = false, want true", b)
		}
	}
	for _, b := range []byte(" \t\n$@#.-+*/\\'\"`(){}[]<>%&|~:;?!,\x00\x0b\x7f") {
		if idChar(b) {
			t.Errorf("idChar(%q) = true, want false", b)
		}
	}
	// The table has no high half at all. idChar's guard is what keeps a UTF-8 byte from indexing past
	// it, which is the overread the C's duration check at :858 performs.
	for b := 0x80; b < 0x100; b++ {
		if idChar(byte(b)) {
			t.Fatalf("idChar(%#x) = true, want false", b)
		}
	}
}

// TestKeywordCodeLength exercises tKeywordCode's own guard (parTokenizer.c:586-590 copies at most 512
// bytes into `char key[512]`), which no real keyword can reach because the longest entry is shorter than
// that. It is a boundary test for the port, not a claim about observable scanner behaviour.
func TestKeywordCodeLength(t *testing.T) {
	if got := keywordCode([]byte("insert")); got != tokInsert {
		t.Errorf("keywordCode(insert) = %v, want TK_INSERT", got)
	}
	long := []byte(strings.Repeat("a", tokMaxKeyword+1))
	if got := keywordCode(long); got != tokNkId {
		t.Errorf("keywordCode(513 a's) = %v, want TK_NK_ID", got)
	}
	// A word spelled like a keyword but past the limit is an identifier, which is what the guard says.
	// keywordTable has no 512-byte entry, so both lengths answer TK_NK_ID; the point is that neither
	// reads out of bounds.
	if got := keywordCode([]byte(strings.Repeat("a", tokMaxKeyword))); got != tokNkId {
		t.Errorf("keywordCode(512 a's) = %v, want TK_NK_ID", got)
	}
}

// FuzzGetToken asserts the two things a hand-written table cannot: no input panics, and the scanner
// never claims more bytes than it was given. The second is the one that matters in production -- a
// length larger than the remaining text moves the parser's cursor past the end and turns a malformed
// template into a crash rather than an error.
func FuzzGetToken(f *testing.F) {
	seeds := []string{
		"", "\x00", " ", "\v", "--", "->", "%%", "/*", "/*+", "!=", "||", "'", "\"", "`", "''",
		"'a\\", "`a\\", ".5", ".5e3", "0x", "0b", "1e", "1.2.3", "1.2.3.4.5", "1q", "1b1",
		"insert", "INSERT INTO t VALUES (?,?)", "表", "1.2.3.4abc", "_C0", "true", "010",
		strings.Repeat("a", 600), "\xff\xff", "99999999999999999999999999s",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		tok, n := GetToken([]byte(s))
		if n < 0 || n > len(s) {
			t.Fatalf("GetToken(%q) = %v, %d; length outside [0, %d]", s, tok, n, len(s))
		}
		// A zero length is the parser's stop signal, so it must always mean "illegal".
		if n == 0 && tok != tokNkIllegal {
			t.Fatalf("GetToken(%q) = %v, 0; only TK_NK_ILLEGAL may advance nothing", s, tok)
		}
		if tok == 0 {
			t.Fatalf("GetToken(%q) returned token 0, which is not a token", s)
		}
		if tok.String() == "" {
			t.Fatalf("GetToken(%q) = %v has no name", s, tok)
		}
		// Whatever the token, scanning from its end must not panic either.
		if n > 0 {
			GetToken([]byte(s[n:]))
		}
	})
}
