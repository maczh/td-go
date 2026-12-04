package driver

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	sqlDriver "database/sql/driver"
)

// MaxSQLLen is the longest statement the adapter takes, which is TDengine's own
// client-side limit (1 MB) rather than one td-go invents.
const MaxSQLLen = 1 << 20

var (
	// ErrArgCount reports a statement whose ? placeholders and arguments disagree. It
	// is not driver.ErrSkip: the WebSocket route has no other way to carry an argument,
	// so there is no second path worth falling back to.
	ErrArgCount = errors.New("driver: argument count does not match the placeholders")
	// ErrArgType reports an argument with no literal form in TDengine's SQL. Naming it
	// beats sending a Go default formatting of a struct.
	ErrArgType = errors.New("driver: argument has no SQL literal form")
	// ErrBindNotSupported reports arguments on a connection with interpolateParams off.
	// The binary_query the adapter answers carries the statement text and nothing else;
	// server-side binding is what td.PrepareInsert does, one layer below this driver.
	ErrBindNotSupported = errors.New("driver: arguments need interpolateParams=true until a bind route reaches database/sql")
)

// interpolate writes the arguments into the statement as literals.
//
// This is the part of the driver to read closely, because it is where a value becomes
// SQL text: placeholders are found outside quotes and comments, so a '?' inside a
// literal is not a hole in the count, and every string is quoted and escaped rather
// than pasted. The official WebSocket driver writes a string argument raw, which means
// `where city = ?` with "shanghai" produces `where city = shanghai` -- a parse error --
// while one argument containing a quote closes the literal and continues the statement.
// td-go cannot be compatible with that and safe at the same time, so it is safe.
func interpolate(query string, args []sqlDriver.NamedValue) (string, error) {
	marks := placeholders(query)
	if len(marks) != len(args) {
		return "", fmt.Errorf("%w: %d placeholders, %d arguments", ErrArgCount, len(marks), len(args))
	}
	if len(args) == 0 {
		return query, nil
	}

	var b strings.Builder
	b.Grow(len(query) + 16*len(args))
	at := 0
	for i, mark := range marks {
		b.WriteString(query[at:mark])
		if err := writeLiteral(&b, args[i].Value); err != nil {
			return "", fmt.Errorf("driver: argument %d: %w", i+1, err)
		}
		at = mark + 1
	}
	b.WriteString(query[at:])

	out := b.String()
	if len(out) > MaxSQLLen {
		return "", fmt.Errorf("driver: statement is %d bytes, over the %d limit", len(out), MaxSQLLen)
	}
	return out, nil
}

// placeholders returns the byte offsets of every ? that is real SQL punctuation, i.e.
// outside a string literal, an identifier quote, and a comment.
func placeholders(query string) []int {
	var out []int
	for i := 0; i < len(query); {
		switch {
		case query[i] == '-' && i+1 < len(query) && query[i+1] == '-', query[i] == '#':
			i = skipLine(query, i)
		case query[i] == '/' && i+1 < len(query) && query[i+1] == '*':
			i = skipBlockComment(query, i)
		case query[i] == '\'' || query[i] == '"' || query[i] == '`':
			i = skipQuoted(query, i, query[i])
		case query[i] == '?':
			out = append(out, i)
			i++
		default:
			i++
		}
	}
	return out
}

// writeLiteral appends one argument as the SQL text that denotes it.
func writeLiteral(b *strings.Builder, v any) error {
	switch x := v.(type) {
	case nil:
		b.WriteString("NULL")
	case bool:
		// true/false rather than 1/0: a BOOL column takes either, and an integer column
		// takes only one of them, so the word form cannot be read as a number the caller
		// did not write.
		if x {
			b.WriteString("true")
			return nil
		}
		b.WriteString("false")
	case int:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case int8:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case int16:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case int32:
		b.WriteString(strconv.FormatInt(int64(x), 10))
	case int64:
		b.WriteString(strconv.FormatInt(x, 10))
	case uint:
		b.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint8:
		b.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint16:
		b.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint32:
		b.WriteString(strconv.FormatUint(uint64(x), 10))
	case uint64:
		b.WriteString(strconv.FormatUint(x, 10))
	case float32:
		return writeFloat(b, float64(x), 32)
	case float64:
		return writeFloat(b, x, 64)
	case time.Time:
		b.WriteByte('\'')
		b.WriteString(x.Format(time.RFC3339Nano))
		b.WriteByte('\'')
	case *time.Time:
		if x == nil {
			return errors.New("nil *time.Time")
		}
		return writeLiteral(b, *x)
	case string:
		return writeStringLiteral(b, x)
	case []byte:
		// Bytes that are text go in as text. VARBINARY wants the hex form TDengine's own
		// client writes, which only a caller who knows the column type can produce, so an
		// undecodable slice is refused instead of guessed.
		if !utf8.Valid(x) || bytes.IndexByte(x, 0) >= 0 {
			return errors.New("[]byte is not valid UTF-8; pass the hex text for a VARBINARY column")
		}
		return writeStringLiteral(b, string(x))
	default:
		return fmt.Errorf("%w: %T", ErrArgType, v)
	}
	return nil
}

// writeFloat prints a float the way SQL wants it: shortest form that reads back as the
// same number, and no NaN or infinity, which TDengine has no literal for.
func writeFloat(b *strings.Builder, f float64, bits int) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return fmt.Errorf("%w: %v has no SQL literal", ErrArgType, f)
	}
	b.WriteString(strconv.FormatFloat(f, 'g', -1, bits))
	return nil
}

// writeStringLiteral quotes s. A single quote and a backslash are escaped with a
// backslash, which is what taosd's lexer strips before it looks for the closing quote,
// and a NUL cannot be inside a literal at all.
func writeStringLiteral(b *strings.Builder, s string) error {
	if strings.IndexByte(s, 0) >= 0 {
		return errors.New("a string argument cannot contain NUL")
	}
	b.WriteByte('\'')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\'':
			b.WriteString(`\'`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			// A control byte that the lexer would take literally is left alone: TDengine
			// stores VARCHAR as bytes, and the caller asked for these bytes.
			b.WriteByte(c)
		}
	}
	b.WriteByte('\'')
	return nil
}
