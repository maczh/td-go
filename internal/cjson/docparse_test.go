package cjson

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

// parseDoc reads a JSON document into a tree, in the order the members appear.
//
// It exists only so the golden test can hand a document to the printer the same way
// cJSON's own parser would have built it -- which matters here because cJSON keeps
// insertion order and turns \uXXXX escapes back into UTF-8 before printing, so a
// document vector checks escaping, ordering and nesting together. It is not a
// general JSON reader and deliberately mirrors cJSON's strictness rather than
// RFC 8259's: no leading NUL, no NaN, no trailing garbage.
func parseDoc(s string) (*Value, error) {
	p := &docParser{s: s}
	p.ws()
	v, err := p.value()
	if err != nil {
		return nil, err
	}
	p.ws()
	if p.i != len(p.s) {
		return nil, fmt.Errorf("trailing data at %d", p.i)
	}
	return v, nil
}

type docParser struct {
	s string
	i int
}

func (p *docParser) ws() {
	for p.i < len(p.s) {
		switch p.s[p.i] {
		case ' ', '\t', '\n', '\r':
			p.i++
			continue
		}
		return
	}
}

func (p *docParser) value() (*Value, error) {
	if p.i >= len(p.s) {
		return nil, errors.New("unexpected end of input")
	}
	switch c := p.s[p.i]; {
	case c == '{':
		return p.object()
	case c == '[':
		return p.array()
	case c == '"':
		s, err := p.str()
		if err != nil {
			return nil, err
		}
		return NewString(s), nil
	case c == 't':
		return p.lit("true", NewBool(true))
	case c == 'f':
		return p.lit("false", NewBool(false))
	case c == 'n':
		return p.lit("null", NewNull())
	default:
		return p.number()
	}
}

func (p *docParser) lit(word string, v *Value) (*Value, error) {
	if len(p.s)-p.i < len(word) || p.s[p.i:p.i+len(word)] != word {
		return nil, fmt.Errorf("bad literal at %d", p.i)
	}
	p.i += len(word)
	return v, nil
}

func (p *docParser) number() (*Value, error) {
	start := p.i
	for p.i < len(p.s) && strings.IndexByte("+-0123456789.eE", p.s[p.i]) >= 0 {
		p.i++
	}
	f, err := strconv.ParseFloat(p.s[start:p.i], 64)
	if err != nil {
		// ParseFloat reports overflow as the signed infinity it produced, which is
		// what strtod does, and that prints as null.
		if errors.Is(err, strconv.ErrRange) && math.IsInf(f, 0) {
			return NewNumber(f), nil
		}
		return nil, fmt.Errorf("number at %d: %w", start, err)
	}
	return NewNumber(f), nil
}

func (p *docParser) object() (*Value, error) {
	o := NewObject()
	p.i++ // {
	p.ws()
	if p.i < len(p.s) && p.s[p.i] == '}' {
		p.i++
		return o, nil
	}
	for {
		p.ws()
		if p.i >= len(p.s) || p.s[p.i] != '"' {
			return nil, fmt.Errorf("expected a key at %d", p.i)
		}
		key, err := p.str()
		if err != nil {
			return nil, err
		}
		p.ws()
		if p.i >= len(p.s) || p.s[p.i] != ':' {
			return nil, fmt.Errorf("expected a colon after %q", key)
		}
		p.i++
		v, err := p.value()
		if err != nil {
			return nil, err
		}
		o.Add(key, v)
		p.ws()
		if p.i < len(p.s) && p.s[p.i] == ',' {
			p.i++
			continue
		}
		if p.i < len(p.s) && p.s[p.i] == '}' {
			p.i++
			return o, nil
		}
		return nil, errors.New("expected , or }")
	}
}

func (p *docParser) array() (*Value, error) {
	a := NewArray()
	p.i++ // [
	p.ws()
	if p.i < len(p.s) && p.s[p.i] == ']' {
		p.i++
		return a, nil
	}
	for {
		v, err := p.value()
		if err != nil {
			return nil, err
		}
		a.Append(v)
		p.ws()
		if p.i < len(p.s) && p.s[p.i] == ',' {
			p.i++
			p.ws()
			continue
		}
		if p.i < len(p.s) && p.s[p.i] == ']' {
			p.i++
			return a, nil
		}
		return nil, errors.New("expected , or ]")
	}
}

func (p *docParser) str() (string, error) {
	if p.s[p.i] != '"' {
		return "", errors.New("expected a quote")
	}
	p.i++
	var b []byte
	for p.i < len(p.s) {
		c := p.s[p.i]
		switch {
		case c == '"':
			p.i++
			return string(b), nil
		case c == '\\':
			p.i++
			if p.i >= len(p.s) {
				return "", errors.New("truncated escape")
			}
			switch e := p.s[p.i]; e {
			case '"':
				b = append(b, '"')
			case '\\':
				b = append(b, '\\')
			case '/':
				b = append(b, '/')
			case 'b':
				b = append(b, '\b')
			case 'f':
				b = append(b, '\f')
			case 'n':
				b = append(b, '\n')
			case 'r':
				b = append(b, '\r')
			case 't':
				b = append(b, '\t')
			case 'u':
				p.i++
				r, err := p.escU()
				if err != nil {
					return "", err
				}
				if utf16.IsSurrogate(rune(r)) {
					if next, ok := p.surrogate(); ok {
						b = utf8.AppendRune(b, utf16.DecodeRune(rune(r), next))
						continue
					}
				}
				b = utf8.AppendRune(b, rune(r))
				continue
			default:
				return "", fmt.Errorf("bad escape \\%c", e)
			}
			p.i++
		default:
			b = append(b, c)
			p.i++
		}
	}
	return "", errors.New("unterminated string")
}

// surrogate reads the \uXXXX half of a pair if one follows, without consuming it
// when none does.
func (p *docParser) surrogate() (rune, bool) {
	if len(p.s)-p.i < 6 || p.s[p.i] != '\\' || p.s[p.i+1] != 'u' {
		return 0, false
	}
	save := p.i
	p.i += 2
	r, err := p.escU()
	if err != nil {
		p.i = save
		return 0, false
	}
	return r, true
}

// escU reads the four hex digits after \u; p.i sits on the first of them.
func (p *docParser) escU() (rune, error) {
	if len(p.s)-p.i < 4 {
		return 0, errors.New("truncated \\u escape")
	}
	v, err := strconv.ParseUint(p.s[p.i:p.i+4], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("bad \\u escape: %w", err)
	}
	p.i += 4
	return rune(v), nil
}
