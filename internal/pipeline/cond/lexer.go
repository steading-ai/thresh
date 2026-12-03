package cond

import (
	"strings"
	"unicode/utf8"
)

type tokenKind int

const (
	tokEOF tokenKind = iota
	tokIdent
	tokString
	tokInt
	tokDot
	tokComma
	tokLParen
	tokRParen
	tokLBrack
	tokRBrack
	tokEq
	tokNe
	tokMatch
	tokNoMatch
	tokAnd
	tokOr
	tokNot
)

var tokenNames = map[tokenKind]string{
	tokEOF: "the end of the expression", tokIdent: "a name", tokString: "a string", tokInt: "an integer",
	tokDot: `"."`, tokComma: `","`, tokLParen: `"("`, tokRParen: `")"`, tokLBrack: `"["`, tokRBrack: `"]"`,
	tokEq: `"=="`, tokNe: `"!="`, tokMatch: `"=~"`, tokNoMatch: `"!~"`, tokAnd: `"&&"`, tokOr: `"||"`, tokNot: `"!"`,
}

var singles = map[byte]tokenKind{'.': tokDot, ',': tokComma, '(': tokLParen, ')': tokRParen, '[': tokLBrack, ']': tokRBrack, '!': tokNot}

type token struct {
	kind tokenKind
	off  int
	text string
}

// lexer splits an expression into tokens on demand, so the parser can read
// a regular expression literal where the grammar expects one.
type lexer struct {
	src string
	off int
}

func (l *lexer) fail(kind Kind, off int, msg string) *ParseError {
	line, col := position(l.src, off)
	return &ParseError{Kind: kind, Line: line, Column: col, Message: msg}
}

// skip passes whitespace and // comments.
func (l *lexer) skip() {
	for l.off < len(l.src) {
		switch c := l.src[l.off]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			l.off++
		case strings.HasPrefix(l.src[l.off:], "//"):
			if nl := strings.IndexByte(l.src[l.off:], '\n'); nl >= 0 {
				l.off += nl + 1
			} else {
				l.off = len(l.src)
			}
		default:
			return
		}
	}
}

func (l *lexer) next() (token, error) {
	l.skip()
	start := l.off
	if l.off >= len(l.src) {
		return token{kind: tokEOF, off: start}, nil
	}
	two := ""
	if l.off+2 <= len(l.src) {
		two = l.src[l.off : l.off+2]
	}
	switch two {
	case "==":
		l.off += 2
		return token{kind: tokEq, off: start}, nil
	case "!=":
		l.off += 2
		return token{kind: tokNe, off: start}, nil
	case "=~":
		l.off += 2
		return token{kind: tokMatch, off: start}, nil
	case "!~":
		l.off += 2
		return token{kind: tokNoMatch, off: start}, nil
	case "&&":
		l.off += 2
		return token{kind: tokAnd, off: start}, nil
	case "||":
		l.off += 2
		return token{kind: tokOr, off: start}, nil
	}
	c := l.src[l.off]
	if k, ok := singles[c]; ok {
		l.off++
		return token{kind: k, off: start}, nil
	}
	switch {
	case c == '"' || c == '\'':
		return l.str(c)
	case c >= '0' && c <= '9':
		for l.off < len(l.src) && l.src[l.off] >= '0' && l.src[l.off] <= '9' {
			l.off++
		}
		return token{kind: tokInt, off: start, text: l.src[start:l.off]}, nil
	case isIdentStart(c):
		for l.off < len(l.src) && isIdent(l.src[l.off]) {
			l.off++
		}
		return token{kind: tokIdent, off: start, text: l.src[start:l.off]}, nil
	}
	r, _ := utf8.DecodeRuneInString(l.src[l.off:])
	return token{}, l.fail(Syntax, start, "unexpected character "+quoteRune(r))
}

func (l *lexer) str(quote byte) (token, error) {
	start := l.off
	l.off++
	var b strings.Builder
	for l.off < len(l.src) {
		c := l.src[l.off]
		switch {
		case c == quote:
			l.off++
			return token{kind: tokString, off: start, text: b.String()}, nil
		case c == '\n':
			return token{}, l.fail(UnclosedString, start, "the string has no closing "+string(quote)+" before the end of the line")
		case c == '\\' && l.off+1 < len(l.src):
			e := l.src[l.off+1]
			switch e {
			case '\\', '"', '\'':
				b.WriteByte(e)
			case 'n':
				b.WriteByte('\n')
			case 't':
				b.WriteByte('\t')
			case 'r':
				b.WriteByte('\r')
			default:
				return token{}, l.fail(Syntax, l.off, `unknown escape \`+string(e)+` in a string`)
			}
			l.off += 2
		default:
			b.WriteByte(c)
			l.off++
		}
	}
	return token{}, l.fail(UnclosedString, start, "the string has no closing "+string(quote))
}

// regex reads a /pattern/flags literal, returning the pattern as written
// and the flags.
func (l *lexer) regex() (pattern, flags string, off int, err error) {
	// Only whitespace: // here starts an empty pattern, not a comment.
	for l.off < len(l.src) && strings.IndexByte(" \t\r\n", l.src[l.off]) >= 0 {
		l.off++
	}
	off = l.off
	if l.off >= len(l.src) || l.src[l.off] != '/' {
		return "", "", off, l.fail(Syntax, off, "=~ and !~ take a regular expression literal, such as /^main$/, on their right")
	}
	l.off++
	class := false
	for l.off < len(l.src) {
		c := l.src[l.off]
		switch {
		case c == '\\' && l.off+1 < len(l.src) && l.src[l.off+1] != '\n':
			l.off += 2
			continue
		case c == '\n':
			return "", "", off, l.fail(InvalidRegex, off, "the regular expression has no closing / before the end of the line")
		case c == '[' && !class:
			class = true
			// A ] first in a class, after any ^, is a literal ].
			if l.off+1 < len(l.src) && l.src[l.off+1] == '^' {
				l.off++
			}
			if l.off+1 < len(l.src) && l.src[l.off+1] == ']' {
				l.off++
			}
		case c == ']':
			class = false
		case c == '/' && !class:
			pattern = l.src[off+1 : l.off]
			l.off++
			fstart := l.off
			for l.off < len(l.src) && isIdent(l.src[l.off]) {
				l.off++
			}
			return pattern, l.src[fstart:l.off], off, nil
		}
		l.off++
	}
	return "", "", off, l.fail(InvalidRegex, off, "the regular expression has no closing /")
}

func isIdentStart(c byte) bool { return c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func isIdent(c byte) bool      { return isIdentStart(c) || c >= '0' && c <= '9' }

func quoteRune(r rune) string {
	if r == utf8.RuneError {
		return "(invalid UTF-8)"
	}
	return `"` + string(r) + `"`
}
