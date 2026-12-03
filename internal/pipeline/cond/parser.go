package cond

import (
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"
)

// DefaultMaxLength is the longest expression, in bytes, Parse accepts when
// Options.MaxLength is zero.
const DefaultMaxLength = 4096

// MaxDepth is how deeply Parse lets operators and parentheses nest.
const MaxDepth = 64

// The limits Buildkite documents for a regular expression in a condition
// (conditionals.md, "Unsupported regular expression syntax").
const (
	maxPattern    = 4096
	maxRepetition = 100
)

// MaxProgram is the most instructions a pattern may compile to. RE2's
// matching time grows with the program's size times the input's, so the
// cap bounds the cost of each match; a pattern like \pL{100} repeated
// hundreds of times would otherwise take seconds over a long message.
const MaxProgram = 1000

// Options adjusts Parse.
type Options struct {
	// Scope decides the variables the expression may use.
	Scope Scope
	// MaxLength is the longest expression accepted, in bytes;
	// DefaultMaxLength when zero.
	MaxLength int
}

// Expr is a parsed expression.
type Expr struct {
	src  string
	root node
}

// String returns the expression as written.
func (e *Expr) String() string { return e.src }

// Parse reads an `if` expression, refusing one that is malformed, names a
// variable the scope lacks, applies an operator to a variable of the wrong
// type, or holds a regular expression Thresh can't evaluate in linear time.
// Every error is a *ParseError.
func Parse(src string, opts Options) (*Expr, error) {
	limit := opts.MaxLength
	if limit == 0 {
		limit = DefaultMaxLength
	}
	p := &parser{lex: lexer{src: src}, vars: Variables(opts.Scope)}
	if len(src) > limit {
		return nil, p.lex.fail(TooLong, limit, "the expression is "+strconv.Itoa(len(src))+" bytes, over the limit of "+strconv.Itoa(limit))
	}
	root, err := p.or()
	if err != nil {
		return nil, err
	}
	t, err := p.peek()
	if err != nil {
		return nil, err
	}
	if t.kind != tokEOF {
		return nil, p.unexpected(t, "an operator or the end of the expression")
	}
	return &Expr{src: src, root: root}, nil
}

type parser struct {
	lex   lexer
	vars  map[string]Type
	ahead *token
	depth int
}

func (p *parser) peek() (token, error) {
	if p.ahead == nil {
		t, err := p.lex.next()
		if err != nil {
			return token{}, err
		}
		p.ahead = &t
	}
	return *p.ahead, nil
}

func (p *parser) take() (token, error) {
	t, err := p.peek()
	p.ahead = nil
	return t, err
}

func (p *parser) unexpected(t token, want string) *ParseError {
	got := tokenNames[t.kind]
	if t.text != "" && t.kind != tokString {
		got = strconv.Quote(t.text)
	}
	return p.lex.fail(Syntax, t.off, "expected "+want+", found "+got)
}

func (p *parser) enter(off int) error {
	p.depth++
	if p.depth > MaxDepth {
		return p.lex.fail(TooDeep, off, "the expression nests more than "+strconv.Itoa(MaxDepth)+" levels")
	}
	return nil
}

func (p *parser) leave() { p.depth-- }

func (p *parser) or() (node, error) {
	left, err := p.and()
	if err != nil {
		return nil, err
	}
	for {
		t, err := p.peek()
		if err != nil || t.kind != tokOr {
			return left, err
		}
		_, _ = p.take()
		right, err := p.and()
		if err != nil {
			return nil, err
		}
		left = &logical{or: true, l: left, r: right}
	}
}

func (p *parser) and() (node, error) {
	left, err := p.comparison()
	if err != nil {
		return nil, err
	}
	for {
		t, err := p.peek()
		if err != nil || t.kind != tokAnd {
			return left, err
		}
		_, _ = p.take()
		right, err := p.comparison()
		if err != nil {
			return nil, err
		}
		left = &logical{l: left, r: right}
	}
}

func (p *parser) comparison() (node, error) {
	left, err := p.unary()
	if err != nil {
		return nil, err
	}
	t, err := p.peek()
	if err != nil {
		return nil, err
	}
	var n node
	switch {
	case t.kind == tokEq || t.kind == tokNe:
		_, _ = p.take()
		right, err := p.unary()
		if err != nil {
			return nil, err
		}
		n = &equality{not: t.kind == tokNe, l: left, r: right}
	case t.kind == tokMatch || t.kind == tokNoMatch:
		_, _ = p.take()
		if err := p.wants(left, String, t); err != nil {
			return nil, err
		}
		re, err := p.regex()
		if err != nil {
			return nil, err
		}
		n = &match{at: t.off, not: t.kind == tokNoMatch, l: left, re: re}
	case t.kind == tokIdent && t.text == "includes":
		_, _ = p.take()
		if err := p.wants(left, Array, t); err != nil {
			return nil, err
		}
		right, err := p.unary()
		if err != nil {
			return nil, err
		}
		n = &includes{at: t.off, l: left, r: right}
	default:
		return left, nil
	}
	if t, err := p.peek(); err != nil {
		return nil, err
	} else if t.kind == tokEq || t.kind == tokNe || t.kind == tokMatch || t.kind == tokNoMatch || t.kind == tokIdent && t.text == "includes" {
		return nil, p.lex.fail(Syntax, t.off, "comparisons don't chain; use && or parentheses")
	}
	return n, nil
}

// wants refuses an operand whose type is known not to be want: a variable
// of another type, or a literal of another type.
func (p *parser) wants(n node, want Type, op token) error {
	var got Type
	what := ""
	switch n := n.(type) {
	case *variable:
		got, what = p.vars[n.name], n.name
	case *literal:
		got, what = typeOf(n.v), "the literal"
		if n.v == nil {
			return nil
		}
	case *array:
		got, what = Array, "the array"
	case *not, *logical, *equality, *match, *includes:
		got, what = Boolean, "the comparison or logical expression"
	case *env:
		got, what = String, envFunction+"(...)"
	default:
		return nil
	}
	if got == want {
		return nil
	}
	opText := map[tokenKind]string{tokMatch: "=~", tokNoMatch: "!~"}[op.kind]
	if opText == "" {
		opText = "includes"
	}
	return p.lex.fail(TypeMismatch, op.off, what+" is "+got.String()+", and "+opText+" takes "+want.String()+" on its left")
}

func (p *parser) regex() (*regexp.Regexp, error) {
	if p.ahead != nil {
		// A token was read past the operator; the grammar never does that.
		return nil, p.unexpected(*p.ahead, "a regular expression")
	}
	pattern, flags, off, err := p.lex.regex()
	if err != nil {
		return nil, err
	}
	bad := func(msg string) error { return p.lex.fail(InvalidRegex, off, msg) }
	if len(pattern) > maxPattern {
		return nil, bad("the pattern is over " + strconv.Itoa(maxPattern) + " bytes")
	}
	prefix := ""
	for _, f := range flags {
		if f != 'i' || prefix != "" {
			return nil, bad("unsupported flag " + strconv.QuoteRune(f) + "; the only flag is i, once")
		}
		prefix = "(?i)"
	}
	tree, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return nil, bad(strings.TrimPrefix(err.Error(), "error parsing regexp: "))
	}
	if msg := unsupported(tree); msg != "" {
		return nil, bad(msg)
	}
	if prog, err := syntax.Compile(tree.Simplify()); err != nil {
		return nil, bad(err.Error())
	} else if len(prog.Inst) > MaxProgram {
		return nil, bad("the pattern compiles to " + strconv.Itoa(len(prog.Inst)) + " instructions, over the limit of " + strconv.Itoa(MaxProgram))
	}
	re, err := regexp.Compile(prefix + pattern)
	if err != nil {
		return nil, bad(strings.TrimPrefix(err.Error(), "error parsing regexp: "))
	}
	return re, nil
}

// unsupported names a construct Buildkite refuses that RE2 accepts.
func unsupported(re *syntax.Regexp) string {
	switch {
	case re.Op == syntax.OpCapture && re.Name != "":
		return "named groups are unsupported; use (...)"
	case re.Op == syntax.OpRepeat && (re.Min > maxRepetition || re.Max > maxRepetition):
		return "repetition counts over " + strconv.Itoa(maxRepetition) + " are unsupported"
	}
	for _, sub := range re.Sub {
		if msg := unsupported(sub); msg != "" {
			return msg
		}
	}
	return ""
}

func (p *parser) unary() (node, error) {
	t, err := p.peek()
	if err != nil {
		return nil, err
	}
	if t.kind != tokNot {
		return p.primary()
	}
	_, _ = p.take()
	if err := p.enter(t.off); err != nil {
		return nil, err
	}
	defer p.leave()
	x, err := p.unary()
	if err != nil {
		return nil, err
	}
	return &not{x: x}, nil
}

func (p *parser) primary() (node, error) {
	t, err := p.take()
	if err != nil {
		return nil, err
	}
	switch t.kind {
	case tokString:
		return &literal{v: t.text}, nil
	case tokInt:
		n, err := strconv.ParseInt(t.text, 10, 64)
		if err != nil {
			return nil, p.lex.fail(Syntax, t.off, "the integer "+t.text+" is out of range")
		}
		return &literal{v: n}, nil
	case tokLParen:
		if err := p.enter(t.off); err != nil {
			return nil, err
		}
		defer p.leave()
		x, err := p.or()
		if err != nil {
			return nil, err
		}
		if c, err := p.take(); err != nil {
			return nil, err
		} else if c.kind != tokRParen {
			return nil, p.unexpected(c, `")"`)
		}
		return x, nil
	case tokLBrack:
		return p.array(t)
	case tokIdent:
		return p.name(t)
	}
	return nil, p.unexpected(t, "a value")
}

func (p *parser) array(open token) (node, error) {
	if err := p.enter(open.off); err != nil {
		return nil, err
	}
	defer p.leave()
	a := &array{}
	if t, err := p.peek(); err != nil {
		return nil, err
	} else if t.kind == tokRBrack {
		_, _ = p.take()
		return a, nil
	}
	for {
		x, err := p.or()
		if err != nil {
			return nil, err
		}
		a.elems = append(a.elems, x)
		t, err := p.take()
		if err != nil {
			return nil, err
		}
		switch t.kind {
		case tokRBrack:
			return a, nil
		case tokComma:
		default:
			return nil, p.unexpected(t, `"," or "]"`)
		}
	}
}

func (p *parser) name(first token) (node, error) {
	switch first.text {
	case "true":
		return &literal{v: true}, nil
	case "false":
		return &literal{v: false}, nil
	case "null":
		return &literal{v: nil}, nil
	}
	path := first.text
	for {
		t, err := p.peek()
		if err != nil {
			return nil, err
		}
		if t.kind != tokDot {
			break
		}
		_, _ = p.take()
		seg, err := p.take()
		if err != nil {
			return nil, err
		}
		if seg.kind != tokIdent {
			return nil, p.unexpected(seg, "a name after the dot")
		}
		path += "." + seg.text
	}
	if t, err := p.peek(); err != nil {
		return nil, err
	} else if t.kind == tokLParen {
		if path != envFunction {
			return nil, p.lex.fail(UnknownVariable, first.off, path+" is not a function; the only function is "+envFunction+"(name)")
		}
		_, _ = p.take()
		arg, err := p.or()
		if err != nil {
			return nil, err
		}
		if c, err := p.take(); err != nil {
			return nil, err
		} else if c.kind != tokRParen {
			return nil, p.unexpected(c, `")"`)
		}
		return &env{at: first.off, arg: arg}, nil
	}
	if _, ok := p.vars[path]; !ok {
		return nil, p.lex.fail(UnknownVariable, first.off, path)
	}
	return &variable{at: first.off, name: path}, nil
}
