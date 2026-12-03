package cond

import (
	"fmt"
	"regexp"
)

// Context resolves an expression's variables for one evaluation.
type Context interface {
	// Var returns the value of a variable Variables lists: a string, an
	// integer of any Go integer type, a bool, a []string, or nil when the
	// build has no value for it.
	Var(name string) any
	// Env returns the build's environment variable name, and whether it
	// is set, for build.env(name).
	Env(name string) (string, bool)
}

// MapContext is a Context over maps.
type MapContext struct {
	Vars map[string]any
	Envs map[string]string
}

// Var returns c.Vars[name].
func (c MapContext) Var(name string) any { return c.Vars[name] }

// Env returns c.Envs[name].
func (c MapContext) Env(name string) (string, bool) {
	v, ok := c.Envs[name]
	return v, ok
}

// Eval evaluates the expression against ctx. Its value is true unless it
// is false or null. Every error is an *EvalError.
func (e *Expr) Eval(ctx Context) (bool, error) {
	v, err := e.root.eval(&evaluator{src: e.src, ctx: ctx})
	if err != nil {
		return false, err
	}
	return truthy(v), nil
}

// value is a runtime value: nil, string, int64, bool or []value.
type value = any

type evaluator struct {
	src string
	ctx Context
}

func (ev *evaluator) fail(off int, format string, args ...any) *EvalError {
	line, col := position(ev.src, off)
	return &EvalError{Line: line, Column: col, Message: fmt.Sprintf(format, args...)}
}

type node interface {
	eval(ev *evaluator) (value, error)
}

type literal struct {
	at int
	v  value
}

func (n *literal) eval(*evaluator) (value, error) { return n.v, nil }

type array struct {
	at    int
	elems []node
}

func (n *array) eval(ev *evaluator) (value, error) {
	out := make([]value, 0, len(n.elems))
	for _, x := range n.elems {
		v, err := x.eval(ev)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

type variable struct {
	at   int
	name string
}

func (n *variable) eval(ev *evaluator) (value, error) {
	v, ok := normalize(ev.ctx.Var(n.name))
	if !ok {
		return nil, ev.fail(n.at, "the context gave %s a value of type %T", n.name, ev.ctx.Var(n.name))
	}
	return v, nil
}

type env struct {
	at  int
	arg node
}

func (n *env) eval(ev *evaluator) (value, error) {
	arg, err := n.arg.eval(ev)
	if err != nil {
		return nil, err
	}
	name, ok := arg.(string)
	if !ok {
		return nil, ev.fail(n.at, "%s takes a string, not %s", envFunction, describe(arg))
	}
	v, set := ev.ctx.Env(name)
	if !set {
		return nil, nil
	}
	return v, nil
}

type not struct {
	at int
	x  node
}

func (n *not) eval(ev *evaluator) (value, error) {
	v, err := n.x.eval(ev)
	if err != nil {
		return nil, err
	}
	return !truthy(v), nil
}

type logical struct {
	at   int
	or   bool
	l, r node
}

func (n *logical) eval(ev *evaluator) (value, error) {
	l, err := n.l.eval(ev)
	if err != nil {
		return nil, err
	}
	if truthy(l) == n.or {
		return n.or, nil
	}
	r, err := n.r.eval(ev)
	if err != nil {
		return nil, err
	}
	return truthy(r), nil
}

type equality struct {
	at   int
	not  bool
	l, r node
}

func (n *equality) eval(ev *evaluator) (value, error) {
	l, err := n.l.eval(ev)
	if err != nil {
		return nil, err
	}
	r, err := n.r.eval(ev)
	if err != nil {
		return nil, err
	}
	return equal(l, r) != n.not, nil
}

type match struct {
	at  int
	not bool
	l   node
	re  *regexp.Regexp
}

func (n *match) eval(ev *evaluator) (value, error) {
	l, err := n.l.eval(ev)
	if err != nil {
		return nil, err
	}
	switch l := l.(type) {
	case nil:
		return n.not, nil
	case string:
		return n.re.MatchString(l) != n.not, nil
	}
	return nil, ev.fail(n.at, "=~ and !~ match a string, not %s", describe(l))
}

type includes struct {
	at   int
	l, r node
}

func (n *includes) eval(ev *evaluator) (value, error) {
	l, err := n.l.eval(ev)
	if err != nil {
		return nil, err
	}
	r, err := n.r.eval(ev)
	if err != nil {
		return nil, err
	}
	switch l := l.(type) {
	case nil:
		return false, nil
	case []value:
		for _, e := range l {
			if equal(e, r) {
				return true, nil
			}
		}
		return false, nil
	}
	return nil, ev.fail(n.at, "includes looks in an array, not %s", describe(l))
}

// truthy is false for false and null, and true for every other value.
func truthy(v value) bool {
	switch v := v.(type) {
	case nil:
		return false
	case bool:
		return v
	}
	return true
}

// equal compares values of one type; values of different types are never
// equal.
func equal(a, b value) bool {
	switch a := a.(type) {
	case nil:
		return b == nil
	case string, int64, bool:
		return a == b
	case []value:
		bs, ok := b.([]value)
		if !ok || len(bs) != len(a) {
			return false
		}
		for i := range a {
			if !equal(a[i], bs[i]) {
				return false
			}
		}
		return true
	}
	return false
}

// normalize converts a Context's value to a runtime value.
func normalize(v any) (value, bool) {
	switch v := v.(type) {
	case nil, string, bool, int64:
		return v, true
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case []string:
		out := make([]value, len(v))
		for i, s := range v {
			out[i] = s
		}
		return out, true
	}
	return nil, false
}

func typeOf(v value) Type {
	switch v.(type) {
	case string:
		return String
	case int64:
		return Integer
	case bool:
		return Boolean
	case []value:
		return Array
	}
	return 0
}

func describe(v value) string {
	if v == nil {
		return "null"
	}
	return typeOf(v).String()
}
