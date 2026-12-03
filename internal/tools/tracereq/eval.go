package main

import (
	"go/ast"
	"go/token"
	"strconv"
)

// maxDepth bounds evaluation, so a cycle of declarations ends.
const maxDepth = 32

type kind int

const (
	kindString kind = iota + 1
	kindInt
	// kindList is a []string or other slice of labels.
	kindList
	// kindLabels is a Ginkgo Labels value: a Label call, a Labels literal,
	// or append onto one.
	kindLabels
)

// value is what an expression evaluates to. A string carries where it is
// written; a list, its strings.
type value struct {
	kind kind
	str  label
	n    int
	list []label
}

// binding is a name and the expression it was given, evaluated where it
// was declared. A binding with neither val nor expr can't be evaluated.
type binding struct {
	expr ast.Expr
	file *file
	env  *env
	val  *value
}

// env is the local names of a function body, inside the body enclosing it.
type env struct {
	parent *env
	names  map[string]binding
}

// newEnv binds a function's parameters, which can't be evaluated, and the
// names its body declares exactly once. A name declared twice can't be
// evaluated either.
func newEnv(parent *env, f *file, typ *ast.FuncType, body *ast.BlockStmt) *env {
	en := &env{parent: parent, names: map[string]binding{}}
	if typ != nil && typ.Params != nil {
		for _, p := range typ.Params.List {
			for _, n := range p.Names {
				en.names[n.Name] = binding{}
			}
		}
	}
	seen := map[string]bool{}
	bind := func(n *ast.Ident, e ast.Expr) {
		if n.Name == "_" {
			return
		}
		if seen[n.Name] {
			en.names[n.Name] = binding{}
			return
		}
		seen[n.Name] = true
		en.names[n.Name] = binding{expr: e, file: f, env: en}
	}
	ast.Inspect(body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.AssignStmt:
			for i, l := range n.Lhs {
				id, ok := l.(*ast.Ident)
				if !ok {
					continue
				}
				var e ast.Expr
				if len(n.Rhs) == len(n.Lhs) && (n.Tok == token.DEFINE || n.Tok == token.ASSIGN) {
					e = n.Rhs[i]
				}
				bind(id, e)
			}
		case *ast.ValueSpec:
			for i, id := range n.Names {
				var e ast.Expr
				if len(n.Values) == len(n.Names) {
					e = n.Values[i]
				}
				bind(id, e)
			}
		case *ast.RangeStmt:
			for _, x := range []ast.Expr{n.Key, n.Value} {
				if id, ok := x.(*ast.Ident); ok {
					bind(id, nil)
					seen[id.Name] = true
				}
			}
		}
		return true
	})
	return en
}

func (en *env) lookup(name string) (binding, bool) {
	for ; en != nil; en = en.parent {
		if b, ok := en.names[name]; ok {
			return b, true
		}
	}
	return binding{}, false
}

// eval evaluates e in file f and local names en, reporting false for what
// it can't evaluate.
func (s *scanner) eval(e ast.Expr, f *file, en *env, depth int) (value, bool) {
	if depth > maxDepth {
		return value{}, false
	}
	depth++
	switch e := e.(type) {
	case *ast.BasicLit:
		switch e.Kind {
		case token.STRING:
			str, err := strconv.Unquote(e.Value)
			return value{kind: kindString, str: label{value: str, pos: s.position(e.Pos())}}, err == nil
		case token.INT:
			n, err := strconv.Atoi(e.Value)
			return value{kind: kindInt, n: n}, err == nil
		}
	case *ast.ParenExpr:
		return s.eval(e.X, f, en, depth)
	case *ast.Ident:
		return s.evalBinding(s.resolve(e.Name, f, en), depth)
	case *ast.SelectorExpr:
		if pk := s.imported(f, e.X); pk != nil {
			if b, ok := pk.values[e.Sel.Name]; ok {
				return s.evalBinding(b, depth)
			}
		}
	case *ast.BinaryExpr:
		if e.Op != token.ADD {
			return value{}, false
		}
		x, ok1 := s.eval(e.X, f, en, depth)
		y, ok2 := s.eval(e.Y, f, en, depth)
		switch {
		case !ok1 || !ok2 || x.kind != y.kind:
		case x.kind == kindString:
			return value{kind: kindString, str: label{value: x.str.value + y.str.value, pos: s.position(e.Pos())}}, true
		case x.kind == kindInt:
			return value{kind: kindInt, n: x.n + y.n}, true
		}
	case *ast.CompositeLit:
		k := kindList
		if s.isGinkgo(f, e.Type, "Labels") {
			k = kindLabels
		} else if at, ok := e.Type.(*ast.ArrayType); !ok || !isIdent(at.Elt, "string") {
			return value{}, false
		}
		return value{kind: k, list: s.labelArgs(e.Elts, f, en, depth, false)}, true
	case *ast.CallExpr:
		return s.evalCall(e, f, en, depth)
	}
	return value{}, false
}

func (s *scanner) evalCall(call *ast.CallExpr, f *file, en *env, depth int) (value, bool) {
	switch {
	case s.isGinkgo(f, call.Fun, "Label"):
		return value{kind: kindLabels, list: s.labelArgs(call.Args, f, en, depth, call.Ellipsis.IsValid())}, true
	case isIdent(call.Fun, "append") && !s.shadowed("append", f, en) && len(call.Args) > 0:
		base, ok := s.eval(call.Args[0], f, en, depth)
		if !ok || (base.kind != kindLabels && base.kind != kindList) {
			return value{}, false
		}
		base.list = append(append([]label{}, base.list...), s.strings(call.Args[1:], f, en, depth, call.Ellipsis.IsValid())...)
		return base, true
	case s.isStdlib(f, call.Fun, "strconv", "Itoa") && len(call.Args) == 1:
		v, ok := s.eval(call.Args[0], f, en, depth)
		if !ok || v.kind != kindInt {
			return value{}, false
		}
		return value{kind: kindString, str: label{value: strconv.Itoa(v.n), pos: s.position(call.Pos())}}, true
	}
	fd, ok := s.function(call.Fun, f, en)
	if !ok {
		return value{}, false
	}
	return s.inline(fd, call, f, en, depth)
}

// inline evaluates a call to a function whose body is one return of one
// value, with its parameters bound to the call's arguments. What it
// returns is attributed to the call.
func (s *scanner) inline(fd funcDecl, call *ast.CallExpr, f *file, en *env, depth int) (value, bool) {
	body := fd.decl.Body
	if body == nil || len(body.List) != 1 || call.Ellipsis.IsValid() {
		return value{}, false
	}
	ret, ok := body.List[0].(*ast.ReturnStmt)
	if !ok || len(ret.Results) != 1 {
		return value{}, false
	}
	params := &env{names: map[string]binding{}}
	i := 0
	for _, field := range fd.decl.Type.Params.List {
		if _, variadic := field.Type.(*ast.Ellipsis); variadic {
			return value{}, false
		}
		for _, n := range field.Names {
			if i >= len(call.Args) {
				return value{}, false
			}
			v, ok := s.eval(call.Args[i], f, en, depth)
			if !ok {
				return value{}, false
			}
			params.names[n.Name] = binding{val: &v}
			i++
		}
	}
	v, ok := s.eval(ret.Results[0], fd.file, params, depth)
	if !ok {
		return value{}, false
	}
	at := s.position(call.Pos())
	v.str.pos = at
	for i := range v.list {
		v.list[i].pos = at
	}
	return v, true
}

// labelArgs evaluates the members of a Label call or a label list, and
// records each it can't evaluate.
func (s *scanner) labelArgs(args []ast.Expr, f *file, en *env, depth int, spread bool) []label {
	for _, a := range args {
		if _, ok := s.eval(a, f, en, depth); !ok {
			s.unresolved = append(s.unresolved, s.position(a.Pos()))
		}
	}
	return s.strings(args, f, en, depth, spread)
}

// strings evaluates the members of a list: strings, and with spread the
// last as a list. A member it can't evaluate is passed over.
func (s *scanner) strings(args []ast.Expr, f *file, en *env, depth int, spread bool) []label {
	var out []label
	for i, a := range args {
		v, ok := s.eval(a, f, en, depth)
		switch {
		case !ok:
		case spread && i == len(args)-1 && (v.kind == kindList || v.kind == kindLabels):
			out = append(out, v.list...)
		case v.kind == kindString:
			out = append(out, v.str)
		case v.kind == kindLabels:
			// Ginkgo's Label flattens Labels passed as arguments.
			out = append(out, v.list...)
		}
	}
	return out
}

func (s *scanner) evalBinding(b binding, depth int) (value, bool) {
	switch {
	case b.val != nil:
		return *b.val, true
	case b.expr != nil:
		return s.eval(b.expr, b.file, b.env, depth)
	}
	return value{}, false
}

// resolve finds a name among the local names, then the package's.
func (s *scanner) resolve(name string, f *file, en *env) binding {
	if b, ok := en.lookup(name); ok {
		return b
	}
	return f.pkg.values[name]
}

func (s *scanner) shadowed(name string, f *file, en *env) bool {
	if _, ok := en.lookup(name); ok {
		return true
	}
	_, isValue := f.pkg.values[name]
	_, isFunc := f.pkg.funcs[name]
	return isValue || isFunc
}

// function finds the module function fun names: one of the file's package,
// or one of a package of the module it imports.
func (s *scanner) function(fun ast.Expr, f *file, en *env) (funcDecl, bool) {
	switch fun := fun.(type) {
	case *ast.Ident:
		if _, local := en.lookup(fun.Name); local {
			return funcDecl{}, false
		}
		fd, ok := f.pkg.funcs[fun.Name]
		return fd, ok
	case *ast.SelectorExpr:
		if pk := s.imported(f, fun.X); pk != nil {
			fd, ok := pk.funcs[fun.Sel.Name]
			return fd, ok
		}
	}
	return funcDecl{}, false
}

// imported returns the module package x names as an import of f, or nil.
// The name is the import's alias, or else the package's declared name,
// which its import path only suggests.
func (s *scanner) imported(f *file, x ast.Expr) *pkg {
	id, ok := x.(*ast.Ident)
	if !ok {
		return nil
	}
	if ip, ok := f.imports[id.Name]; ok {
		if pk := s.pkgOf(ip); pk != nil && (f.aliased[id.Name] || pk.name == id.Name) {
			return pk
		}
	}
	for name, ip := range f.imports {
		if f.aliased[name] {
			continue
		}
		if pk := s.pkgOf(ip); pk != nil && pk.name == id.Name {
			return pk
		}
	}
	return nil
}

// isGinkgo reports whether e names Ginkgo's name in f.
func (s *scanner) isGinkgo(f *file, e ast.Expr, name string) bool {
	switch e := e.(type) {
	case *ast.Ident:
		return f.ginkgo == "." && e.Name == name
	case *ast.SelectorExpr:
		x, ok := e.X.(*ast.Ident)
		return ok && f.ginkgo != "" && f.ginkgo != "." && x.Name == f.ginkgo && e.Sel.Name == name
	}
	return false
}

// isStdlib reports whether e is pkg.name for the standard package pkg as
// f imports it.
func (s *scanner) isStdlib(f *file, e ast.Expr, pkg, name string) bool {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	x, ok := sel.X.(*ast.Ident)
	return ok && f.imports[x.Name] == pkg
}

func isIdent(e ast.Expr, name string) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == name
}
