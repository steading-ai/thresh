package main

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
)

const ginkgoPath = "github.com/onsi/ginkgo/v2"

// label is a label's value and where it is written.
type label struct {
	value string
	pos   token.Position
}

// spec is an It, Specify or Entry and every label it carries, its
// containers' included.
type spec struct {
	pos     token.Position
	labels  []label
	pending bool
}

// role is what a Ginkgo function declares.
type role int

const (
	notGinkgo role = iota
	container
	leaf
)

// roles are the Ginkgo functions that take decorators, by name without the
// F, P or X that focuses or pends them.
var roles = map[string]role{
	"Describe": container, "Context": container, "When": container,
	"DescribeTable": container, "DescribeTableSubtree": container,
	"It": leaf, "Specify": leaf, "Entry": leaf,
}

// file is one parsed Go file of the module.
type file struct {
	ast  *ast.File
	pkg  *pkg
	path string // slash-separated, relative to the root
	// imports maps each import's name in the file to its path.
	imports map[string]string
	// aliased are the import names written in the file.
	aliased map[string]bool
	// ginkgo is the name Ginkgo is imported as: "." when dot-imported, and
	// "" when it isn't imported.
	ginkgo string
}

// pkg is the package-level declarations of one package.
type pkg struct {
	name   string
	values map[string]binding
	funcs  map[string]funcDecl
}

type funcDecl struct {
	decl *ast.FuncDecl
	file *file
}

// scanner holds the module and what scanning it finds.
type scanner struct {
	fset   *token.FileSet
	root   string
	module string
	// pkgs maps a directory, relative to the root, and a package name to
	// the package.
	pkgs   map[[2]string]*pkg
	files  []*file
	specs  []spec
	labels []label
	// unresolved are the arguments of Label calls and Labels literals that
	// can't be evaluated.
	unresolved []token.Position
}

// scan parses every Go file under root, skipping testdata, vendor and
// hidden directories, and collects the specs and their labels.
func scan(root string) (*scanner, error) {
	module, err := modulePath(filepath.Join(root, "go.mod"))
	if err != nil {
		return nil, err
	}
	s := &scanner{fset: token.NewFileSet(), root: root, module: module, pkgs: map[[2]string]*pkg{}}
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if p != root && (name == "testdata" || name == "vendor" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")) {
				return filepath.SkipDir
			}
			if p != root {
				// A directory with its own go.mod is another module.
				if _, err := os.Stat(filepath.Join(p, "go.mod")); err == nil {
					return filepath.SkipDir
				}
			}
			return nil
		}
		if !strings.HasSuffix(name, ".go") {
			return nil
		}
		return s.parse(p)
	})
	if err != nil {
		return nil, err
	}
	for _, f := range s.files {
		s.walkFile(f)
	}
	return s, nil
}

func modulePath(gomod string) (string, error) {
	f, err := os.Open(gomod)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(sc.Text()), "module "); ok {
			return strings.Trim(strings.TrimSpace(rest), `"`), nil
		}
	}
	return "", fmt.Errorf("%s names no module", gomod)
}

func (s *scanner) parse(p string) error {
	af, err := parser.ParseFile(s.fset, p, nil, parser.SkipObjectResolution)
	if err != nil {
		return fmt.Errorf("can't parse %s, so can't read its labels: %w", p, err)
	}
	rel, err := filepath.Rel(s.root, p)
	if err != nil {
		return err
	}
	rel = filepath.ToSlash(rel)
	key := [2]string{path.Dir(rel), af.Name.Name}
	pk := s.pkgs[key]
	if pk == nil {
		pk = &pkg{name: af.Name.Name, values: map[string]binding{}, funcs: map[string]funcDecl{}}
		s.pkgs[key] = pk
	}
	f := &file{ast: af, pkg: pk, path: rel, imports: map[string]string{}, aliased: map[string]bool{}}
	for _, im := range af.Imports {
		ip, _ := strconv.Unquote(im.Path.Value)
		name := path.Base(ip)
		if strings.HasPrefix(name, "v") && strings.Count(ip, "/") > 0 {
			if _, err := strconv.Atoi(name[1:]); err == nil {
				name = path.Base(path.Dir(ip))
			}
		}
		if im.Name != nil {
			name = im.Name.Name
			f.aliased[name] = true
		}
		f.imports[name] = ip
		if ip == ginkgoPath {
			f.ginkgo = name
		}
	}
	for _, d := range af.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Recv == nil {
				pk.funcs[d.Name.Name] = funcDecl{decl: d, file: f}
			}
		case *ast.GenDecl:
			if d.Tok != token.CONST && d.Tok != token.VAR {
				continue
			}
			for _, sp := range d.Specs {
				vs := sp.(*ast.ValueSpec)
				for i, n := range vs.Names {
					b := binding{file: f}
					if len(vs.Values) == len(vs.Names) {
						b.expr = vs.Values[i]
					}
					pk.values[n.Name] = b
				}
			}
		}
	}
	s.files = append(s.files, f)
	return nil
}

// walkFile collects the specs a file declares, in functions and in
// package-level variables such as var _ = Describe(...).
func (s *scanner) walkFile(f *file) {
	if f.ginkgo == "" {
		return
	}
	for _, d := range f.ast.Decls {
		switch d := d.(type) {
		case *ast.FuncDecl:
			if d.Body != nil {
				s.walk(d.Body, f, newEnv(nil, f, d.Type, d.Body), nil, false)
			}
		case *ast.GenDecl:
			for _, sp := range d.Specs {
				if vs, ok := sp.(*ast.ValueSpec); ok {
					for _, v := range vs.Values {
						s.walk(v, f, nil, nil, false)
					}
				}
			}
		}
	}
}

// walk finds the Ginkgo containers and specs under n, which inherit the
// labels inherited, and are pending if a container around them is.
func (s *scanner) walk(n ast.Node, f *file, en *env, inherited []label, pending bool) {
	ast.Inspect(n, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncLit:
			s.walk(n.Body, f, newEnv(en, f, n.Type, n.Body), inherited, pending)
			return false
		case *ast.CallExpr:
			name, pends := ginkgoFunc(f, n.Fun)
			r := roles[name]
			if r == notGinkgo {
				return true
			}
			own, decorated := s.decorators(n, f, en)
			labels := append(append([]label{}, inherited...), own...)
			pends = pending || pends || decorated
			if r == leaf {
				s.specs = append(s.specs, spec{pos: s.position(n.Pos()), labels: labels, pending: pends})
			}
			before := len(s.specs)
			for _, a := range n.Args {
				s.walk(a, f, en, labels, pends)
			}
			// A table whose entries are declared elsewhere, such as in a
			// variable, stands for them: its labels reach every entry.
			if (name == "DescribeTable" || name == "DescribeTableSubtree") && len(s.specs) == before {
				s.specs = append(s.specs, spec{pos: s.position(n.Pos()), labels: labels, pending: pends})
			}
			return false
		}
		return true
	})
}

// decorators returns the labels among a container's or spec's arguments,
// recording each for checking, and whether the Pending decorator is among
// them.
func (s *scanner) decorators(call *ast.CallExpr, f *file, en *env) ([]label, bool) {
	var out []label
	pending := false
	for i, a := range call.Args {
		if i == 0 {
			continue // the description
		}
		if _, ok := a.(*ast.FuncLit); ok {
			continue
		}
		if s.isGinkgo(f, a, "Pending") {
			pending = true
			continue
		}
		v, ok := s.eval(a, f, en, 0)
		if ok && v.kind == kindLabels {
			out = append(out, v.list...)
		}
	}
	s.labels = append(s.labels, out...)
	return out, pending
}

// ginkgoFunc returns the name of the Ginkgo function fun calls, without a
// leading F, P or X, and whether that letter pends it.
func ginkgoFunc(f *file, fun ast.Expr) (string, bool) {
	var name string
	switch fun := fun.(type) {
	case *ast.Ident:
		if f.ginkgo != "." {
			return "", false
		}
		name = fun.Name
	case *ast.SelectorExpr:
		x, ok := fun.X.(*ast.Ident)
		if !ok || f.ginkgo == "" || x.Name != f.ginkgo {
			return "", false
		}
		name = fun.Sel.Name
	default:
		return "", false
	}
	if roles[name] != notGinkgo {
		return name, false
	}
	if len(name) > 1 && strings.ContainsRune("FPX", rune(name[0])) && roles[name[1:]] != notGinkgo {
		return name[1:], name[0] != 'F'
	}
	return "", false
}

func (s *scanner) position(p token.Pos) token.Position {
	pos := s.fset.Position(p)
	if rel, err := filepath.Rel(s.root, pos.Filename); err == nil {
		pos.Filename = filepath.ToSlash(rel)
	}
	return pos
}

// pkgOf returns the package an import path of the module names, or nil.
func (s *scanner) pkgOf(importPath string) *pkg {
	rel, ok := strings.CutPrefix(importPath, s.module)
	if !ok || (rel != "" && rel[0] != '/') {
		return nil
	}
	dir := strings.TrimPrefix(rel, "/")
	if dir == "" {
		dir = "."
	}
	for key, pk := range s.pkgs {
		if key[0] == dir && !strings.HasSuffix(key[1], "_test") {
			return pk
		}
	}
	return nil
}
