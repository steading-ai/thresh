package terraform_test

import (
	"fmt"
	"go/constant"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"golang.org/x/tools/go/callgraph"
	"golang.org/x/tools/go/callgraph/rta"
	"golang.org/x/tools/go/packages"
	"golang.org/x/tools/go/ssa"
	"golang.org/x/tools/go/ssa/ssautil"

	"github.com/steading-ai/thresh/internal/testsupport"
)

// lambdas maps each Lambda entry point to the role whose policies,
// policies/<role>.json and policies/<role>.*.json, its function runs with.
var lambdas = map[string]string{
	"github.com/steading-ai/thresh/cmd/api":       "api",
	"github.com/steading-ai/thresh/cmd/compactor": "compactor",
	"github.com/steading-ai/thresh/cmd/edge":      "edge",
	"github.com/steading-ai/thresh/cmd/reactor":   "reactor",
	"github.com/steading-ai/thresh/cmd/scheduler": "scheduler",
	"github.com/steading-ai/thresh/cmd/timers":    "timers",
}

// indexMethods are store.Table's methods that query a secondary index,
// each taking the index's name as its first argument after the context.
var indexMethods = []string{"Index", "IndexAll", "IndexBefore", "IndexPage"}

// indexUse is one index a Lambda's code may query, and a call path to the
// query.
type indexUse struct {
	index string
	path  []string
}

// indexUses returns, for each Lambda, the indexes its code may query: every
// call to an index method that rapid type analysis finds reachable from
// its main, with the index name the call passes. A name passed in through a
// parameter is followed back to each caller's argument. A name that is no
// constant is reported as "?", so the spec fails rather than misses it.
func indexUses() map[string][]indexUse {
	GinkgoHelper()
	cfg := &packages.Config{Mode: packages.LoadAllSyntax, Tests: false}
	pkgs, err := packages.Load(cfg, slicesSortedKeys(lambdas)...)
	Expect(err).NotTo(HaveOccurred())
	Expect(packages.PrintErrors(pkgs)).To(BeZero())
	prog, ssaPkgs := ssautil.AllPackages(pkgs, ssa.InstantiateGenerics)
	prog.Build()

	out := map[string][]indexUse{}
	for _, p := range ssaPkgs {
		main := p.Func("main")
		Expect(main).NotTo(BeNil(), p.Pkg.Path())
		roots := []*ssa.Function{main}
		if init := p.Func("init"); init != nil {
			roots = append(roots, init)
		}
		cg := rta.Analyze(roots, true).CallGraph
		cg.DeleteSyntheticNodes()
		from := called(cg, roots)
		seen := map[string]bool{}
		for fn, node := range cg.Nodes {
			if fn == nil || !isIndexMethod(fn) {
				continue
			}
			for _, in := range node.In {
				if _, ok := from[in.Caller]; !ok {
					continue
				}
				for _, u := range names(cg, in, 1, nil) {
					u.path = append(trail(from, in.Caller), u.path[1:]...)
					key := u.index + " " + strings.Join(u.path, " ")
					if !seen[key] {
						seen[key] = true
						out[lambdas[p.Pkg.Path()]] = append(out[lambdas[p.Pkg.Path()]], u)
					}
				}
			}
		}
	}
	return out
}

// called returns each function a call path from roots reaches, with the
// edge that reached it on the path through the fewest calls out of package
// reflect, nil for a root. Rapid type analysis also counts reachable every
// exported method of a type that reaches an interface, since reflection
// might call it; this follows call edges only, so such a method counts only
// when an edge reaches it. reflect.Value.Call's edges stay, since
// lambda.Start calls each function's handler through it, but a path avoids
// them where it can, so it reads as the code's own calls.
func called(cg *callgraph.Graph, roots []*ssa.Function) map[*callgraph.Node]*callgraph.Edge {
	from := map[*callgraph.Node]*callgraph.Edge{}
	cost := map[*callgraph.Node]int{}
	var queue []*callgraph.Node
	for _, r := range roots {
		if n := cg.Nodes[r]; n != nil {
			from[n], cost[n] = nil, 0
			queue = append(queue, n)
		}
	}
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		step := 0
		if f := n.Func; f.Pkg != nil && f.Pkg.Pkg.Path() == "reflect" {
			step = 1
		}
		for _, e := range n.Out {
			c := cost[n] + step
			if old, ok := cost[e.Callee]; ok && old <= c {
				continue
			}
			from[e.Callee], cost[e.Callee] = e, c
			if step == 0 {
				queue = append([]*callgraph.Node{e.Callee}, queue...)
			} else {
				queue = append(queue, e.Callee)
			}
		}
	}
	return from
}

// trail names the functions on the call path from a root to n, n last. A
// path through reflection starts at the call reflection made, since how a
// root reaches reflect.Value.Call says nothing about the code.
func trail(from map[*callgraph.Node]*callgraph.Edge, n *callgraph.Node) []string {
	var out []string
	for ; n != nil; n = callerOf(from[n]) {
		if f := n.Func; f.Pkg != nil && f.Pkg.Pkg.Path() == "reflect" {
			return append([]string{"reflection"}, out...)
		}
		out = append([]string{n.Func.RelString(nil)}, out...)
	}
	return out
}

func callerOf(e *callgraph.Edge) *callgraph.Node {
	if e == nil {
		return nil
	}
	return e.Caller
}

// isIndexMethod reports whether fn is one of store.Table's index methods.
func isIndexMethod(fn *ssa.Function) bool {
	recv := fn.Signature.Recv()
	return recv != nil && fn.Pkg != nil && fn.Pkg.Pkg.Path() == "github.com/steading-ai/thresh/internal/store" &&
		strings.HasSuffix(recv.Type().String(), "store.Table") && slices.Contains(indexMethods, fn.Name())
}

// names returns the index names edge's call passes as argument arg (after
// the receiver), following a parameter of the calling function back to its
// own callers, at most a few calls deep.
func names(cg *callgraph.Graph, edge *callgraph.Edge, arg int, path []string) []indexUse {
	caller := edge.Caller.Func
	path = append([]string{caller.RelString(nil)}, path...)
	args := edge.Site.Common().Args
	if edge.Site.Common().Signature().Recv() != nil || edge.Site.Common().IsInvoke() {
		arg++
	}
	if edge.Site.Common().IsInvoke() {
		arg--
	}
	if arg >= len(args) {
		return []indexUse{{"?", path}}
	}
	switch v := args[arg].(type) {
	case *ssa.Const:
		if v.Value != nil && v.Value.Kind() == constant.String {
			return []indexUse{{constant.StringVal(v.Value), path}}
		}
	case *ssa.Parameter:
		if len(path) > 4 {
			break
		}
		i := slices.Index(caller.Params, v)
		node := cg.Nodes[caller]
		if i < 0 || node == nil || len(node.In) == 0 {
			break
		}
		var out []indexUse
		for _, in := range node.In {
			// names counts arguments after a receiver; caller.Params
			// counts the receiver first.
			j := i
			if caller.Signature.Recv() != nil {
				j--
			}
			out = append(out, names(cg, in, j, path)...)
		}
		return out
	}
	return []indexUse{{"?", path}}
}

func slicesSortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// queryableIndexes returns the indexes role's policies let it query: each
// name in a Resource "${table}/index/<name>" of a statement allowing
// dynamodb:Query, "*" for "${table}/index/*".
func queryableIndexes(all map[string][]statement, role string) []string {
	var out []string
	for name, stmts := range all {
		if name != role && !strings.HasPrefix(name, role+".") {
			continue
		}
		for _, s := range stmts {
			if s.Effect != "Allow" || !slices.Contains(s.Action, "dynamodb:Query") {
				continue
			}
			for _, r := range s.Resource {
				if idx, ok := strings.CutPrefix(r, "${table}/index/"); ok {
					out = append(out, idx)
				}
			}
		}
	}
	return out
}

// The table's own actions aren't checked this way: every function's Table
// statement allows each item action the store makes on the table, and
// telling which store method makes which action would mean modelling the
// store's request building, not reading a constant. The indexes are where
// a function's policy narrows, so that is where code and policy part.
var _ = Describe("the functions' execution-role policies, against the code", Label(testsupport.Unit, testsupport.Req(24)), func() {
	It("let each Lambda query every index its code may query", func() {
		uses := indexUses()
		Expect(uses).To(HaveKey("reactor"), "the analysis finds the reactor's queries at all")
		all := policies()
		var missing []string
		for _, pkg := range slicesSortedKeys(lambdas) {
			role := lambdas[pkg]
			allowed := queryableIndexes(all, role)
			for _, u := range uses[role] {
				if !slices.Contains(allowed, u.index) && !slices.Contains(allowed, "*") {
					missing = append(missing, fmt.Sprintf("%s queries index %q, which policies/%s*.json doesn't allow: %s", role, u.index, role, strings.Join(u.path, " → ")))
				}
			}
		}
		slices.Sort(missing)
		Expect(missing).To(BeEmpty())
	})
})
