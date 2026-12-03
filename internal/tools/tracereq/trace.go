package main

import (
	"cmp"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/steading-ai/thresh/internal/compat"
)

const (
	kindRequirement = "requirement"
	kindOperation   = "operation"
	supported       = "supported"
)

// Coverage is what tracereq found, as -o json prints it.
type Coverage struct {
	// IDs are every requirement, in number order, then every operation, in
	// the matrix's order.
	IDs []ID `json:"ids"`
	// Uncovered are the required IDs no spec covers.
	Uncovered []string `json:"uncovered"`
	// Problems are the malformed and unknown labels, as file:line: message.
	Problems []string `json:"problems"`
	// Unresolved are the arguments of Label calls and Labels literals that
	// tracereq can't evaluate, as file:line, so it neither checks nor
	// credits them.
	Unresolved []string `json:"unresolved"`
}

// ID is one requirement or operation and the specs that cover it.
type ID struct {
	ID          string `json:"id"`
	Kind        string `json:"kind"`
	Disposition string `json:"disposition,omitempty"`
	// Required is whether -strict needs a spec for it: every requirement,
	// and every operation whose disposition is supported.
	Required  bool     `json:"required"`
	CoveredBy []string `json:"covered_by"`
}

var (
	requirementLine = regexp.MustCompile(`(?m)^- \*\*(R[1-9][0-9]*)\*\*`)
	reqLabel        = regexp.MustCompile(`^req:(R[1-9][0-9]*)$`)
	opLabel         = regexp.MustCompile(`^op:([a-z][a-z0-9_-]*(?:\.[a-z0-9_-]+)*)$`)
)

// trace scans the module at root and reports its coverage.
func trace(root string) (Coverage, error) {
	reqs, err := requirements(filepath.Join(root, "docs", "requirements.md"))
	if err != nil {
		return Coverage{}, err
	}
	matrix, err := compat.LoadMatrix(filepath.Join(root, "docs", "compatibility", "matrix.yaml"))
	if err != nil {
		return Coverage{}, err
	}
	s, err := scan(root)
	if err != nil {
		return Coverage{}, err
	}

	rep := Coverage{Uncovered: []string{}, Problems: []string{}, Unresolved: []string{}}
	for _, p := range s.unresolved {
		rep.Unresolved = append(rep.Unresolved, fmt.Sprintf("%s:%d", p.Filename, p.Line))
	}
	slices.Sort(rep.Unresolved)
	rep.Unresolved = slices.Compact(rep.Unresolved)
	known := map[string]bool{}
	for _, r := range reqs {
		known["req:"+r] = true
		rep.IDs = append(rep.IDs, ID{ID: r, Kind: kindRequirement, Required: true})
	}
	for _, e := range matrix.Operations {
		known["op:"+e.ID] = true
		rep.IDs = append(rep.IDs, ID{ID: e.ID, Kind: kindOperation, Disposition: e.Disposition, Required: e.Disposition == supported})
	}

	for _, l := range s.labels {
		if msg := check(l.value, known); msg != "" {
			rep.Problems = append(rep.Problems, fmt.Sprintf("%s:%d: %s", l.pos.Filename, l.pos.Line, msg))
		}
	}
	slices.Sort(rep.Problems)
	rep.Problems = slices.Compact(rep.Problems)

	slices.SortFunc(s.specs, func(a, b spec) int {
		return cmp.Or(cmp.Compare(a.pos.Filename, b.pos.Filename), cmp.Compare(a.pos.Line, b.pos.Line))
	})
	for i := range rep.IDs {
		id := &rep.IDs[i]
		want := "op:" + id.ID
		if id.Kind == kindRequirement {
			want = "req:" + id.ID
		}
		id.CoveredBy = []string{}
		for _, sp := range s.specs {
			if sp.pending || !slices.ContainsFunc(sp.labels, func(l label) bool { return l.value == want }) {
				continue
			}
			at := fmt.Sprintf("%s:%d", sp.pos.Filename, sp.pos.Line)
			if !slices.Contains(id.CoveredBy, at) {
				id.CoveredBy = append(id.CoveredBy, at)
			}
		}
		if id.Required && len(id.CoveredBy) == 0 {
			rep.Uncovered = append(rep.Uncovered, id.ID)
		}
	}
	return rep, nil
}

// check returns what is wrong with label v, or "" if nothing is. Only
// labels that start like req: or op: are checked.
func check(v string, known map[string]bool) string {
	switch kind := prefix(v); kind {
	case "req":
		m := reqLabel.FindStringSubmatch(v)
		if m == nil {
			return fmt.Sprintf("malformed label %q: a requirement label is req:R<n>", v)
		}
		if !known[v] {
			return fmt.Sprintf("unknown requirement %s in label %q: docs/requirements.md has no %s", m[1], v, m[1])
		}
	case "op":
		m := opLabel.FindStringSubmatch(v)
		if m == nil {
			return fmt.Sprintf("malformed label %q: an operation label is op:<operation id>, such as op:job.acquire", v)
		}
		if !known[v] {
			return fmt.Sprintf("unknown operation %s in label %q: docs/compatibility/matrix.yaml has no %s", m[1], v, m[1])
		}
	}
	return ""
}

// prefix returns "req" or "op" for a label written as one, in any case and
// with any separator, such as Req:R1 or req-R1, and "" otherwise.
func prefix(v string) string {
	lower := strings.ToLower(v)
	for _, p := range []string{"req", "op"} {
		rest, ok := strings.CutPrefix(lower, p)
		if !ok {
			continue
		}
		if rest == "" || rest[0] < 'a' || rest[0] > 'z' {
			return p
		}
	}
	return ""
}

// requirements returns the requirement IDs a requirements document
// defines, each a list item opening with the bold ID.
func requirements(path string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var ids []string
	for _, m := range requirementLine.FindAllStringSubmatch(string(b), -1) {
		if !slices.Contains(ids, m[1]) {
			ids = append(ids, m[1])
		}
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("%s defines no requirement", path)
	}
	return ids, nil
}
