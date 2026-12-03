package pipeline

import (
	"maps"
	"regexp"
	"slices"
	"strings"
)

// The limits of one matrix, from build_matrix.md's "Matrix limits".
// MaxMatrixJobs, the jobs one matrix makes, is with the other job limits.
const (
	MaxMatrixDimensions   = 6
	MaxMatrixValues       = 25
	MaxMatrixElementBytes = 128
	MaxMatrixAdjustments  = 12
)

// matrixToken matches {{matrix}} or {{matrix.<dimension>}}, with spaces
// allowed inside the braces: the grammar the agent's go-pipeline uses when
// it checks a signed matrix job's substitutions.
var matrixToken = regexp.MustCompile(`\{\{\s*matrix(\.[\w\-.]+)?\s*\}\}`)

// Combination is one job's matrix value for each dimension. The single
// dimension of a matrix written as a list is named "".
type Combination map[string]string

type combo struct {
	values Combination
	// softFail replaces the step's soft_fail when it isn't nil.
	softFail *SoftFail
}

// enumerateCap bounds how many of a setup's combinations are listed. A
// larger setup is far over MaxMatrixJobs and is only counted.
const enumerateCap = 1 << 12

// combinations returns m's combinations in the order they become jobs:
// the product of the setup's dimensions, sorted by name with the first
// varying slowest, each dimension's distinct values in written order; then
// each combination an adjustment adds, in the adjustments' order. A
// combination any adjustment skips is left out, and the last adjustment
// giving a combination soft_fail sets it. An adjustment that doesn't name
// exactly the setup's dimensions is ignored; validation refuses it. It
// returns how many combinations there are, which is the setup's product,
// at most countCap, with no combinations listed when the product is over
// enumerateCap.
func combinations(m *Matrix) ([]combo, int) {
	dims := sortedKeys(m.Setup)
	values := make([][]string, len(dims))
	product := 1
	for i, d := range dims {
		values[i] = firstOccurrences(m.Setup[d])
		product = mul(product, len(values[i]))
	}
	if len(dims) == 0 {
		product = 0
	}
	if product > enumerateCap {
		return nil, product
	}

	skipped := map[string]bool{}
	softFail := map[string]*SoftFail{}
	var adjusted []Combination
	for _, a := range m.Adjustments {
		if !sameDimensions(a.With, dims) {
			continue
		}
		id := combination(a.With)
		switch {
		case a.Skip:
			skipped[id] = true
		default:
			adjusted = append(adjusted, Combination(a.With))
			if a.SoftFail != nil {
				softFail[id] = a.SoftFail
			}
		}
	}

	var out []combo
	listed := map[string]bool{}
	appendCombo := func(c Combination) {
		id := combination(c)
		if skipped[id] || listed[id] {
			return
		}
		listed[id] = true
		out = append(out, combo{values: c, softFail: softFail[id]})
	}
	for i := range product {
		c := Combination{}
		rest := i
		for d := len(dims) - 1; d >= 0; d-- {
			c[dims[d]] = values[d][rest%len(values[d])]
			rest /= len(values[d])
		}
		appendCombo(c)
	}
	for _, c := range adjusted {
		appendCombo(maps.Clone(c))
	}
	return out, len(out)
}

func firstOccurrences(values []string) []string {
	var out []string
	for _, v := range values {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

func sameDimensions(with map[string]string, dims []string) bool {
	if len(with) != len(dims) {
		return false
	}
	for _, d := range dims {
		if _, ok := with[d]; !ok {
			return false
		}
	}
	return true
}

// matrixJobs returns how many jobs st's matrix makes, reporting a setup
// dimension with no values and a matrix over MaxMatrixJobs.
func (v *validator) matrixJobs(path string, m *Matrix) int {
	adds := slices.ContainsFunc(m.Adjustments, func(a MatrixAdjustment) bool { return !a.Skip })
	for _, d := range sortedKeys(m.Setup) {
		// A dimension may have no values of its own when adjustments add
		// its combinations.
		if len(m.Setup[d]) == 0 && !adds {
			v.errs.add(dimensionPath(field(path, "setup"), d), "has no values")
		}
	}
	_, n := combinations(m)
	if n > MaxMatrixJobs {
		v.errs.add(path, "makes %d jobs, over Buildkite's limit of %d per step", n, MaxMatrixJobs)
	}
	return n
}

// matrixRules reports what build_matrix.md forbids of a matrix step: a
// matrix with parallelism, a matrix over its limits, an adjustment naming
// other dimensions than the setup's, and a token naming no dimension in an
// attribute that substitutes.
func (v *validator) matrixRules(path string, st *Step) {
	m := st.Matrix
	if m == nil {
		return
	}
	if st.Parallelism > 0 {
		v.errs.add(field(path, "parallelism"), "can't be set on a step with a matrix")
	}
	mp := field(path, "matrix")
	setup := field(mp, "setup")
	dims := sortedKeys(m.Setup)
	if len(dims) > MaxMatrixDimensions {
		v.errs.add(setup, "has %d dimensions, over Buildkite's limit of %d", len(dims), MaxMatrixDimensions)
	}
	for _, d := range dims {
		dp := dimensionPath(setup, d)
		if len(d) > MaxMatrixElementBytes {
			v.errs.add(dp, "is named with %d bytes, over Buildkite's limit of %d per matrix element", len(d), MaxMatrixElementBytes)
		}
		if n := len(m.Setup[d]); n > MaxMatrixValues {
			v.errs.add(dp, "has %d values, over Buildkite's limit of %d per dimension", n, MaxMatrixValues)
		}
		for i, val := range m.Setup[d] {
			if len(val) > MaxMatrixElementBytes {
				v.errs.add(index(dp, i), "is %d bytes, over Buildkite's limit of %d per matrix element", len(val), MaxMatrixElementBytes)
			}
		}
	}
	ap := field(mp, "adjustments")
	if n := len(m.Adjustments); n > MaxMatrixAdjustments {
		v.errs.add(ap, "has %d adjustments, over Buildkite's limit of %d", n, MaxMatrixAdjustments)
	}
	for i, a := range m.Adjustments {
		wp := field(index(ap, i), "with")
		if !sameDimensions(a.With, dims) {
			v.errs.add(wp, "names the dimensions %s, but an adjustment names exactly the setup's: %s", dimensionList(sortedKeys(a.With)), dimensionList(dims))
		}
		for _, d := range sortedKeys(a.With) {
			if val := a.With[d]; len(val) > MaxMatrixElementBytes {
				v.errs.add(dimensionPath(wp, d), "is %d bytes, over Buildkite's limit of %d per matrix element", len(val), MaxMatrixElementBytes)
			}
		}
	}
	known := map[string]bool{}
	for _, d := range dims {
		known[d] = true
	}
	check := func(p, s string) {
		for _, t := range matrixToken.FindAllStringSubmatch(s, -1) {
			if !known[strings.TrimPrefix(t[1], ".")] {
				v.errs.add(p, "has %s, which names no dimension of the step's matrix", t[0])
			}
		}
	}
	eachSubstituted(path, st, check)
	// The agent substitutes into these too when it verifies a signed
	// matrix job, and refuses the job over a token naming no dimension,
	// so they are checked though Thresh leaves them as written.
	for i, a := range st.ArtifactPaths {
		check(index(field(path, "artifact_paths"), i), a)
	}
	for _, name := range []string{"cache", "checkout", "secrets"} {
		if x, ok := st.Raw[name]; ok {
			eachString(field(path, name), x, check)
		}
	}
}

// eachSubstituted calls f with every string of st that matrix values
// substitute into, and its path: the label, the command, env values,
// agents keys and values, and plugins (build_matrix.md). No other
// attribute substitutes, the key and concurrency group included.
func eachSubstituted(path string, st *Step, f func(path, s string)) {
	f(field(path, "label"), st.Label)
	if st.Command != nil {
		f(field(path, "command"), st.Command.Command)
	}
	for _, k := range sortedKeys(st.Env) {
		f(field(field(path, "env"), k), st.Env[k])
	}
	for _, k := range sortedKeys(st.Agents) {
		f(field(path, "agents"), k)
		f(field(field(path, "agents"), k), st.Agents[k])
	}
	eachString(field(path, "plugins"), st.Plugins, f)
}

// eachString calls f with every string in x, map keys included, and its
// path.
func eachString(path string, x any, f func(path, s string)) {
	switch x := x.(type) {
	case string:
		f(path, x)
	case []any:
		for i, y := range x {
			eachString(index(path, i), y, f)
		}
	case map[string]any:
		for _, k := range sortedKeys(x) {
			f(path, k)
			eachString(field(path, k), x[k], f)
		}
	}
}

// substitute replaces each matrix token in s naming one of c's dimensions
// with its value, and leaves any other text as it is.
func substitute(s string, c Combination) string {
	return matrixToken.ReplaceAllStringFunc(s, func(t string) string {
		dim := strings.TrimPrefix(matrixToken.FindStringSubmatch(t)[1], ".")
		if val, ok := c[dim]; ok {
			return val
		}
		return t
	})
}

func substituteAny(x any, c Combination) any {
	switch x := x.(type) {
	case string:
		return substitute(x, c)
	case []any:
		out := make([]any, len(x))
		for i, y := range x {
			out[i] = substituteAny(y, c)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, y := range x {
			out[substitute(k, c)] = substituteAny(y, c)
		}
		return out
	}
	return x
}

func dimensionPath(path, dim string) string {
	if dim == "" {
		return path
	}
	return field(path, dim)
}

func dimensionList(dims []string) string {
	if len(dims) == 0 {
		return "none"
	}
	quoted := make([]string, len(dims))
	for i, d := range dims {
		quoted[i] = `"` + d + `"`
	}
	return strings.Join(quoted, ", ")
}
