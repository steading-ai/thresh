package pipeline

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// Buildkite's limits, from its documentation's platform/limits.md.
const (
	MaxUploadJobs           = 500
	MaxBuildJobs            = 4000
	MaxMatrixJobs           = 50
	MaxConcurrencyGroupName = 200
	MaxAllowedTeams         = 100
	MaxRetryLimit           = 10
	// MaxSkipReason is from command_step.md's skip attribute.
	MaxSkipReason = 70
)

// Build is what a build already holds when a pipeline is uploaded into it.
type Build struct {
	// Jobs is how many jobs the build has.
	Jobs int
	// Keys is every step key the build has.
	Keys map[string]bool
}

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Validate checks p as an upload into b: Buildkite's job limits, step keys,
// depends_on targets, dependency cycles, and the attribute rules Buildkite
// documents. It returns every problem found as Errors.
//
// A depends_on naming a key that neither p nor b has is refused here,
// although Buildkite accepts the upload and fails the build when the step
// is evaluated (depends_on.md); so a key that only a later upload defines
// can't be depended on.
func Validate(p *Pipeline, b Build) error {
	var errs Errors
	v := validator{errs: &errs, build: b, keys: map[string]string{}}
	jobs := 0
	walk(p.Steps, func(path string, st *Step, _ *Step) {
		v.step(path, st)
		jobs = add(jobs, v.jobs(path, st))
	})
	if jobs > MaxUploadJobs {
		errs.add("steps", "make %d jobs, over Buildkite's limit of %d per upload", jobs, MaxUploadJobs)
	}
	if total := add(b.Jobs, jobs); total > MaxBuildJobs {
		errs.add("steps", "would give the build %d jobs, over Buildkite's limit of %d per build", total, MaxBuildJobs)
	}
	walk(p.Steps, func(path string, st *Step, _ *Step) {
		for i, d := range st.DependsOn {
			if d.Key != "" && v.keys[d.Key] == "" && !b.Keys[d.Key] {
				errs.add(index(field(path, "depends_on"), i), "names %q, which no step in the build has as its key", d.Key)
			}
		}
	})
	v.cycles(p.Steps)
	return errs.err()
}

// Jobs returns how many jobs p's steps make, counting parallelism and
// matrix combinations, and at most countCap. Every step but a group makes
// jobs: Thresh keeps a job for each wait, block, input and trigger step,
// as Buildkite does, to carry its state.
func Jobs(p *Pipeline) int {
	var errs Errors
	v := validator{errs: &errs}
	n := 0
	walk(p.Steps, func(path string, st *Step, _ *Step) { n = add(n, v.jobs(path, st)) })
	return n
}

// countCap bounds every job count, far above any limit, so that counts
// can't overflow.
const countCap = 1 << 31

func add(a, b int) int { return min(a+b, countCap) }

func mul(a, b int) int {
	if a == 0 || b == 0 {
		return 0
	}
	if a > countCap/b {
		return countCap
	}
	return min(a*b, countCap)
}

// walk calls f for every step, a group's steps after the group, with each
// step's path and its group.
func walk(steps []*Step, f func(path string, st, group *Step)) {
	var visit func(steps []*Step, path string, group *Step)
	visit = func(steps []*Step, path string, group *Step) {
		for i, st := range steps {
			p := index(path, i)
			f(p, st, group)
			if st.Group != nil {
				visit(st.Group.Steps, field(p, "steps"), st)
			}
		}
	}
	visit(steps, "steps", nil)
}

type validator struct {
	errs  *Errors
	build Build
	// keys maps each key in the upload to the path of the step that first
	// declared it.
	keys map[string]string
}

func (v *validator) step(path string, st *Step) {
	if st.Key != "" {
		switch {
		case uuidPattern.MatchString(st.Key):
			v.errs.add(field(path, "key"), "%q has the form of a UUID, which Buildkite reserves", st.Key)
		case v.keys[st.Key] != "":
			v.errs.add(field(path, "key"), "%q is already the key of %s", st.Key, v.keys[st.Key])
		case v.build.Keys[st.Key]:
			v.errs.add(field(path, "key"), "%q is already a key in this build", st.Key)
		default:
			v.keys[st.Key] = path
		}
	}
	if st.Input != nil {
		fields(v.errs, field(path, "fields"), st.Input.Fields)
	}
	if st.Priority < math.MinInt32 || st.Priority > math.MaxInt32 {
		v.errs.add(field(path, "priority"), "is %d, outside the signed 32-bit range", st.Priority)
	}
	if st.TimeoutInMinutes < 0 {
		v.errs.add(field(path, "timeout_in_minutes"), "is %d, want a positive number of minutes", st.TimeoutInMinutes)
	}
	if st.Parallelism < 0 {
		v.errs.add(field(path, "parallelism"), "is %d, want at least 1", st.Parallelism)
	}
	if c := st.Concurrency; c != nil {
		v.concurrency(path, c)
	}
	if r := st.Retry; r != nil {
		for i, rule := range r.Automatic {
			p := index(field(path, "retry.automatic"), i)
			if rule.Limit < 0 || rule.Limit > MaxRetryLimit {
				v.errs.add(field(p, "limit"), "is %d, want 0 to %d", rule.Limit, MaxRetryLimit)
			}
			v.exitStatus(field(p, "exit_status"), rule.ExitStatus)
		}
	}
	if sf := st.SoftFail; sf != nil {
		for i, es := range sf.ExitStatuses {
			v.exitStatus(field(index(field(path, "soft_fail"), i), "exit_status"), es)
		}
	}
	if in := st.Input; in != nil && len(in.AllowedTeams) > MaxAllowedTeams {
		v.errs.add(field(path, "allowed_teams"), "lists %d teams, over Buildkite's limit of %d", len(in.AllowedTeams), MaxAllowedTeams)
	}
}

// exitStatus reports a status outside -1 to 255, the range Buildkite
// documents.
func (v *validator) exitStatus(path string, es ExitStatus) {
	for _, c := range es.Codes {
		if c < -1 || c > 255 {
			v.errs.add(path, "is %d, want -1 to 255", c)
		}
	}
}

func (v *validator) concurrency(path string, c *Concurrency) {
	p := field(path, "concurrency")
	positive := c.Limit != nil && *c.Limit > 0
	if c.Limit != nil && *c.Limit < 0 {
		v.errs.add(p, "is %d, want 0 or more", *c.Limit)
	}
	if positive && c.Group == "" {
		v.errs.add(p, "is %d without a concurrency group", *c.Limit)
	}
	if n := utf8.RuneCountInString(c.Group); n > MaxConcurrencyGroupName {
		v.errs.add(field(path, "concurrency_group"), "is %d characters, over Buildkite's limit of %d", n, MaxConcurrencyGroupName)
	}
	if c.Method != "" && c.Method != MethodOrdered && c.Method != MethodEager {
		v.errs.add(field(path, "concurrency_method"), "is %q, want %s or %s", c.Method, MethodOrdered, MethodEager)
	}
	if c.CancelInProgress && (!positive || c.Group == "") {
		v.errs.add(field(p, "cancel_in_progress"), "needs a positive limit and a group")
	}
}

// jobs returns how many jobs st makes, reporting a matrix over its limit.
func (v *validator) jobs(path string, st *Step) int {
	if st.Kind == KindGroup {
		return 0
	}
	n := min(max(st.Parallelism, 1), countCap)
	if st.Matrix != nil {
		combos := v.matrix(field(path, "matrix"), st.Matrix)
		if combos > MaxMatrixJobs {
			v.errs.add(field(path, "matrix"), "makes %d jobs, over Buildkite's limit of %d per step", combos, MaxMatrixJobs)
		}
		n = mul(n, combos)
	}
	return n
}

// matrix returns how many combinations m makes: every distinct
// combination of its dimensions' distinct values, less each distinct one
// an adjustment skips, plus each distinct one an adjustment adds.
func (v *validator) matrix(path string, m *Matrix) int {
	dims := sortedKeys(m.Setup)
	n := 1
	for _, d := range dims {
		values := distinct(m.Setup[d])
		if len(values) == 0 {
			p := field(path, "setup")
			if d != "" {
				p = field(p, d)
			}
			v.errs.add(p, "has no values")
		}
		n = mul(n, len(values))
	}
	if len(dims) == 0 {
		n = 0
	}
	skipped, added := map[string]bool{}, map[string]bool{}
	for _, a := range m.Adjustments {
		in := len(a.With) == len(dims)
		for _, d := range dims {
			if val, ok := a.With[d]; !ok || !slices.Contains(m.Setup[d], val) {
				in = false
			}
		}
		id := combination(a.With)
		switch {
		case in && a.Skip && !skipped[id]:
			skipped[id] = true
			n--
		case !in && !a.Skip && !added[id]:
			added[id] = true
			n = add(n, 1)
		}
	}
	return max(n, 0)
}

func distinct(values []string) []string {
	out := slices.Clone(values)
	slices.Sort(out)
	return slices.Compact(out)
}

// combination names a matrix combination uniquely.
func combination(with map[string]string) string {
	var b strings.Builder
	for _, k := range sortedKeys(with) {
		fmt.Fprintf(&b, "%q=%q;", k, with[k])
	}
	return b.String()
}

// cycles reports every dependency cycle among the upload's steps, once, at
// the dependency that closes it. A step depends on the steps its
// depends_on names and on what its group's depends_on names, and a group
// depends on its own steps; so a step that depends on its own group, or a
// group that depends on one of its steps, is a cycle. Steps are nodes by
// path, keyless ones included.
func (v *validator) cycles(steps []*Step) {
	type edge struct {
		to   string // the path of the step depended on
		path string // where the dependency is written
	}
	graph := map[string][]edge{}
	names := map[string]string{}
	var order []string
	deps := func(path string, st *Step) []edge {
		var out []edge
		for i, d := range st.DependsOn {
			if to := v.keys[d.Key]; to != "" {
				out = append(out, edge{to, index(field(path, "depends_on"), i)})
			}
		}
		return out
	}
	walk(steps, func(path string, st, group *Step) {
		order = append(order, path)
		names[path] = "the keyless step at " + path
		if st.Key != "" {
			names[path] = fmt.Sprintf("%q", st.Key)
		}
		graph[path] = append(graph[path], deps(path, st)...)
		if group != nil {
			gpath := path[:strings.LastIndex(path, ".steps[")]
			graph[path] = append(graph[path], deps(gpath, group)...)
			graph[gpath] = append(graph[gpath], edge{path, ""})
		}
	})
	const (
		unseen = iota
		open
		done
	)
	state := map[string]int{}
	var stack []string
	reported := map[string]bool{}
	var visit func(n string)
	visit = func(n string) {
		state[n] = open
		stack = append(stack, n)
		for _, e := range graph[n] {
			switch state[e.to] {
			case unseen:
				visit(e.to)
			case open:
				at := slices.Index(stack, e.to)
				cycle := append(slices.Clone(stack[at:]), e.to)
				path := e.path
				if path == "" {
					path = n
				}
				if reported[path] {
					continue
				}
				reported[path] = true
				named := make([]string, len(cycle))
				for i, c := range cycle {
					named[i] = names[c]
				}
				v.errs.add(path, "makes a dependency cycle: %s", strings.Join(named, " → "))
			}
		}
		stack = stack[:len(stack)-1]
		state[n] = done
	}
	for _, n := range order {
		if state[n] == unseen {
			visit(n)
		}
	}
}
