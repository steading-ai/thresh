package pipeline

import (
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
)

// Buildkite's limits, from its documentation's platform/limits.md.
const (
	MaxUploadJobs           = 500
	MaxBuildJobs            = 4000
	MaxMatrixJobs           = 50
	MaxConcurrencyGroupName = 200
	MaxAllowedTeams         = 100
	MaxRetryLimit           = 10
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
func Validate(p *Pipeline, b Build) error {
	var errs Errors
	v := validator{errs: &errs, build: b, keys: map[string]string{}}
	jobs := 0
	walk(p.Steps, func(path string, st *Step, _ *Step) {
		v.step(path, st)
		jobs += v.jobs(path, st)
	})
	if jobs > MaxUploadJobs {
		errs.add("steps", "make %d jobs, over Buildkite's limit of %d per upload", jobs, MaxUploadJobs)
	}
	if total := b.Jobs + jobs; total > MaxBuildJobs {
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
// matrix combinations; a group makes none of its own.
func Jobs(p *Pipeline) int {
	var errs Errors
	v := validator{errs: &errs}
	n := 0
	walk(p.Steps, func(path string, st *Step, _ *Step) { n += v.jobs(path, st) })
	return n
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
	if len(c.Group) > MaxConcurrencyGroupName {
		v.errs.add(field(path, "concurrency_group"), "is %d characters, over Buildkite's limit of %d", len(c.Group), MaxConcurrencyGroupName)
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
	n := max(st.Parallelism, 1)
	if st.Matrix != nil {
		combos := v.matrix(field(path, "matrix"), st.Matrix)
		if combos > MaxMatrixJobs {
			v.errs.add(field(path, "matrix"), "makes %d jobs, over Buildkite's limit of %d per step", combos, MaxMatrixJobs)
		}
		n *= combos
	}
	return n
}

// matrix returns how many combinations m makes: every combination of its
// dimensions, less those an adjustment skips, plus those an adjustment
// adds.
func (v *validator) matrix(path string, m *Matrix) int {
	dims := sortedKeys(m.Setup)
	n := 1
	for _, d := range dims {
		if len(m.Setup[d]) == 0 {
			v.errs.add(field(field(path, "setup"), d), "has no values")
		}
		n *= len(m.Setup[d])
	}
	if len(dims) == 0 {
		n = 0
	}
	for _, a := range m.Adjustments {
		in := len(a.With) == len(dims)
		for _, d := range dims {
			if val, ok := a.With[d]; !ok || !slices.Contains(m.Setup[d], val) {
				in = false
			}
		}
		switch {
		case in && a.Skip:
			n--
		case !in && !a.Skip:
			n++
		}
	}
	return n
}

// cycles reports every dependency cycle among the upload's keyed steps, once,
// at the depends_on entry that closes it. A group depends on its steps, so
// a step that depends on its own group is a cycle.
func (v *validator) cycles(steps []*Step) {
	type edge struct {
		to   string
		path string
	}
	graph := map[string][]edge{}
	var order []string
	walk(steps, func(path string, st, group *Step) {
		if st.Key == "" || v.keys[st.Key] != path {
			return
		}
		order = append(order, st.Key)
		for i, d := range st.DependsOn {
			if v.keys[d.Key] != "" {
				graph[st.Key] = append(graph[st.Key], edge{d.Key, index(field(path, "depends_on"), i)})
			}
		}
		if group != nil && group.Key != "" && v.keys[group.Key] != "" {
			graph[group.Key] = append(graph[group.Key], edge{st.Key, ""})
		}
	})
	const (
		unseen = iota
		open
		done
	)
	state := map[string]int{}
	var stack []string
	var visit func(k string)
	visit = func(k string) {
		state[k] = open
		stack = append(stack, k)
		for _, e := range graph[k] {
			switch state[e.to] {
			case unseen:
				visit(e.to)
			case open:
				at := slices.Index(stack, e.to)
				cycle := append(slices.Clone(stack[at:]), e.to)
				path := e.path
				if path == "" {
					path = v.keys[k]
				}
				v.errs.add(path, "makes a dependency cycle: %s", strings.Join(quoteAll(cycle), " → "))
			}
		}
		stack = stack[:len(stack)-1]
		state[k] = done
	}
	for _, k := range order {
		if state[k] == unseen {
			visit(k)
		}
	}
}

func quoteAll(keys []string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = fmt.Sprintf("%q", k)
	}
	return out
}
