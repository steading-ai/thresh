// Package config holds the operator's configuration: clusters, the queues
// of each cluster, pipelines, and the deployment's global limits (R12,
// R13). Operator limits are environment counts. A cluster has no limit of
// its own, because its queues' limits already bound it
// (docs/adr/0005-capacity-and-scheduling.md, "Cluster limit decision").
package config

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// The errors a use case returns, wrapped with what they concern.
var (
	// ErrInvalid is a configuration that breaks a rule; a *ValidationError
	// names every rule it breaks.
	ErrInvalid = errors.New("invalid configuration")
	// ErrNotFound is a cluster, queue or pipeline that doesn't exist.
	ErrNotFound = errors.New("not found")
	// ErrExists is a name, queue key or pipeline slug already taken, or a
	// second default queue for a cluster.
	ErrExists = errors.New("already exists")
	// ErrStale is an update computed from a version that is no longer the
	// entity's.
	ErrStale = errors.New("version conflict")
)

// ValidationError lists every rule a configuration breaks.
type ValidationError struct {
	Problems []string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("%s: %s", ErrInvalid, strings.Join(e.Problems, "; "))
}

// Is makes a *ValidationError match ErrInvalid.
func (e *ValidationError) Is(target error) bool { return target == ErrInvalid }

type problems []string

func (p *problems) addf(format string, args ...any) { *p = append(*p, fmt.Sprintf(format, args...)) }

func (p problems) err() error {
	if len(p) == 0 {
		return nil
	}
	return &ValidationError{Problems: p}
}

// Limit is an operator limit on environments. Zero is no limit.
type Limit int

// The native API carries limits, resources and timeouts as 32-bit
// integers, so none may pass math.MaxInt32.
func (l Limit) check(p *problems, what string) {
	if l < 0 || l > math.MaxInt32 {
		p.addf("%s must be from 1 to %d, or 0 for none, not %d", what, math.MaxInt32, l)
	}
}

// key is a queue key or pipeline slug: what a step's agents rule and a
// URL name it by.
var key = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,99}$`)

const maxName = 100

// maxDescription is the longest description a cluster or queue may have.
const maxDescription = 1000

// MaxSteps is the most bytes a pipeline's steps take, well under
// DynamoDB's item size limit.
const MaxSteps = 64 << 10

// Cluster groups queues and the pipelines that target them.
type Cluster struct {
	ID          string
	Name        string
	Description string
	Version     state.Version
}

// Validate reports the rules c breaks.
func (c Cluster) Validate() error {
	var p problems
	c.validate(&p)
	return p.err()
}

func (c Cluster) validate(p *problems) {
	if n := strings.TrimSpace(c.Name); n == "" || n != c.Name || len(n) > maxName {
		p.addf("cluster name must be 1 to %d characters with no surrounding space, not %q", maxName, c.Name)
	}
	describe(p, fmt.Sprintf("cluster %q", c.Name), c.Description)
}

// describe checks the description of what.
func describe(p *problems, what, d string) {
	if len(d) > maxDescription {
		p.addf("%s's description must be at most %d bytes, not %d", what, maxDescription, len(d))
	}
}

// Resources is the size of an environment.
type Resources struct {
	// MilliCPU is thousandths of a vCPU.
	MilliCPU int
	// MemoryMiB and DiskMiB are mebibytes; DiskMiB is ephemeral disk.
	MemoryMiB int
	DiskMiB   int
	// Arch is amd64 or arm64.
	Arch string
}

// Template is what an environment for a queue's jobs is made from
// (docs/adr/0002-execution-model.md): a container image digest locally,
// or an AMI ID on EC2, and its resources. Tags are the agent tags its
// environments have besides `queue=<key>`, which a step's agents rules
// match (internal/domain/targeting).
type Template struct {
	// Backend names the execution backend the queue's environments run
	// on; empty for the deployment's default. The name is configuration:
	// nothing in the domain depends on the backend it names (R4).
	Backend   string
	Image     string
	Resources Resources
	Tags      map[string]string
	// HourlyPriceMicros is what an environment from it costs an hour, in
	// micro-dollars, as the operator prices it for the spending estimate
	// (internal/domain/spending); zero prices it at nothing.
	HourlyPriceMicros int64
	// ExpectedMinutes is how long the queue's environments are expected
	// to run while its step keys have too few recent durations; zero
	// expects nothing.
	ExpectedMinutes int
	// WorkloadIdentity gives the queue's jobs AWS credentials scoped to
	// each job (docs/security.md "Workload identity"); without it they
	// get none.
	WorkloadIdentity bool
}

// The largest hourly price and expected duration a template may have:
// $1,000 an hour and a week, far past any environment, and small enough
// that their product is far inside an int64 of micro-dollars.
const (
	MaxHourlyPriceMicros = 1_000_000_000
	MaxExpectedMinutes   = 7 * 24 * 60
)

// backendName is what a template's backend name may be.
var backendName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)

// maxTag is the longest tag value.
const maxTag = 100

func (t Template) validate(p *problems, what string) {
	if t.Backend != "" && !backendName.MatchString(t.Backend) {
		p.addf("%s backend must be 1 to 32 lowercase letters, digits or '-', starting with a letter, not %q", what, t.Backend)
	}
	if t.Image == "" {
		p.addf("%s needs an image", what)
	}
	r := t.Resources
	if r.MilliCPU < 1 || r.MilliCPU > math.MaxInt32 {
		p.addf("%s needs from 1 to %d milli-CPUs, not %d", what, math.MaxInt32, r.MilliCPU)
	}
	if r.MemoryMiB < 1 || r.MemoryMiB > math.MaxInt32 {
		p.addf("%s needs from 1 to %d MiB of memory, not %d", what, math.MaxInt32, r.MemoryMiB)
	}
	if r.DiskMiB < 0 || r.DiskMiB > math.MaxInt32 {
		p.addf("%s can't have %d MiB of disk", what, r.DiskMiB)
	}
	if r.Arch != "amd64" && r.Arch != "arm64" {
		p.addf("%s architecture must be amd64 or arm64, not %q", what, r.Arch)
	}
	if t.HourlyPriceMicros < 0 || t.HourlyPriceMicros > MaxHourlyPriceMicros {
		p.addf("%s hourly price must be from 0 to %d micro-dollars, not %d", what, int64(MaxHourlyPriceMicros), t.HourlyPriceMicros)
	}
	if t.ExpectedMinutes < 0 || t.ExpectedMinutes > MaxExpectedMinutes {
		p.addf("%s expected duration must be from 0 to %d minutes, not %d", what, MaxExpectedMinutes, t.ExpectedMinutes)
	}
	vars := map[string]string{TagVariable("queue"): "queue"}
	for _, k := range slices.Sorted(maps.Keys(t.Tags)) {
		switch v := t.Tags[k]; {
		case k == "queue":
			p.addf("%s can't set the tag queue, which is its key", what)
		case !key.MatchString(k):
			p.addf("%s tag name must be 1 to 100 letters, digits, '_', '.' or '-', starting with a letter or digit, not %q", what, k)
		case vars[TagVariable(k)] != "":
			p.addf("%s tag %s has the variable name of tag %s", what, k, vars[TagVariable(k)])
		case v == "" || len(v) > maxTag || v == "*" || strings.ContainsAny(v, "=,\n"):
			p.addf("%s tag %s must be 1 to %d characters other than '=', ',' and newlines, and not *, not %q", what, k, maxTag, v)
		}
		vars[TagVariable(k)] = cmp.Or(vars[TagVariable(k)], k)
	}
}

// TagVariable is the suffix of the BUILDKITE_AGENT_META_DATA_ variable that
// carries tag name into a job: the name upper-cased, with every character
// other than a letter, digit or underscore turned into an underscore, so
// that it is a shell variable. Two tags of one queue never share it.
func TagVariable(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r - 'a' + 'A'
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_':
			return r
		}
		return '_'
	}, name)
}

// Queue is a queue of a cluster. A job targets it with
// `agents: {queue: <Key>}`, or, with no queue rule, targets its cluster's
// Default queue.
type Queue struct {
	ID          string
	ClusterID   string
	Key         string
	Description string
	Default     bool
	Template    Template
	Limit       Limit
	Version     state.Version
}

// Validate reports the rules q breaks. That its key is unique within its
// cluster, and that the cluster exists, is the store's to enforce.
func (q Queue) Validate() error {
	var p problems
	q.validate(&p)
	return p.err()
}

func (q Queue) validate(p *problems) {
	what := fmt.Sprintf("queue %q", q.Key)
	if q.ClusterID == "" {
		p.addf("%s needs a cluster", what)
	}
	if !key.MatchString(q.Key) {
		p.addf("queue key must be 1 to 100 letters, digits, '_', '.' or '-', starting with a letter or digit, not %q", q.Key)
	}
	q.Template.validate(p, what)
	q.Limit.check(p, what+" limit")
	describe(p, what, q.Description)
}

// Pipeline is a pipeline of a cluster.
type Pipeline struct {
	ID        string
	ClusterID string
	Slug      string
	// Name is its display name; empty names it by its slug.
	Name string
	// Steps is its steps in Buildkite's YAML, which a build submitted
	// without its own runs; empty runs the default upload step.
	Steps         string
	Repository    string
	DefaultBranch string
	Limit         Limit
	// Priority is the priority its jobs take when their step sets none.
	Priority int
	// DefaultTimeout is the timeout, in minutes, of its command steps that
	// set none, and MaximumTimeout the longest any of them may take; 0 for
	// none. The operator's own, which the edge holds, win over both (R13).
	DefaultTimeout int
	MaximumTimeout int
	// OIDCAudiences are the audiences its jobs' OIDC tokens may name
	// besides the deployment's default (docs/security.md "OIDC tokens").
	OIDCAudiences []string
	// SkipQueuedBranchBuilds has a new build cancel the pipeline's
	// earlier builds of its branch that haven't started, and
	// CancelRunningBranchBuilds those that are running; each filter, when
	// set, limits it to the branches its space-separated patterns pass, as
	// a step's branches do (cancel.Intermediate).
	SkipQueuedBranchBuilds          bool
	SkipQueuedBranchBuildsFilter    string
	CancelRunningBranchBuilds       bool
	CancelRunningBranchBuildsFilter string
	Version                         state.Version
}

// Validate reports the rules p breaks. That its slug is unique, and that
// its cluster exists, is the store's to enforce.
func (pl Pipeline) Validate() error {
	var p problems
	pl.validate(&p)
	return p.err()
}

func (pl Pipeline) validate(p *problems) {
	what := fmt.Sprintf("pipeline %q", pl.Slug)
	if pl.ClusterID == "" {
		p.addf("%s needs a cluster", what)
	}
	if !key.MatchString(pl.Slug) {
		p.addf("pipeline slug must be 1 to 100 letters, digits, '_', '.' or '-', starting with a letter or digit, not %q", pl.Slug)
	}
	if pl.Repository == "" {
		p.addf("%s needs a repository", what)
	}
	if pl.DefaultBranch == "" {
		p.addf("%s needs a default branch", what)
	}
	pl.Limit.check(p, what+" limit")
	if n := strings.TrimSpace(pl.Name); n != pl.Name || len(n) > maxName {
		p.addf("%s name must be at most %d characters with no surrounding space, not %q", what, maxName, pl.Name)
	}
	if len(pl.Steps) > MaxSteps {
		p.addf("%s steps must be at most %d bytes, not %d", what, MaxSteps, len(pl.Steps))
	} else if strings.TrimSpace(pl.Steps) != "" {
		parsed, err := pipeline.Parse(strings.NewReader(pl.Steps))
		if err == nil {
			err = pipeline.Validate(parsed, pipeline.Build{})
		}
		if err != nil {
			p.addf("%s steps: %v", what, err)
		}
	}
	// The job payload's priority is a JSON integer the agent decodes into
	// an int (docs/adr/0005-capacity-and-scheduling.md), and the runnable
	// sort key holds 2147483647 minus it.
	if pl.Priority < math.MinInt32 || pl.Priority > math.MaxInt32 {
		p.addf("%s priority must fit in 32 bits, not %d", what, pl.Priority)
	}
	if pl.DefaultTimeout < 0 || pl.MaximumTimeout < 0 || pl.DefaultTimeout > math.MaxInt32 || pl.MaximumTimeout > math.MaxInt32 {
		p.addf("%s timeouts must be whole minutes, or 0 for none, not %d and %d", what, pl.DefaultTimeout, pl.MaximumTimeout)
	}
	if len(pl.OIDCAudiences) > MaxOIDCAudiences {
		p.addf("%s may name at most %d OIDC audiences, not %d", what, MaxOIDCAudiences, len(pl.OIDCAudiences))
	}
	seen := map[string]bool{}
	for _, a := range pl.OIDCAudiences {
		if t := strings.TrimSpace(a); t == "" || t != a || len(a) > maxAudience {
			p.addf("%s OIDC audiences must be 1 to %d characters with no surrounding space, not %q", what, maxAudience, a)
		}
		if seen[a] {
			p.addf("%s names OIDC audience %q twice", what, a)
		}
		seen[a] = true
	}
}

// MaxOIDCAudiences is the most OIDC audiences a pipeline names, and
// maxAudience the longest one.
const (
	MaxOIDCAudiences = 100
	maxAudience      = 1024
)

// GlobalLimits are the deployment's limits.
type GlobalLimits struct {
	// Environments is the most environments that may exist at once. It is
	// required (R12).
	Environments int
	// SpendingMicros is the monthly spending limit in micro-dollars, nil
	// for none; a limit of 0 admits no spending.
	SpendingMicros *int64
	Version        state.Version
}

// OrgConfig is the organization's configuration as its own item holds
// it: the spending limit, and the version of the global limits. The
// environment limit is on the global capacity counter.
type OrgConfig struct {
	// SpendingMicros is the monthly spending limit in micro-dollars, nil
	// for none.
	SpendingMicros *int64
	Version        state.Version
}

// Equal reports whether g and o are the same limits at the same version.
// It compares every field; config's unit specs fail when a field is added
// without it.
func (g GlobalLimits) Equal(o GlobalLimits) bool {
	return g.Environments == o.Environments && g.Version == o.Version && equalPtr(g.SpendingMicros, o.SpendingMicros)
}

// equalPtr reports whether a and b are both nil or point at equal values.
func equalPtr[T comparable](a, b *T) bool {
	return a == b || (a != nil && b != nil && *a == *b)
}

// SpendingRaised reports whether moving the spending limit from was to
// now admits spending the old limit refused: a higher limit, or none,
// where nil is none.
func SpendingRaised(was, now *int64) bool {
	return was != nil && (now == nil || *now > *was)
}

// Validate reports the rules g breaks.
func (g GlobalLimits) Validate() error {
	var p problems
	g.validate(&p)
	return p.err()
}

func (g GlobalLimits) validate(p *problems) {
	if g.Environments < 1 {
		p.addf("global environment limit is required and must be at least 1, not %d", g.Environments)
	}
	if g.SpendingMicros != nil && *g.SpendingMicros < 0 {
		p.addf("global spending limit must be at least 0, not %d", *g.SpendingMicros)
	}
}
