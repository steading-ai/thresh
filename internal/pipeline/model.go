// Package pipeline turns Buildkite pipeline YAML, from the native API or
// from pipeline.upload, into Thresh's validated pipeline model, which the
// DAG, the scheduler and the job payload builder consume. The semantics are
// Buildkite's, as its documentation gives them under
// pages/pipelines/configure. Parsing goes through
// github.com/buildkite/go-pipeline, and nothing outside this package sees
// that library's types.
package pipeline

import "slices"

// Pipeline is one parsed pipeline document.
type Pipeline struct {
	Env   map[string]string `json:"env,omitempty"`
	Steps []*Step           `json:"steps"`
	// Raw holds the top-level attributes the model doesn't interpret, such
	// as notify, agents, secrets and checkout, as decoded from the YAML.
	Raw map[string]any `json:"raw,omitempty"`
}

// Agents is the pipeline's top-level agents, the rules its steps default
// to, in the form a step's Agents takes; nil when it sets none. It fails
// on a top-level agents of the wrong shape, which Parse also refuses.
func (p *Pipeline) Agents() (map[string]string, error) {
	v, ok := p.Raw["agents"]
	if !ok || v == nil {
		return nil, nil
	}
	var errs Errors
	a := agents(&errs, "agents", v)
	return a, errs.err()
}

// Kind is a step's type.
type Kind string

// The step types.
const (
	KindCommand Kind = "command"
	KindWait    Kind = "wait"
	KindBlock   Kind = "block"
	KindInput   Kind = "input"
	KindTrigger Kind = "trigger"
	KindGroup   Kind = "group"
)

// Step is one step of any kind. The attributes every kind may carry are
// fields of Step; those of one kind are in the pointer for that kind, and
// only that pointer is set.
type Step struct {
	Kind Kind `json:"kind"`

	Key       string       `json:"key,omitempty"`
	Label     string       `json:"label,omitempty"`
	DependsOn []Dependency `json:"depends_on,omitempty"`
	// ExplicitDependencies is whether the step sets depends_on, even to
	// nothing, which replaces its implicit dependency on the nearest
	// preceding wait or block step (depends_on.md).
	ExplicitDependencies   bool              `json:"explicit_dependencies,omitempty"`
	AllowDependencyFailure bool              `json:"allow_dependency_failure,omitempty"`
	If                     string            `json:"if,omitempty"`
	Branches               []string          `json:"branches,omitempty"`
	Agents                 map[string]string `json:"agents,omitempty"`
	Env                    map[string]string `json:"env,omitempty"`
	Priority               int               `json:"priority,omitempty"`
	Concurrency            *Concurrency      `json:"concurrency,omitempty"`
	Retry                  *Retry            `json:"retry,omitempty"`
	SoftFail               *SoftFail         `json:"soft_fail,omitempty"`
	TimeoutInMinutes       int               `json:"timeout_in_minutes,omitempty"`
	Parallelism            int               `json:"parallelism,omitempty"`
	Matrix                 *Matrix           `json:"matrix,omitempty"`
	ArtifactPaths          []string          `json:"artifact_paths,omitempty"`
	// Plugins is the plugins list, each item a one-key map of source to
	// configuration, with each source in the full form go-pipeline writes
	// and the agent uploads. Thresh passes it to the agent and doesn't
	// interpret it.
	Plugins              []any `json:"plugins,omitempty"`
	CancelOnBuildFailing bool  `json:"cancel_on_build_failing,omitempty"`
	Skip                 *Skip `json:"skip,omitempty"`

	Command *Command `json:"command,omitempty"`
	Wait    *Wait    `json:"wait,omitempty"`
	Input   *Input   `json:"input,omitempty"`
	Trigger *Trigger `json:"trigger,omitempty"`
	Group   *Group   `json:"group,omitempty"`

	// Raw holds the step's attributes the model doesn't interpret, such as
	// cache, checkout, secrets and if_changed, for the payload builder to
	// pass through.
	Raw map[string]any `json:"raw,omitempty"`
}

// Dependency is one entry of depends_on.
type Dependency struct {
	Key          string `json:"key"`
	AllowFailure bool   `json:"allow_failure,omitempty"`
}

// Concurrency is a step's concurrency group, merged from the concurrency
// map and the concurrency_group and concurrency_method attributes. A nil
// Limit disables it.
type Concurrency struct {
	Limit            *int   `json:"limit,omitempty"`
	Group            string `json:"group,omitempty"`
	Method           string `json:"method,omitempty"`
	CancelInProgress bool   `json:"cancel_in_progress,omitempty"`
}

// The concurrency methods.
const (
	MethodOrdered = "ordered"
	MethodEager   = "eager"
)

// Retry holds a step's retry rules.
type Retry struct {
	Automatic []AutomaticRetry `json:"automatic,omitempty"`
	Manual    *ManualRetry     `json:"manual,omitempty"`
}

// DefaultRetryLimit is the limit of an automatic retry rule that sets
// none.
const DefaultRetryLimit = 2

// AutomaticRetry is one automatic retry rule. It matches a job whose exit
// status, signal and signal reason all match; each matches any value
// unless the rule names some.
type AutomaticRetry struct {
	ExitStatus   ExitStatus `json:"exit_status"`
	Signal       Match      `json:"signal"`
	SignalReason Match      `json:"signal_reason"`
	Limit        int        `json:"limit"`
}

// ExitStatus matches exit statuses: any of them, or those listed. -1 is
// the status of a job whose agent was lost.
type ExitStatus struct {
	Any   bool  `json:"any,omitempty"`
	Codes []int `json:"codes,omitempty"`
}

// Match matches strings: any of them, or those listed.
type Match struct {
	Any    bool     `json:"any,omitempty"`
	Values []string `json:"values,omitempty"`
}

// ManualRetry says whether a person may retry the job.
type ManualRetry struct {
	Allowed        bool   `json:"allowed"`
	PermitOnPassed bool   `json:"permit_on_passed,omitempty"`
	Reason         string `json:"reason,omitempty"`
}

// SoftFail lists the exit statuses that don't fail the build, or all of
// them.
type SoftFail struct {
	All          bool         `json:"all,omitempty"`
	ExitStatuses []ExitStatus `json:"exit_statuses,omitempty"`
}

// Allows reports whether a job that exited with code soft fails: soft
// fails on every non-zero exit, or on the listed ones (soft_fail.md).
func (s *SoftFail) Allows(code int) bool {
	if s == nil || code == 0 {
		return false
	}
	if s.All {
		return true
	}
	for _, es := range s.ExitStatuses {
		if es.Any || slices.Contains(es.Codes, code) {
			return true
		}
	}
	return false
}

// Skip marks a step skipped, with an optional reason.
type Skip struct {
	Reason string `json:"reason,omitempty"`
}

// Matrix is a command step's matrix. A single anonymous dimension has the
// name "".
type Matrix struct {
	Setup       map[string][]string `json:"setup"`
	Adjustments []MatrixAdjustment  `json:"adjustments,omitempty"`
}

// MatrixAdjustment adds a combination to a matrix, skips one, or changes
// whether one soft fails; skip and soft_fail are the only attributes an
// adjustment may change (build_matrix.md).
type MatrixAdjustment struct {
	With map[string]string `json:"with"`
	Skip bool              `json:"skip,omitempty"`
	// SoftFail replaces the step's soft_fail for the combination. An empty
	// SoftFail is soft_fail: false, so the combination never soft fails.
	SoftFail *SoftFail `json:"soft_fail,omitempty"`
}

// Command is a command step's own attributes.
type Command struct {
	// Command is the step's commands joined with newlines.
	Command   string     `json:"command,omitempty"`
	Signature *Signature `json:"signature,omitempty"`
}

// Signature is a signed step's signature. The agent verifies it; Thresh
// stores and forwards it.
type Signature struct {
	Algorithm    string   `json:"algorithm"`
	SignedFields []string `json:"signed_fields"`
	Value        string   `json:"value"`
}

// Wait is a wait step's own attributes.
type Wait struct {
	ContinueOnFailure bool `json:"continue_on_failure,omitempty"`
}

// Input is a block or input step's own attributes.
type Input struct {
	Prompt string `json:"prompt,omitempty"`
	// Fields is the fields list as written.
	Fields       []any    `json:"fields,omitempty"`
	BlockedState string   `json:"blocked_state,omitempty"`
	AllowedTeams []string `json:"allowed_teams,omitempty"`
}

// The block states a block step may set.
var blockedStates = []string{"passed", "failed", "running"}

// Trigger is a trigger step's own attributes.
type Trigger struct {
	// Pipeline is the slug of the pipeline to trigger.
	Pipeline string `json:"pipeline"`
	Async    bool   `json:"async,omitempty"`
	// Build is the build attributes as written: message, commit, branch,
	// meta_data and env.
	Build map[string]any `json:"build,omitempty"`
}

// Group is a group step's own attributes. The group's name is the step's
// Label.
type Group struct {
	Steps []*Step `json:"steps"`
	// Notify is the notify list as written.
	Notify []any `json:"notify,omitempty"`
}
