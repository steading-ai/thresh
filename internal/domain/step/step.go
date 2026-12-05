// Package step implements what a job may read and change of its build's
// steps (docs/specs/011-build-metadata-annotations-steps.md, step.export
// and step.update), and resolves the step or build a step.cancel or
// build.cancel names before internal/domain/cancel cancels it. A job
// token reaches only its own build's steps (docs/security.md
// "Isolation"); how a step is named and what each operation takes are
// docs/compatibility/decisions.md's Q-011-09 to Q-011-13.
//
// Changing a step's priority sets the priority of every job of its latest
// attempts, so a retry of one takes the new priority too. A job no
// environment was reserved for yet is scheduled by it, a runnable one
// moving its place in its queue; one already reserved, provisioning or
// running keeps the place it was scheduled with. A retry created while
// the change is being written may keep the old priority, and so may the
// place of a job requeued from provisioning by a write that read it first.
package step

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
)

var (
	// ErrForbidden means the step or build isn't the caller's to reach,
	// or doesn't exist; the two are answered alike, so a denial never
	// reveals whether another build's identifier exists.
	ErrForbidden = errors.New("step: not reachable by this credential")
	// ErrInvalid means the request names an attribute, format or value
	// the operation doesn't take.
	ErrInvalid = errors.New("step: invalid attribute or value")
	// ErrNotFound means the store has no such job, environment or step.
	ErrNotFound = errors.New("step: not found")
	// ErrStale means another write changed the step first; Update reads
	// it again.
	ErrStale = errors.New("step: changed by another write")
	// ErrReused means an idempotency_uuid came again with another change.
	ErrReused = errors.New("step: idempotency_uuid reused for another change")
)

// The most an update may make a step's label, in bytes, and its notify
// list, in bytes of JSON (Q-011-11), so a step stays far inside the
// table's item size.
const (
	MaxLabel  = 4 << 10
	MaxNotify = 64 << 10
)

// ReceiptTTL is how long an update's idempotency_uuid is remembered
// (Q-011-12): longer than the agent's ten attempts five seconds apart.
const ReceiptTTL = 24 * time.Hour

// Caller is the credential a request came with: a job token names its
// job, an agent access token its environment.
type Caller struct {
	JobID string
	EnvID string
}

// Ref is how a request names a step: {step_id_or_key} and the body's
// build_id, empty when absent.
type Ref struct {
	IDOrKey string
	BuildID string
}

// Job is what the use cases read of a job.
type Job struct {
	ID      string
	BuildID string
}

// Step is a step of a build, with its jobs' latest attempts.
type Step struct {
	ID      string
	BuildID string
	Def     pipeline.Step
	// Definition is the stored definition Def was read from, which an
	// update is conditioned on.
	Definition string
	Jobs       []build.Job
}

// Change is an update to write: the step's new definition, and, when
// Priority is set, the priority of its jobs that haven't reached
// provisioning, with the receipt that records it.
type Change struct {
	Step     Step
	Def      pipeline.Step
	Priority *int
	Receipt  idempotency.Write
}

// Store reads steps and writes their changes: items.Steps.
type Store interface {
	// Job returns the job, or an error wrapping ErrNotFound.
	Job(ctx context.Context, id string) (Job, error)
	// EnvJob returns the job environment envID holds, or an error
	// wrapping ErrNotFound.
	EnvJob(ctx context.Context, envID string) (string, error)
	// Steps returns build buildID's steps whose ID is idOrKey, or else
	// whose key is, each with its jobs' latest attempts.
	Steps(ctx context.Context, buildID, idOrKey string) ([]Step, error)
	// Update writes c in one transaction, conditioned on the step's
	// definition and each job's state, or fails with an error wrapping
	// ErrStale.
	Update(ctx context.Context, c Change) error
}

// Service is the step use cases.
type Service struct {
	Store Store
	// Receipts remembers each update's idempotency_uuid (Q-011-12).
	Receipts idempotency.Store
	// Attempts bounds the re-reads of an update that loses a race; 10
	// when zero.
	Attempts int
	Now      func() time.Time
}

// Build returns the build the caller's job is in, which is the only build
// whose steps it reaches and which it may cancel.
func (s *Service) Build(ctx context.Context, c Caller) (string, error) {
	jobID := c.JobID
	if jobID == "" {
		id, err := s.Store.EnvJob(ctx, c.EnvID)
		if err != nil {
			return "", forbidden(err, "environment "+c.EnvID)
		}
		jobID = id
	}
	j, err := s.Store.Job(ctx, jobID)
	if err != nil {
		return "", forbidden(err, "job "+jobID)
	}
	return j.BuildID, nil
}

// Reach checks that buildID is the caller's own build, as build.cancel
// names it.
func (s *Service) Reach(ctx context.Context, c Caller, buildID string) error {
	own, err := s.Build(ctx, c)
	if err != nil {
		return err
	}
	if buildID != own {
		return fmt.Errorf("%w: build %s", ErrForbidden, buildID)
	}
	return nil
}

// Resolve returns the step ref names (Q-011-09): a step ID of the
// caller's build, or else a step key of it. A build_id naming another
// build, and a step the build doesn't have, are ErrForbidden; a key that
// names several steps is ErrInvalid.
func (s *Service) Resolve(ctx context.Context, c Caller, ref Ref) (Step, error) {
	own, err := s.Build(ctx, c)
	if err != nil {
		return Step{}, err
	}
	if ref.BuildID != "" && ref.BuildID != own {
		return Step{}, fmt.Errorf("%w: build %s", ErrForbidden, ref.BuildID)
	}
	if ref.IDOrKey == "" {
		return Step{}, fmt.Errorf("%w: no step", ErrForbidden)
	}
	steps, err := s.Store.Steps(ctx, own, ref.IDOrKey)
	if err != nil {
		return Step{}, err
	}
	switch len(steps) {
	case 0:
		return Step{}, fmt.Errorf("%w: step %q", ErrForbidden, ref.IDOrKey)
	case 1:
		return steps[0], nil
	}
	return Step{}, fmt.Errorf("%w: the key %q names %d steps; name one by its ID", ErrInvalid, ref.IDOrKey, len(steps))
}

// The attributes Export reads (Q-011-10). A complex one is an object or a
// list, which only the json format renders.
var (
	scalarAttributes  = []string{"command", "concurrency_key", "concurrency_limit", "if", "key", "label", "outcome", "parallelism", "priority", "state", "timeout", "type"}
	complexAttributes = []string{"agents", "depends_on", "env", "notify"}
)

// FormatJSON is the one format Export takes.
const FormatJSON = "json"

// Export renders attribute of the step ref names (step.export): a scalar
// as text, or, with format json, any attribute, or the whole step when
// attribute is empty, as JSON (Q-011-10).
func (s *Service) Export(ctx context.Context, c Caller, ref Ref, attribute, format string) (string, error) {
	if format != "" && format != FormatJSON {
		return "", fmt.Errorf("%w: format %q; the one format is %q", ErrInvalid, format, FormatJSON)
	}
	st, err := s.Resolve(ctx, c, ref)
	if err != nil {
		return "", err
	}
	if attribute == "" {
		if format != FormatJSON {
			return "", fmt.Errorf("%w: the whole step is an object; pass --format json", ErrInvalid)
		}
		return render(whole(st))
	}
	complexValue := slices.Contains(complexAttributes, attribute)
	if !complexValue && !slices.Contains(scalarAttributes, attribute) {
		return "", fmt.Errorf("%w: attribute %q; step get reads %s", ErrInvalid, attribute, strings.Join(slices.Sorted(slices.Values(append(slices.Clone(scalarAttributes), complexAttributes...))), ", "))
	}
	v := value(st, attribute)
	if format == FormatJSON {
		return render(v)
	}
	if complexValue {
		return "", fmt.Errorf("%w: attribute %q is a list or an object; pass --format json", ErrInvalid, attribute)
	}
	if v == nil {
		return "", nil
	}
	return fmt.Sprint(v), nil
}

// whole is the step as the json format renders it with no attribute.
func whole(st Step) map[string]any {
	out := map[string]any{"id": st.ID}
	for _, a := range append(slices.Clone(scalarAttributes), complexAttributes...) {
		if v := value(st, a); v != nil {
			out[a] = v
		}
	}
	return out
}

// value is attribute of st, nil when the step has none.
func value(st Step, attribute string) any {
	d := st.Def
	switch attribute {
	case "type":
		return string(d.Kind)
	case "key":
		return empty(d.Key)
	case "label":
		return empty(d.Label)
	case "if":
		return empty(d.If)
	case "priority":
		// The jobs' priority is the step's or, when it has none, its
		// pipeline's; a step update sets it on every job.
		if len(st.Jobs) > 0 {
			return st.Jobs[0].Priority
		}
		return d.Priority
	case "parallelism":
		return max(d.Parallelism, 1)
	case "timeout":
		if d.TimeoutInMinutes == 0 {
			return nil
		}
		return d.TimeoutInMinutes
	case "command":
		if d.Command == nil {
			return nil
		}
		return empty(d.Command.Command)
	case "concurrency_key":
		if d.Concurrency == nil {
			return nil
		}
		return empty(d.Concurrency.Group)
	case "concurrency_limit":
		if d.Concurrency == nil || d.Concurrency.Limit == nil {
			return nil
		}
		return *d.Concurrency.Limit
	case "agents":
		if len(d.Agents) == 0 {
			return nil
		}
		return d.Agents
	case "env":
		if len(d.Env) == 0 {
			return nil
		}
		return d.Env
	case "depends_on":
		if len(d.DependsOn) == 0 {
			return nil
		}
		return d.DependsOn
	case "notify":
		if n := notifyOf(d); len(n) > 0 {
			return n
		}
		return nil
	case "state":
		return stateOf(st.Jobs)
	case "outcome":
		return empty(outcomeOf(st.Jobs))
	}
	return nil
}

func empty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func render(v any) (string, error) {
	b, err := json.Marshal(v)
	return string(b), err
}

// unstarted are the states of a job no environment was reserved for yet.
var unstarted = []state.JobState{state.JobPending, state.JobWaiting, state.JobLimiting, state.JobLimited, state.JobRunnable}

// stateOf is a step's state from its jobs (Q-011-10): finished once every
// job has ended, blocked while one waits to be unblocked, running once an
// environment was reserved for one or one has ended, and waiting before.
func stateOf(jobs []build.Job) string {
	if len(jobs) == 0 {
		return "waiting"
	}
	ended, blocked, started := 0, false, false
	for _, j := range jobs {
		switch {
		case state.Job.Terminal(j.State):
			ended++
		case j.State == state.JobBlocked:
			blocked = true
		case !slices.Contains(unstarted, j.State):
			started = true
		}
	}
	switch {
	case ended == len(jobs):
		return "finished"
	case blocked:
		return "blocked"
	case started || ended > 0:
		return "running"
	}
	return "waiting"
}

// outcomeOf is a finished step's outcome (Q-011-10), empty before: passed
// when every job passed, soft_failed when the failures soft_fail allows
// were all, errored when a job never ran to an exit status, and
// hard_failed otherwise.
func outcomeOf(jobs []build.Job) string {
	if stateOf(jobs) != "finished" {
		return ""
	}
	out := "passed"
	for _, j := range jobs {
		switch build.Status(j) {
		case dag.Passed, dag.NotRun:
		case dag.SoftFailed:
			if out == "passed" {
				out = "soft_failed"
			}
		case dag.Failed:
			if j.State != state.JobFinished {
				return "errored"
			}
			out = "hard_failed"
		default:
			return "errored"
		}
	}
	return out
}

// Update is a step.update request.
type Update struct {
	Attribute string
	Value     string
	Append    bool
	// UUID is the request's idempotency_uuid, which applies the change
	// at most once (Q-011-12).
	UUID string
}

// Update changes attribute of the step ref names (step.update, Q-011-11):
// label, replaced or appended to; priority, an integer; or notify, a JSON
// list, replaced or appended to. A change with an idempotency_uuid is
// applied at most once: a repeat of it changes nothing and succeeds, and
// the uuid with another change is ErrReused.
func (s *Service) Update(ctx context.Context, c Caller, ref Ref, u Update) error {
	if err := updatable(u); err != nil {
		return err
	}
	key, hash := s.receiptKey(c, ref, u)
	attempts := s.Attempts
	if attempts == 0 {
		attempts = 10
	}
	for range attempts {
		if u.UUID != "" {
			done, err := s.replayed(ctx, key, hash)
			if done || err != nil {
				return err
			}
		}
		st, err := s.Resolve(ctx, c, ref)
		if err != nil {
			return err
		}
		ch, err := apply(st, u)
		if err != nil {
			return err
		}
		if u.UUID != "" {
			if ch.Receipt, err = s.Receipts.ReceiptWrite(key, hash, []byte("{}"), s.now().Add(ReceiptTTL)); err != nil {
				return err
			}
		}
		err = s.Store.Update(ctx, ch)
		if !errors.Is(err, ErrStale) {
			return err
		}
	}
	return fmt.Errorf("step %s: %w", ref.IDOrKey, ErrStale)
}

// updatable checks the attribute and its value before anything is read.
func updatable(u Update) error {
	switch u.Attribute {
	case "label":
	case "priority":
		if u.Append {
			return fmt.Errorf("%w: priority is a number, which --append can't add to", ErrInvalid)
		}
		if _, err := priority(u.Value); err != nil {
			return err
		}
	case "notify":
		if _, err := notifyValue(u.Value); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: attribute %q; step update changes label, priority and notify", ErrInvalid, u.Attribute)
	}
	return nil
}

func priority(v string) (int, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: priority %q isn't an integer", ErrInvalid, v)
	}
	return int(n), nil
}

// notifyValue reads a notify value: a JSON list, or nothing, which clears
// it.
func notifyValue(v string) ([]any, error) {
	if strings.TrimSpace(v) == "" {
		return nil, nil
	}
	var out []any
	if err := json.Unmarshal([]byte(v), &out); err != nil {
		return nil, fmt.Errorf("%w: notify is a JSON list, as in [{\"slack\": \"#channel\"}]", ErrInvalid)
	}
	return out, nil
}

// apply is the change u makes to st.
func apply(st Step, u Update) (Change, error) {
	def := st.Def
	ch := Change{Step: st}
	switch u.Attribute {
	case "label":
		if u.Append {
			def.Label += u.Value
		} else {
			def.Label = u.Value
		}
	case "priority":
		n, err := priority(u.Value)
		if err != nil {
			return Change{}, err
		}
		def.Priority = n
		ch.Priority = &n
	case "notify":
		list, err := notifyValue(u.Value)
		if err != nil {
			return Change{}, err
		}
		if u.Append {
			list = append(slices.Clone(notifyOf(def)), list...)
		}
		setNotify(&def, list)
	}
	// Only the attribute being changed is bounded, so a step whose
	// pipeline gave it a longer label or list still takes other updates.
	if u.Attribute == "label" && len(def.Label) > MaxLabel {
		return Change{}, fmt.Errorf("%w: the label would be %d bytes; at most %d", ErrInvalid, len(def.Label), MaxLabel)
	}
	if b, _ := json.Marshal(notifyOf(def)); u.Attribute == "notify" && len(b) > MaxNotify {
		return Change{}, fmt.Errorf("%w: notify would be %d bytes of JSON; at most %d", ErrInvalid, len(b), MaxNotify)
	}
	ch.Def = def
	return ch, nil
}

// notifyOf is a step's notify list: a group's, or, for any other step,
// the notify its definition kept as written.
func notifyOf(d pipeline.Step) []any {
	if d.Group != nil {
		return d.Group.Notify
	}
	list, _ := d.Raw["notify"].([]any)
	return list
}

func setNotify(d *pipeline.Step, list []any) {
	if d.Group != nil {
		g := *d.Group
		g.Notify = list
		d.Group = &g
		return
	}
	raw := maps.Clone(d.Raw)
	if raw == nil {
		raw = map[string]any{}
	}
	if list == nil {
		delete(raw, "notify")
	} else {
		raw["notify"] = list
	}
	if len(raw) == 0 {
		raw = nil
	}
	d.Raw = raw
}

// receiptKey is the receipt key and request hash of u: the uuid is the
// caller's job's, so another job's uuid never collides with it.
func (s *Service) receiptKey(c Caller, ref Ref, u Update) (idempotency.Key, [32]byte) {
	principal := "job:" + c.JobID
	if c.JobID == "" {
		principal = "env:" + c.EnvID
	}
	h := sha256.New()
	for _, part := range []string{ref.IDOrKey, ref.BuildID, u.Attribute, u.Value, strconv.FormatBool(u.Append)} {
		_, _ = fmt.Fprintf(h, "%d:%s", len(part), part)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return idempotency.Key{Principal: principal, Procedure: "step.update", RequestID: u.UUID}, sum
}

// replayed reports whether key's change was applied already.
func (s *Service) replayed(ctx context.Context, key idempotency.Key, hash [32]byte) (bool, error) {
	r, ok, err := s.Receipts.Lookup(ctx, key)
	if err != nil || !ok {
		return false, err
	}
	if r.Hash != hash {
		return true, ErrReused
	}
	return true, nil
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// forbidden maps a missing job or environment to ErrForbidden.
func forbidden(err error, what string) error {
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrForbidden, what)
	}
	return err
}
