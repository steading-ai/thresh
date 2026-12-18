// Package schedule runs a pipeline's builds on cron schedules, as
// Buildkite's pipeline schedules do
// (docs/adr/0003-events-and-deadlines.md, "Pipeline schedules"). A
// schedule is a record of its pipeline in the table, the source of truth,
// and an EventBridge Scheduler cron schedule that sends a timer to the
// timers queue at each firing; the timers function then submits the
// build, once per firing however often the timer is delivered.
package schedule

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"
	"unicode/utf8"

	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/receipt"
	"github.com/steading-ai/thresh/internal/pipeline"
)

// Source is the source of a build a schedule submitted, which its jobs
// see as BUILDKITE_SOURCE, as Buildkite names it
// (docs/specs/012-environment-and-redaction.md).
const Source = "schedule"

// MaxPerPipeline bounds a pipeline's schedules.
const MaxPerPipeline = 20

// maxLabel bounds a schedule's label, in characters.
const maxLabel = 255

var (
	// ErrNotFound is a schedule that doesn't exist.
	ErrNotFound = errors.New("schedule: not found")
	// ErrStale is a schedule another write changed first.
	ErrStale = errors.New("schedule: changed concurrently")
	// ErrLimit is a pipeline with MaxPerPipeline schedules already.
	ErrLimit = errors.New("schedule: the pipeline has the most schedules it may")
)

// Schedule is one of a pipeline's schedules: what it builds, and when.
type Schedule struct {
	ID         string
	PipelineID string
	Label      string
	// Cronline is when it builds, a crontab line (ParseCron).
	Cronline string
	// Branch is the branch it builds; empty for its pipeline's default.
	Branch string
	// Commit is the commit it builds; HEAD, its branch's latest, when
	// empty.
	Commit string
	// Message is its builds' message; its label when empty.
	Message string
	Env     map[string]string
	Enabled bool
	// Epoch counts its writes: a timer that carries another is stale.
	Epoch     int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Store keeps schedules.
type Store interface {
	// Schedules returns a pipeline's schedules, ordered by ID.
	Schedules(ctx context.Context, pipelineID string) ([]Schedule, error)
	// Schedule returns one, or ErrNotFound.
	Schedule(ctx context.Context, pipelineID, id string) (Schedule, error)
	// Put writes s with receipt: a new schedule when prev is 0, refused
	// with ErrStale if one exists, or else the schedule whose epoch is
	// prev, refused with ErrStale if it moved or ErrNotFound if it's gone.
	Put(ctx context.Context, s Schedule, prev int64, receipt idempotency.Write) error
	// Delete removes one with receipt, or answers ErrNotFound.
	Delete(ctx context.Context, pipelineID, id string, receipt idempotency.Write) error
}

// Timers keeps a schedule's EventBridge Scheduler schedule, which sends
// its timer at each firing.
type Timers interface {
	// Put creates or replaces s's schedule, firing on c, enabled or not.
	Put(ctx context.Context, s Schedule, c Cron) error
	// Delete removes s's schedule; one already gone is no error.
	Delete(ctx context.Context, id string) error
}

// Service manages schedules. It writes a schedule's Scheduler schedule
// before its record, and deletes it first. When the record's write fails
// after the Scheduler's, it restores the Scheduler schedule to the record
// as it then stands, deleting it if there is none, so the two agree again;
// only a restore that fails too leaves them apart until the schedule's
// next write.
type Service struct {
	Store  Store
	Timers Timers
	NewID  func() string
	Now    func() time.Time
}

// now is the clock to the millisecond, as the store keeps it, so what a
// write answers is what a read later does.
func (s *Service) now() time.Time {
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	return now().UTC().Truncate(time.Millisecond)
}

// Validate checks what a schedule sets, returning its cronline parsed.
func Validate(sc Schedule) (Cron, error) {
	switch n := utf8.RuneCountInString(sc.Label); {
	case n == 0:
		return Cron{}, fmt.Errorf("%w: a schedule needs a label", ErrInvalid)
	case n > maxLabel:
		return Cron{}, fmt.Errorf("%w: a label has %d characters at most", ErrInvalid, maxLabel)
	}
	c, err := ParseCron(sc.Cronline)
	if err != nil {
		return Cron{}, err
	}
	if _, err := c.Expression(); err != nil {
		return Cron{}, err
	}
	if len(sc.Branch) > build.MaxRefBytes || len(sc.Commit) > build.MaxRefBytes {
		return Cron{}, fmt.Errorf("%w: a branch or commit has %d bytes at most", ErrInvalid, build.MaxRefBytes)
	}
	if len(sc.Message) > build.MaxMessageBytes {
		return Cron{}, fmt.Errorf("%w: a message has %d bytes at most", ErrInvalid, build.MaxMessageBytes)
	}
	size := 0
	for k, v := range sc.Env {
		if k == "" {
			return Cron{}, fmt.Errorf("%w: an environment variable needs a name", ErrInvalid)
		}
		size += len(k) + len(v)
	}
	if size > build.MaxEnvBytes {
		return Cron{}, fmt.Errorf("%w: the environment has %d bytes at most", ErrInvalid, build.MaxEnvBytes)
	}
	return c, nil
}

// List returns a pipeline's schedules.
func (s *Service) List(ctx context.Context, pipelineID string) ([]Schedule, error) {
	return s.Store.Schedules(ctx, pipelineID)
}

// Get returns one of a pipeline's schedules.
func (s *Service) Get(ctx context.Context, pipelineID, id string) (Schedule, error) {
	return s.Store.Schedule(ctx, pipelineID, id)
}

// Create creates sc, a new schedule of its pipeline, committing the
// receipt rcpt gives for it.
func (s *Service) Create(ctx context.Context, sc Schedule, rcpt receipt.Func[Schedule]) (Schedule, error) {
	c, err := Validate(sc)
	if err != nil {
		return Schedule{}, err
	}
	have, err := s.Store.Schedules(ctx, sc.PipelineID)
	if err != nil {
		return Schedule{}, err
	}
	if len(have) >= MaxPerPipeline {
		return Schedule{}, fmt.Errorf("%w: %d", ErrLimit, MaxPerPipeline)
	}
	now := s.now()
	sc.ID, sc.Epoch, sc.CreatedAt, sc.UpdatedAt = s.NewID(), 1, now, now
	sc.Env = maps.Clone(sc.Env)
	if err := s.Timers.Put(ctx, sc, c); err != nil {
		return Schedule{}, err
	}
	w, err := receipt.For(rcpt, sc)
	if err != nil {
		return Schedule{}, s.restore(ctx, sc.PipelineID, sc.ID, err)
	}
	if err := s.Store.Put(ctx, sc, 0, w); err != nil {
		return Schedule{}, s.restore(ctx, sc.PipelineID, sc.ID, err)
	}
	return sc, nil
}

// Update replaces the schedule sc names with sc, if its epoch is still
// sc.Epoch, committing the receipt rcpt gives for it.
func (s *Service) Update(ctx context.Context, sc Schedule, rcpt receipt.Func[Schedule]) (Schedule, error) {
	c, err := Validate(sc)
	if err != nil {
		return Schedule{}, err
	}
	prev := sc.Epoch
	sc.Epoch, sc.UpdatedAt = prev+1, s.now()
	sc.Env = maps.Clone(sc.Env)
	if err := s.Timers.Put(ctx, sc, c); err != nil {
		return Schedule{}, err
	}
	w, err := receipt.For(rcpt, sc)
	if err != nil {
		return Schedule{}, s.restore(ctx, sc.PipelineID, sc.ID, err)
	}
	if err := s.Store.Put(ctx, sc, prev, w); err != nil {
		return Schedule{}, s.restore(ctx, sc.PipelineID, sc.ID, err)
	}
	return sc, nil
}

// Delete deletes one of a pipeline's schedules, committing the receipt
// rcpt gives.
func (s *Service) Delete(ctx context.Context, pipelineID, id string, rcpt receipt.Func[struct{}]) error {
	if _, err := s.Store.Schedule(ctx, pipelineID, id); err != nil {
		return err
	}
	if err := s.Timers.Delete(ctx, id); err != nil {
		return err
	}
	w, err := receipt.For(rcpt, struct{}{})
	if err != nil {
		return s.restore(ctx, pipelineID, id, err)
	}
	if err := s.Store.Delete(ctx, pipelineID, id, w); err != nil {
		return s.restore(ctx, pipelineID, id, err)
	}
	return nil
}

// restore makes a schedule's Scheduler schedule match its record after
// failed, a write of the record that followed one of the Scheduler's: it
// puts the record's, or deletes it when there is no record. It returns
// failed, joined with any error restoring.
func (s *Service) restore(ctx context.Context, pipelineID, id string, failed error) error {
	sc, err := s.Store.Schedule(ctx, pipelineID, id)
	switch {
	case errors.Is(err, ErrNotFound):
		err = s.Timers.Delete(ctx, id)
	case err == nil:
		var c Cron
		if c, err = ParseCron(sc.Cronline); err == nil {
			err = s.Timers.Put(ctx, sc, c)
		}
	}
	if err != nil {
		return errors.Join(failed, fmt.Errorf("schedule %s: restoring its Scheduler schedule: %w", id, err))
	}
	return failed
}

// Submitter submits builds: build.Submitter.
type Submitter interface {
	Submit(ctx context.Context, s build.Submission) (build.Submitted, error)
}

// Pipelines reads pipelines: config.Service.
type Pipelines interface {
	Pipeline(ctx context.Context, id string) (config.Pipeline, error)
}

// Firer submits a schedule's build when its timer fires.
type Firer struct {
	Store     Store
	Pipelines Pipelines
	Submitter Submitter
	// Receipts keep one receipt per firing, so a timer delivered again
	// answers the build the first delivery submitted.
	Receipts idempotency.Store
	// Warn logs a firing that builds nothing.
	Warn func(ctx context.Context, msg string, kv ...any)
}

// Principal and Procedure key a firing's receipt.
const (
	Principal = "schedule"
	Procedure = "schedule.fire"
)

// ReceiptTTL is how long a firing's receipt is kept: longer than the
// timers queue keeps a message to deliver again, SQS's default four days,
// since defs.Timers sets no retention
// (https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_SetQueueAttributes.html).
const ReceiptTTL = 5 * 24 * time.Hour

// Entity is a schedule's timer entity, its pipeline's ID and its own.
func Entity(pipelineID, id string) string { return pipelineID + "/" + id }

func parseEntity(entity string) (pipelineID, id string, err error) {
	for i := range len(entity) {
		if entity[i] == '/' {
			return entity[:i], entity[i+1:], nil
		}
	}
	return "", "", fmt.Errorf("schedule: entity %q isn't <pipeline>/<schedule>", entity)
}

// Epoch returns the epoch of the schedule entity names, or 0 for one
// that is gone, whose timers are then dropped.
func (f *Firer) Epoch(ctx context.Context, entity string) (int64, error) {
	pipelineID, id, err := parseEntity(entity)
	if err != nil {
		return 0, err
	}
	sc, err := f.Store.Schedule(ctx, pipelineID, id)
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	return sc.Epoch, err
}

// Fire submits the build of the schedule entity names, for the firing
// whose timer was sent at sent: the firing is the latest minute at or
// before sent that its cronline fires on, which every delivery of that
// timer shares. A disabled schedule, or one whose pipeline refuses the
// build, builds nothing.
func (f *Firer) Fire(ctx context.Context, entity string, sent time.Time) error {
	pipelineID, id, err := parseEntity(entity)
	if err != nil {
		return err
	}
	sc, err := f.Store.Schedule(ctx, pipelineID, id)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !sc.Enabled {
		return nil
	}
	c, err := ParseCron(sc.Cronline)
	if err != nil {
		f.warn(ctx, "schedule: its cronline no longer parses", "schedule", id, "error", err.Error())
		return nil
	}
	slot, ok := c.Last(sent)
	if !ok {
		slot = sent.Truncate(time.Minute)
	}
	key := idempotency.Key{Principal: Principal, Procedure: Procedure, RequestID: id + "@" + slot.UTC().Format(time.RFC3339)}
	hash := sha256.Sum256([]byte(key.RequestID))
	if _, ok, err := f.Receipts.Lookup(ctx, key); ok || err != nil {
		return err
	}
	p, err := f.Pipelines.Pipeline(ctx, pipelineID)
	if errors.Is(err, config.ErrNotFound) {
		f.warn(ctx, "schedule: its pipeline is gone", "schedule", id)
		return nil
	}
	if err != nil {
		return err
	}
	branch := sc.Branch
	if branch == "" {
		branch = p.DefaultBranch
	}
	commit := sc.Commit
	if commit == "" {
		commit = "HEAD"
	}
	message := sc.Message
	if message == "" {
		message = sc.Label
	}
	// Its jobs see the source as Buildkite's scheduled builds do
	// (https://buildkite.com/docs/pipelines/configure/environment-variables#BUILDKITE_SOURCE),
	// whatever the schedule's own environment sets.
	env := maps.Clone(sc.Env)
	if env == nil {
		env = map[string]string{}
	}
	env["BUILDKITE_SOURCE"], env["BUILDKITE_PULL_REQUEST"] = Source, "false"
	_, err = f.Submitter.Submit(ctx, build.Submission{
		PipelineSlug: p.Slug, Commit: commit, Branch: branch, Message: message, Env: env, Source: Source,
		Receipt: func(c build.Created) (idempotency.Write, error) {
			resp, err := json.Marshal(map[string]any{"build_id": c.Build.ID, "number": c.Number})
			if err != nil {
				return nil, err
			}
			return f.Receipts.ReceiptWrite(key, hash, resp, slot.Add(ReceiptTTL))
		},
	})
	var (
		perr  *pipeline.Error
		perrs pipeline.Errors
	)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, build.ErrUnsupported), errors.As(err, &perr), errors.As(err, &perrs), errors.Is(err, config.ErrNotFound):
		// The pipeline refuses this build at every delivery.
		f.warn(ctx, "schedule: its pipeline refused the build", "schedule", id, "error", err.Error())
		return nil
	}
	// A concurrent delivery may have committed the receipt first.
	if _, ok, lerr := f.Receipts.Lookup(ctx, key); ok || lerr != nil {
		return lerr
	}
	return err
}

func (f *Firer) warn(ctx context.Context, msg string, kv ...any) {
	if f.Warn != nil {
		f.Warn(ctx, msg, kv...)
	}
}
