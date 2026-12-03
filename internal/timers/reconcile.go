package timers

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// ReconcilerSchedule names the reconciler's one schedule.
const ReconcilerSchedule = "thresh-reconciler"

// Schedules keeps a recurring schedule whose Fired message the Dispatcher
// receives. EnsureRate creates the schedule, firing every interval, or
// leaves the one there; Delete removes it, and succeeds when there is
// none.
type Schedules interface {
	EnsureRate(ctx context.Context, name string, every time.Duration, input string) error
	Delete(ctx context.Context, name string) error
}

// ArmReconciler makes the reconciler run every interval. Arming it again
// changes nothing, so the reconciler has one schedule however often it is
// armed.
func ArmReconciler(ctx context.Context, s Schedules, every time.Duration) error {
	input, err := json.Marshal(Fired{Kind: Reconcile})
	if err != nil {
		return err
	}
	return s.EnsureRate(ctx, ReconcilerSchedule, every, string(input))
}

// DisarmReconciler stops the reconciler, so an idle deployment runs
// nothing (R17). Disarming it again changes nothing.
func DisarmReconciler(ctx context.Context, s Schedules) error {
	return s.Delete(ctx, ReconcilerSchedule)
}

// Step is one part of a reconciler pass, such as firing overdue
// deadlines. Sweep handles up to limit items after cursor, and returns
// where the next call should start, or "" once it has reached the end,
// and how many items it handled.
type Step interface {
	Name() string
	Sweep(ctx context.Context, cursor string, limit int) (next string, n int, err error)
}

// Cursors keeps each step's cursor between passes.
type Cursors interface {
	Cursor(ctx context.Context, step string) (string, error)
	SetCursor(ctx context.Context, step, cursor string) error
}

// Reconciler runs its steps, each bounded by PageSize items and every one
// by Budget, and resumes each step next pass where this one stopped.
type Reconciler struct {
	Steps    []Step
	Cursors  Cursors
	PageSize int
	Budget   time.Duration
	// Now is the clock; time.Now when nil.
	Now func() time.Time
}

// StepReport is what a pass did with one step.
type StepReport struct {
	Step    string
	Handled int
	// Cursor is where the next pass resumes, or "" to start over.
	Cursor string
	// OutOfTime is set when the budget ended the step.
	OutOfTime bool
}

func (r *Reconciler) now() time.Time {
	if r.Now == nil {
		return time.Now()
	}
	return r.Now()
}

// Pass runs one reconciler pass. A step that reaches its end starts over
// next pass; one stopped by its page size or the budget resumes from its
// cursor.
func (r *Reconciler) Pass(ctx context.Context) ([]StepReport, error) {
	deadline := r.now().Add(r.Budget)
	reports := make([]StepReport, 0, len(r.Steps))
	for _, s := range r.Steps {
		rep := StepReport{Step: s.Name()}
		cursor, err := r.Cursors.Cursor(ctx, s.Name())
		if err != nil {
			return reports, err
		}
		for rep.Handled < r.PageSize {
			if !r.now().Before(deadline) {
				rep.OutOfTime = true
				break
			}
			next, n, err := s.Sweep(ctx, cursor, r.PageSize-rep.Handled)
			if err != nil {
				return reports, fmt.Errorf("reconciler step %s: %w", s.Name(), err)
			}
			rep.Handled += n
			cursor = next
			if next == "" || n == 0 {
				cursor = ""
				break
			}
		}
		rep.Cursor = cursor
		if err := r.Cursors.SetCursor(ctx, s.Name(), cursor); err != nil {
			return reports, err
		}
		reports = append(reports, rep)
	}
	return reports, nil
}

// MemoryCursors keeps cursors in memory, for a reconciler whose cursors
// needn't outlive the process.
type MemoryCursors map[string]string

// Cursor implements Cursors.
func (m MemoryCursors) Cursor(_ context.Context, step string) (string, error) { return m[step], nil }

// SetCursor implements Cursors.
func (m MemoryCursors) SetCursor(_ context.Context, step, cursor string) error {
	m[step] = cursor
	return nil
}
