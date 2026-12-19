package timers

import (
	"context"
	"encoding/json"
	"errors"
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

// FinalPass is the entity of the reconciler's final pass, a one-time
// Reconcile deadline.
const FinalPass = "final"

// DisarmReconciler deletes the reconciler's schedule, so an idle
// deployment runs nothing (R17), and arms one final pass through t, due
// at final. That pass repairs what the last work left that only a pass
// repairs, such as the acquisition tokens of the last environments to
// end, whose withdrawals the parameter store throttled. Disarming it
// again changes nothing but when the final pass runs.
func DisarmReconciler(ctx context.Context, s Schedules, t Timers, final time.Time) error {
	if err := s.Delete(ctx, ReconcilerSchedule); err != nil {
		return err
	}
	return t.Arm(ctx, Reconcile, FinalPass, 0, final)
}

// Step is one part of a reconciler pass, such as firing overdue
// deadlines. Sweep handles up to limit items after cursor, and returns
// where the next call should start, or "" once it has reached the end,
// and how many items it handled. A sweep may handle none and still move
// the cursor on, as a filtered index page does.
type Step interface {
	Name() string
	Sweep(ctx context.Context, cursor string, limit int) (next string, n int, err error)
}

// Cursors keeps each step's cursor between passes.
type Cursors interface {
	Cursor(ctx context.Context, step string) (string, error)
	SetCursor(ctx context.Context, step, cursor string) error
}

// Reconciler runs its steps, each bounded by PageSize items and by its
// share of Budget, and resumes each step next pass where this one
// stopped.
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
	// OutOfTime is set when the step's share of the budget ended it.
	OutOfTime bool
	// Err is why the step stopped early, if it failed.
	Err error
}

func (r *Reconciler) now() time.Time {
	if r.Now == nil {
		return time.Now()
	}
	return r.Now()
}

// Pass runs one reconciler pass. Each step gets an equal share of what is
// left of the budget, so a slow step can't starve the steps after it, and
// its sweeps run under a context ending with that share. A step that
// reaches its end starts over next pass; one stopped by its page size,
// its share of the budget, a sweep that made no progress or an error
// resumes from where it got to. A failed step doesn't stop the others;
// Pass returns every step's error together.
func (r *Reconciler) Pass(ctx context.Context) ([]StepReport, error) {
	end := r.now().Add(r.Budget)
	reports := make([]StepReport, 0, len(r.Steps))
	var errs []error
	for i, s := range r.Steps {
		share := end.Sub(r.now()) / time.Duration(len(r.Steps)-i)
		rep := r.step(ctx, s, r.now().Add(share))
		if rep.Err != nil {
			errs = append(errs, fmt.Errorf("reconciler step %s: %w", s.Name(), rep.Err))
		}
		reports = append(reports, rep)
	}
	return reports, errors.Join(errs...)
}

// step runs one step until deadline and saves where it got to.
func (r *Reconciler) step(ctx context.Context, s Step, deadline time.Time) StepReport {
	rep := StepReport{Step: s.Name()}
	start, err := r.Cursors.Cursor(ctx, s.Name())
	if err != nil {
		rep.Err = err
		return rep
	}
	// The context's clock is the real one, so it gets the share as a
	// duration rather than a time on r.Now's clock.
	sweepCtx, cancel := context.WithTimeout(ctx, deadline.Sub(r.now()))
	defer cancel()
	cursor := start
	for rep.Handled < r.PageSize {
		if !r.now().Before(deadline) {
			rep.OutOfTime = true
			break
		}
		next, n, err := s.Sweep(sweepCtx, cursor, r.PageSize-rep.Handled)
		if err != nil {
			// A sweep cut off by the step's own share of the budget ran
			// out of time; it didn't fail.
			if sweepCtx.Err() != nil && ctx.Err() == nil {
				rep.OutOfTime = true
			} else {
				rep.Err = err
			}
			break
		}
		rep.Handled += n
		if next == cursor {
			// No progress: try again from here next pass.
			break
		}
		cursor = next
		if next == "" {
			break
		}
	}
	rep.Cursor = cursor
	if cursor != start {
		if err := r.Cursors.SetCursor(ctx, s.Name(), cursor); err != nil {
			rep.Err = errors.Join(rep.Err, err)
		}
	}
	return rep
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
