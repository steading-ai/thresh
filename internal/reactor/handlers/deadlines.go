package handlers

import (
	"context"
	"errors"
	"strings"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/timers"
)

// Deadlines registers the arming of timers from the stream
// (docs/adr/0003-events-and-deadlines.md "The reactor arms timers"): when a
// build's, job's or environment's deadline epoch moves, a due time set
// arms the timer at it, and one removed disarms it; a deadline that had no
// due time before has no timer to disarm. Arming follows the
// record rather than the write, so a crash between the two loses nothing:
// the record is delivered again until the arm succeeds. Arming again is
// harmless, since a timer names its kind and entity, and the Dispatcher
// drops one whose epoch has moved on.
func Deadlines(reg *reactor.Registry, t timers.Timers) {
	for _, entity := range []reactor.Entity{reactor.EntityBuild, reactor.EntityJob, reactor.EntityEnvironment} {
		reg.Register(entity, func(c reactor.Change) bool {
			return len(moved(c)) > 0
		}, func(ctx context.Context, c reactor.Change) error {
			_, id, _ := strings.Cut(c.Key.PK, "#")
			var errs []error
			for _, k := range moved(c) {
				d := c.NewDeadlines[k]
				if d.Due.IsZero() {
					if !c.OldDeadlines[k].Due.IsZero() {
						errs = append(errs, t.Disarm(ctx, timers.Kind(k), id))
					}
					continue
				}
				errs = append(errs, t.Arm(ctx, timers.Kind(k), id, d.Epoch, d.Due))
			}
			return errors.Join(errs...)
		})
	}
}

// moved lists the kinds whose epoch the change moved, in state.TimerKinds
// order. A removal moves none: an item that is gone has no deadline to
// fire, and the Dispatcher finds no epoch for one already armed.
func moved(c reactor.Change) []state.TimerKind {
	if c.New == nil {
		return nil
	}
	var ks []state.TimerKind
	for _, k := range state.TimerKinds() {
		n, ok := c.NewDeadlines[k]
		if ok && n.Epoch != c.OldDeadlines[k].Epoch {
			ks = append(ks, k)
		}
	}
	return ks
}
