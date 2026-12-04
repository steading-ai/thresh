package handlers

import (
	"context"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/reactor"
)

// Events registers the event history: every change that creates a build
// or a job, or moves its state, is appended to its pipeline's log for
// WatchEvents (docs/adr/0003-events-and-deadlines.md "Event history").
// Only a pipeline's builds and jobs have a log to be in.
func Events(reg *reactor.Registry, l *event.Log) {
	reg.Register(reactor.EntityBuild, func(c reactor.Change) bool {
		old, hadOld := c.Old.(build.View)
		cur, ok := c.New.(build.View)
		return ok && cur.PipelineID != "" && (!hadOld || old.State != cur.State)
	}, func(ctx context.Context, c reactor.Change) error {
		b := c.New.(build.View)
		return l.Record(ctx, event.Event{
			PipelineID: b.PipelineID, BuildID: b.ID, Kind: event.KindBuild, SubjectID: b.ID,
			State: string(b.State), Version: b.Version, OccurredAt: c.At,
		})
	})
	reg.Register(reactor.EntityJob, func(c reactor.Change) bool {
		old, hadOld, cur, ok := jobs(c)
		return ok && cur.PipelineID != "" && (!hadOld || old.State != cur.State)
	}, func(ctx context.Context, c reactor.Change) error {
		j := c.New.(provision.Job)
		return l.Record(ctx, event.Event{
			PipelineID: j.PipelineID, BuildID: j.BuildID, Kind: event.KindJob, SubjectID: j.ID,
			State: string(j.State), Version: j.Version, OccurredAt: c.At,
		})
	})
}
