package handlers_test

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aws/aws-lambda-go/events"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/observe/observetest"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// publisher records what it publishes, or fails with err.
type publisher struct {
	got []event.Event
	err error
}

func (p *publisher) Publish(_ context.Context, e event.Event) error {
	if p.err != nil {
		return p.err
	}
	p.got = append(p.got, e)
	return nil
}

// failing is an event store whose appends to one pipeline fail.
type failing struct {
	*observetest.EventStore
	pipeline string
}

func (f failing) AppendBatch(ctx context.Context, last uint64, es []event.Event, expires time.Time) error {
	if es[0].PipelineID == f.pipeline {
		return errors.New("throttled")
	}
	return f.EventStore.AppendBatch(ctx, last, es, expires)
}

var _ = Describe("The event handlers", Label(testsupport.Unit, testsupport.Req(33)), func() {
	t0 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)

	It("publishes a pipeline's build and job creations and state changes, and nothing else", func(ctx SpecContext) {
		pub := &publisher{}
		reg := &reactor.Registry{}
		handlers.Events(reg, pub)
		for _, c := range []reactor.Change{
			{Entity: reactor.EntityBuild, At: t0, New: build.View{ID: "B", PipelineID: "P", State: state.BuildScheduled, Version: 1}},
			{Entity: reactor.EntityBuild, At: t0, Old: build.View{ID: "B", PipelineID: "P", State: state.BuildScheduled, Version: 1}, New: build.View{ID: "B", PipelineID: "P", State: state.BuildScheduled, Version: 2}},
			{Entity: reactor.EntityBuild, At: t0, Old: build.View{ID: "B", PipelineID: "P", State: state.BuildScheduled, Version: 2}, New: build.View{ID: "B", PipelineID: "P", State: state.BuildRunning, Version: 3}},
			{Entity: reactor.EntityBuild, At: t0, New: build.View{ID: "B2", State: state.BuildScheduled, Version: 1}},
			{Entity: reactor.EntityJob, At: t0, New: provision.Job{ID: "J", BuildID: "B", PipelineID: "P", State: state.JobPending, Version: 1}},
			{Entity: reactor.EntityJob, At: t0, Old: provision.Job{ID: "J", BuildID: "B", PipelineID: "P", State: state.JobPending, Version: 1}, New: provision.Job{ID: "J", BuildID: "B", PipelineID: "P", State: state.JobRunnable, Version: 2}},
		} {
			Expect(reg.Dispatch(ctx, c)).To(Succeed())
		}
		Expect(pub.got).To(Equal([]event.Event{
			{PipelineID: "P", BuildID: "B", Kind: event.KindBuild, SubjectID: "B", State: string(state.BuildScheduled), Version: 1, OccurredAt: t0},
			{PipelineID: "P", BuildID: "B", Kind: event.KindBuild, SubjectID: "B", State: string(state.BuildRunning), Version: 3, OccurredAt: t0},
			{PipelineID: "P", BuildID: "B", Kind: event.KindJob, SubjectID: "J", State: string(state.JobPending), Version: 1, OccurredAt: t0},
			{PipelineID: "P", BuildID: "B", Kind: event.KindJob, SubjectID: "J", State: string(state.JobRunnable), Version: 2, OccurredAt: t0},
		}))
	})

	It("detaches a failed publish, so it holds back nothing else", func(ctx SpecContext) {
		reg := &reactor.Registry{}
		handlers.Events(reg, &publisher{err: errors.New("queue unreachable")})
		err := reg.Dispatch(ctx, reactor.Change{Entity: reactor.EntityJob, New: provision.Job{ID: "J", PipelineID: "P", State: state.JobPending, Version: 1}})
		var d *reactor.DetachedError
		Expect(errors.As(err, &d)).To(BeTrue())
		Expect(err).To(MatchError(ContainSubstring("queue unreachable")))
	})

	Describe("the writer", func() {
		var (
			st  *observetest.EventStore
			log *event.Log
			w   *handlers.EventLog
		)
		BeforeEach(func() {
			evs := observetest.NewEvents()
			st, log = evs.Store, evs.Log
			w = &handlers.EventLog{Log: log, Logger: slog.New(slog.DiscardHandler)}
		})

		message := func(id, group string, e event.Event) events.SQSMessage {
			GinkgoHelper()
			b, err := event.Marshal(e)
			Expect(err).NotTo(HaveOccurred())
			return events.SQSMessage{MessageId: id, Body: string(b), Attributes: map[string]string{"MessageGroupId": group}}
		}
		job := func(pipeline, id string, v state.Version) event.Event {
			return event.Event{PipelineID: pipeline, BuildID: "B", Kind: event.KindJob, SubjectID: id, State: "running", Version: v, OccurredAt: t0}
		}
		read := func(ctx context.Context, pipeline string) []event.Event {
			GinkgoHelper()
			p, err := log.Read(ctx, pipeline, "", 100)
			Expect(err).NotTo(HaveOccurred())
			return p.Events
		}

		It("appends each group's events in order, and reports a failed group's messages and an unreadable message with the rest of its group", func(ctx SpecContext) {
			log.Store = failing{EventStore: st, pipeline: "Q"}
			resp := w.Handle(ctx, events.SQSEvent{Records: []events.SQSMessage{
				message("p1", "P", job("P", "J1", 1)),
				message("q1", "Q", job("Q", "K1", 1)),
				message("p2", "P", job("P", "J1", 2)),
				{MessageId: "garbled", Body: "{", Attributes: map[string]string{"MessageGroupId": "P"}},
				message("q2", "Q", job("Q", "K1", 2)),
				message("misfiled", "P", job("R", "L1", 1)),
				message("p3", "P", job("P", "J2", 1)),
			}})
			Expect(resp.BatchItemFailures).To(Equal([]events.SQSBatchItemFailure{
				{ItemIdentifier: "garbled"},
				{ItemIdentifier: "misfiled"},
				{ItemIdentifier: "p3"},
				{ItemIdentifier: "q1"},
				{ItemIdentifier: "q2"},
			}), "the messages from P's first unreadable one on wait for it, in order")
			Expect(read(ctx, "P")).To(HaveExactElements(
				And(HaveField("Sequence", uint64(1)), HaveField("SubjectID", "J1"), HaveField("Version", state.Version(1))),
				And(HaveField("Sequence", uint64(2)), HaveField("SubjectID", "J1"), HaveField("Version", state.Version(2))),
			))
			Expect(read(ctx, "Q")).To(BeEmpty())
			Expect(read(ctx, "R")).To(BeEmpty())
		})

		It("starts no group within the reserve of the deadline, and reports every message of the groups it didn't start", func(ctx SpecContext) {
			deadline, cancel := context.WithDeadline(ctx, t0.Add(time.Minute))
			defer cancel()
			now := t0
			w.Now = func() time.Time { return now }
			w.Reserve = 5 * time.Second
			log.Store = clocked{EventStore: st, tick: func() { now = now.Add(56 * time.Second) }}
			resp := w.Handle(deadline, events.SQSEvent{Records: []events.SQSMessage{
				message("p1", "P", job("P", "J1", 1)),
				message("q1", "Q", job("Q", "K1", 1)),
				message("p2", "P", job("P", "J1", 2)),
				message("q2", "Q", job("Q", "K1", 2)),
			}})
			Expect(resp.BatchItemFailures).To(Equal([]events.SQSBatchItemFailure{{ItemIdentifier: "q1"}, {ItemIdentifier: "q2"}}))
			Expect(read(ctx, "P")).To(HaveLen(2))
			Expect(read(ctx, "Q")).To(BeEmpty())
		})
	})
})

// clocked is an event store each of whose appends takes tick.
type clocked struct {
	*observetest.EventStore
	tick func()
}

func (c clocked) AppendBatch(ctx context.Context, last uint64, es []event.Event, expires time.Time) error {
	c.tick()
	return c.EventStore.AppendBatch(ctx, last, es, expires)
}
