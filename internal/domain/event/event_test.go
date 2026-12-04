package event_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/event"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// memory is an event.Store in memory, whose Append checks its conditions
// as the store's transaction does.
type memory struct {
	mu     sync.Mutex
	last   map[string]uint64
	events map[string]map[uint64]event.Event
	keys   map[string]bool
	// expires holds each event's expiry.
	expires map[uint64]time.Time
}

func newMemory() *memory {
	return &memory{last: map[string]uint64{}, events: map[string]map[uint64]event.Event{}, keys: map[string]bool{}, expires: map[uint64]time.Time{}}
}

func (m *memory) Last(_ context.Context, pipelineID string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last[pipelineID], nil
}

func (m *memory) Append(_ context.Context, last uint64, e event.Event, expires time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.last[e.PipelineID] != last {
		return event.ErrBusy
	}
	if m.keys[e.PipelineID+"/"+e.Key()] {
		return event.ErrExists
	}
	m.last[e.PipelineID] = e.Sequence
	if m.events[e.PipelineID] == nil {
		m.events[e.PipelineID] = map[uint64]event.Event{}
	}
	m.events[e.PipelineID][e.Sequence] = e
	m.keys[e.PipelineID+"/"+e.Key()] = true
	m.expires[e.Sequence] = expires
	return nil
}

func (m *memory) After(_ context.Context, pipelineID string, after uint64, limit int) ([]event.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []event.Event
	for _, seq := range slices.Sorted(maps.Keys(m.events[pipelineID])) {
		if seq > after && len(out) < limit {
			out = append(out, m.events[pipelineID][seq])
		}
	}
	return out, nil
}

var _ = Describe("Event logs", Label(testsupport.Unit, testsupport.Req(33)), func() {
	var (
		ctx context.Context
		mem *memory
		l   *event.Log
		t0  = time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	)

	BeforeEach(func() {
		ctx = context.Background()
		mem = newMemory()
		l = &event.Log{Store: mem, Now: func() time.Time { return t0 }, Sleep: func(context.Context, time.Duration) error { return nil }}
	})

	jobEvent := func(pipeline, job string, v state.Version, st state.JobState) event.Event {
		return event.Event{PipelineID: pipeline, BuildID: "B", Kind: event.KindJob, SubjectID: job, State: string(st), Version: v, OccurredAt: t0}
	}

	It("numbers a pipeline's events from 1, records a repeated change once, and expires them after the retention", func() {
		Expect(l.Record(ctx, jobEvent("P", "J1", 1, state.JobPending))).To(Succeed())
		Expect(l.Record(ctx, jobEvent("P", "J1", 2, state.JobRunnable))).To(Succeed())
		Expect(l.Record(ctx, jobEvent("P", "J1", 2, state.JobRunnable))).To(Succeed())
		Expect(l.Record(ctx, jobEvent("Q", "J2", 1, state.JobPending))).To(Succeed())
		Expect(mem.last).To(Equal(map[string]uint64{"P": 2, "Q": 1}))
		Expect(mem.expires[1]).To(Equal(t0.Add(event.Retention)))
		Expect(l.Record(ctx, event.Event{Kind: event.KindJob, SubjectID: "J3", Version: 1})).To(MatchError(ContainSubstring("no pipeline")))
	})

	It("numbers events recorded at once without a gap or a repeat, each change once", func() {
		var wg sync.WaitGroup
		for i := range 40 {
			for range 2 {
				wg.Go(func() {
					defer GinkgoRecover()
					Expect(l.Record(ctx, jobEvent("P", fmt.Sprintf("J%d", i), 1, state.JobPending))).To(Succeed())
				})
			}
		}
		wg.Wait()
		p, err := l.Read(ctx, "P", "", 100)
		Expect(err).NotTo(HaveOccurred())
		var seqs []uint64
		subjects := map[string]bool{}
		for _, e := range p.Events {
			seqs = append(seqs, e.Sequence)
			subjects[e.SubjectID] = true
		}
		Expect(seqs).To(HaveLen(40))
		Expect(seqs[0]).To(Equal(uint64(1)))
		Expect(seqs[39]).To(Equal(uint64(40)))
		Expect(slices.IsSorted(seqs)).To(BeTrue())
		Expect(subjects).To(HaveLen(40))
	})

	It("reads on from a cursor, refuses another log's cursor, and refuses a cursor whose next events expired", func() {
		for v := range state.Version(5) {
			Expect(l.Record(ctx, jobEvent("P", "J", v+1, state.JobRunning))).To(Succeed())
		}
		first, err := l.Read(ctx, "P", "", 2)
		Expect(err).NotTo(HaveOccurred())
		Expect(first.Events).To(HaveLen(2))
		rest, err := l.Read(ctx, "P", first.Cursor, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(rest.Events).To(HaveLen(3))
		Expect(rest.Events[0].Sequence).To(Equal(uint64(3)))

		By("keeping the cursor when nothing follows it")
		none, err := l.Read(ctx, "P", rest.Cursor, 10)
		Expect(err).NotTo(HaveOccurred())
		Expect(none.Events).To(BeEmpty())
		Expect(none.Cursor).To(Equal(rest.Cursor))

		_, err = l.Read(ctx, "Q", first.Cursor, 10)
		Expect(err).To(MatchError(event.ErrCursor))
		_, err = l.Read(ctx, "P", "not-a-cursor", 10)
		Expect(err).To(MatchError(event.ErrCursor))

		By("expiring events 3 and 4")
		delete(mem.events["P"], 3)
		delete(mem.events["P"], 4)
		_, err = l.Read(ctx, "P", first.Cursor, 10)
		Expect(err).To(MatchError(event.ErrExpired))
		oldest, err := l.Read(ctx, "P", "", 10)
		Expect(err).NotTo(HaveOccurred(), "an empty cursor starts from the oldest event kept")
		Expect(oldest.Events).To(HaveExactElements(HaveField("Sequence", uint64(5))), "past the hole that 3 and 4 left")

		By("expiring an event in the middle of a page")
		Expect(l.Record(ctx, jobEvent("P", "J", 6, state.JobRunning))).To(Succeed())
		Expect(l.Record(ctx, jobEvent("P", "J", 7, state.JobRunning))).To(Succeed())
		delete(mem.events["P"], 6)
		_, err = l.Read(ctx, "P", event.Encode("P", 4), 10)
		Expect(err).To(MatchError(event.ErrExpired), "event 6 is gone between 5 and 7")
		delete(mem.events["P"], 7)

		By("expiring every event after a cursor")
		delete(mem.events["P"], 5)
		_, err = l.Read(ctx, "P", event.Encode("P", 3), 10)
		Expect(err).To(MatchError(event.ErrExpired), "event 5 was written and is gone")
		_, err = l.Read(ctx, "P", event.Encode("P", 7), 10)
		Expect(err).NotTo(HaveOccurred(), "nothing followed event 7")
	})

	It("gives up on a log that keeps moving under the write", func() {
		l.Store = &moving{memory: mem}
		Expect(l.Record(ctx, jobEvent("P", "J", 1, state.JobPending))).To(MatchError(event.ErrBusy))
	})
})

// moving is a store whose log moves on before every append.
type moving struct{ *memory }

func (m *moving) Append(context.Context, uint64, event.Event, time.Time) error { return event.ErrBusy }
