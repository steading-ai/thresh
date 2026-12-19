package event_test

import (
	"context"
	"errors"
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

// memory is an event.Store in memory, whose AppendBatch checks its
// conditions as the store's transaction does.
type memory struct {
	mu       sync.Mutex
	last     map[string]uint64
	events   map[string]map[uint64]event.Event
	subjects map[string]map[event.Subject]state.Version
	// expires holds each event's expiry.
	expires map[uint64]time.Time
	// appends counts the calls of AppendBatch.
	appends int
}

func newMemory() *memory {
	return &memory{
		last: map[string]uint64{}, events: map[string]map[uint64]event.Event{},
		subjects: map[string]map[event.Subject]state.Version{}, expires: map[uint64]time.Time{},
	}
}

func (m *memory) Last(_ context.Context, pipelineID string) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last[pipelineID], nil
}

func (m *memory) Latest(_ context.Context, pipelineID string, es []event.Event) (map[event.Subject]state.Version, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[event.Subject]state.Version{}
	for _, e := range es {
		if v, ok := m.subjects[pipelineID][e.Subject()]; ok {
			out[e.Subject()] = v
		}
	}
	return out, nil
}

func (m *memory) AppendBatch(_ context.Context, last uint64, es []event.Event, expires time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.appends++
	p := es[0].PipelineID
	if m.last[p] != last {
		return event.ErrBusy
	}
	for _, e := range es {
		if v, ok := m.subjects[p][e.Subject()]; ok && v >= e.Version {
			return event.ErrExists
		}
	}
	if m.events[p] == nil {
		m.events[p] = map[uint64]event.Event{}
		m.subjects[p] = map[event.Subject]state.Version{}
	}
	for i, e := range es {
		Expect(e.Sequence).To(Equal(last + uint64(i) + 1))
		m.events[p][e.Sequence] = e
		m.subjects[p][e.Subject()] = e.Version
		m.expires[e.Sequence] = expires
	}
	m.last[p] = last + uint64(len(es))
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
		l = &event.Log{Store: mem, Now: func() time.Time { return t0 }}
	})

	record := func(e event.Event) error {
		_, _, err := l.Append(ctx, e.PipelineID, []event.Event{e})
		return err
	}

	jobEvent := func(pipeline, job string, v state.Version, st state.JobState) event.Event {
		return event.Event{PipelineID: pipeline, BuildID: "B", Kind: event.KindJob, SubjectID: job, State: string(st), Version: v, OccurredAt: t0}
	}

	It("numbers a pipeline's events from 1, logs a repeated change once, and expires them after the retention", func() {
		Expect(record(jobEvent("P", "J1", 1, state.JobPending))).To(Succeed())
		Expect(record(jobEvent("P", "J1", 2, state.JobRunnable))).To(Succeed())
		Expect(record(jobEvent("P", "J1", 2, state.JobRunnable))).To(Succeed())
		Expect(record(jobEvent("Q", "J2", 1, state.JobPending))).To(Succeed())
		Expect(mem.last).To(Equal(map[string]uint64{"P": 2, "Q": 1}))
		Expect(mem.expires[1]).To(Equal(t0.Add(event.Retention)))
		_, _, err := l.Append(ctx, "P", []event.Event{{PipelineID: "Q", Kind: event.KindJob, SubjectID: "J3", Version: 1}})
		Expect(err).To(MatchError(ContainSubstring("not of P's log")))
	})

	It("appends a batch in one write, numbered on from the log's last event, dropping repeats and reporting stale events", func() {
		Expect(record(jobEvent("P", "J1", 2, state.JobRunnable))).To(Succeed())
		appended, stale, err := l.Append(ctx, "P", []event.Event{
			jobEvent("P", "J1", 2, state.JobRunnable),
			jobEvent("P", "J1", 1, state.JobPending),
			jobEvent("P", "J2", 1, state.JobPending),
			jobEvent("P", "J1", 3, state.JobRunning),
			jobEvent("P", "J2", 1, state.JobPending),
			jobEvent("P", "J2", 3, state.JobRunning),
			jobEvent("P", "J2", 2, state.JobRunnable),
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(mem.appends).To(Equal(2), "one write for the batch")
		Expect(appended).To(HaveExactElements(
			And(HaveField("SubjectID", "J2"), HaveField("Version", state.Version(1)), HaveField("Sequence", uint64(2))),
			And(HaveField("SubjectID", "J1"), HaveField("Version", state.Version(3)), HaveField("Sequence", uint64(3))),
			And(HaveField("SubjectID", "J2"), HaveField("Version", state.Version(3)), HaveField("Sequence", uint64(4))),
		))
		Expect(stale).To(HaveExactElements(
			And(HaveField("SubjectID", "J1"), HaveField("Version", state.Version(1))),
			And(HaveField("SubjectID", "J2"), HaveField("Version", state.Version(2))),
		), "each arrived after a newer event of its subject")
		Expect(mem.last["P"]).To(Equal(uint64(4)))

		By("writing nothing for a batch of repeats")
		appended, stale, err = l.Append(ctx, "P", []event.Event{jobEvent("P", "J2", 3, state.JobRunning)})
		Expect(err).NotTo(HaveOccurred())
		Expect(appended).To(BeEmpty())
		Expect(stale).To(BeEmpty())
		Expect(mem.appends).To(Equal(2))
	})

	It("numbers events appended by writers at once without a gap or a repeat, each change once", func() {
		var wg sync.WaitGroup
		for i := range 40 {
			for range 2 {
				wg.Go(func() {
					defer GinkgoRecover()
					var err error
					for range 100 {
						if err = record(jobEvent("P", fmt.Sprintf("J%d", i), 1, state.JobPending)); !errors.Is(err, event.ErrBusy) {
							break
						}
					}
					Expect(err).NotTo(HaveOccurred())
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

	It("encodes an event for the writer and decodes it back, without its sequence", func() {
		e := jobEvent("P", "J1", 4, state.JobRunning)
		e.Sequence = 9
		b, err := event.Marshal(e)
		Expect(err).NotTo(HaveOccurred())
		got, err := event.Unmarshal(b)
		Expect(err).NotTo(HaveOccurred())
		e.Sequence = 0
		Expect(got).To(Equal(e))
		_, err = event.Unmarshal([]byte(`{"kind":"job"}`))
		Expect(err).To(HaveOccurred())
	})

	It("reads on from a cursor, refuses another log's cursor, and refuses a cursor whose next events expired", func() {
		for v := range state.Version(5) {
			Expect(record(jobEvent("P", "J", v+1, state.JobRunning))).To(Succeed())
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
		Expect(record(jobEvent("P", "J", 6, state.JobRunning))).To(Succeed())
		Expect(record(jobEvent("P", "J", 7, state.JobRunning))).To(Succeed())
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

	It("tries again when another writer moves the log, and gives up on one that keeps moving", func() {
		l.Store = &moving{memory: mem, busy: 2}
		Expect(record(jobEvent("P", "J", 1, state.JobPending))).To(Succeed())
		Expect(mem.last["P"]).To(Equal(uint64(1)))

		l.Store = &moving{memory: mem, busy: 3}
		Expect(record(jobEvent("P", "J", 2, state.JobPending))).To(MatchError(event.ErrBusy))
	})
})

// moving is a store whose log another writer moves on before the first
// busy appends.
type moving struct {
	*memory
	busy int
}

func (m *moving) AppendBatch(ctx context.Context, last uint64, es []event.Event, expires time.Time) error {
	if m.busy > 0 {
		m.busy--
		return event.ErrBusy
	}
	return m.memory.AppendBatch(ctx, last, es, expires)
}
