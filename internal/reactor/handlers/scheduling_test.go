package handlers_test

import (
	"context"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/reactor"
	"github.com/steading-ai/thresh/internal/reactor/handlers"
	"github.com/steading-ai/thresh/internal/scheduler"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// passes records the passes enqueued, with their deduplication IDs.
type passes struct {
	mu    sync.Mutex
	queue []string
	dedup map[string]bool
}

func (p *passes) Enqueue(_ context.Context, q, dedup string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.dedup[dedup] {
		return nil
	}
	p.dedup[dedup] = true
	p.queue = append(p.queue, q)
	return nil
}

type waiting []string

func (w waiting) Waiting(context.Context) ([]string, error) { return w, nil }

var _ = Describe("the scheduling triggers", Label(testsupport.Unit, testsupport.Req(17)), func() {
	var (
		reg *reactor.Registry
		p   *passes
	)
	setup := func(w ...string) {
		reg = &reactor.Registry{}
		p = &passes{dedup: map[string]bool{}}
		handlers.Scheduling(reg, p, waiting(w))
	}
	dispatch := func(ctx context.Context, c reactor.Change) {
		GinkgoHelper()
		Expect(reg.Dispatch(ctx, c)).To(Succeed())
	}
	job := func(seq string, from, to state.JobState) reactor.Change {
		c := reactor.Change{
			Entity: reactor.EntityJob, Key: reactor.Key{PK: "JOB#j", SK: "JOB"}, Sequence: seq,
			New: provision.Job{ID: "j", QueueID: "q1", State: to},
		}
		if from != "" {
			c.Old = provision.Job{ID: "j", QueueID: "q1", State: from}
		}
		return c
	}
	env := func(seq string, from, to state.EnvState) reactor.Change {
		return reactor.Change{
			Entity: reactor.EntityEnvironment, Key: reactor.Key{PK: "ENV#e", SK: "ENV"}, Sequence: seq,
			Old: provision.Env{ID: "e", QueueID: "q1", State: from}, New: provision.Env{ID: "e", QueueID: "q1", State: to},
		}
	}

	It("enqueues a pass for a job's queue when it becomes runnable, once however often its record is delivered", func(ctx SpecContext) {
		setup()
		dispatch(ctx, job("1", state.JobLimiting, state.JobRunnable))
		dispatch(ctx, job("1", state.JobLimiting, state.JobRunnable))
		dispatch(ctx, job("2", state.JobRunnable, state.JobRunnable))
		dispatch(ctx, job("3", state.JobRunnable, state.JobProvisioning))
		Expect(p.queue).To(Equal([]string{"q1"}))
		dispatch(ctx, job("4", state.JobProvisioning, state.JobRunnable))
		Expect(p.queue).To(Equal([]string{"q1", "q1"}), "a job returned to runnable is a new trigger")
	})

	It("offers the capacity an environment released to its queue and to every queue a limit turned away", Label(testsupport.Req(11), testsupport.Req(12)), func(ctx SpecContext) {
		setup("q2", "q3")
		dispatch(ctx, env("1", state.EnvBound, state.EnvDraining))
		Expect(p.queue).To(BeEmpty())
		dispatch(ctx, env("2", state.EnvDraining, state.EnvTerminated))
		Expect(p.queue).To(Equal([]string{"q1", "q2", "q3"}), "the environment's own queue, whether or not it waits, and every waiting queue")
	})

	It("enqueues a pass for a queue when it is created and when its limit changes", Label(testsupport.Req(13)), func(ctx SpecContext) {
		setup()
		q := func(seq string, old *config.Queue, cur config.Queue) reactor.Change {
			c := reactor.Change{Entity: reactor.EntityQueue, Key: reactor.Key{PK: "QUEUE#q3", SK: "QUEUE"}, Sequence: seq, New: cur}
			if old != nil {
				c.Old = *old
			}
			return c
		}
		v1 := config.Queue{ID: "q3", Key: "k", Limit: 1}
		v2 := v1
		v2.Key = "renamed"
		v3 := v2
		v3.Limit = 2
		dispatch(ctx, q("1", nil, v1))
		dispatch(ctx, q("2", &v1, v2))
		dispatch(ctx, q("3", &v2, v3))
		Expect(p.queue).To(Equal([]string{"q3", "q3"}))
	})

	It("enqueues a pass for every waiting queue when a pipeline's limit changes", Label(testsupport.Req(13)), func(ctx SpecContext) {
		setup("q1", "q2")
		old := config.Pipeline{ID: "p", Limit: 1}
		cur := old
		cur.Limit = 3
		dispatch(ctx, reactor.Change{Entity: reactor.EntityPipeline, Key: reactor.Key{PK: "PIPELINE#p", SK: "PIPELINE"}, Sequence: "1", Old: old, New: cur})
		Expect(p.queue).To(Equal([]string{"q1", "q2"}))
	})

	Describe("the global limits", Label(testsupport.Req(12)), func() {
		global := func(seq string, old *capacity.Global, cur capacity.Global) reactor.Change {
			c := reactor.Change{Entity: reactor.EntityCapacity, Key: reactor.Key{PK: "CAPACITY#GLOBAL", SK: "COUNTER"}, Sequence: seq, New: cur}
			if old != nil {
				c.Old = *old
			}
			return c
		}
		org := func(seq string, old *config.OrgConfig, cur config.OrgConfig) reactor.Change {
			c := reactor.Change{Entity: reactor.EntityOrgConfig, Key: reactor.Key{PK: "ORG", SK: "CONFIG"}, Sequence: seq, New: cur}
			if old != nil {
				c.Old = *old
			}
			return c
		}

		It("enqueues a pass for every waiting queue when the environment limit rises, once however often its record is delivered", func(ctx SpecContext) {
			setup("q1", "q2")
			was := capacity.Global{InUse: 10, Limit: 10}
			dispatch(ctx, global("1", &was, capacity.Global{InUse: 10, Limit: 50}))
			dispatch(ctx, global("1", &was, capacity.Global{InUse: 10, Limit: 50}))
			Expect(p.queue).To(Equal([]string{"q1", "q2"}))
		})

		It("counts a first limit as raised, since no limit admits nothing", func(ctx SpecContext) {
			setup("q1")
			dispatch(ctx, global("1", nil, capacity.Global{Limit: 1}))
			was := capacity.Global{InUse: 0}
			dispatch(ctx, global("2", &was, capacity.Global{Limit: 2}))
			Expect(p.queue).To(Equal([]string{"q1", "q1"}))
		})

		It("enqueues nothing when the environment limit falls, or a reservation or release changes only in_use", func(ctx SpecContext) {
			setup("q1", "q2")
			was := capacity.Global{InUse: 3, Limit: 10}
			dispatch(ctx, global("1", &was, capacity.Global{InUse: 3, Limit: 5}))
			dispatch(ctx, global("2", &was, capacity.Global{InUse: 4, Limit: 10}))
			dispatch(ctx, global("3", &was, capacity.Global{InUse: 2, Limit: 10}))
			Expect(p.queue).To(BeEmpty())
		})

		It("enqueues a pass for every waiting queue when the spending limit rises or is removed, and none when it falls or is first set", func(ctx SpecContext) {
			setup("q1", "q2")
			limited := config.OrgConfig{SpendingMicros: new(int64(100)), Version: 1}
			dispatch(ctx, org("1", nil, limited))
			dispatch(ctx, org("2", &limited, config.OrgConfig{SpendingMicros: new(int64(50)), Version: 2}))
			unlimited := config.OrgConfig{Version: 2}
			dispatch(ctx, org("3", &unlimited, config.OrgConfig{SpendingMicros: new(int64(10)), Version: 3}))
			Expect(p.queue).To(BeEmpty())
			dispatch(ctx, org("4", &limited, config.OrgConfig{SpendingMicros: new(int64(200)), Version: 2}))
			dispatch(ctx, org("4", &limited, config.OrgConfig{SpendingMicros: new(int64(200)), Version: 2}))
			Expect(p.queue).To(Equal([]string{"q1", "q2"}))
			dispatch(ctx, org("5", &limited, unlimited))
			Expect(p.queue).To(Equal([]string{"q1", "q2", "q1", "q2"}))
			zero := config.OrgConfig{SpendingMicros: new(int64(0)), Version: 4}
			dispatch(ctx, org("6", &limited, zero))
			Expect(p.queue).To(HaveLen(4), "a limit of 0 is lower, not none")
			dispatch(ctx, org("7", &zero, config.OrgConfig{SpendingMicros: new(int64(1)), Version: 5}))
			Expect(p.queue).To(HaveLen(6), "any limit above 0 is higher")
			dispatch(ctx, org("8", &zero, config.OrgConfig{Version: 6}))
			Expect(p.queue).To(HaveLen(8), "clearing a limit of 0 raises it")
		})
	})

	It("derives each pass's deduplication ID from the record and the queue", func() {
		Expect(scheduler.Dedup("JOB#j", "JOB", "1", "q1")).NotTo(Equal(scheduler.Dedup("JOB#j", "JOB", "2", "q1")))
		Expect(scheduler.Dedup("JOB#j", "JOB", "1", "q1")).NotTo(Equal(scheduler.Dedup("JOB#j", "JOB", "1", "q2")))
		Expect(len(scheduler.Dedup("x"))).To(BeNumerically("<=", 128))
	})
})

var _ = Describe("the activity handler", Label(testsupport.Unit, testsupport.Req(17), testsupport.Req(23)), func() {
	It("enqueues an activity check, deduplicated by the record, for each shard record whose count changed", func(ctx SpecContext) {
		p := &passes{dedup: map[string]bool{}}
		reg := &reactor.Registry{}
		handlers.Activity(reg, p)
		shard := func(seq string, old *int, cur int) reactor.Change {
			c := reactor.Change{Entity: reactor.EntityActivity, Key: reactor.Key{PK: "ACTIVITY#3", SK: "COUNTER"}, Sequence: seq, New: cur}
			if old != nil {
				c.Old = *old
			}
			return c
		}
		dispatch := func(c reactor.Change) {
			GinkgoHelper()
			Expect(reg.Dispatch(ctx, c)).To(Succeed())
		}
		one, two := 1, 2
		dispatch(shard("1", nil, 1))
		dispatch(shard("1", nil, 1))
		dispatch(shard("2", &one, 2))
		dispatch(shard("3", &two, 2))
		Expect(p.queue).To(Equal([]string{scheduler.ActivityGroup, scheduler.ActivityGroup}))
	})
})
