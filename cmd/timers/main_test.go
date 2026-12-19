package main

import (
	"context"
	"fmt"
	"maps"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/timers"
)

// oneJob is a job in memory, recording its transitions.
type oneJob struct {
	job.Store
	j     job.Job
	moves []string
}

func (o *oneJob) Job(context.Context, string) (job.Job, error) { return o.j, nil }

func (o *oneJob) Transition(_ context.Context, j job.Job, to state.JobState, f job.Fields) error {
	exit := ""
	if f.Finish != nil {
		exit = " exit " + f.Finish.ExitStatus
	}
	o.moves = append(o.moves, fmt.Sprintf("%s -> %s%s", j.State, to, exit))
	return nil
}

var _ = Describe("the timers function's configuration", Label(testsupport.Unit, testsupport.Req(23)), func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	env := func(kv ...string) func(string) (string, bool) {
		m := map[string]string{}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
	}

	It("names the store's table and the deadlines its consequences arm", func() {
		s, d, err := load(nil, env(config.DeadlineVar(state.TerminationGraceTimer), "30", "THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Table).To(Equal(defs.Thresh.Name))
		want := maps.Clone(config.DefaultDeadlines)
		want[state.TerminationGraceTimer] = 30 * time.Second
		Expect(d.After).To(Equal(want))
	})

	It("has a consequence for every kind armed without configuration, so none of its timers is redelivered for want of one", Label(testsupport.Req(21)), func() {
		for k := range config.DefaultDeadlines {
			Expect(consequences).To(HaveKey(k))
		}
	})

	It("has a consequence for every deadline kind, so a configured lifetime's timer is applied rather than redelivered", Label(testsupport.Req(21), testsupport.Req(23)), func() {
		for _, k := range state.TimerKinds() {
			Expect(consequences).To(HaveKey(k))
		}
		s, _, err := load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.Bucket).To(Equal(defs.Store.Name), "a build's lifetime reads its graph, which may be in the bucket")
	})

	It("refuses a deadline it can't read, before reaching anything", func() {
		_, _, err := load(nil, env(config.DeadlineVar(state.TerminationGraceTimer), "soon", "THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo"))
		Expect(err).To(MatchError(ContainSubstring("THRESH_DEADLINE_TERMINATION_GRACE_SECONDS")))
	})

	It("bounds a starved queue's wait at two scheduler timeouts unless the operator sets it, and refuses a bound that isn't positive", Label(testsupport.Req(16)), func() {
		s, _, err := load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.StarvedAfter).To(Equal(2 * defs.SchedulerTimeout))
		s, _, err = load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo", "THRESH_RECONCILE_STARVED_SECONDS", "30"))
		Expect(err).NotTo(HaveOccurred())
		Expect(s.StarvedAfter).To(Equal(30))
		_, _, err = load(nil, env("THRESH_SCHEDULING_QUEUE_URL", "http://sqs/q.fifo", "THRESH_RECONCILE_STARVED_SECONDS", "0"))
		Expect(err).To(MatchError(ContainSubstring("reconcile_starved_seconds")))
	})

	It("refuses to start without the scheduling queue, where a queue's ended backoff schedules a pass", Label(testsupport.Req(19)), func() {
		_, _, err := load(nil, env())
		Expect(err).To(MatchError(ContainSubstring("THRESH_SCHEDULING_QUEUE_URL is required")))
	})

	It("ends a canceling job its termination grace fires for, with exit -1", Label(testsupport.Req(1), testsupport.Req(22)), func(ctx SpecContext) {
		st := &oneJob{j: job.Job{ID: "j", State: state.JobCanceling, Version: 3}}
		fire := consequences[state.TerminationGraceTimer](services{Jobs: &job.Service{Store: st}})
		Expect(fire(ctx, timers.Fired{Kind: timers.Kind(state.TerminationGraceTimer), Entity: "j", Epoch: 1})).To(Succeed())
		Expect(st.moves).To(Equal([]string{"canceling -> canceled exit -1"}))
	})

	It("expires a runnable job its expiry fires for, and leaves one being provisioned or gone", Label(testsupport.Req(15)), func(ctx SpecContext) {
		f := timers.Fired{Kind: timers.Kind(state.JobExpiryTimer), Entity: "j", Epoch: 1}
		st := &oneJob{j: job.Job{ID: "j", State: state.JobRunnable, Version: 3}}
		Expect(consequences[state.JobExpiryTimer](services{Jobs: &job.Service{Store: st}})(ctx, f)).To(Succeed())
		Expect(st.moves).To(Equal([]string{"runnable -> expired"}))
		for _, s := range []state.JobState{state.JobProvisioning, state.JobAcquired, state.JobRunning, state.JobExpired, state.JobCanceled} {
			st := &oneJob{j: job.Job{ID: "j", State: s, Version: 3}}
			Expect(consequences[state.JobExpiryTimer](services{Jobs: &job.Service{Store: st}})(ctx, f)).To(Succeed())
			Expect(st.moves).To(BeEmpty(), string(s))
		}
	})

	It("ignores a job's expiry fired at an epoch it has moved past", Label(testsupport.Req(15), testsupport.Req(20)), func(ctx SpecContext) {
		st := &oneJob{j: job.Job{ID: "j", State: state.JobRunnable, Version: 3}}
		d := &timers.Dispatcher{}
		d.Register(timers.Kind(state.JobExpiryTimer), timers.Handler{
			Epoch: func(context.Context, string) (int64, error) { return 2, nil },
			Fire:  consequences[state.JobExpiryTimer](services{Jobs: &job.Service{Store: st}}),
		})
		Expect(d.Dispatch(ctx, timers.Fired{Kind: timers.Kind(state.JobExpiryTimer), Entity: "j", Epoch: 1})).To(Succeed())
		Expect(st.moves).To(BeEmpty())
		Expect(d.Dispatch(ctx, timers.Fired{Kind: timers.Kind(state.JobExpiryTimer), Entity: "j", Epoch: 2})).To(Succeed())
		Expect(st.moves).To(Equal([]string{"runnable -> expired"}))
	})

	It("moves a running job its timeout fires for to timing_out", Label(testsupport.Req(2)), func(ctx SpecContext) {
		st := &oneJob{j: job.Job{ID: "j", State: state.JobRunning, Version: 3}}
		fire := consequences[state.JobTimeoutTimer](services{Jobs: &job.Service{Store: st}})
		Expect(fire(ctx, timers.Fired{Kind: timers.Kind(state.JobTimeoutTimer), Entity: "j", Epoch: 1})).To(Succeed())
		Expect(st.moves).To(Equal([]string{"running -> timing_out"}))
	})
})
