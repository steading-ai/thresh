package store_test

import (
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/expression"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// actions renders an update expression as "ACTION name[=value]" lines,
// with its placeholders replaced, so a spec can read what it writes.
func actions(in *dynamodb.UpdateItemInput) []string {
	var out []string
	for _, section := range strings.Split(*in.UpdateExpression, "\n") {
		action, rest, _ := strings.Cut(strings.TrimSpace(section), " ")
		for _, clause := range strings.Split(rest, ",") {
			clause = strings.TrimSpace(clause)
			if clause == "" {
				continue
			}
			var name, value string
			switch action {
			case "SET":
				n, v, _ := strings.Cut(clause, " = ")
				name, value = n, v
			case "ADD":
				name, value, _ = strings.Cut(clause, " ")
			default:
				name = clause
			}
			line := action + " " + in.ExpressionAttributeNames[name]
			if value != "" {
				switch v := in.ExpressionAttributeValues[value].(type) {
				case *types.AttributeValueMemberN:
					line += "=" + v.Value
				case *types.AttributeValueMemberS:
					line += "=" + v.Value
				}
			}
			out = append(out, line)
		}
	}
	return out
}

// actionsOf renders u as actions does a write's.
func actionsOf(u expression.UpdateBuilder) []string {
	expr, err := expression.NewBuilder().WithUpdate(u).Build()
	Expect(err).NotTo(HaveOccurred())
	return actions(&dynamodb.UpdateItemInput{UpdateExpression: expr.Update(), ExpressionAttributeNames: expr.Names(), ExpressionAttributeValues: expr.Values()})
}

var _ = Describe("A transition's deadlines", Label(testsupport.Unit, testsupport.Req(23)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	now := time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC)

	// written applies a job's move from one state to another through a
	// table that arms only termination grace, after 30 s, and returns what
	// the write sets, adds and removes.
	written := func(ctx SpecContext, from, to state.JobState) []string {
		GinkgoHelper()
		var got []string
		api := &fakeAPI{update: func(in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
			got = actions(in)
			return &dynamodb.UpdateItemOutput{}, nil
		}}
		t := store.New(api, "t")
		t.SetDeadlines(store.Deadlines{
			After: map[state.TimerKind]time.Duration{state.TerminationGraceTimer: 30 * time.Second},
			Now:   func() time.Time { return now },
		})
		_, err := t.Transition(ctx, jobKey(1), 4, func(m *store.Mutation) {
			m.Update = t.Deadlines(setState(string(to)), state.EntityJob, state.Job.Timers(from, to))
		})
		Expect(err).NotTo(HaveOccurred())
		return got
	}

	It("arms a configured kind: its epoch moves on and its due time is set", func(ctx SpecContext) {
		Expect(written(ctx, state.JobRunning, state.JobCanceling)).To(ConsistOf(
			"SET state=canceling", "SET version=5",
			"ADD deadline.termination_grace.epoch=1",
			"SET deadline.termination_grace.due=2026-12-04T09:00:30.000Z",
			// The job's timeout may still be armed, at a due time the move
			// doesn't know, so next_due is the write's own time.
			"SET next_due=2026-12-04T09:00:00.000Z",
			"SET due_pk="+store.DuePartition("2026-12-04T09:00:00.000Z"),
		))
	})

	It("disarms a configured kind: its epoch moves on and its due time is removed", func(ctx SpecContext) {
		Expect(written(ctx, state.JobCanceling, state.JobCanceled)).To(ConsistOf(
			"SET state=canceled", "SET version=5",
			"ADD deadline.termination_grace.epoch=1",
			"REMOVE deadline.termination_grace.due",
			// The job's timeout takes its duration from the job, so it is
			// always configured.
			"ADD deadline.job_timeout.epoch=1",
			"REMOVE deadline.job_timeout.due",
			// The job's other kinds, not configured here, only lose a due
			// time a writer configured with them may have set.
			"REMOVE deadline.accepted_not_started.due",
			"REMOVE deadline.job_expiry.due",
			// Nothing stays armed, so the due index drops the job.
			"REMOVE next_due",
			"REMOVE due_pk",
		))
	})

	It("arms a kind whose duration is the item's own at the due time the writer gives, and not at all without one", func() {
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.JobTimeoutTimer: time.Hour}})
		start := state.Job.Timers(state.JobAcquired, state.JobRunning)
		Expect(actionsOf(t.DeadlinesAt(setState("running"), state.EntityJob, start,
			map[state.TimerKind]time.Time{state.JobTimeoutTimer: now.Add(time.Minute)}))).To(ContainElements(
			"ADD deadline.job_timeout.epoch=1", "SET deadline.job_timeout.due=2026-12-04T09:01:00.000Z",
		))
		Expect(actionsOf(t.DeadlinesAt(setState("running"), state.EntityJob, start, nil))).NotTo(ContainElement(ContainSubstring("job_timeout")),
			"a configured duration doesn't arm it")
	})

	It("arms a job's expiry its duration after the job's creation, not after becoming runnable", Label(testsupport.Req(15)), func() {
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.JobExpiryTimer: 2 * time.Minute}, Now: func() time.Time { return now }})
		ready := state.Job.Timers(state.JobWaiting, state.JobRunnable)
		created := now.Add(-90 * time.Second)
		Expect(actionsOf(t.DeadlinesAt(setState("runnable"), state.EntityJob, ready,
			map[state.TimerKind]time.Time{state.JobExpiryTimer: created}))).To(ContainElements(
			"ADD deadline.job_expiry.epoch=1", "SET deadline.job_expiry.due=2026-12-04T09:00:30.000Z",
		))
		Expect(actionsOf(t.DeadlinesAt(setState("runnable"), state.EntityJob, ready, nil))).To(ContainElement(
			"SET deadline.job_expiry.due=2026-12-04T09:02:00.000Z"), "with no creation time it counts from the transition")
		Expect(actionsOf(t.DeadlinesAt(setState("running"), state.EntityJob, state.Job.Timers(state.JobAcquired, state.JobRunning),
			map[state.TimerKind]time.Time{state.JobTimeoutTimer: now}))).To(ContainElement("SET deadline.job_timeout.due=2026-12-04T09:00:00.000Z"),
			"a creation time is no due time")
	})

	It("arms nothing, and only removes the due time it disarms, for a kind with no configured duration", func(ctx SpecContext) {
		// Acquired to running arms the job timeout and disarms
		// accepted-not-started, neither of them configured.
		Expect(written(ctx, state.JobAcquired, state.JobRunning)).To(ConsistOf("SET state=running", "SET version=5", "REMOVE deadline.accepted_not_started.due",
			"REMOVE next_due", "REMOVE due_pk"))
	})

	It("leaves out another entity's kinds, which that entity's write carries", func() {
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.AcquireWindowTimer: time.Minute}})
		// A job's acquire disarms its own job expiry and its environment's
		// acquire window; neither write carries the other's.
		acquire := state.Job.Timers(state.JobProvisioning, state.JobAcquired)
		Expect(actionsOf(t.Deadlines(setState("acquired"), state.EntityJob, acquire))).NotTo(ContainElement(ContainSubstring("acquire_window")))
		Expect(actionsOf(t.Deadlines(setState("acquired"), state.EntityEnvironment, acquire))).NotTo(ContainElement(ContainSubstring("job_expiry")))
		Expect(actionsOf(t.Deadlines(setState("acquired"), state.EntityEnvironment, acquire))).To(ContainElement("REMOVE deadline.acquire_window.due"))
	})

	It("are armed on a new item at epoch 1", func() {
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{
			After: map[state.TimerKind]time.Duration{state.EnvLifetimeTimer: time.Hour},
			Now:   func() time.Time { return now },
		})
		it := store.Item{}
		t.CreateDeadlines(it, state.EntityEnvironment, state.Env.CreateTimers())
		Expect(it).To(Equal(store.Item{
			"deadline.env_lifetime.epoch": &types.AttributeValueMemberN{Value: "1"},
			"deadline.env_lifetime.due":   &types.AttributeValueMemberS{Value: "2026-12-04T10:00:00.000Z"},
			"next_due":                    &types.AttributeValueMemberS{Value: "2026-12-04T10:00:00.000Z"},
			"due_pk":                      &types.AttributeValueMemberS{Value: store.DuePartition("2026-12-04T10:00:00.000Z")},
		}))
	})

	It("sets next_due to the earliest due time a move arms when it knows every due time the item keeps", Label(testsupport.Req(21)), func() {
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.AcquireWindowTimer: 5 * time.Minute, state.EnvLifetimeTimer: time.Hour}, Now: func() time.Time { return now }})
		it := store.Item{}
		t.CreateDeadlines(it, state.EntityEnvironment, state.Env.CreateTimers())
		Expect(it).To(HaveKeyWithValue("next_due", &types.AttributeValueMemberS{Value: "2026-12-04T09:05:00.000Z"}), "the earlier of the two")

		t.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.JobExpiryTimer: 2 * time.Minute}, Now: func() time.Time { return now }})
		Expect(actionsOf(t.Deadlines(setState("runnable"), state.EntityJob, state.Job.Timers(state.JobWaiting, state.JobRunnable)))).To(ContainElements(
			"SET next_due=2026-12-04T09:02:00.000Z", "SET due_pk="+store.DuePartition("2026-12-04T09:02:00.000Z"),
		))
	})

	It("leaves next_due when a write only disarms while the item may keep another kind armed, or renews a kind later", Label(testsupport.Req(21)), func() {
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{After: map[state.TimerKind]time.Duration{state.AcquireWindowTimer: time.Minute, state.EnvLifetimeTimer: time.Hour, state.HeartbeatLossTimer: time.Minute}})
		// A job's acquire ends its environment's acquire window; the
		// environment's lifetime stays armed.
		Expect(actionsOf(t.Deadlines(setState("acquired"), state.EntityEnvironment, state.Job.Timers(state.JobProvisioning, state.JobAcquired)))).NotTo(
			ContainElement(Or(ContainSubstring("next_due"), ContainSubstring("due_pk"))))
		renewed, ok := t.Rearm(expression.Set(expression.Name("heartbeat_at"), expression.Value("x")), state.HeartbeatLossTimer)
		Expect(ok).To(BeTrue())
		Expect(actionsOf(renewed)).NotTo(ContainElement(ContainSubstring("next_due")))
	})

	It("sets next_due to the earlier of now and the due time when a write arms a kind again at a time it gives", Label(testsupport.Req(21)), func() {
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{Now: func() time.Time { return now }})
		Expect(actionsOf(t.ArmAt(setState("running"), state.JobTimeoutTimer, now.Add(time.Minute)))).To(ContainElements(
			"SET deadline.job_timeout.due=2026-12-04T09:01:00.000Z", "SET next_due=2026-12-04T09:00:00.000Z",
		))
		Expect(actionsOf(t.ArmAt(setState("running"), state.JobTimeoutTimer, now.Add(-time.Minute)))).To(ContainElement(
			"SET next_due=2026-12-04T08:59:00.000Z"), "a timeout cut below the time the job has run is due already")
	})

	It("never sets next_due later than a due time the same write arms, or than the write's own time when a kind may stay armed unseen, on any move", Label(testsupport.Req(21)), func() {
		after := map[state.TimerKind]time.Duration{}
		for _, k := range state.TimerKinds() {
			if !k.OwnDuration() {
				after[k] = time.Minute
			}
		}
		t := store.New(&fakeAPI{}, "t")
		t.SetDeadlines(store.Deadlines{After: after, Now: func() time.Time { return now }})
		// Kinds counted from creation, and the job's own timeout, fall due
		// before the write.
		at := map[state.TimerKind]time.Time{state.JobTimeoutTimer: now.Add(-time.Hour), state.JobExpiryTimer: now.Add(-time.Hour), state.BuildLifetimeTimer: now.Add(-time.Hour)}
		entities := map[string]state.Entity{"build": state.EntityBuild, "job": state.EntityJob, "environment": state.EntityEnvironment}
		timersOf := map[string]func(from, to string) state.Timers{
			"build":       func(f, t string) state.Timers { return state.Build.Timers(state.BuildState(f), state.BuildState(t)) },
			"job":         func(f, t string) state.Timers { return state.Job.Timers(state.JobState(f), state.JobState(t)) },
			"environment": func(f, t string) state.Timers { return state.Env.Timers(state.EnvState(f), state.EnvState(t)) },
		}
		checked := 0
		for _, d := range state.Machines() {
			for _, tr := range d.Transitions {
				if tr.To == "" || tr.To == tr.From {
					continue
				}
				tm := timersOf[d.Name](tr.From, tr.To)
				var next string
				var armed []string
				for _, line := range actionsOf(t.DeadlinesAt(setState(tr.To), entities[d.Name], tm, at)) {
					switch {
					case strings.HasPrefix(line, "SET next_due="):
						next = strings.TrimPrefix(line, "SET next_due=")
					case strings.HasPrefix(line, "SET deadline.") && strings.Contains(line, ".due="):
						_, v, _ := strings.Cut(line, "=")
						armed = append(armed, v)
					}
				}
				move := d.Name + " " + tr.From + " to " + tr.To
				if len(armed) == 0 {
					Expect(next).To(BeEmpty(), move)
					continue
				}
				checked++
				Expect(next).NotTo(BeEmpty(), move)
				for _, a := range armed {
					Expect(next <= a).To(BeTrue(), "%s: next_due %s after %s", move, next, a)
				}
				if len(tm.Held) > 0 {
					Expect(next <= store.Due(now)).To(BeTrue(), "%s: next_due %s after the write", move, next)
				}
			}
		}
		Expect(checked).To(BeNumerically(">", 5))
	})
})
