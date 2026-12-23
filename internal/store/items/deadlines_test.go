package items_test

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/capacity"
	"github.com/steading-ai/thresh/internal/domain/job"
	"github.com/steading-ai/thresh/internal/domain/provision"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// writes records, by partition key, the deadline attributes every write
// names, and answers reads from gets.
type writes struct {
	store.API
	gets    map[string]store.Item
	touched map[string][]string
}

func (w *writes) note(key, item map[string]types.AttributeValue, names map[string]string) {
	pk := key["pk"].(*types.AttributeValueMemberS).Value
	if w.touched == nil {
		w.touched = map[string][]string{}
	}
	if _, ok := w.touched[pk]; !ok {
		w.touched[pk] = []string{}
	}
	for _, n := range names {
		if strings.HasPrefix(n, "deadline.") {
			w.touched[pk] = append(w.touched[pk], n)
		}
	}
	for n := range item {
		if strings.HasPrefix(n, "deadline.") {
			w.touched[pk] = append(w.touched[pk], n)
		}
	}
	slices.Sort(w.touched[pk])
}

func (w *writes) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: w.gets[in.Key["pk"].(*types.AttributeValueMemberS).Value]}, nil
}

func (w *writes) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	w.note(in.Key, nil, in.ExpressionAttributeNames)
	return &dynamodb.UpdateItemOutput{}, nil
}

func (w *writes) TransactWriteItems(_ context.Context, in *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	for _, it := range in.TransactItems {
		switch {
		case it.Update != nil:
			w.note(it.Update.Key, nil, it.Update.ExpressionAttributeNames)
		case it.Put != nil:
			w.note(it.Put.Item, it.Put.Item, it.Put.ExpressionAttributeNames)
		case it.ConditionCheck != nil:
			w.note(it.ConditionCheck.Key, nil, nil)
		}
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

// Each writer of a state change carries the deadlines the change arms and
// disarms in its own write, so a writer that drops them fails here.
var _ = Describe("Each transition's write", Label(testsupport.Unit, testsupport.Req(23)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	const epoch, due = ".epoch", ".due"
	of := func(k state.TimerKind, attrs ...string) []string {
		var out []string
		for _, a := range attrs {
			out = append(out, "deadline."+string(k)+a)
		}
		return out
	}

	// table arms the kinds after names, an hour ahead.
	table := func(w *writes, after ...state.TimerKind) *store.Table {
		t := store.New(w, "thresh")
		d := store.Deadlines{After: map[state.TimerKind]time.Duration{}}
		for _, k := range after {
			d.After[k] = time.Hour
		}
		t.SetDeadlines(d)
		return t
	}

	It("of a job's acquire ends its environment's acquire window in the transaction, whether or not the writer arms it", func(ctx SpecContext) {
		for _, after := range [][]state.TimerKind{{state.AcquireWindowTimer, state.AcceptedNotStartedTimer}, nil} {
			w := &writes{}
			Expect(items.Jobs{Table: table(w, after...)}.Acquire(ctx,
				job.Job{ID: "J", EnvID: "E", State: state.JobProvisioning, Version: 2}, job.Fields{AcquiredAt: time.Now()})).To(Succeed())
			window := of(state.AcquireWindowTimer, due)
			accepted := []string{}
			if after != nil {
				window = of(state.AcquireWindowTimer, due, epoch)
				accepted = of(state.AcceptedNotStartedTimer, due, epoch)
			}
			slices.Sort(window)
			slices.Sort(accepted)
			Expect(w.touched).To(HaveKeyWithValue("ENV#E", window))
			Expect(w.touched["JOB#J"]).To(ContainElements(accepted))
		}
	})

	It("of a job arms termination grace on cancel", func(ctx SpecContext) {
		w := &writes{}
		Expect(items.Jobs{Table: table(w, state.TerminationGraceTimer)}.Transition(ctx,
			job.Job{ID: "J", State: state.JobRunning, Version: 4}, state.JobCanceling, job.Fields{})).To(Succeed())
		Expect(w.touched["JOB#J"]).To(Equal(of(state.TerminationGraceTimer, due, epoch)))
	})

	It("of an agent's registration arms heartbeat loss, and of its environment's drain arms teardown grace", func(ctx SpecContext) {
		w := &writes{}
		a := items.Agents{Table: table(w, state.HeartbeatLossTimer, state.TeardownGraceTimer)}
		Expect(a.Register(ctx, agent.Env{ID: "E1", State: state.EnvBooting, Version: 3}, state.EnvBound, agent.Agent{ID: "A", EnvID: "E1"})).To(Succeed())
		Expect(w.touched["ENV#E1"]).To(Equal(of(state.HeartbeatLossTimer, due, epoch)))
		Expect(a.Transition(ctx, agent.Env{ID: "E2", State: state.EnvBound, Version: 4}, state.EnvDraining, nil)).To(Succeed())
		Expect(w.touched["ENV#E2"]).To(ContainElements(append(of(state.TeardownGraceTimer, due, epoch), of(state.HeartbeatLossTimer, due, epoch)...)))
	})

	It("of a reservation creates the environment armed, and of its end disarms it", func(ctx SpecContext) {
		w := &writes{gets: map[string]store.Item{}}
		p := items.Provisioning{Table: table(w, state.EnvLifetimeTimer)}
		global := []capacity.Key{{Scope: capacity.ScopeGlobal}}
		Expect(p.Reserve(ctx, provision.Job{ID: "J", State: state.JobRunnable, Version: 2}, provision.Env{ID: "E1", Holds: global, Spend: spending.Reserve(time.Now(), 0, spending.Expectation{})}, 0)).To(Succeed())
		Expect(w.touched["ENV#E1"]).To(Equal(of(state.EnvLifetimeTimer, due, epoch)))

		Expect(p.Transition(ctx, provision.Env{ID: "E2", State: state.EnvBound, Version: 3}, state.EnvDraining, "")).To(Succeed())
		Expect(w.touched["ENV#E2"]).NotTo(BeEmpty(), "a drain disarms the environment's heartbeat loss")

		Expect(p.End(ctx, provision.Env{ID: "E3", JobID: "J3", State: state.EnvDraining, Version: 5, Holds: global}, state.EnvTerminated)).To(Succeed())
		Expect(w.touched["ENV#E3"]).To(ContainElements(of(state.EnvLifetimeTimer, due, epoch)))
	})

	It("of a launch the backend refused arms the environment's launch retry, which configuration doesn't name, and of its firing disarms it", Label(testsupport.Req(19)), func(ctx SpecContext) {
		w := &writes{}
		p := items.Provisioning{Table: table(w)}
		env := provision.Env{ID: "E1", State: state.EnvRequested, Version: 2}
		Expect(p.Refused(ctx, env, time.Now().Add(30*time.Second))).To(Succeed())
		Expect(w.touched["ENV#E1"]).To(Equal(of(state.LaunchRetryTimer, due, epoch)))
		Expect(p.Relaunch(ctx, provision.Env{ID: "E2", State: state.EnvRequested, Version: 3})).To(Succeed())
		Expect(w.touched["ENV#E2"]).To(Equal(of(state.LaunchRetryTimer, due, epoch)))
	})

	It("of an environment leaving requested disarms its launch retry", Label(testsupport.Req(19)), func(ctx SpecContext) {
		w := &writes{}
		p := items.Provisioning{Table: table(w)}
		Expect(p.Transition(ctx, provision.Env{ID: "E1", State: state.EnvRequested, Version: 2}, state.EnvProvisioning, "i-1")).To(Succeed())
		Expect(w.touched["ENV#E1"]).To(Equal(of(state.LaunchRetryTimer, due, epoch)))
		Expect(p.Transition(ctx, provision.Env{ID: "E2", State: state.EnvRequested, Version: 2}, state.EnvDraining, "")).To(Succeed())
		Expect(w.touched["ENV#E2"]).To(ContainElements(of(state.LaunchRetryTimer, due, epoch)))
	})

	It("of a build's evaluation carries its jobs' and the build's", func(ctx SpecContext) {
		w := &writes{}
		Expect(items.Builds{Table: table(w, state.TerminationGraceTimer, state.BuildLifetimeTimer)}.Write(ctx, build.Plan{
			BuildID: "B", Build: state.Versioned[state.BuildState]{State: state.BuildRunning, Version: 3}, GraphVersion: 1,
			State: state.BuildPassed,
			Jobs:  []build.JobChange{{ID: "J", From: state.Versioned[state.JobState]{State: state.JobCanceling, Version: 6}, To: state.JobCanceled}},
		})).To(Succeed())
		Expect(w.touched["JOB#J"]).To(ContainElements(of(state.TerminationGraceTimer, due, epoch)))
		Expect(w.touched["BUILD#B"]).To(Equal(of(state.BuildLifetimeTimer, due, epoch)))
	})

	It("of a submission creates the build armed", func(ctx SpecContext) {
		pipeline, err := items.Encode(items.Pipeline{ID: "P", Slug: "app", Version: state.First, NextBuildNumber: 1})
		Expect(err).NotTo(HaveOccurred())
		w := &writes{gets: map[string]store.Item{"PIPELINE#P": pipeline}}
		_, err = items.Submissions{Table: table(w, state.BuildLifetimeTimer)}.Create(ctx, build.NewBuild{
			ID: "B", PipelineID: "P", CreatedAt: time.Now(),
			State: state.Versioned[state.BuildState]{State: state.BuildScheduled, Version: state.First},
			Graph: &dag.Graph{},
		}, func(uint64) (idempotency.Write, error) { return nil, nil })
		Expect(err).NotTo(HaveOccurred())
		Expect(w.touched["BUILD#B"]).To(Equal(of(state.BuildLifetimeTimer, due, epoch)))
	})
})
