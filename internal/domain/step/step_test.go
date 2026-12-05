package step_test

import (
	"context"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/step"
	"github.com/steading-ai/thresh/internal/domain/step/steptest"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// command is a command step's definition.
func command(key, label string) pipeline.Step {
	return pipeline.Step{Kind: pipeline.KindCommand, Key: key, Label: label, Command: &pipeline.Command{Command: "make test"}}
}

var _ = Describe("A job's steps", Label(testsupport.Unit, testsupport.Req(25)), func() {
	var (
		ctx   context.Context
		store *steptest.Store
		svc   *step.Service
		me    step.Caller
	)

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		store = steptest.NewStore()
		store.AddJob(step.Job{ID: "j1", BuildID: "A"}, "env-1")
		store.AddJob(step.Job{ID: "j2", BuildID: "B"}, "")
		store.AddStep("A", "s1", command("build-step", "Build"), build.Job{ID: "j1", StepID: "s1", State: state.JobRunning})
		store.AddStep("B", "s9", command("build-step", "Theirs"), build.Job{ID: "j2", StepID: "s9", State: state.JobRunning})
		svc = &step.Service{Store: store, Receipts: store, Now: func() time.Time { return time.Unix(0, 0) }}
		me = step.Caller{JobID: "j1"}
	})

	Describe("naming a step (Q-011-09)", Label(testsupport.Op("step.export")), func() {
		It("resolves a step ID, then a key, within the caller's own build, with or without build_id", func() {
			for _, ref := range []step.Ref{{IDOrKey: "s1"}, {IDOrKey: "build-step"}, {IDOrKey: "build-step", BuildID: "A"}} {
				st, err := svc.Resolve(ctx, me, ref)
				Expect(err).NotTo(HaveOccurred(), "%+v", ref)
				Expect(st.ID).To(Equal("s1"))
			}
			st, err := svc.Resolve(ctx, step.Caller{EnvID: "env-1"}, step.Ref{IDOrKey: "build-step"})
			Expect(err).NotTo(HaveOccurred(), "an agent access token reaches its job's build")
			Expect(st.ID).To(Equal("s1"))
		})

		DescribeTable("refuses what the caller can't reach, alike whether it exists",
			func(c step.Caller, ref step.Ref) {
				_, err := svc.Resolve(ctx, c, ref)
				Expect(err).To(MatchError(step.ErrForbidden))
			},
			Entry("another build's step by ID", step.Caller{JobID: "j1"}, step.Ref{IDOrKey: "s9"}),
			Entry("another build named by build_id", step.Caller{JobID: "j1"}, step.Ref{IDOrKey: "build-step", BuildID: "B"}),
			Entry("a step no build has", step.Caller{JobID: "j1"}, step.Ref{IDOrKey: "nope"}),
			Entry("no step at all", step.Caller{JobID: "j1"}, step.Ref{}),
			Entry("a job that doesn't exist", step.Caller{JobID: "gone"}, step.Ref{IDOrKey: "s1"}),
			Entry("an environment holding no job", step.Caller{EnvID: "env-x"}, step.Ref{IDOrKey: "s1"}),
		)

		It("refuses a key several steps share, asking for an ID", func() {
			store.AddStep("A", "s2", command("build-step", "Again"))
			_, err := svc.Resolve(ctx, me, step.Ref{IDOrKey: "build-step"})
			Expect(err).To(MatchError(step.ErrInvalid))
			Expect(err.Error()).To(ContainSubstring("names 2 steps; name one by its ID"))
		})

		It("reaches only its own build to cancel it", func() {
			Expect(svc.Reach(ctx, me, "A")).To(Succeed())
			Expect(svc.Reach(ctx, me, "B")).To(MatchError(step.ErrForbidden))
		})
	})

	Describe("step.export (Q-011-10)", Label(testsupport.Op("step.export")), func() {
		export := func(attribute, format string) (string, error) {
			return svc.Export(ctx, me, step.Ref{IDOrKey: "build-step"}, attribute, format)
		}

		It("renders a scalar as text, and as JSON with --format json", func() {
			Expect(export("label", "")).To(Equal("Build"))
			Expect(export("key", "")).To(Equal("build-step"))
			Expect(export("type", "")).To(Equal("command"))
			Expect(export("command", "")).To(Equal("make test"))
			Expect(export("parallelism", "")).To(Equal("1"))
			Expect(export("label", "json")).To(Equal(`"Build"`))
			Expect(export("if", "")).To(Equal(""), "an attribute the step doesn't set")
		})

		It("renders a list or an object only as JSON", func() {
			def := command("build-step", "Build")
			def.Env = map[string]string{"A": "1"}
			def.Raw = map[string]any{"notify": []any{map[string]any{"slack": "#ci"}}}
			store.SetDef("A", "s1", def)
			Expect(export("env", "json")).To(Equal(`{"A":"1"}`))
			Expect(export("notify", "json")).To(Equal(`[{"slack":"#ci"}]`))
			_, err := export("env", "")
			Expect(err).To(MatchError(step.ErrInvalid))
			Expect(err.Error()).To(ContainSubstring(`attribute "env" is a list or an object; pass --format json`))
		})

		It("renders the whole step only as JSON, leaving out what it doesn't set", func() {
			out, err := export("", "json")
			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(MatchJSON(`{"id":"s1","command":"make test","key":"build-step","label":"Build","parallelism":1,"priority":0,"state":"running","type":"command"}`))
			_, err = export("", "")
			Expect(err).To(MatchError(step.ErrInvalid))
		})

		It("refuses an attribute it doesn't read, naming it, and a format other than json", func() {
			_, err := export("nonsense", "")
			Expect(err).To(MatchError(step.ErrInvalid))
			Expect(err.Error()).To(ContainSubstring(`attribute "nonsense"`))
			_, err = export("label", "yaml")
			Expect(err).To(MatchError(step.ErrInvalid))
			Expect(err.Error()).To(ContainSubstring(`format "yaml"`))
		})

		DescribeTable("derives state and outcome from the step's jobs",
			func(jobs []build.Job, wantState, wantOutcome string) {
				store.AddStep("A", "s3", command("k3", "x"), jobs...)
				ref := step.Ref{IDOrKey: "k3"}
				Expect(svc.Export(ctx, me, ref, "state", "")).To(Equal(wantState))
				Expect(svc.Export(ctx, me, ref, "outcome", "")).To(Equal(wantOutcome))
			},
			Entry("waiting", []build.Job{{State: state.JobWaiting}}, "waiting", ""),
			Entry("blocked", []build.Job{{State: state.JobBlocked}}, "blocked", ""),
			Entry("running", []build.Job{{State: state.JobRunnable}, {State: state.JobFinished, ExitStatus: "0"}}, "running", ""),
			Entry("passed", []build.Job{{State: state.JobFinished, ExitStatus: "0"}}, "finished", "passed"),
			Entry("hard failed", []build.Job{{State: state.JobFinished, ExitStatus: "0"}, {State: state.JobFinished, ExitStatus: "2"}}, "finished", "hard_failed"),
			Entry("soft failed", []build.Job{{State: state.JobFinished, ExitStatus: "2", SoftFail: &pipeline.SoftFail{All: true}}}, "finished", "soft_failed"),
			Entry("errored when lost", []build.Job{{State: state.JobLost}}, "finished", "errored"),
			Entry("errored when canceled", []build.Job{{State: state.JobCanceled}}, "finished", "errored"),
		)
	})

	Describe("step.update (Q-011-11, Q-011-12)", Label(testsupport.Op("step.update")), func() {
		update := func(u step.Update) error {
			return svc.Update(ctx, me, step.Ref{IDOrKey: "build-step"}, u)
		}

		It("replaces and appends to a label", func() {
			Expect(update(step.Update{Attribute: "label", Value: "new"})).To(Succeed())
			Expect(store.Def("A", "s1").Label).To(Equal("new"))
			Expect(update(step.Update{Attribute: "label", Value: " :rocket:", Append: true})).To(Succeed())
			Expect(store.Def("A", "s1").Label).To(Equal("new :rocket:"))
		})

		It("sets the priority of the step and its jobs, which step get reads", func() {
			Expect(update(step.Update{Attribute: "priority", Value: "5"})).To(Succeed())
			Expect(store.Def("A", "s1").Priority).To(Equal(5))
			Expect(store.Priorities).To(Equal(map[string]int{"j1": 5}))
			Expect(svc.Export(ctx, me, step.Ref{IDOrKey: "build-step"}, "priority", "")).To(Equal("5"))
		})

		It("reads the jobs' priority, which a pipeline's default sets when the step has none", func() {
			store.AddStep("A", "s4", command("k4", "x"), build.Job{ID: "j4", StepID: "s4", State: state.JobRunnable, Priority: 3})
			Expect(svc.Export(ctx, me, step.Ref{IDOrKey: "k4"}, "priority", "")).To(Equal("3"))
		})

		It("replaces, appends to and clears notify, a JSON list", func() {
			Expect(update(step.Update{Attribute: "notify", Value: `[{"slack":"#a"}]`})).To(Succeed())
			Expect(update(step.Update{Attribute: "notify", Value: `[{"slack":"#b"}]`, Append: true})).To(Succeed())
			Expect(store.Def("A", "s1").Raw["notify"]).To(Equal([]any{map[string]any{"slack": "#a"}, map[string]any{"slack": "#b"}}))
			Expect(update(step.Update{Attribute: "notify"})).To(Succeed())
			Expect(store.Def("A", "s1").Raw).NotTo(HaveKey("notify"))
		})

		DescribeTable("refuses a change it doesn't make, naming why, and writes nothing",
			func(u step.Update, why string) {
				err := update(u)
				Expect(err).To(MatchError(step.ErrInvalid))
				Expect(err.Error()).To(ContainSubstring(why))
				Expect(store.Updates).To(BeZero())
			},
			Entry("an attribute it doesn't change", step.Update{Attribute: "parallelism", Value: "2"}, `attribute "parallelism"`),
			Entry("a priority that isn't an integer", step.Update{Attribute: "priority", Value: "high"}, `priority "high" isn't an integer`),
			Entry("an appended priority", step.Update{Attribute: "priority", Value: "1", Append: true}, "--append"),
			Entry("notify that isn't a JSON list", step.Update{Attribute: "notify", Value: `{"slack":"#a"}`}, "notify is a JSON list"),
		)

		It("refuses a label or notify list past its limit, writing nothing", func() {
			err := update(step.Update{Attribute: "label", Value: strings.Repeat("x", step.MaxLabel+1)})
			Expect(err).To(MatchError(step.ErrInvalid))
			Expect(err.Error()).To(ContainSubstring("at most 4096"))
			Expect(update(step.Update{Attribute: "label", Value: strings.Repeat("x", step.MaxLabel-len("Build")), Append: true})).To(Succeed())
			Expect(update(step.Update{Attribute: "label", Value: "y", Append: true})).To(MatchError(step.ErrInvalid))
			big := `[{"slack":"` + strings.Repeat("x", step.MaxNotify) + `"}]`
			Expect(update(step.Update{Attribute: "notify", Value: big})).To(MatchError(step.ErrInvalid))
			Expect(store.Updates).To(Equal(1))
		})

		It("bounds only the attribute it changes, so a step its pipeline gave a long label takes a priority", func() {
			def := command("build-step", strings.Repeat("x", step.MaxLabel+1))
			def.Raw = map[string]any{"notify": []any{strings.Repeat("y", step.MaxNotify)}}
			store.SetDef("A", "s1", def)
			Expect(update(step.Update{Attribute: "priority", Value: "2"})).To(Succeed())
			Expect(update(step.Update{Attribute: "notify", Value: "[]"})).To(Succeed(), "a change that shrinks it")
			Expect(update(step.Update{Attribute: "label", Value: "short"})).To(Succeed())
		})

		It("applies an idempotency_uuid at most once, so a retried append appends once", func() {
			u := step.Update{Attribute: "label", Value: "+", Append: true, UUID: "u1"}
			Expect(update(u)).To(Succeed())
			Expect(update(u)).To(Succeed(), "the agent's retry after a lost response")
			Expect(store.Def("A", "s1").Label).To(Equal("Build+"))
			Expect(store.Updates).To(Equal(1))
			Expect(update(step.Update{Attribute: "label", Value: "+", Append: true, UUID: "u2"})).To(Succeed(), "another invocation")
			Expect(store.Def("A", "s1").Label).To(Equal("Build++"))
		})

		It("refuses an idempotency_uuid reused for another change", func() {
			Expect(update(step.Update{Attribute: "label", Value: "a", UUID: "u1"})).To(Succeed())
			Expect(update(step.Update{Attribute: "label", Value: "b", UUID: "u1"})).To(MatchError(step.ErrReused))
			Expect(store.Def("A", "s1").Label).To(Equal("a"))
		})

		It("keys an idempotency_uuid by the caller's job, so another job's same uuid is its own", func() {
			store.AddJob(step.Job{ID: "j3", BuildID: "A"}, "")
			u := step.Update{Attribute: "label", Value: "+", Append: true, UUID: "u1"}
			Expect(update(u)).To(Succeed())
			Expect(svc.Update(ctx, step.Caller{JobID: "j3"}, step.Ref{IDOrKey: "build-step"}, u)).To(Succeed())
			Expect(store.Def("A", "s1").Label).To(Equal("Build++"))
		})

		It("reads the step again after another write changed it, keeping that write", func() {
			raced := false
			store.BeforeUpdate = func(s *steptest.Store) {
				if !raced {
					raced = true
					def := s.Def("A", "s1")
					def.Label = "Theirs"
					s.SetDef("A", "s1", def)
				}
			}
			Expect(update(step.Update{Attribute: "label", Value: "+", Append: true})).To(Succeed())
			Expect(store.Def("A", "s1").Label).To(Equal("Theirs+"))
		})

		It("gives up with ErrStale when every attempt loses", func() {
			svc.Attempts = 3
			n := 0
			store.BeforeUpdate = func(s *steptest.Store) {
				n++
				def := s.Def("A", "s1")
				def.Label = "x"
				def.Priority = n
				s.SetDef("A", "s1", def)
			}
			Expect(update(step.Update{Attribute: "label", Value: "y"})).To(MatchError(step.ErrStale))
			Expect(n).To(Equal(3))
		})
	})
})
