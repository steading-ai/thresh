package integration_test

import (
	"context"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// maxDepth is the deployment's trigger depth limit in these specs.
const maxDepth = 3

// The use cases are called here as the reactor's handlers call them
// (internal/reactor/handlers.Trigger), one step at a time;
// internal/reactor/handlers/integration runs them from the table's stream.
var _ = Describe("trigger steps run against the table", Label(testsupport.Integration, "trigger", testsupport.Req(20), testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	var (
		table     *store.Table
		submitter *build.Submitter
		triggers  *build.Triggerer
		records   items.Triggers
		evaluator *build.Evaluator
	)

	BeforeEach(func(ctx SpecContext) {
		e := stack.Use(ctx)
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-trigger")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) { Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed()) })
		table = store.New(db, def.Name)

		svc := &config.Service{Store: items.Config{Table: table}}
		c, err := svc.CreateCluster(ctx, config.Cluster{Name: "default"}, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreateQueue(ctx, config.Queue{ClusterID: c.ID, Key: "default", Default: true, Template: config.Template{
			Image: "agent", Resources: config.Resources{MilliCPU: 1000, MemoryMiB: 1024, Arch: "arm64"},
		}}, nil)
		Expect(err).NotTo(HaveOccurred())
		for slug, steps := range map[string]string{
			"app":  "steps:\n  - command: app\n",
			"leaf": "steps:\n  - command: leaf\n",
			"self": "steps:\n  - trigger: self\n",
		} {
			_, err := svc.CreatePipeline(ctx, config.Pipeline{ClusterID: c.ID, Slug: slug, Repository: "r", DefaultBranch: "main", Steps: steps}, nil)
			Expect(err).NotTo(HaveOccurred())
		}

		subs := items.Submissions{Table: table}
		records = items.Triggers{Submissions: subs}
		submitter = &build.Submitter{Store: subs, NewID: func() string { return ids.ULID(time.Now()) }}
		triggers = &build.Triggerer{Store: records, Submitter: submitter, MaxDepth: maxDepth}
		evaluator = &build.Evaluator{Store: items.Builds{Table: table}}
	})

	get := func(ctx context.Context, key store.Key) store.Item {
		GinkgoHelper()
		it, err := table.Get(ctx, key, true)
		Expect(err).NotTo(HaveOccurred())
		return it
	}
	buildOf := func(ctx context.Context, id string) items.Build {
		GinkgoHelper()
		b, err := items.Decode[items.Build](get(ctx, items.BuildKey(id)))
		Expect(err).NotTo(HaveOccurred())
		return b
	}
	jobOf := func(ctx context.Context, id string) items.Job {
		GinkgoHelper()
		j, err := items.Decode[items.Job](get(ctx, items.JobKey(id)))
		Expect(err).NotTo(HaveOccurred())
		return j
	}
	nextNumber := func(ctx context.Context, slug string) uint64 {
		GinkgoHelper()
		p, err := items.Config{Table: table}.PipelineSlugged(ctx, slug)
		Expect(err).NotTo(HaveOccurred())
		it, err := items.Decode[items.Pipeline](get(ctx, items.PipelineKey(p.ID)))
		Expect(err).NotTo(HaveOccurred())
		return it.NextBuildNumber
	}

	// start submits yaml to pipeline slug and evaluates the build, which
	// moves a first trigger step's job to triggering, returning the build
	// and its jobs' IDs.
	start := func(ctx context.Context, slug, yaml string) build.Submitted {
		GinkgoHelper()
		out, err := submitter.Submit(ctx, build.Submission{PipelineSlug: slug, Message: "parent message", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Evaluate(ctx, out.BuildID)).To(Succeed())
		return out
	}

	It("creates exactly one child for a step triggered twice at once, with the parent link", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: leaf\n    build:\n      env: {STAGE: prod}\n")
		t := parent.JobIDs[0]
		Expect(jobOf(ctx, t).State).To(Equal(state.JobTriggering))

		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := range errs {
			wg.Go(func() { errs[i] = triggers.Trigger(ctx, t) })
		}
		wg.Wait()
		Expect(errs).To(HaveEach(Succeed()))
		Expect(triggers.Trigger(ctx, t)).To(Succeed(), "a redelivered record")

		Expect(nextNumber(ctx, "leaf")).To(Equal(uint64(2)), "one child build")
		j := jobOf(ctx, t)
		Expect(j.State).To(Equal(state.JobTriggered))
		child := buildOf(ctx, j.TriggeredBuild)
		Expect(child.Source).To(Equal(build.SourceTrigger))
		Expect(child.TriggeredFromBuild).To(Equal(parent.BuildID))
		Expect(child.TriggeredFromJob).To(Equal(t))
		Expect(child.TriggerDepth).To(Equal(1))
		Expect(child.Message).To(Equal("parent message"))
		Expect(child.Commit).To(Equal("HEAD"))
		Expect(child.Branch).To(Equal("main"))
		Expect(child.Env).To(Equal(map[string]string{
			"STAGE":                                        "prod",
			"BUILDKITE_TRIGGERED_FROM_BUILD_ID":            parent.BuildID,
			"BUILDKITE_TRIGGERED_FROM_BUILD_NUMBER":        "1",
			"BUILDKITE_TRIGGERED_FROM_BUILD_PIPELINE_SLUG": "app",
		}))
	})

	It("gives a child its parent's origin, which a child's job's session is tagged with, whatever branch and environment the step names", func(ctx SpecContext) {
		out, err := submitter.Submit(ctx, build.Submission{
			PipelineSlug: "app", Branch: "evil", Message: "a pull request", Env: map[string]string{build.EnvPullRequest: "7"},
			YAML: "steps:\n  - trigger: leaf\n    build:\n      branch: main\n      env: {BUILDKITE_PULL_REQUEST: \"false\"}\n",
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(evaluator.Evaluate(ctx, out.BuildID)).To(Succeed())
		Expect(triggers.Trigger(ctx, out.JobIDs[0])).To(Succeed())
		child := buildOf(ctx, jobOf(ctx, out.JobIDs[0]).TriggeredBuild)
		Expect(child.Branch).To(Equal("main"))
		Expect(child.Origin()).To(Equal(build.Origin{Branch: "evil", PullRequest: true}))
		Expect(buildOf(ctx, out.BuildID).Origin()).To(Equal(build.Origin{Branch: "evil", PullRequest: true}))
	})

	It("fails a synchronous step whose child fails, which skips its dependents and fails the build", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: leaf\n  - wait\n  - command: after\n")
		t := parent.JobIDs[0]
		Expect(triggers.Trigger(ctx, t)).To(Succeed())
		Expect(triggers.Resolve(ctx, t, state.BuildFailed)).To(Succeed())
		Expect(triggers.Resolve(ctx, t, state.BuildPassed)).To(Succeed(), "a redelivered or late record changes nothing")
		j := jobOf(ctx, t)
		Expect(j.State).To(Equal(state.JobFinished))
		Expect(j.Finish.ExitStatus).To(Equal("1"))

		Expect(evaluator.Evaluate(ctx, parent.BuildID)).To(Succeed())
		Expect(jobOf(ctx, parent.JobIDs[1]).State).To(Equal(state.JobSkipped))
		Expect(buildOf(ctx, parent.BuildID).State).To(Equal(state.BuildFailed))
	})

	It("passes a synchronous step whose child passes, which releases its dependents", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: leaf\n  - wait\n  - command: after\n")
		t := parent.JobIDs[0]
		Expect(triggers.Trigger(ctx, t)).To(Succeed())
		Expect(triggers.Resolve(ctx, t, state.BuildPassed)).To(Succeed())
		Expect(jobOf(ctx, t).Finish.ExitStatus).To(Equal("0"))
		Expect(evaluator.Evaluate(ctx, parent.BuildID)).To(Succeed())
		Expect(jobOf(ctx, parent.JobIDs[1]).State).To(Equal(state.JobRunnable))
	})

	It("passes an asynchronous step once its child exists, and its child's failure changes nothing", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: leaf\n    async: true\n")
		t := parent.JobIDs[0]
		Expect(triggers.Trigger(ctx, t)).To(Succeed())
		j := jobOf(ctx, t)
		Expect(j.State).To(Equal(state.JobFinished))
		Expect(j.Finish.ExitStatus).To(Equal("0"))
		Expect(j.TriggeredBuild).NotTo(BeEmpty())
		Expect(triggers.Resolve(ctx, t, state.BuildFailed)).To(Succeed())
		Expect(jobOf(ctx, t).Finish.ExitStatus).To(Equal("0"))
	})

	It("fails a step whose pipeline doesn't exist when it runs, with the reason", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: nope\n")
		t := parent.JobIDs[0]
		Expect(triggers.Trigger(ctx, t)).To(Succeed())
		j := jobOf(ctx, t)
		Expect(j.State).To(Equal(state.JobFinished))
		Expect(j.Finish.ExitStatus).To(Equal("1"))
		Expect(j.TriggerError).To(Equal(`pipeline "nope" doesn't exist`))
		Expect(j.TriggeredBuild).To(BeEmpty())
	})

	It("retries a failed step's job as a new trigger attempt, on no queue, which creates the child the first couldn't", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: later\n    key: t\n  - command: other\n")
		t := parent.JobIDs[0]
		Expect(triggers.Trigger(ctx, t)).To(Succeed())
		Expect(jobOf(ctx, t).Finish.ExitStatus).To(Equal("1"))
		Expect(evaluator.Evaluate(ctx, parent.BuildID)).To(Succeed())

		svc := &config.Service{Store: items.Config{Table: table}}
		app, err := items.Config{Table: table}.PipelineSlugged(ctx, "app")
		Expect(err).NotTo(HaveOccurred())
		_, err = svc.CreatePipeline(ctx, config.Pipeline{ClusterID: app.ClusterID, Slug: "later", Repository: "r", DefaultBranch: "main", Steps: "steps:\n  - command: later\n"}, nil)
		Expect(err).NotTo(HaveOccurred())

		retry, err := (&build.Retrier{Store: items.Builds{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}).Retry(ctx, t, "", "someone", nil)
		Expect(err).NotTo(HaveOccurred())
		r := jobOf(ctx, retry)
		Expect(r.Trigger).To(BeTrue())
		Expect(r.QueueID).To(BeEmpty())
		Expect(r.WaitReason).To(BeEmpty())
		_, err = table.Get(ctx, items.UnplacedJobKey(app.ClusterID, retry), true)
		Expect(err).To(MatchError(store.ErrNotFound), "a trigger step's job waits for no queue")

		Expect(evaluator.Evaluate(ctx, parent.BuildID)).To(Succeed())
		Expect(jobOf(ctx, retry).State).To(Equal(state.JobTriggering))
		Expect(triggers.Trigger(ctx, retry)).To(Succeed())
		Expect(jobOf(ctx, retry).State).To(Equal(state.JobTriggered))
		Expect(nextNumber(ctx, "later")).To(Equal(uint64(2)))
	})

	It("runs a trigger step a pipeline upload adds mid-build, on no queue", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - command: upload\n")
		uploader := parent.JobIDs[0]
		_, err := items.Uploads{Table: table}.CreateUpload(ctx, build.Upload{
			JobID: uploader, UUID: "u1", BuildID: parent.BuildID, Digest: "u1",
			Pipeline: []byte(`{"steps":[{"key":"t","label":"Deploy","trigger":"leaf","async":true}]}`), State: build.UploadPending, AcceptedAt: time.Now(),
		})
		Expect(err).NotTo(HaveOccurred())
		Expect((&build.Uploads{Store: items.Uploads{Table: table}}).Apply(ctx, uploader, "u1")).To(Succeed())
		up, err := items.Uploads{Table: table}.Upload(ctx, uploader, "u1")
		Expect(err).NotTo(HaveOccurred())
		Expect(up.State).To(Equal(build.UploadApplied))

		Expect(evaluator.Evaluate(ctx, parent.BuildID)).To(Succeed())
		snap, err := items.Builds{Table: table}.Snapshot(ctx, parent.BuildID)
		Expect(err).NotTo(HaveOccurred())
		var t string
		for _, n := range snap.Graph.Nodes {
			if n.Key == "t" {
				t = snap.Jobs[n.ID][0].ID
			}
		}
		Expect(t).NotTo(BeEmpty())
		j := jobOf(ctx, t)
		Expect(j.Trigger).To(BeTrue())
		Expect(j.QueueID).To(BeEmpty())
		Expect(j.State).To(Equal(state.JobTriggering))

		Expect(triggers.Trigger(ctx, t)).To(Succeed())
		j = jobOf(ctx, t)
		Expect(j.State).To(Equal(state.JobFinished))
		Expect(j.Finish.ExitStatus).To(Equal("0"))
		Expect(buildOf(ctx, j.TriggeredBuild).Message).To(Equal("Deploy"), "the step's label")
	})

	It("stops a pipeline that triggers itself at the depth limit, naming it", func(ctx SpecContext) {
		b := start(ctx, "self", "")
		chain := []string{b.BuildID}
		t := b.JobIDs[0]
		for range maxDepth + 1 {
			Expect(triggers.Trigger(ctx, t)).To(Succeed())
			child := jobOf(ctx, t).TriggeredBuild
			if child == "" {
				break
			}
			chain = append(chain, child)
			snap, err := items.Builds{Table: table}.Snapshot(ctx, child)
			Expect(err).NotTo(HaveOccurred())
			Expect(evaluator.Evaluate(ctx, child)).To(Succeed())
			t = snap.Jobs[0][0].ID
		}
		Expect(chain).To(HaveLen(maxDepth+1), "the submitted build and a child at each depth up to the limit")
		Expect(buildOf(ctx, chain[maxDepth]).TriggerDepth).To(Equal(maxDepth))
		j := jobOf(ctx, t)
		Expect(j.Finish.ExitStatus).To(Equal("1"))
		Expect(j.TriggerError).To(Equal("the trigger depth limit of 3 builds is reached"))
	})

	It("creates no child for, and fails nothing of, a step whose build was canceled while it was triggering", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: leaf\n")
		t := parent.JobIDs[0]
		seen, err := records.TriggerJob(ctx, t)
		Expect(err).NotTo(HaveOccurred())
		Expect(seen.State).To(Equal(state.JobTriggering))
		cancels := &cancel.Service{Store: items.Builds{Table: table}}
		Expect(cancels.CancelBuild(ctx, parent.BuildID, build.Cancel{Reason: "stop", Actor: "someone"}, nil)).To(Succeed())
		Expect(cancels.CancelJobs(ctx, parent.BuildID, build.Cancel{Reason: "stop", Actor: "someone"})).To(Succeed())
		Expect(jobOf(ctx, t).State).To(Equal(state.JobCanceled))

		Expect(triggers.Trigger(ctx, t)).To(Succeed(), "the trigger record delivered after the cancel")
		Expect(records.FailTrigger(ctx, seen, "the trigger depth limit of 3 builds is reached")).To(MatchError(build.ErrStale), "a failure decided before the cancel")
		j := jobOf(ctx, t)
		Expect(j.State).To(Equal(state.JobCanceled))
		Expect(j.TriggeredBuild).To(BeEmpty())
		Expect(j.TriggerError).To(BeEmpty())
		Expect(nextNumber(ctx, "leaf")).To(Equal(uint64(1)), "no child build")
	})

	It("writes no child for a job that moved on, as the child and the job's move share one transaction", func(ctx SpecContext) {
		parent := start(ctx, "app", "steps:\n  - trigger: leaf\n")
		t := parent.JobIDs[0]
		seen, err := records.TriggerJob(ctx, t)
		Expect(err).NotTo(HaveOccurred())
		Expect((&cancel.Service{Store: items.Builds{Table: table}}).CancelJob(ctx, t, build.Cancel{Reason: "stop"})).To(Succeed())
		leaf, err := items.Config{Table: table}.PipelineSlugged(ctx, "leaf")
		Expect(err).NotTo(HaveOccurred())

		child := build.NewBuild{ID: "child", PipelineID: leaf.ID, Graph: &dag.Graph{}, State: state.Versioned[state.BuildState]{State: state.BuildScheduled, Version: state.First}}
		Expect(records.CreateChild(ctx, child, seen, state.JobChildCreated)).To(MatchError(build.ErrStale))
		Expect(nextNumber(ctx, "leaf")).To(Equal(uint64(1)), "no build number taken")
		_, err = table.Get(ctx, items.BuildKey("child"), true)
		Expect(err).To(MatchError(store.ErrNotFound))
		Expect(jobOf(ctx, t).State).To(Equal(state.JobCanceled))
	})
})
