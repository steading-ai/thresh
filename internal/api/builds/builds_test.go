package builds_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"connectrpc.com/connect/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/log"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/api"
	"github.com/steading-ai/thresh/internal/api/builds"
	"github.com/steading-ai/thresh/internal/api/request"
	"github.com/steading-ai/thresh/internal/api/resource"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/creds/apitoken/apitokentest"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/observe"
	"github.com/steading-ai/thresh/internal/domain/observe/observetest"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var t0 = time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)

type viewerKey struct{}

// as is ctx for a token restricted to pipelines, or to none.
func as(ctx context.Context, pipelines ...string) context.Context {
	return context.WithValue(ctx, viewerKey{}, observe.Viewer{Pipelines: pipelines})
}

// useCases records the mutations the handlers make, and fails each with
// its err when set.
type useCases struct {
	submitted []build.Submission
	submitErr error
	canceled  []string
	retried   []string
	retryErr  error
	unblocked []string
	unblockEr error
	created   func(build.Submission) string
}

func (u *useCases) Submit(_ context.Context, s build.Submission) (build.Submitted, error) {
	if u.submitErr != nil {
		return build.Submitted{}, u.submitErr
	}
	u.submitted = append(u.submitted, s)
	id := u.created(s)
	if s.Receipt != nil {
		created := build.Created{Build: build.NewBuild{
			ID: id, PipelineID: "P1", Commit: s.Commit, Branch: s.Branch, Message: s.Message, CreatedAt: t0, Env: s.Env,
			State: state.Versioned[state.BuildState]{State: state.BuildScheduled, Version: state.First},
		}, Number: 2}
		if _, err := s.Receipt(created); err != nil {
			return build.Submitted{}, err
		}
	}
	return build.Submitted{BuildID: id, Number: 2}, nil
}

func (u *useCases) CancelBuild(_ context.Context, id string, by build.Cancel, rcpt build.Receipt[state.BuildState]) error {
	u.canceled = append(u.canceled, id+" by "+by.Actor)
	_, err := rcpt(state.BuildCanceling)
	return err
}

func (u *useCases) Retry(_ context.Context, jobID, _, actor string, rcpt build.Receipt[string]) (string, error) {
	if u.retryErr != nil {
		return "", u.retryErr
	}
	u.retried = append(u.retried, jobID+" by "+actor)
	_, err := rcpt("J1-retry")
	return "J1-retry", err
}

func (u *useCases) Unblock(_ context.Context, jobID string, _ map[string]string, rcpt build.Receipt[string]) error {
	if u.unblockEr != nil {
		return u.unblockEr
	}
	u.unblocked = append(u.unblocked, jobID)
	_, err := rcpt(jobID)
	return err
}

// world holds pipelines web (P1) and api (P2), with build B1 and its job
// J1 in web and B2 and J2 in api.
type world struct {
	store *observetest.Store
	list  *observetest.Lister
	uc    *useCases
	h     *builds.Handlers
}

func newWorld() *world {
	w := &world{store: observetest.NewStore(), uc: &useCases{}}
	w.list = &observetest.Lister{Store: w.store}
	w.store.Pipelines["P1"] = observe.Pipeline{ID: "P1", Slug: "web"}
	w.store.Pipelines["P2"] = observe.Pipeline{ID: "P2", Slug: "api"}
	for i, p := range []string{"P1", "P2"} {
		b, j := fmt.Sprintf("B%d", i+1), fmt.Sprintf("J%d", i+1)
		w.store.Builds[b] = observe.Build{ID: b, PipelineID: p, Number: 1, State: state.BuildRunning, CreatedAt: t0, Branch: "main"}
		w.store.SetJob(observe.Job{ID: j, BuildID: b, PipelineID: p, Type: "command", State: state.JobFinished})
	}
	w.uc.created = func(s build.Submission) string {
		w.store.Builds["B-new"] = observe.Build{ID: "B-new", PipelineID: "P1", Number: 2, State: state.BuildScheduled, Commit: s.Commit, CreatedAt: t0}
		return "B-new"
	}
	w.h = &builds.Handlers{
		Observe: &observe.Service{Store: w.store}, Lister: w.list,
		Submitter: w.uc, Canceler: w.uc, Retrier: w.uc, Unblocker: w.uc,
		Viewer: func(ctx context.Context) observe.Viewer { return ctx.Value(viewerKey{}).(observe.Viewer) },
		Actor:  func(context.Context) string { return "token:t1" },
	}
	return w
}

// reason is err's reason, as a client reads it.
func reason(err error) string {
	GinkgoHelper()
	Expect(err).To(HaveOccurred())
	r, ok := rpcerror.Reason(err)
	Expect(ok).To(BeTrue(), "%v carries a reason", err)
	return r
}

var _ = Describe("BuildService and JobService", func() {
	var w *world
	BeforeEach(func() {
		testsupport.ForbidNetwork()
		w = newWorld()
	})

	It("declares a next step and code for every reason it gives", Label(testsupport.Unit, testsupport.Req(30)), func() {
		Expect(rpcerror.RequireComplete(threshv1.BuildErrorReason(0).Descriptor())).To(Succeed())
	})

	It("names every build and job state in both directions", Label(testsupport.Unit, testsupport.Req(30)), func() {
		for _, s := range state.Build.States() {
			Expect(resource.BuildState(s)).NotTo(Equal(threshv1.BuildState_BUILD_STATE_UNSPECIFIED), string(s))
			Expect(resource.BuildStateOf(resource.BuildState(s))).To(Equal(s))
		}
		for _, s := range state.Job.States() {
			Expect(resource.JobState(s)).NotTo(Equal(threshv1.JobState_JOB_STATE_UNSPECIFIED), string(s))
			Expect(resource.JobStateOf(resource.JobState(s))).To(Equal(s))
		}
	})

	It("answers a token restricted to another pipeline with not_found everywhere, and changes nothing", Label(testsupport.Unit, testsupport.Req(31)), func(ctx SpecContext) {
		ctx2 := as(ctx, "web")
		calls := map[string]func() error{
			"GetBuild": func() error { _, err := w.h.GetBuild(ctx2, &threshv1.GetBuildRequest{BuildId: "B2"}); return err },
			"GetBuildGraph": func() error {
				_, err := w.h.GetBuildGraph(ctx2, &threshv1.GetBuildGraphRequest{BuildId: "B2"})
				return err
			},
			"CancelBuild": func() error { _, err := w.h.CancelBuild(ctx2, &threshv1.CancelBuildRequest{BuildId: "B2"}); return err },
			"RetryJob":    func() error { _, err := w.h.RetryJob(ctx2, &threshv1.RetryJobRequest{JobId: "J2"}); return err },
			"UnblockJob":  func() error { _, err := w.h.UnblockJob(ctx2, &threshv1.UnblockJobRequest{JobId: "J2"}); return err },
			"GetJob":      func() error { _, err := w.h.GetJob(ctx2, &threshv1.GetJobRequest{JobId: "J2"}); return err },
			"ListJobs":    func() error { _, err := w.h.ListJobs(ctx2, &threshv1.ListJobsRequest{BuildId: "B2"}); return err },
		}
		for name, call := range calls {
			err := call()
			Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound), name)
			Expect(reason(err)).To(Equal("not_found"), name)
		}
		for name, call := range map[string]func() error{
			"ListBuilds": func() error {
				_, err := w.h.ListBuilds(ctx2, &threshv1.ListBuildsRequest{PipelineSlug: "api"})
				return err
			},
			"SubmitBuild": func() error {
				_, err := w.h.SubmitBuild(ctx2, &threshv1.SubmitBuildRequest{PipelineSlug: "api"})
				return err
			},
		} {
			err := call()
			Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound), name)
			Expect(reason(err)).To(Equal("pipeline_not_found"), name)
		}
		Expect(w.uc.submitted).To(BeEmpty())
		Expect(w.uc.canceled).To(BeEmpty())
		Expect(w.uc.retried).To(BeEmpty())
		Expect(w.uc.unblocked).To(BeEmpty())

		got, err := w.h.GetBuild(ctx2, &threshv1.GetBuildRequest{BuildId: "B1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetBuild().GetPipelineSlug()).To(Equal("web"))
	})

	It("submits through the submission use case, and answers the build it created", Label(testsupport.Unit, testsupport.Req(30)), func(ctx SpecContext) {
		got, err := w.h.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{
			PipelineSlug: "web", Commit: "abc", Branch: "main", Message: "m", Env: map[string]string{"A": "1"},
			MetaData: map[string]string{"k": "v"}, PipelineYaml: "steps: [{command: x}]",
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetBuild().GetBuildId()).To(Equal("B-new"))
		Expect(got.GetBuild().GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_SCHEDULED))
		Expect(got.GetBuild().GetNumber()).To(Equal(int64(2)))
		Expect(got.GetBuild().GetEnv()).To(Equal(map[string]string{"A": "1"}))
		Expect(w.uc.submitted).To(HaveLen(1))
		Expect(w.uc.submitted[0].Receipt).NotTo(BeNil())
		w.uc.submitted[0].Receipt = nil
		Expect(w.uc.submitted).To(Equal([]build.Submission{{
			PipelineSlug: "web", Commit: "abc", Branch: "main", Message: "m", YAML: "steps: [{command: x}]",
			Env: map[string]string{"A": "1"}, MetaData: map[string]string{"k": "v"},
		}}))
	})

	It("names the limit when it refuses a graph too large to store", Label(testsupport.Unit, testsupport.Req(30)), func(ctx SpecContext) {
		w.uc.submitErr = fmt.Errorf("%w: %w", errors.New("items: the build's graph is too large to store"), &build.Unsupported{Path: "steps", Reason: "the build's graph would take 400000 bytes of node records; Thresh stores at most 389120"})
		_, got := w.h.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "web"})
		Expect(connect.CodeOf(got)).To(Equal(connect.CodeInvalidArgument))
		var ce *connect.Error
		Expect(errors.As(got, &ce)).To(BeTrue())
		Expect(ce.Message()).To(ContainSubstring("Thresh stores at most 389120"))
	})

	DescribeTable("answers a submission the use case refuses with its reason and what to correct",
		func(ctx SpecContext, err error, want string, code connect.Code, meta map[string]string) {
			w.uc.submitErr = err
			_, got := w.h.SubmitBuild(as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: "web"})
			Expect(reason(got)).To(Equal(want))
			Expect(connect.CodeOf(got)).To(Equal(code))
			for k, v := range meta {
				Expect(rpcerror.Detail(got).GetMetadata()).To(HaveKeyWithValue(k, v))
			}
			Expect(rpcerror.Detail(got).GetNextStep()).NotTo(BeEmpty())
		},
		Entry("a pipeline that doesn't exist", Label(testsupport.Unit, testsupport.Req(30)),
			fmt.Errorf("pipeline %q: %w", "web", config.ErrNotFound), "pipeline_not_found", connect.CodeNotFound, map[string]string{"pipeline_slug": "web"}),
		Entry("YAML that isn't valid", Label(testsupport.Unit, testsupport.Req(30)),
			pipeline.Errors{{Path: "steps[0].command", Message: "is required"}}, "pipeline_invalid", connect.CodeInvalidArgument, map[string]string{"path": "steps[0].command"}),
		Entry("a step submission doesn't take", Label(testsupport.Unit, testsupport.Req(30)),
			&build.Unsupported{Path: "steps[1]", Reason: "a matrix or parallel step"}, "pipeline_unsupported", connect.CodeInvalidArgument, map[string]string{"path": "steps[1]"}),
		Entry("a graph too large to store, as the store refuses it", Label(testsupport.Unit, testsupport.Req(30)),
			fmt.Errorf("%w: %w", errors.New("items: the build's graph is too large to store"), &build.Unsupported{Path: "steps", Reason: "the build's graph would take 400000 bytes of node records; Thresh stores at most 389120"}),
			"pipeline_unsupported", connect.CodeInvalidArgument, map[string]string{"path": "steps"}),
	)

	DescribeTable("answers a retry or unblock the use case refuses with its reason",
		func(ctx SpecContext, retry bool, err error, want string, code connect.Code) {
			var got error
			if retry {
				w.uc.retryErr = err
				_, got = w.h.RetryJob(as(ctx), &threshv1.RetryJobRequest{JobId: "J1"})
			} else {
				w.uc.unblockEr = err
				_, got = w.h.UnblockJob(as(ctx), &threshv1.UnblockJobRequest{JobId: "J1"})
			}
			Expect(connect.CodeOf(got)).To(Equal(code))
			if want != "" {
				Expect(reason(got)).To(Equal(want))
			}
		},
		Entry("a retry of a job of an ended build", Label(testsupport.Unit, testsupport.Req(30)), true, fmt.Errorf("x: %w", build.ErrBuildEnded), "build_ended", connect.CodeFailedPrecondition),
		Entry("a retry of a running job", Label(testsupport.Unit, testsupport.Req(30)), true, fmt.Errorf("job J1: %w: it is running", build.ErrNotRetriable), "job_not_retriable", connect.CodeFailedPrecondition),
		Entry("a retry of a job retried already", Label(testsupport.Unit, testsupport.Req(30)), true, fmt.Errorf("job J1: %w", build.ErrSuperseded), "job_not_retriable", connect.CodeFailedPrecondition),
		Entry("an unblock of a job that isn't blocked", Label(testsupport.Unit, testsupport.Req(30)), false, build.ErrNotBlocked, "job_not_blocked", connect.CodeFailedPrecondition),
		Entry("an unblock missing a required field", Label(testsupport.Unit, testsupport.Req(30)), false, build.FieldErrors{{Key: "release", Message: "is required"}}, "fields_invalid", connect.CodeInvalidArgument),
		Entry("a failure of the store", Label(testsupport.Unit, testsupport.Req(30)), false, errors.New("boom"), "", connect.CodeInternal),
	)

	It("retries, unblocks and cancels through the use cases, as the token's principal, and answers what they left", Label(testsupport.Unit, testsupport.Req(30), testsupport.Req(22)), func(ctx SpecContext) {
		w.store.SetJob(observe.Job{ID: "J1-retry", BuildID: "B1", PipelineID: "P1", Type: "command", State: state.JobPending, Attempt: 2, RetryOf: "J1"})
		r, err := w.h.RetryJob(as(ctx), &threshv1.RetryJobRequest{JobId: "J1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(r.GetJob().GetRetryOf()).To(Equal("J1"))
		Expect(r.GetJob().GetJobId()).To(Equal("J1-retry"))
		Expect(r.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_PENDING))
		Expect(w.uc.retried).To(Equal([]string{"J1 by token:t1"}))

		_, err = w.h.UnblockJob(as(ctx), &threshv1.UnblockJobRequest{JobId: "J1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(w.uc.unblocked).To(Equal([]string{"J1"}))

		c, err := w.h.CancelBuild(as(ctx), &threshv1.CancelBuildRequest{BuildId: "B1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(c.GetBuild().GetBuildId()).To(Equal("B1"))
		Expect(c.GetBuild().GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_CANCELING))
		Expect(w.uc.canceled).To(Equal([]string{"B1 by token:t1"}))
	})

	It("pages through a pipeline's builds, newest first, each exactly once, clamping a page larger than the maximum", Label(testsupport.Unit, testsupport.Req(32)), func(ctx SpecContext) {
		for n := 2; n <= 121; n++ {
			id := fmt.Sprintf("W%03d", n)
			w.store.Builds[id] = observe.Build{ID: id, PipelineID: "P1", Number: uint64(n), State: state.BuildPassed, CreatedAt: t0.Add(time.Duration(n) * time.Minute)}
		}
		seen := map[string]int{}
		var numbers []int64
		token := ""
		for pages := 0; ; pages++ {
			Expect(pages).To(BeNumerically("<", 10))
			got, err := w.h.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{PipelineSlug: "web", PageSize: 50, PageToken: token})
			Expect(err).NotTo(HaveOccurred())
			Expect(len(got.GetBuilds())).To(BeNumerically("<=", 50))
			for _, b := range got.GetBuilds() {
				seen[b.GetBuildId()]++
				numbers = append(numbers, b.GetNumber())
			}
			if token = got.GetNextPageToken(); token == "" {
				break
			}
		}
		Expect(seen).To(HaveLen(121))
		for id, n := range seen {
			Expect(n).To(Equal(1), id)
		}
		Expect(numbers[0]).To(Equal(int64(121)))
		Expect(numbers[120]).To(Equal(int64(1)))

		got, err := w.h.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{PipelineSlug: "web", PageSize: 1000})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetBuilds()).To(HaveLen(request.MaxPageSize))
		Expect(got.GetNextPageToken()).NotTo(BeEmpty())

		_, err = w.h.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{PipelineSlug: "web", PageToken: "!!"})
		Expect(reason(err)).To(Equal("invalid_argument"))
		_, err = w.h.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{})
		Expect(reason(err)).To(Equal("invalid_argument"))
	})

	It("filters builds by branch, state and creation time, and returns a short page with a token rather than reading on", Label(testsupport.Unit, testsupport.Req(32)), func(ctx SpecContext) {
		for n := 2; n <= 40; n++ {
			id := fmt.Sprintf("W%03d", n)
			branch := "feature"
			if n%10 == 0 {
				branch = "main"
			}
			w.store.Builds[id] = observe.Build{ID: id, PipelineID: "P1", Number: uint64(n), Branch: branch, State: state.BuildPassed, CreatedAt: t0.Add(time.Duration(n) * time.Minute)}
		}
		w.list.PageLimit = 2
		var ids []string
		token := ""
		for {
			got, err := w.h.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{PipelineSlug: "web", Branch: "main", State: threshv1.BuildState_BUILD_STATE_PASSED, PageSize: 5, PageToken: token})
			Expect(err).NotTo(HaveOccurred())
			for _, b := range got.GetBuilds() {
				ids = append(ids, b.GetBuildId())
			}
			if token = got.GetNextPageToken(); token == "" {
				break
			}
		}
		Expect(ids).To(Equal([]string{"W040", "W030", "W020", "W010"}), "B1 is running, so the state filter drops it")

		w.list.Pages = 0
		got, err := w.h.ListBuilds(as(ctx), &threshv1.ListBuildsRequest{
			PipelineSlug: "web", PageSize: 50,
			CreatedAfter: timestamppb.New(t0.Add(35 * time.Minute)), CreatedBefore: timestamppb.New(t0.Add(38 * time.Minute)),
		})
		Expect(err).NotTo(HaveOccurred())
		var numbers []int64
		for _, b := range got.GetBuilds() {
			numbers = append(numbers, b.GetNumber())
		}
		Expect(numbers).To(Equal([]int64{37, 36, 35}))
		Expect(got.GetNextPageToken()).To(BeEmpty())
		Expect(w.list.Pages).To(BeNumerically("<=", 4), "the list stops at the first build created before created_after")
	})

	It("shows the latest attempt of each step, why each waits, and which waits for which, through a wait step", Label(testsupport.Unit, testsupport.Req(30), testsupport.Req(15)), func(ctx SpecContext) {
		// a; wait; b in group g (deploy), c; the graph's nodes are a=0,
		// wait=1, g=2, b=3, c=4.
		w.store.Builds["B3"] = observe.Build{ID: "B3", PipelineID: "P1", Number: 3, State: state.BuildRunning, CreatedAt: t0}
		for id, j := range map[string]observe.Job{
			"Ja": {State: state.JobFinished},
			"Jb": {State: state.JobLimited, ConcurrencyGroup: "prod/deploy"},
			"Jc": {State: state.JobWaiting, WaitReason: "no queue matches the agents rules {os=windows}"},
		} {
			j.ID, j.BuildID, j.PipelineID, j.Type = id, "B3", "P1", "command"
			w.store.SetJob(j)
		}
		w.store.Graphs["B3"] = observe.Graph{
			Graph: &dag.Graph{Nodes: []dag.Node{
				{ID: 0, Kind: dag.Command, Group: dag.None},
				{ID: 1, Kind: dag.Wait, Group: dag.None, Deps: []dag.Edge{{To: 0, Implicit: true}}},
				{ID: 2, Kind: dag.Group, Group: dag.None, Members: []dag.ID{3}, Deps: []dag.Edge{{To: 1, Implicit: true}}},
				{ID: 3, Kind: dag.Command, Group: 2, Deps: []dag.Edge{{To: 1, Implicit: true}}},
				{ID: 4, Kind: dag.Command, Group: dag.None, Deps: []dag.Edge{{To: 2}}},
			}},
			Latest: map[dag.ID][]string{0: {"Ja"}, 3: {"Jb"}, 4: {"Jc"}},
		}
		got, err := w.h.GetBuildGraph(as(ctx), &threshv1.GetBuildGraphRequest{BuildId: "B3"})
		Expect(err).NotTo(HaveOccurred())
		reasons := map[string]string{}
		var ids []string
		for _, j := range got.GetJobs() {
			ids = append(ids, j.GetJobId())
			reasons[j.GetJobId()] = j.GetWaitReason()
		}
		Expect(ids).To(Equal([]string{"Ja", "Jb", "Jc"}))
		Expect(reasons).To(Equal(map[string]string{"Ja": "", "Jb": "concurrency group prod/deploy", "Jc": "no queue matches the agents rules {os=windows}"}))
		var edges []string
		for _, e := range got.GetEdges() {
			edges = append(edges, e.GetFromJobId()+"->"+e.GetToJobId())
		}
		Expect(edges).To(ConsistOf("Ja->Jb", "Jb->Jc"), "each edge runs from the job that ends first to the one that waits for it")

		j, err := w.h.GetJob(as(ctx), &threshv1.GetJobRequest{JobId: "Jb"})
		Expect(err).NotTo(HaveOccurred())
		Expect(j.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_LIMITED))
		Expect(j.GetJob().GetWaitReason()).To(Equal("concurrency group prod/deploy"))
	})

	It("shows a trigger step's job's child build, or why it created none", Label(testsupport.Unit, testsupport.Req(30)), func(ctx SpecContext) {
		exit := 1
		w.store.SetJob(observe.Job{ID: "Jt", BuildID: "B1", PipelineID: "P1", Type: "trigger", State: state.JobTriggered, TriggeredBuild: "B2"})
		w.store.SetJob(observe.Job{ID: "Jf", BuildID: "B1", PipelineID: "P1", Type: "trigger", State: state.JobFinished, ExitStatus: &exit, TriggerError: `pipeline "nope" doesn't exist`})
		j, err := w.h.GetJob(as(ctx), &threshv1.GetJobRequest{JobId: "Jt"})
		Expect(err).NotTo(HaveOccurred())
		Expect(j.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_TRIGGERED))
		Expect(j.GetJob().GetTriggeredBuildId()).To(Equal("B2"))
		j, err = w.h.GetJob(as(ctx), &threshv1.GetJobRequest{JobId: "Jf"})
		Expect(err).NotTo(HaveOccurred())
		Expect(j.GetJob().GetExitStatus()).To(Equal(int32(1)))
		Expect(j.GetJob().GetTriggerError()).To(Equal(`pipeline "nope" doesn't exist`))
	})

	It("lists a build's jobs, every attempt, filtered by state and queue", Label(testsupport.Unit, testsupport.Req(32)), func(ctx SpecContext) {
		w.store.SetJob(observe.Job{ID: "J1b", BuildID: "B1", PipelineID: "P1", Type: "command", State: state.JobRunning, QueueID: "q1", Attempt: 2})
		w.store.SetJob(observe.Job{ID: "J1c", BuildID: "B1", PipelineID: "P1", Type: "command", State: state.JobRunning, QueueID: "q2"})
		got, err := w.h.ListJobs(as(ctx), &threshv1.ListJobsRequest{BuildId: "B1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetJobs()).To(HaveLen(3))
		got, err = w.h.ListJobs(as(ctx), &threshv1.ListJobsRequest{BuildId: "B1", State: threshv1.JobState_JOB_STATE_RUNNING, QueueId: "q1"})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetJobs()).To(HaveLen(1))
		Expect(got.GetJobs()[0].GetJobId()).To(Equal("J1b"))
	})
})

var _ = Describe("BuildService and JobService behind the native API's server", func() {
	BeforeEach(func() { testsupport.ForbidNetwork() })

	It("answers a submit token restricted to one pipeline with not_found and no data for every procedure naming another, and serves its own", Label(testsupport.Unit, testsupport.Req(31)), func(ctx SpecContext) {
		w := newWorld()
		w.h.Viewer, w.h.Actor = nil, nil
		tokens := &apitoken.Service{Store: &apitokentest.Memory{}, NewID: func() string { return "00000000000000000000000001" }, Now: func() time.Time { return t0 }}
		_, bearer, err := tokens.Issue(ctx, apitoken.Token{Scope: apitoken.Submit, Description: "a spec", Pipelines: []string{"web"}}, nil)
		Expect(err).NotTo(HaveOccurred())
		srv := api.NewServer(api.Options{Tokens: tokens, Receipts: noReceipts{}, Builds: w.h, Logger: log.Open(log.Options{Writer: io.Discard, Format: log.JSON})})
		call := func(procedure string, req proto.Message) ([]any, error) {
			info := &connect.CallInfo{}
			info.RequestHeader().Set("Authorization", "Bearer "+bearer)
			st := &stream{req: req}
			err := srv.Call(ctx, procedure, info, st)
			return st.sent, err
		}
		// Each request names something of web (n=1) or of api (n=2).
		requests := map[string]func(n int) proto.Message{
			threshv1connect.BuildServiceGetBuildProcedure:      func(n int) proto.Message { return &threshv1.GetBuildRequest{BuildId: fmt.Sprint("B", n)} },
			threshv1connect.BuildServiceGetBuildGraphProcedure: func(n int) proto.Message { return &threshv1.GetBuildGraphRequest{BuildId: fmt.Sprint("B", n)} },
			threshv1connect.BuildServiceListBuildsProcedure: func(n int) proto.Message {
				return &threshv1.ListBuildsRequest{PipelineSlug: map[int]string{1: "web", 2: "api"}[n]}
			},
			threshv1connect.BuildServiceSubmitBuildProcedure: func(n int) proto.Message {
				return &threshv1.SubmitBuildRequest{PipelineSlug: map[int]string{1: "web", 2: "api"}[n], RequestId: fmt.Sprint("r", n)}
			},
			threshv1connect.BuildServiceCancelBuildProcedure: func(n int) proto.Message { return &threshv1.CancelBuildRequest{BuildId: fmt.Sprint("B", n)} },
			threshv1connect.BuildServiceRetryJobProcedure:    func(n int) proto.Message { return &threshv1.RetryJobRequest{JobId: fmt.Sprint("J", n)} },
			threshv1connect.BuildServiceUnblockJobProcedure:  func(n int) proto.Message { return &threshv1.UnblockJobRequest{JobId: fmt.Sprint("J", n)} },
			threshv1connect.JobServiceGetJobProcedure:        func(n int) proto.Message { return &threshv1.GetJobRequest{JobId: fmt.Sprint("J", n)} },
			threshv1connect.JobServiceListJobsProcedure:      func(n int) proto.Message { return &threshv1.ListJobsRequest{BuildId: fmt.Sprint("B", n)} },
		}
		w.store.SetJob(observe.Job{ID: "J1-retry", BuildID: "B1", PipelineID: "P1", Type: "command", State: state.JobPending, Attempt: 2, RetryOf: "J1"})
		w.store.Graphs["B1"] = observe.Graph{Graph: &dag.Graph{Nodes: []dag.Node{{ID: 0, Kind: dag.Command, Group: dag.None}}}, Latest: map[dag.ID][]string{0: {"J1"}}}
		for procedure, req := range requests {
			sent, err := call(procedure, req(2))
			Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound), "%s of api: %v", procedure, err)
			Expect(sent).To(BeEmpty(), procedure)
			_, err = call(procedure, req(1))
			Expect(err).NotTo(HaveOccurred(), "%s of web", procedure)
		}
		Expect(w.uc.submitted).To(HaveLen(1))
		Expect(w.uc.canceled).To(Equal([]string{"B1 by token:00000000000000000000000001"}))
	})
})

// stream is a one-message call: it receives req and records what the
// handler sends.
type stream struct {
	req  proto.Message
	read bool
	sent []any
}

func (s *stream) Receive(msg any) error {
	if s.read {
		return io.EOF
	}
	s.read = true
	dst := msg.(proto.Message)
	proto.Reset(dst)
	if s.req != nil {
		proto.Merge(dst, s.req)
	}
	return nil
}

func (s *stream) SendHeaders() error { return nil }

func (s *stream) Send(msg any) error {
	s.sent = append(s.sent, proto.Clone(msg.(proto.Message)))
	return nil
}

// noReceipts keeps no idempotency receipts.
type noReceipts struct{}

func (noReceipts) Lookup(context.Context, idempotency.Key) (idempotency.Receipt, bool, error) {
	return idempotency.Receipt{}, false, nil
}

func (noReceipts) ReceiptWrite(idempotency.Key, [32]byte, []byte, time.Time) (idempotency.Write, error) {
	return nil, nil
}
