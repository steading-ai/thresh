package operator

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/api/request"
	"github.com/steading-ai/thresh/internal/domain/agent"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/schedule"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var t0 = time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)

var _ = Describe("Operator conversions", Label(testsupport.Unit, testsupport.Req(30)), func() {
	It("carries every configured field of a queue and a pipeline both ways, keeping what the message doesn't hold", func() {
		q := config.Queue{
			ID: "Q1", ClusterID: "C1", Key: "linux", Description: "Linux builds", Default: true, Limit: 4, Version: 3,
			Template: config.Template{
				Backend: "synthetic", Image: "img", Resources: config.Resources{MilliCPU: 2000, MemoryMiB: 4096, DiskMiB: 8192, Arch: "arm64"},
				Tags: map[string]string{"os": "linux"}, HourlyPriceMicros: 120000, ExpectedMinutes: 20, WorkloadIdentity: true,
			},
		}
		Expect(queueOf(Queue(q), q)).To(Equal(q))
		p := config.Pipeline{
			ID: "P1", ClusterID: "C1", Slug: "web", Name: "Web", Steps: "steps: []\n", Repository: "https://example.com/web.git",
			DefaultBranch: "main", Limit: 2, Priority: 5, DefaultTimeout: 30, MaximumTimeout: 60, OIDCAudiences: []string{"sts"}, Version: 7,
			SkipQueuedBranchBuilds: true, SkipQueuedBranchBuildsFilter: "!main", CancelRunningBranchBuilds: true, CancelRunningBranchBuildsFilter: "feature/*",
		}
		Expect(pipelineOf(Pipeline(p), p)).To(Equal(p))
		c := config.Cluster{ID: "C1", Name: "main", Description: "the main cluster", Version: 2}
		Expect(clusterOf(Cluster(c), c)).To(Equal(c))
	})

	It("carries a schedule both ways, enabling one that doesn't say, and gives its next build only while enabled", func() {
		sc := schedule.Schedule{
			ID: "S1", PipelineID: "P1", Label: "Nightly", Cronline: "17 9 * * *", Branch: "release", Commit: "abc", Message: "m",
			Env: map[string]string{"A": "1"}, Enabled: true, Epoch: 4, CreatedAt: t0, UpdatedAt: t0,
		}
		m := Schedule("web", sc, t0)
		Expect(m.GetPipelineSlug()).To(Equal("web"))
		Expect(m.GetNextBuildAt().AsTime()).To(Equal(time.Date(2026, 12, 4, 9, 17, 0, 0, time.UTC)))
		Expect(scheduleOf(m, sc)).To(Equal(sc))
		m.Enabled = nil
		Expect(scheduleOf(m, sc).Enabled).To(BeTrue())
		sc.Enabled = false
		Expect(Schedule("web", sc, t0).GetNextBuildAt()).To(BeNil())
	})

	It("answers every schedule call unimplemented on a deployment with no schedules", func(ctx SpecContext) {
		h := &Handlers{}
		_, err := h.ListSchedules(ctx, &threshv1.ListSchedulesRequest{PipelineSlug: "web"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnimplemented))
		_, err = h.CreateSchedule(ctx, &threshv1.CreateScheduleRequest{Schedule: &threshv1.Schedule{PipelineSlug: "web"}})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeUnimplemented))
	})

	It("gives an entity the time of its ULID as created_at", func() {
		id := ids.ULID(t0)
		Expect(Cluster(config.Cluster{ID: id}).GetCreatedAt().AsTime()).To(Equal(t0))
		Expect(Cluster(config.Cluster{ID: "not a ulid"}).GetCreatedAt()).To(BeNil())
	})

	It("shows the disclaimer and the reserved part with every estimate", Label(testsupport.Req(18)), func() {
		e := estimate(spending.Status{Month: "2026-12", LimitMicros: new(int64(5)), EstimateMicros: 3, Reservations: []spending.Reservation{{EstimateMicros: 1}, {EstimateMicros: 1}}})
		Expect(e.GetDisclaimer()).To(Equal(spending.Disclaimer))
		Expect(e.GetLimitMicros()).To(Equal(int64(5)))
		Expect(e.GetReservedMicros()).To(Equal(int64(2)))
		Expect(estimate(spending.Status{}).LimitMicros).To(BeNil(), "no limit is unset, not zero")
		Expect(estimate(spending.Status{LimitMicros: new(int64(0))}).LimitMicros).To(HaveValue(BeZero()), "a limit of 0 is set")
		Expect(limitMicros(&threshv1.SetSpendingLimitRequest{LimitMicros: new(int64(0))})).To(HaveValue(BeZero()), "0 sets a limit that admits no spending")
		Expect(limitMicros(&threshv1.SetSpendingLimitRequest{})).To(BeNil(), "unset clears the limit")
	})
})

var _ = Describe("Update masks", Label(testsupport.Unit, testsupport.Req(30)), func() {
	was := func() *threshv1.Pipeline {
		return &threshv1.Pipeline{Slug: "web", ClusterId: "C1", Name: "Web", Repository: "r", Priority: 3, OidcAudiences: []string{"a"}}
	}
	mutable, immutable := []string{"name", "repository", "priority", "oidc_audiences"}, []string{"cluster_id"}

	It("changes only the fields the request sets when it names none", func() {
		m := was()
		Expect(merge(m, &threshv1.Pipeline{Slug: "ignored", Name: "New"}, nil, "pipeline", mutable, immutable)).To(Succeed())
		want := was()
		want.Name = "New"
		Expect(m).To(BeComparableTo(want, protocmp.Transform()), "the identifier the request sets isn't a change")
	})

	It("clears a field the mask names and the request leaves unset", func() {
		m := was()
		Expect(merge(m, &threshv1.Pipeline{}, []string{"priority", "oidc_audiences"}, "pipeline", mutable, immutable)).To(Succeed())
		Expect(m.GetPriority()).To(BeZero())
		Expect(m.GetOidcAudiences()).To(BeEmpty())
		Expect(m.GetName()).To(Equal("Web"))
	})

	It("refuses a mask naming a field an update can't change, and an immutable field given a new value", func() {
		err := merge(was(), &threshv1.Pipeline{}, []string{"created_at"}, "pipeline", mutable, immutable)
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("field", "update_mask"))
		Expect(merge(was(), &threshv1.Pipeline{ClusterId: "C1"}, []string{"cluster_id"}, "pipeline", mutable, immutable)).To(Succeed(),
			"the value it already has")
		err = merge(was(), &threshv1.Pipeline{ClusterId: "C2"}, nil, "pipeline", mutable, immutable)
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("field", "pipeline.cluster_id"))
	})
})

var _ = Describe("Operator lists and errors", Label(testsupport.Unit, testsupport.Req(32)), func() {
	It("pages in ID order, resuming after the last ID a page returned, to the last page with no token", func() {
		all := []string{"05", "01", "03", "02", "04"}
		id := func(s string) string { return s }
		var seen []string
		after := ""
		for range 3 {
			page, next := pageOf(all, id, after, 2)
			seen = append(seen, page...)
			if next == "" {
				break
			}
			_, after, _ = request.Paging(2, next)
		}
		Expect(seen).To(Equal([]string{"01", "02", "03", "04", "05"}))
		_, _, err := request.Paging(0, "!!")
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("field", "page_token"))
		size, _, _ := request.Paging(1000, "")
		Expect(size).To(Equal(request.MaxPageSize))
	})

	DescribeTable("maps the use cases' errors to reasons",
		func(err error, code connect.Code, reason string) {
			got := fail(fmt.Errorf("wrapped: %w", err), "queue_id")
			Expect(connect.CodeOf(got)).To(Equal(code))
			Expect(rpcerror.Detail(got).GetReason()).To(Equal(reason))
		},
		Entry("a broken rule", &config.ValidationError{Problems: []string{"a", "b"}}, connect.CodeInvalidArgument, "CONFIG_INVALID"),
		Entry("a missing entity", config.ErrNotFound, connect.CodeNotFound, "NOT_FOUND"),
		Entry("a taken name", config.ErrExists, connect.CodeAlreadyExists, "NAME_TAKEN"),
		Entry("a race lost every time", config.ErrStale, connect.CodeAborted, "REVISION_CONFLICT"),
		Entry("anything else", errors.New("boom"), connect.CodeInternal, ""),
	)

	It("lists each problem of a broken rule in metadata", func() {
		got := fail(&config.ValidationError{Problems: []string{"a", "b"}}, "")
		Expect(rpcerror.Detail(got).GetMetadata()).To(And(HaveKeyWithValue("problems.0", "a"), HaveKeyWithValue("problems.1", "b")))
	})

	It("retries an update that loses a race, and gives up after a bound", func() {
		n := 0
		Expect(retry(func() error {
			if n++; n < 3 {
				return config.ErrStale
			}
			return nil
		})).To(Succeed())
		n = 0
		Expect(retry(func() error { n++; return config.ErrStale })).To(MatchError(config.ErrStale))
		Expect(n).To(Equal(attempts))
	})

	It("carries every field of an environment, in every state, leaving times it doesn't have unset", Label(testsupport.Req(1)), func() {
		e := agent.Env{
			ID: "E1", JobID: "J1", QueueID: "Q1", AgentID: "A1", State: state.EnvDraining, Version: 4,
			CreatedAt: t0, HeartbeatAt: t0.Add(time.Minute),
		}
		Expect(Environment(e)).To(BeComparableTo(&threshv1.Environment{
			EnvironmentId: "E1", JobId: "J1", QueueId: "Q1", AgentId: "A1", State: threshv1.EnvironmentState_ENVIRONMENT_STATE_DRAINING,
			CreatedAt: timestamppb.New(t0), HeartbeatAt: timestamppb.New(t0.Add(time.Minute)),
		}, protocmp.Transform()))
		seen := map[threshv1.EnvironmentState]bool{}
		for _, s := range state.Env.States() {
			got := Environment(agent.Env{State: s}).GetState()
			Expect(got).NotTo(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_UNSPECIFIED), "state %s", s)
			Expect(got.String()).To(HaveSuffix(strings.ToUpper(string(s))))
			seen[got] = true
		}
		Expect(seen).To(HaveLen(len(threshv1.EnvironmentState_name)-1), "every state the API has, but unspecified")
	})
})
