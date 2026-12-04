package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/spending"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("OperatorService and CapacityService through the gateway", Ordered, Label(testsupport.Integration, "synthetic", testsupport.Req(30), testsupport.Req(31)), func() {
	var (
		operate, submit, read string
		operator              threshv1connect.OperatorServiceClient
		capacity              threshv1connect.CapacityServiceClient
		builds                threshv1connect.BuildServiceClient
		seeded                config.GlobalLimits
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx, "edge", "api", "reactor", "synthetic")
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		table, err := store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		f, err := config.Load("../../config/dev.yaml")
		Expect(err).NotTo(HaveOccurred())
		cfg := &config.Service{Store: items.Config{Table: table}}
		Expect(cfg.Seed(ctx, f)).To(Succeed())
		seeded, err = cfg.GlobalLimits(ctx)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			g, err := cfg.GlobalLimits(ctx)
			Expect(err).NotTo(HaveOccurred())
			g.SpendingMicros = seeded.SpendingMicros
			_, err = cfg.SetGlobalLimits(ctx, g, nil)
			Expect(err).NotTo(HaveOccurred())
		})
		tokens := &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		for _, t := range []struct {
			bearer *string
			scope  apitoken.Scope
		}{{&operate, apitoken.Operate}, {&submit, apitoken.Submit}, {&read, apitoken.Read}} {
			_, *t.bearer, err = tokens.Issue(ctx, apitoken.Token{Description: "operator_integration_test.go", Scope: t.scope}, nil)
			Expect(err).NotTo(HaveOccurred())
		}
		c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, e.Gateway))
		operator, capacity, builds = threshv1connect.NewOperatorServiceClient(c), threshv1connect.NewCapacityServiceClient(c), threshv1connect.NewBuildServiceClient(c)
	})

	as := func(ctx context.Context, bearer string) context.Context {
		ctx, info := connect.NewClientContext(ctx)
		info.RequestHeader().Set("Authorization", "Bearer "+bearer)
		return ctx
	}

	It("configures a cluster, a queue limited to 2 and a pipeline, and shows 2 of its 4 jobs holding environments and 2 waiting", Label(testsupport.Req(12), testsupport.Req(14)), func(ctx SpecContext) {
		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, operate), &threshv1.CreateClusterRequest{
			Cluster: &threshv1.Cluster{Name: "ops-" + suffix, Description: "operator_integration_test.go"}, RequestId: ids.ULID(time.Now()),
		})
		Expect(err).NotTo(HaveOccurred())
		cluster := cl.GetCluster().GetClusterId()
		Expect(cl.GetCluster().GetCreatedAt().AsTime()).To(BeTemporally("~", time.Now(), time.Minute))

		q, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: cluster, Key: "synthetic", ClusterDefault: true,
			Template: &threshv1.EnvironmentTemplate{Backend: "synthetic", Image: "synthetic", VcpuMillis: 100, MemoryMib: 64, Arch: "arm64", ExpectedMinutes: 10},
		}})
		Expect(err).NotTo(HaveOccurred())
		queue := q.GetQueue().GetQueueId()
		_, err = operator.SetLimits(as(ctx, operate), &threshv1.SetLimitsRequest{Limits: []*threshv1.Limit{
			{Scope: threshv1.LimitScope_LIMIT_SCOPE_QUEUE, QueueId: queue, MaxEnvironments: new(int32(2))},
		}})
		Expect(err).NotTo(HaveOccurred())
		_, err = operator.SetPrices(as(ctx, operate), &threshv1.SetPricesRequest{Prices: []*threshv1.QueuePrice{{QueueId: queue, HourlyMicros: 600000}}})
		Expect(err).NotTo(HaveOccurred())

		By("updating only the field the mask names, keeping the limit and price SetLimits and SetPrices gave")
		updated, err := operator.UpdateQueue(as(ctx, operate), &threshv1.UpdateQueueRequest{
			Queue:      &threshv1.Queue{QueueId: queue, Description: "two at a time", Template: &threshv1.EnvironmentTemplate{Image: "ignored"}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(updated.GetQueue().GetDescription()).To(Equal("two at a time"))
		Expect(updated.GetQueue().GetTemplate().GetImage()).To(Equal("synthetic"))
		limits, err := capacity.GetLimits(as(ctx, read), &threshv1.GetLimitsRequest{QueueId: queue})
		Expect(err).NotTo(HaveOccurred())
		Expect(limits.GetLimits()[1].GetMaxEnvironments()).To(Equal(int32(2)))

		var steps strings.Builder
		steps.WriteString("steps:\n")
		for i := range 4 {
			fmt.Fprintf(&steps, "  - {key: s%d, command: \"synthetic:normal:300s:1kbps\"}\n", i)
		}
		p, err := operator.CreatePipeline(as(ctx, operate), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: "ops-" + suffix, ClusterId: cluster, Repository: "git://git/fixture.git", DefaultBranch: "main", Steps: steps.String(),
		}})
		Expect(err).NotTo(HaveOccurred())
		Expect(p.GetPipeline().GetName()).To(BeEmpty(), "named by its slug")
		got, err := operator.GetPipeline(as(ctx, operate), &threshv1.GetPipelineRequest{Slug: "ops-" + suffix})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetPipeline().GetSteps()).To(Equal(steps.String()))

		By("submitting a build without YAML, which runs the pipeline's own 4 steps")
		b, err := builds.SubmitBuild(as(ctx, submit), &threshv1.SubmitBuildRequest{PipelineSlug: "ops-" + suffix, Message: "operator_integration_test.go"})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := builds.CancelBuild(as(ctx, submit), &threshv1.CancelBuildRequest{BuildId: b.GetBuild().GetBuildId()})
			Expect(err).NotTo(HaveOccurred())
		})
		Eventually(ctx, func(g Gomega) {
			u, err := capacity.GetUsage(as(ctx, read), &threshv1.GetUsageRequest{QueueId: queue, PipelineSlug: "ops-" + suffix})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(u.GetUsages()).To(HaveLen(3))
			qu, pu := u.GetUsages()[1], u.GetUsages()[2]
			g.Expect(qu.GetLimit().GetQueueId()).To(Equal(queue))
			g.Expect(qu.GetLimit().GetMaxEnvironments()).To(Equal(int32(2)))
			g.Expect(qu.GetInUse()).To(Equal(int32(2)))
			g.Expect(qu.GetWaitingJobs()).To(Equal(int32(2)))
			g.Expect(pu.GetInUse()).To(Equal(int32(2)))
			g.Expect(pu.GetWaitingJobs()).To(Equal(int32(2)))
		}).WithTimeout(2 * time.Minute).WithPolling(500 * time.Millisecond).Should(Succeed())
		graph, err := builds.GetBuildGraph(as(ctx, submit), &threshv1.GetBuildGraphRequest{BuildId: b.GetBuild().GetBuildId()})
		Expect(err).NotTo(HaveOccurred())
		var waiting []string
		for _, j := range graph.GetJobs() {
			if j.GetWaitReason() != "" {
				waiting = append(waiting, j.GetWaitReason())
			}
		}
		Expect(waiting).To(ConsistOf("waiting for capacity", "waiting for capacity"))

		By("listing the queue under its cluster")
		list, err := operator.ListQueues(as(ctx, operate), &threshv1.ListQueuesRequest{ClusterId: cluster})
		Expect(err).NotTo(HaveOccurred())
		Expect(list.GetQueues()).To(ConsistOf(HaveField("QueueId", queue)))
	}, SpecTimeout(4*time.Minute))

	It("sets the spending limit, and shows the month's estimate against it with the disclaimer", Label(testsupport.Req(18)), func(ctx SpecContext) {
		limit := seeded.SpendingMicros + 1_000_000
		set, err := operator.SetSpendingLimit(as(ctx, operate), &threshv1.SetSpendingLimitRequest{LimitMicros: &limit})
		Expect(err).NotTo(HaveOccurred())
		Expect(set.GetEstimate().GetLimitMicros()).To(Equal(limit))
		got, err := capacity.GetSpendingEstimate(as(ctx, read), &threshv1.GetSpendingEstimateRequest{})
		Expect(err).NotTo(HaveOccurred())
		e := got.GetEstimate()
		Expect(e.GetLimitMicros()).To(Equal(limit))
		Expect(e.GetMonth()).To(Equal(spending.Month(time.Now())))
		Expect(e.GetEstimateMicros()).To(BeNumerically(">", 0), "the environments the last spec held")
		Expect(e.GetEstimateMicros()).To(BeNumerically(">=", e.GetReservedMicros()))
		Expect(e.GetDisclaimer()).To(Equal(spending.Disclaimer))
	})

	It("refuses configuration from read and submit tokens, which still read capacity", func(ctx SpecContext) {
		for _, bearer := range []string{read, submit} {
			_, err := operator.ListClusters(as(ctx, bearer), &threshv1.ListClustersRequest{})
			Expect(connect.CodeOf(err)).To(Equal(connect.CodePermissionDenied))
			r, _ := rpcerror.Reason(err)
			Expect(r).To(Equal("permission_denied"))
			_, err = capacity.GetLimits(as(ctx, bearer), &threshv1.GetLimitsRequest{})
			Expect(err).NotTo(HaveOccurred())
		}
	})

	It("refuses a configuration that breaks a rule, listing each problem", func(ctx SpecContext) {
		_, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{}})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
		r, _ := rpcerror.Reason(err)
		Expect(r).To(Equal("config_invalid"))
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKey("problems.0"))
	})
})
