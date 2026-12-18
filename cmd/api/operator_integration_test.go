package main

import (
	"context"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"
	"github.com/steading-ai/workshop/rpcerror"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/dynamicpb"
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
		gateway               string
		operator              threshv1connect.OperatorServiceClient
		capacity              threshv1connect.CapacityServiceClient
		builds                threshv1connect.BuildServiceClient
		jobs                  threshv1connect.JobServiceClient
		seeded                config.GlobalLimits
		project               string
		table                 *store.Table
		tokens                *apitoken.Service
	)

	BeforeAll(func(ctx SpecContext) {
		e := stack.Use(ctx, "edge", "api", "reactor", "synthetic")
		project = e.Project
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		var err error
		table, err = store.Open(ctx, store.Options{Table: defs.Thresh.Name})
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
		tokens = &apitoken.Service{Store: items.APITokens{Table: table}, NewID: func() string { return ids.ULID(time.Now()) }}
		for _, t := range []struct {
			bearer *string
			scope  apitoken.Scope
		}{{&operate, apitoken.Operate}, {&submit, apitoken.Submit}, {&read, apitoken.Read}} {
			_, *t.bearer, err = tokens.Issue(ctx, apitoken.Token{Description: "operator_integration_test.go", Scope: t.scope}, nil)
			Expect(err).NotTo(HaveOccurred())
		}
		gateway = e.Gateway
		c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, gateway))
		operator, capacity, builds = threshv1connect.NewOperatorServiceClient(c), threshv1connect.NewCapacityServiceClient(c), threshv1connect.NewBuildServiceClient(c)
		jobs = threshv1connect.NewJobServiceClient(c)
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
		limit := *seeded.SpendingMicros + 1_000_000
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

	It("refuses every OperatorService procedure to read and submit tokens, which still read capacity", func(ctx SpecContext) {
		c := connect.NewClient(connecthttp.NewTransport(http.DefaultClient, gateway))
		checked := 0
		for _, svc := range []protoreflect.ServiceDescriptor{
			threshv1.File_thresh_v1_operator_service_proto.Services().ByName("OperatorService"),
			threshv1.File_thresh_v1_operator_service_proto.Services().ByName("CapacityService"),
		} {
			Expect(svc).NotTo(BeNil())
			for i := range svc.Methods().Len() {
				m := svc.Methods().Get(i)
				spec := connect.Spec{Schema: m, Procedure: "/" + string(svc.FullName()) + "/" + string(m.Name())}
				for _, bearer := range []string{read, submit} {
					err := c.CallUnary(as(ctx, bearer), spec, dynamicpb.NewMessage(m.Input()), dynamicpb.NewMessage(m.Output()))
					if svc.Name() == "CapacityService" {
						Expect(connect.CodeOf(err)).NotTo(BeElementOf(connect.CodePermissionDenied, connect.CodeUnauthenticated), "%s: %v", spec.Procedure, err)
						continue
					}
					Expect(connect.CodeOf(err)).To(Equal(connect.CodePermissionDenied), "%s: %v", spec.Procedure, err)
					r, _ := rpcerror.Reason(err)
					Expect(r).To(Equal("permission_denied"))
					checked++
				}
			}
		}
		Expect(checked).To(Equal(2 * threshv1.File_thresh_v1_operator_service_proto.Services().ByName("OperatorService").Methods().Len()))
	})

	It("answers a repeated mutation from its receipt, refuses a request_id reused for another request, and pages through a list", func(ctx SpecContext) {
		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, operate), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: "replay-" + suffix}})
		Expect(err).NotTo(HaveOccurred())
		cluster := cl.GetCluster().GetClusterId()

		create := &threshv1.CreateQueueRequest{RequestId: ids.ULID(time.Now()), Queue: &threshv1.Queue{
			ClusterId: cluster, Key: "linux",
			Template: &threshv1.EnvironmentTemplate{Image: "agent", VcpuMillis: 1000, MemoryMib: 1024, Arch: "arm64", Tags: map[string]string{"os": "linux"}},
		}}
		first, err := operator.CreateQueue(as(ctx, operate), create)
		Expect(err).NotTo(HaveOccurred())
		again, err := operator.CreateQueue(as(ctx, operate), create)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(BeComparableTo(first, protocmp.Transform()), "one queue, answered alike")
		queue := first.GetQueue().GetQueueId()
		reused := proto.Clone(create).(*threshv1.CreateQueueRequest)
		reused.Queue.Key = "other"
		_, err = operator.CreateQueue(as(ctx, operate), reused)
		r, _ := rpcerror.Reason(err)
		Expect(r).To(Equal("key_reused"), "%v", err)

		By("replacing the template whole when the mask names it, and answering a repeat as the first update was answered")
		update := &threshv1.UpdateQueueRequest{
			RequestId:  ids.ULID(time.Now()),
			Queue:      &threshv1.Queue{QueueId: queue, Template: &threshv1.EnvironmentTemplate{Image: "agent:2", VcpuMillis: 2000, MemoryMib: 2048, Arch: "arm64"}},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"template"}},
		}
		u1, err := operator.UpdateQueue(as(ctx, operate), update)
		Expect(err).NotTo(HaveOccurred())
		Expect(u1.GetQueue().GetTemplate().GetImage()).To(Equal("agent:2"))
		Expect(u1.GetQueue().GetTemplate().GetTags()).To(BeEmpty(), "the template is replaced whole")
		_, err = operator.UpdateQueue(as(ctx, operate), &threshv1.UpdateQueueRequest{
			Queue: &threshv1.Queue{QueueId: queue, Description: "changed since"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
		})
		Expect(err).NotTo(HaveOccurred())
		u2, err := operator.UpdateQueue(as(ctx, operate), update)
		Expect(err).NotTo(HaveOccurred())
		Expect(u2).To(BeComparableTo(u1, protocmp.Transform()), "the receipt's answer, not a second update over the description")
		got, err := operator.GetQueue(as(ctx, operate), &threshv1.GetQueueRequest{QueueId: queue})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetQueue().GetDescription()).To(Equal("changed since"))

		By("committing SetLimits' receipt with its last write")
		set := &threshv1.SetLimitsRequest{RequestId: ids.ULID(time.Now()), Limits: []*threshv1.Limit{
			{Scope: threshv1.LimitScope_LIMIT_SCOPE_QUEUE, QueueId: queue, MaxEnvironments: new(int32(3))},
		}}
		s1, err := operator.SetLimits(as(ctx, operate), set)
		Expect(err).NotTo(HaveOccurred())
		_, err = operator.SetLimits(as(ctx, operate), &threshv1.SetLimitsRequest{Limits: []*threshv1.Limit{
			{Scope: threshv1.LimitScope_LIMIT_SCOPE_QUEUE, QueueId: queue, MaxEnvironments: new(int32(5))},
		}})
		Expect(err).NotTo(HaveOccurred())
		s2, err := operator.SetLimits(as(ctx, operate), set)
		Expect(err).NotTo(HaveOccurred())
		Expect(s2).To(BeComparableTo(s1, protocmp.Transform()))
		limits, err := capacity.GetLimits(as(ctx, read), &threshv1.GetLimitsRequest{QueueId: queue})
		Expect(err).NotTo(HaveOccurred())
		Expect(limits.GetLimits()[1].GetMaxEnvironments()).To(Equal(int32(5)), "the repeat wrote nothing")

		By("refusing limits naming a missing queue before setting any")
		_, err = operator.SetLimits(as(ctx, operate), &threshv1.SetLimitsRequest{Limits: []*threshv1.Limit{
			{Scope: threshv1.LimitScope_LIMIT_SCOPE_QUEUE, QueueId: queue, MaxEnvironments: new(int32(4))},
			{Scope: threshv1.LimitScope_LIMIT_SCOPE_QUEUE, QueueId: "missing", MaxEnvironments: new(int32(4))},
		}})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("field", "limits[1].queue_id"))
		limits, err = capacity.GetLimits(as(ctx, read), &threshv1.GetLimitsRequest{QueueId: queue})
		Expect(err).NotTo(HaveOccurred())
		Expect(limits.GetLimits()[1].GetMaxEnvironments()).To(Equal(int32(5)), "the first entry wasn't written either")

		By("paging one queue at a time through the cluster's three")
		for _, key := range []string{"a", "b"} {
			_, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
				ClusterId: cluster, Key: key, Template: &threshv1.EnvironmentTemplate{Image: "agent", VcpuMillis: 1000, MemoryMib: 1024, Arch: "arm64"},
			}})
			Expect(err).NotTo(HaveOccurred())
		}
		Eventually(ctx, func(g Gomega) {
			var keys []string
			token := ""
			for range 4 {
				page, err := operator.ListQueues(as(ctx, operate), &threshv1.ListQueuesRequest{ClusterId: cluster, PageSize: 1, PageToken: token})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(len(page.GetQueues())).To(BeNumerically("<=", 1))
				for _, q := range page.GetQueues() {
					keys = append(keys, q.GetKey())
				}
				if token = page.GetNextPageToken(); token == "" {
					break
				}
			}
			g.Expect(keys).To(Equal([]string{"linux", "a", "b"}), "in order of creation")
		}).WithTimeout(30 * time.Second).WithPolling(500 * time.Millisecond).Should(Succeed())
	})

	It("refuses to delete a queue running a job, naming the job, alike when repeated, and deletes it, its pipeline and its cluster once the job ends", Label(testsupport.Req(30), testsupport.Req(31)), func(ctx SpecContext) {
		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, operate), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: "del-" + suffix}})
		Expect(err).NotTo(HaveOccurred())
		cluster := cl.GetCluster().GetClusterId()
		q, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: cluster, Key: "synthetic", ClusterDefault: true,
			Template: &threshv1.EnvironmentTemplate{Backend: "synthetic", Image: "synthetic", VcpuMillis: 100, MemoryMib: 64, Arch: "arm64"},
		}})
		Expect(err).NotTo(HaveOccurred())
		queue := q.GetQueue().GetQueueId()
		slug := "del-" + suffix
		_, err = operator.CreatePipeline(as(ctx, operate), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: slug, ClusterId: cluster, Repository: "git://git/fixture.git", DefaultBranch: "main",
			Steps: "steps:\n  - {key: s, command: \"synthetic:normal:20s:1kbps\"}\n",
		}})
		Expect(err).NotTo(HaveOccurred())

		b, err := builds.SubmitBuild(as(ctx, submit), &threshv1.SubmitBuildRequest{PipelineSlug: slug, Message: "operator_integration_test.go"})
		Expect(err).NotTo(HaveOccurred())
		build := b.GetBuild().GetBuildId()
		var job string
		Eventually(ctx, func(g Gomega) {
			graph, err := builds.GetBuildGraph(as(ctx, submit), &threshv1.GetBuildGraphRequest{BuildId: build})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(graph.GetJobs()).To(HaveLen(1))
			g.Expect(graph.GetJobs()[0].GetState()).To(Equal(threshv1.JobState_JOB_STATE_RUNNING))
			job = graph.GetJobs()[0].GetJobId()
		}).WithTimeout(time.Minute).WithPolling(250 * time.Millisecond).Should(Succeed())

		By("refusing the queue while its job runs, naming the job, and alike when the request is repeated")
		del := &threshv1.DeleteQueueRequest{QueueId: queue, RequestId: ids.ULID(time.Now())}
		for range 2 {
			_, err = operator.DeleteQueue(as(ctx, operate), del)
			Expect(connect.CodeOf(err)).To(Equal(connect.CodeFailedPrecondition))
			r, _ := rpcerror.Reason(err)
			Expect(r).To(Equal("still_referenced"))
			Expect(rpcerror.Detail(err).GetNextStep()).To(ContainSubstring("wait for or cancel the jobs"))
			Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("references.0", ContainSubstring("job "+job)))
		}
		_, err = operator.DeleteCluster(as(ctx, operate), &threshv1.DeleteClusterRequest{ClusterId: cluster})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeFailedPrecondition), "its queue and pipeline refuse the cluster")

		By("deleting it once the job has ended and its environment is gone, and answering a repeat from the receipt")
		Eventually(ctx, func() error {
			_, err := operator.DeleteQueue(as(ctx, operate), del)
			return err
		}).WithTimeout(2 * time.Minute).WithPolling(time.Second).Should(Succeed())
		_, err = operator.DeleteQueue(as(ctx, operate), del)
		Expect(err).NotTo(HaveOccurred(), "the same request_id answers from its receipt")
		_, err = operator.GetQueue(as(ctx, operate), &threshv1.GetQueueRequest{QueueId: queue})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))

		got, err := builds.GetBuild(as(ctx, submit), &threshv1.GetBuildRequest{BuildId: build})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetBuild().GetState()).To(Equal(threshv1.BuildState_BUILD_STATE_PASSED))
		_, err = operator.DeletePipeline(as(ctx, operate), &threshv1.DeletePipelineRequest{Slug: slug, RequestId: ids.ULID(time.Now())})
		Expect(err).NotTo(HaveOccurred())
		_, err = operator.DeleteCluster(as(ctx, operate), &threshv1.DeleteClusterRequest{ClusterId: cluster, RequestId: ids.ULID(time.Now())})
		Expect(err).NotTo(HaveOccurred())
		_, err = operator.GetCluster(as(ctx, operate), &threshv1.GetClusterRequest{ClusterId: cluster})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
	}, SpecTimeout(4*time.Minute))

	It("lists a queue's live environments a page at a time, and terminates one, alike when repeated, losing its job and changing nothing once it has ended", Label(testsupport.Req(1), testsupport.Req(22), testsupport.Req(31)), func(ctx SpecContext) {
		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, operate), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: "env-" + suffix}})
		Expect(err).NotTo(HaveOccurred())
		q, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: cl.GetCluster().GetClusterId(), Key: "synthetic", ClusterDefault: true,
			Template: &threshv1.EnvironmentTemplate{Backend: "synthetic", Image: "synthetic", VcpuMillis: 100, MemoryMib: 64, Arch: "arm64"},
		}})
		Expect(err).NotTo(HaveOccurred())
		queue := q.GetQueue().GetQueueId()
		slug := "env-" + suffix
		_, err = operator.CreatePipeline(as(ctx, operate), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: slug, ClusterId: cl.GetCluster().GetClusterId(), Repository: "git://git/fixture.git", DefaultBranch: "main",
			Steps: "steps:\n  - {key: a, command: \"synthetic:normal:3m:1kbps\"}\n  - {key: b, command: \"synthetic:normal:3m:1kbps\"}\n  - {key: c, command: \"synthetic:normal:3m:1kbps\"}\n",
		}})
		Expect(err).NotTo(HaveOccurred())
		b, err := builds.SubmitBuild(as(ctx, submit), &threshv1.SubmitBuildRequest{PipelineSlug: slug, Message: "operator_integration_test.go"})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			_, err := builds.CancelBuild(as(ctx, submit), &threshv1.CancelBuildRequest{BuildId: b.GetBuild().GetBuildId()})
			Expect(err).NotTo(HaveOccurred())
		})

		By("listing the queue's three environments one to a page, newest first, once each holds its running job")
		var listed []*threshv1.Environment
		Eventually(ctx, func(g Gomega) {
			listed = nil
			token := ""
			for {
				page, err := operator.ListEnvironments(as(ctx, operate), &threshv1.ListEnvironmentsRequest{QueueId: queue, PageSize: 1, PageToken: token})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(len(page.GetEnvironments())).To(BeNumerically("<=", 1))
				listed = append(listed, page.GetEnvironments()...)
				if token = page.GetNextPageToken(); token == "" {
					break
				}
			}
			g.Expect(listed).To(HaveLen(3))
			for i, e := range listed {
				g.Expect(e.GetQueueId()).To(Equal(queue))
				g.Expect(e.GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_BOUND))
				g.Expect(e.GetAgentId()).NotTo(BeEmpty())
				g.Expect(e.GetCreatedAt()).NotTo(BeNil())
				if i > 0 {
					g.Expect(e.GetEnvironmentId() < listed[i-1].GetEnvironmentId()).To(BeTrue(), "newest first")
				}
			}
			for _, e := range listed {
				j, err := jobs.GetJob(as(ctx, submit), &threshv1.GetJobRequest{JobId: e.GetJobId()})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(j.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_RUNNING))
			}
		}).WithTimeout(time.Minute).WithPolling(250 * time.Millisecond).Should(Succeed())
		env := listed[0]

		By("terminating one, answering a repeat of the request alike")
		term := &threshv1.TerminateEnvironmentRequest{EnvironmentId: env.GetEnvironmentId(), RequestId: ids.ULID(time.Now())}
		first, err := operator.TerminateEnvironment(as(ctx, operate), term)
		Expect(err).NotTo(HaveOccurred())
		Expect(first.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_DRAINING))
		again, err := operator.TerminateEnvironment(as(ctx, operate), term)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(BeComparableTo(first, protocmp.Transform()))

		By("seeing it terminated, its job lost, and its listing gone")
		var ended *threshv1.Environment
		Eventually(ctx, func(g Gomega) {
			got, err := operator.GetEnvironment(as(ctx, operate), &threshv1.GetEnvironmentRequest{EnvironmentId: env.GetEnvironmentId()})
			g.Expect(err).NotTo(HaveOccurred())
			ended = got.GetEnvironment()
			g.Expect(ended.GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_TERMINATED))
			g.Expect(ended.GetEndedAt()).NotTo(BeNil())
			j, err := jobs.GetJob(as(ctx, submit), &threshv1.GetJobRequest{JobId: env.GetJobId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(j.GetJob().GetState()).To(Equal(threshv1.JobState_JOB_STATE_LOST))
			page, err := operator.ListEnvironments(as(ctx, operate), &threshv1.ListEnvironmentsRequest{QueueId: queue})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(page.GetEnvironments()).To(HaveLen(2))
		}).WithTimeout(time.Minute).WithPolling(250 * time.Millisecond).Should(Succeed())

		By("terminating it again once it has ended, which answers it as it is")
		late, err := operator.TerminateEnvironment(as(ctx, operate), &threshv1.TerminateEnvironmentRequest{EnvironmentId: env.GetEnvironmentId(), RequestId: ids.ULID(time.Now())})
		Expect(err).NotTo(HaveOccurred())
		Expect(late.GetEnvironment()).To(BeComparableTo(ended, protocmp.Transform()))
		_, err = operator.TerminateEnvironment(as(ctx, operate), &threshv1.TerminateEnvironmentRequest{EnvironmentId: "missing"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
	}, SpecTimeout(3*time.Minute))

	It("creates, updates, gets, lists and deletes a pipeline's secret, never answering, receipting or logging its value, and refuses the pipeline's delete while it has one", Label(testsupport.Req(27)), func(ctx SpecContext) {
		const first, second = "s3cr3t-gw-Zq81", "s3cr3t-gw-Rt42"
		tok, bearer, err := tokens.Issue(ctx, apitoken.Token{Description: "operator_integration_test.go secrets", Scope: apitoken.Operate}, nil)
		Expect(err).NotTo(HaveOccurred())
		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, bearer), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: "sec-" + suffix}})
		Expect(err).NotTo(HaveOccurred())
		slug := "sec-" + suffix
		_, err = operator.CreatePipeline(as(ctx, bearer), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: slug, ClusterId: cl.GetCluster().GetClusterId(), Repository: "git://git/fixture.git", DefaultBranch: "main", Steps: "steps: []\n",
		}})
		Expect(err).NotTo(HaveOccurred())

		var answers []proto.Message
		receipts := map[string]string{}
		create := &threshv1.CreateSecretRequest{Secret: &threshv1.Secret{PipelineSlug: slug, Key: "deploy_key"}, Value: first, RequestId: ids.ULID(time.Now())}
		created, err := operator.CreateSecret(as(ctx, bearer), create)
		Expect(err).NotTo(HaveOccurred())
		Expect(created.GetSecret().GetKey()).To(Equal("DEPLOY_KEY"))
		Expect(created.GetSecret().GetPipelineSlug()).To(Equal(slug))
		Expect(created.GetSecret().GetCreatedAt()).NotTo(BeNil())
		again, err := operator.CreateSecret(as(ctx, bearer), create)
		Expect(err).NotTo(HaveOccurred())
		Expect(again).To(BeComparableTo(created, protocmp.Transform()), "a repeat answers from its receipt")
		_, err = operator.CreateSecret(as(ctx, bearer), &threshv1.CreateSecretRequest{Secret: &threshv1.Secret{PipelineSlug: slug, Key: "DEPLOY_KEY"}, Value: second})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeAlreadyExists))
		receipts["CreateSecret"] = create.GetRequestId()
		answers = append(answers, created)

		update := &threshv1.UpdateSecretRequest{Secret: &threshv1.Secret{PipelineSlug: slug, Key: "DEPLOY_KEY"}, Value: proto.String(second), RequestId: ids.ULID(time.Now())}
		updated, err := operator.UpdateSecret(as(ctx, bearer), update)
		Expect(err).NotTo(HaveOccurred())
		Expect(updated.GetSecret().GetCreatedAt()).To(BeComparableTo(created.GetSecret().GetCreatedAt(), protocmp.Transform()))
		receipts["UpdateSecret"] = update.GetRequestId()
		answers = append(answers, updated)

		got, err := operator.GetSecret(as(ctx, bearer), &threshv1.GetSecretRequest{PipelineSlug: slug, Key: "Deploy_Key"})
		Expect(err).NotTo(HaveOccurred())
		Expect(got.GetSecret()).To(BeComparableTo(updated.GetSecret(), protocmp.Transform()))
		_, err = operator.CreateSecret(as(ctx, bearer), &threshv1.CreateSecretRequest{Secret: &threshv1.Secret{PipelineSlug: slug, Key: "A_FIRST"}, Value: first})
		Expect(err).NotTo(HaveOccurred())
		var listed []string
		token := ""
		for {
			page, err := operator.ListSecrets(as(ctx, bearer), &threshv1.ListSecretsRequest{PipelineSlug: slug, PageSize: 1, PageToken: token})
			Expect(err).NotTo(HaveOccurred())
			answers = append(answers, page)
			for _, s := range page.GetSecrets() {
				listed = append(listed, s.GetKey())
			}
			if token = page.GetNextPageToken(); token == "" {
				break
			}
		}
		Expect(listed).To(Equal([]string{"A_FIRST", "DEPLOY_KEY"}))
		answers = append(answers, got)

		By("refusing the fields the API keeps but doesn't use, and an update without a value")
		_, err = operator.CreateSecret(as(ctx, bearer), &threshv1.CreateSecretRequest{Secret: &threshv1.Secret{PipelineSlug: slug, Key: "B", PipelineSlugs: []string{slug}}, Value: first}) //nolint:staticcheck // set only to be refused
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
		_, err = operator.UpdateSecret(as(ctx, bearer), &threshv1.UpdateSecretRequest{Secret: &threshv1.Secret{PipelineSlug: slug, Key: "DEPLOY_KEY"}})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
		_, err = operator.UpdateSecret(as(ctx, bearer), &threshv1.UpdateSecretRequest{
			Secret: &threshv1.Secret{PipelineSlug: slug, Key: "DEPLOY_KEY"}, Value: proto.String(first), UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"pipeline_slugs"}}, //nolint:staticcheck // set only to be refused
		})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))

		By("refusing the pipeline's delete while it has secrets")
		_, err = operator.DeletePipeline(as(ctx, bearer), &threshv1.DeletePipelineRequest{Slug: slug})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeFailedPrecondition))
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("references.0", "secret A_FIRST"))

		By("deleting both, which leaves the key not found")
		del := &threshv1.DeleteSecretRequest{PipelineSlug: slug, Key: "DEPLOY_KEY", RequestId: ids.ULID(time.Now())}
		for range 2 {
			_, err = operator.DeleteSecret(as(ctx, bearer), del)
			Expect(err).NotTo(HaveOccurred(), "a repeat answers from its receipt")
		}
		_, err = operator.DeleteSecret(as(ctx, bearer), &threshv1.DeleteSecretRequest{PipelineSlug: slug, Key: "A_FIRST"})
		Expect(err).NotTo(HaveOccurred())
		_, err = operator.GetSecret(as(ctx, bearer), &threshv1.GetSecretRequest{PipelineSlug: slug, Key: "DEPLOY_KEY"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
		_, err = operator.DeleteSecret(as(ctx, bearer), &threshv1.DeleteSecretRequest{PipelineSlug: slug, Key: "DEPLOY_KEY"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
		_, err = operator.GetSecret(as(ctx, bearer), &threshv1.GetSecretRequest{ClusterId: cl.GetCluster().GetClusterId(), PipelineSlug: slug, Key: "DEPLOY_KEY"})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument), "a secret is a cluster's or a pipeline's")
		_, err = operator.DeletePipeline(as(ctx, bearer), &threshv1.DeletePipelineRequest{Slug: slug})
		Expect(err).NotTo(HaveOccurred())

		By("finding neither value in any answer, receipt or line of the api's log")
		for _, a := range answers {
			b, err := proto.Marshal(a)
			Expect(err).NotTo(HaveOccurred())
			Expect(string(b)).NotTo(Or(ContainSubstring(first), ContainSubstring(second)), "%T", a)
		}
		for procedure, id := range receipts {
			r, ok, err := store.Receipts{Table: table}.Lookup(ctx, idempotency.Key{Principal: "token:" + tok.ID, Procedure: "/thresh.v1.OperatorService/" + procedure, RequestID: id})
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeTrue(), "%s's receipt", procedure)
			Expect(string(r.Response)).NotTo(Or(ContainSubstring(first), ContainSubstring(second)), "%s's receipt", procedure)
		}
		logs, err := exec.CommandContext(ctx, "docker", "compose", "--project-name", project, "logs", "--no-color", "api").CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), "%s", logs)
		Expect(string(logs)).To(ContainSubstring("CreateSecret"), "the access log has the calls to check")
		Expect(string(logs)).NotTo(Or(ContainSubstring(first), ContainSubstring(second)))
	})

	It("creates, updates, gets, lists and deletes a pipeline's schedule, only for operate tokens and through its pipeline, and refuses the pipeline's delete while it has one", func(ctx SpecContext) {
		suffix := strings.ToLower(ids.ULID(time.Now()))
		cl, err := operator.CreateCluster(as(ctx, operate), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: "sch-" + suffix}})
		Expect(err).NotTo(HaveOccurred())
		slug := "sch-" + suffix
		_, err = operator.CreatePipeline(as(ctx, operate), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: slug, ClusterId: cl.GetCluster().GetClusterId(), Repository: "git://git/fixture.git", DefaultBranch: "main", Steps: "steps: []\n",
		}})
		Expect(err).NotTo(HaveOccurred())

		create := &threshv1.CreateScheduleRequest{Schedule: &threshv1.Schedule{
			PipelineSlug: slug, Label: "Weekday mornings", Cronline: "0 6 * * MON-FRI Europe/London", Env: map[string]string{"NIGHTLY": "1"},
		}, RequestId: ids.ULID(time.Now())}
		created, err := operator.CreateSchedule(as(ctx, operate), create)
		Expect(err).NotTo(HaveOccurred())
		sc := created.GetSchedule()
		Expect(sc.GetId()).NotTo(BeEmpty())
		Expect(sc.GetEnabled()).To(BeTrue(), "a new schedule is enabled unless it says otherwise")
		Expect(sc.GetNextBuildAt().AsTime().In(must(time.LoadLocation("Europe/London"))).Hour()).To(Equal(6))
		again, err := operator.CreateSchedule(as(ctx, operate), create)
		Expect(err).NotTo(HaveOccurred())
		Expect(again.GetSchedule()).To(BeComparableTo(sc, protocmp.Transform()), "a repeated create answers from its receipt")

		_, err = operator.CreateSchedule(as(ctx, operate), &threshv1.CreateScheduleRequest{Schedule: &threshv1.Schedule{PipelineSlug: slug, Label: "both days", Cronline: "0 0 1 * MON"}})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))

		By("keeping it to operate tokens, and to its pipeline")
		for _, bearer := range []string{read, submit} {
			_, err = operator.ListSchedules(as(ctx, bearer), &threshv1.ListSchedulesRequest{PipelineSlug: slug})
			Expect(connect.CodeOf(err)).To(Equal(connect.CodePermissionDenied), "schedules are operate's, as pipelines are")
		}
		_, err = operator.GetSchedule(as(ctx, operate), &threshv1.GetScheduleRequest{PipelineSlug: "hello", Id: sc.GetId()})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound), "another pipeline has no such schedule")
		_, err = operator.DeleteSchedule(as(ctx, operate), &threshv1.DeleteScheduleRequest{PipelineSlug: "hello", Id: sc.GetId()})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))

		By("disabling it through the mask")
		updated, err := operator.UpdateSchedule(as(ctx, operate), &threshv1.UpdateScheduleRequest{
			Schedule: &threshv1.Schedule{PipelineSlug: slug, Id: sc.GetId(), Enabled: proto.Bool(false)}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"enabled"}},
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(updated.GetSchedule().GetEnabled()).To(BeFalse())
		Expect(updated.GetSchedule().GetNextBuildAt()).To(BeNil())
		Expect(updated.GetSchedule().GetCronline()).To(Equal(sc.GetCronline()))
		Expect(updated.GetSchedule().GetEnv()).To(Equal(sc.GetEnv()))
		_, err = operator.UpdateSchedule(as(ctx, operate), &threshv1.UpdateScheduleRequest{
			Schedule: &threshv1.Schedule{PipelineSlug: slug, Id: "other"}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"id"}},
		})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
		listed, err := operator.ListSchedules(as(ctx, operate), &threshv1.ListSchedulesRequest{PipelineSlug: slug})
		Expect(err).NotTo(HaveOccurred())
		Expect(listed.GetSchedules()).To(HaveLen(1))
		Expect(listed.GetSchedules()[0]).To(BeComparableTo(updated.GetSchedule(), protocmp.Transform()))

		_, err = operator.DeletePipeline(as(ctx, operate), &threshv1.DeletePipelineRequest{Slug: slug})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeFailedPrecondition), "a pipeline with a schedule refuses its delete")
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKeyWithValue("references.0", "schedule "+sc.GetId()))

		_, err = operator.DeleteSchedule(as(ctx, operate), &threshv1.DeleteScheduleRequest{PipelineSlug: slug, Id: sc.GetId()})
		Expect(err).NotTo(HaveOccurred())
		_, err = operator.GetSchedule(as(ctx, operate), &threshv1.GetScheduleRequest{PipelineSlug: slug, Id: sc.GetId()})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeNotFound))
		_, err = operator.DeletePipeline(as(ctx, operate), &threshv1.DeletePipelineRequest{Slug: slug})
		Expect(err).NotTo(HaveOccurred())
	})

	It("refuses a configuration that breaks a rule, listing each problem", func(ctx SpecContext) {
		_, err := operator.CreateQueue(as(ctx, operate), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{}})
		Expect(connect.CodeOf(err)).To(Equal(connect.CodeInvalidArgument))
		r, _ := rpcerror.Reason(err)
		Expect(r).To(Equal("config_invalid"))
		Expect(rpcerror.Detail(err).GetMetadata()).To(HaveKey("problems.0"))
	})
})

func must[T any](v T, err error) T {
	GinkgoHelper()
	Expect(err).NotTo(HaveOccurred())
	return v
}
