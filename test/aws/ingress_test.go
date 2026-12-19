package aws_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
	"github.com/steading-ai/thresh/internal/infra/defs/routes"
	"github.com/steading-ai/thresh/internal/testsupport"
)

const (
	ingressQueue = "ingress"
	ingressStep  = "log"
	// ingressLog is the synthetic job's log: 1.2 MB in four seconds,
	// which the agent uploads in several chunks.
	ingressLog      = 1_200_000
	ingressPipeline = "steps:\n  - label: " + ingressStep + "\n    key: " + ingressStep + "\n    command: synthetic:normal:4s:300kbps\n"
	// lambdaPayload is Lambda's limit on a synchronous invocation's
	// request payload, which a base64-encoded body under the HTTP API's
	// own limit can pass
	// (https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html).
	lambdaPayload = 6 << 20
)

var _ = Describe("Requests through the deployment's API Gateway", Ordered, Label(testsupport.AWS, testsupport.Ingress), func() {
	var (
		run = testkit.RunName("thresh-ingress")
		api *native

		tokenID, clusterID, queueID, pipeline, build string
		job                                          *threshv1.Job
	)

	BeforeAll(func() {
		api = newNative()
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			if tokenID == "" {
				t, err := findToken(ctx, api, run)
				Expect(err).NotTo(HaveOccurred(), "finding the ingress spec's token to revoke it")
				tokenID = t.GetTokenId()
			}
			if tokenID != "" {
				_, err := api.ops.RevokeToken(api.as(ctx), &threshv1.RevokeTokenRequest{TokenId: tokenID})
				Expect(err).NotTo(HaveOccurred(), "revoking the ingress spec's token")
			}
		}, NodeTimeout(time.Minute))
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			var errs []error
			if build != "" {
				errs = append(errs, endBuild(ctx, api, build))
			}
			if pipeline != "" {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeletePipeline(api.as(ctx), &threshv1.DeletePipelineRequest{Slug: pipeline})
					return gone(err)
				}))
			}
			if queueID != "" {
				errs = append(errs, retry(ctx, 2*time.Minute, func() error {
					_, err := api.ops.DeleteQueue(api.as(ctx), &threshv1.DeleteQueueRequest{QueueId: queueID})
					return gone(err)
				}))
			}
			if clusterID != "" {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeleteCluster(api.as(ctx), &threshv1.DeleteClusterRequest{ClusterId: clusterID})
					return gone(err)
				}))
			}
			Expect(errors.Join(errs...)).NotTo(HaveOccurred(), "removing what the ingress spec created")
		}, NodeTimeout(endBuildBudget+5*time.Minute))
	})

	It("bootstraps a token and writes a build of one synthetic job, whose environment the reactor provisions", Label(testsupport.Req(31), testsupport.Req(17)), func(ctx SpecContext) {
		api.bearer = strings.TrimSpace(threshctl(ctx, "token", "-scopes", "operate", "-description", run, "-table", suite.Table))
		Expect(strings.HasPrefix(api.bearer, apitoken.Prefix)).To(BeTrue(), "threshctl printed something other than a native API token")
		mine, err := findToken(ctx, api, run)
		Expect(err).NotTo(HaveOccurred())
		tokenID = mine.GetTokenId()

		cluster, err := api.ops.CreateCluster(api.as(ctx), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: run, Description: "the aws suite's ingress spec"}})
		Expect(err).NotTo(HaveOccurred())
		clusterID = cluster.GetCluster().GetClusterId()
		queue, err := api.ops.CreateQueue(api.as(ctx), &threshv1.CreateQueueRequest{Queue: &threshv1.Queue{
			ClusterId: clusterID, Key: ingressQueue, ClusterDefault: true,
			Template: &threshv1.EnvironmentTemplate{Image: "synthetic", Arch: "arm64", VcpuMillis: 100, MemoryMib: 64},
		}})
		Expect(err).NotTo(HaveOccurred())
		queueID = queue.GetQueue().GetQueueId()
		created, err := api.ops.CreatePipeline(api.as(ctx), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: run, Name: run, ClusterId: clusterID, Repository: "https://example.invalid/thresh-ingress.git", DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred())
		pipeline = created.GetPipeline().GetSlug()
		submitted, err := api.builds.SubmitBuild(api.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: pipeline, Message: "the aws suite's ingress spec", PipelineYaml: ingressPipeline})
		Expect(err).NotTo(HaveOccurred())
		build = submitted.GetBuild().GetBuildId()

		Eventually(ctx, func(g Gomega) {
			graph, err := api.builds.GetBuildGraph(api.as(ctx), &threshv1.GetBuildGraphRequest{BuildId: build})
			g.Expect(err).NotTo(HaveOccurred())
			j := byLabel(graph.GetJobs(), ingressStep)
			g.Expect(j).NotTo(BeNil())
			env, err := api.ops.GetEnvironment(api.as(ctx), &threshv1.GetEnvironmentRequest{EnvironmentId: j.GetEnvironmentId()})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(env.GetEnvironment().GetState()).To(Equal(threshv1.EnvironmentState_ENVIRONMENT_STATE_BOOTING))
			job = j
		}).WithTimeout(3 * time.Minute).WithPolling(2 * time.Second).Should(Succeed())
	}, SpecTimeout(5*time.Minute))

	It("delivers gzip log chunks through the HTTP API intact, so the stored log reads back byte for byte", Label(testsupport.Req(10), testsupport.Op("logs.chunk.upload")), func(ctx SpecContext) {
		Expect(job).NotTo(BeNil(), "the reactor provisioned the job's environment")
		agent, seen := newAgent(ctx, run+"-"+ingressStep, job)
		agent.Queue = ingressQueue
		result := agent.Run(ctx)
		Expect(result.Code).To(Equal(0), "the agent's exit: %s", result.Reason)
		Expect(seen.answered("logs.chunk.upload")).To(BeTrue(), "the edge answered a gzip chunk with 2xx")

		var stored []byte
		Eventually(ctx, func(g Gomega) {
			stored = stored[:0]
			var offset int64
			for {
				got, err := api.logs.GetLog(api.as(ctx), &threshv1.GetLogRequest{JobId: job.GetJobId(), Offset: offset})
				g.Expect(err).NotTo(HaveOccurred())
				stored = append(stored, got.GetContent()...)
				offset = got.GetNextOffset()
				if got.GetComplete() || len(got.GetContent()) == 0 {
					break
				}
			}
			g.Expect(len(stored)).To(Equal(ingressLog), "the stored log's length")
		}).WithTimeout(time.Minute).WithPolling(2 * time.Second).Should(Succeed())
		// Compared without printing either: a megabyte apiece.
		Expect(bytes.Equal(stored, synthetic.Log(job.GetJobId(), ingressLog))).To(BeTrue(), "the stored log differs from what the agent wrote")
	}, SpecTimeout(5*time.Minute))

	DescribeTable("undoes a path's escapes twice before the edge, as the gateway shim does", Label(testsupport.Req(35)),
		// The edge authenticates a request whose path matches a route,
		// 401 without a credential, and answers 404 to one that doesn't
		// before authenticating. The custom domain's front end decodes
		// the path once and the HTTP API once more, each refusing an
		// invalid escape with 400 before invoking anything.
		func(ctx SpecContext, id string, want int) {
			status, text := post(ctx, suite.Endpoint+"/v3/jobs/"+id+"/chunks?sequence=1&offset=0&size=1", strings.NewReader("x"))
			Expect(status).To(Equal(want), "the job id %q: %s", id, text)
		},
		Entry("a plain id matches", "x", http.StatusUnauthorized),
		Entry("an escaped slash arrives as a real one", "x%2Fy", http.StatusNotFound),
		Entry("a twice-escaped slash arrives as a real one", "x%252Fy", http.StatusNotFound),
		Entry("a thrice-escaped slash arrives escaped, one segment", "x%25252Fy", http.StatusUnauthorized),
		Entry("a lone percent after one decode is refused", "x%25y", http.StatusBadRequest),
		// Delivered as x%y, which the function's adapter refuses.
		Entry("a lone percent after two decodes reaches the function, which refuses it", "x%2525y", http.StatusBadRequest),
	)

	It("refuses a body over the HTTP API's limit at the gateway with 413", Label(testsupport.Req(35)), func(ctx SpecContext) {
		status, _ := post(ctx, suite.Endpoint+"/v3/jobs/x/chunks?sequence=1&offset=0&size=1", bytes.NewReader(make([]byte, routes.MaxPayload+1)))
		Expect(status).To(Equal(http.StatusRequestEntityTooLarge))
	}, SpecTimeout(2*time.Minute))

	It("answers a body between Lambda's invocation limit and the HTTP API's without reaching the function", Label(testsupport.Req(35)), func(ctx SpecContext) {
		// Unencoded, so the gateway passes it as text; past Lambda's
		// 6 MB, so no invocation can carry it.
		body := bytes.Repeat([]byte("a"), lambdaPayload+(1<<20))
		status, text := post(ctx, suite.Endpoint+"/v3/jobs/x/chunks?sequence=1&offset=0&size=1", bytes.NewReader(body))
		// Lambda refuses the invocation, and the gateway answers 413 as
		// for a body over its own limit; 401 would mean the edge ran.
		Expect(status).To(Equal(http.StatusRequestEntityTooLarge), "a body no invocation can carry: %s", text)
	}, SpecTimeout(2*time.Minute))

	It("carries a protobuf-encoded streaming call through the REST API", Label(testsupport.Req(33)), func(ctx SpecContext) {
		Expect(build).NotTo(BeEmpty())
		events := streamClient()
		sctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		// The transport's first codec, and so the one it sends, is binary
		// protobuf: application/connect+proto (connecthttp's defaultCodecs).
		st, err := events.WatchEvents(api.as(sctx), &threshv1.WatchEventsRequest{BuildId: build})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = st.Close() }()
		m, err := st.Receive()
		Expect(err).NotTo(HaveOccurred())
		Expect(m.GetEvent()).NotTo(BeNil(), "the build's first event")
	}, SpecTimeout(2*time.Minute))
})

// post sends body to url with no credential, and returns the answer's
// status and the start of its body.
func post(ctx context.Context, url string, body io.Reader) (int, string) {
	GinkgoHelper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, body)
	Expect(err).NotTo(HaveOccurred())
	req.Header.Set("Content-Type", "text/plain")
	resp, err := (&http.Client{Timeout: time.Minute}).Do(req)
	Expect(err).NotTo(HaveOccurred())
	defer func() { _ = resp.Body.Close() }()
	text, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return resp.StatusCode, string(text)
}
