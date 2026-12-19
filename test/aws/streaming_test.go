package aws_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The REST API's limits a held stream must outlast, and the heartbeat the
// server promises within them (docs/adr/0006-ingress-and-native-api.md,
// "Lambda entry points").
const (
	restIdleTimeout = 5 * time.Minute
	heartbeatEvery  = 60 * time.Second
	// held is how long the spec holds its stream: past the idle timeout,
	// well inside the server's 14-minute end.
	held = restIdleTimeout + 90*time.Second
	// streamMax is how long the server streams a Watch before it ends it
	// with its cursor, by default (cmd/api/apiserver, stream_max_seconds).
	streamMax = 840 * time.Second
	// streamFullVar, when set, runs the spec that holds a stream to the
	// server's end, which takes streamMax.
	streamFullVar = "THRESH_AWS_STREAM_FULL"
)

// frame is one message the stream delivered, and when.
type frame struct {
	at  time.Time
	msg *threshv1.WatchEventsResponse
}

var _ = Describe("Watching events through the stream mapping", Ordered, Label(testsupport.AWS, testsupport.Streaming, testsupport.Req(33)), func() {
	var (
		run = testkit.RunName("thresh-streaming")
		api *native

		tokenID, clusterID, pipeline, build string
	)

	BeforeAll(func() {
		api = newNative()
		DeferCleanup(func(ctx SpecContext) {
			if api.bearer == "" {
				return
			}
			if tokenID == "" {
				t, err := findToken(ctx, api, run)
				Expect(err).NotTo(HaveOccurred(), "finding the streaming spec's token to revoke it")
				tokenID = t.GetTokenId()
			}
			if tokenID != "" {
				_, err := api.ops.RevokeToken(api.as(ctx), &threshv1.RevokeTokenRequest{TokenId: tokenID})
				Expect(err).NotTo(HaveOccurred(), "revoking the streaming spec's token")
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
			if clusterID != "" {
				errs = append(errs, retry(ctx, time.Minute, func() error {
					_, err := api.ops.DeleteCluster(api.as(ctx), &threshv1.DeleteClusterRequest{ClusterId: clusterID})
					return gone(err)
				}))
			}
			Expect(errors.Join(errs...)).NotTo(HaveOccurred(), "removing what the streaming spec created")
		}, NodeTimeout(endBuildBudget+3*time.Minute))
	})

	It("bootstraps an operator token, and a pipeline no other build reaches", func(ctx SpecContext) {
		api.bearer = strings.TrimSpace(threshctl(ctx, "token", "-scopes", "operate", "-description", run, "-table", suite.Table))
		Expect(strings.HasPrefix(api.bearer, apitoken.Prefix)).To(BeTrue(), "threshctl printed something other than a native API token")
		mine, err := findToken(ctx, api, run)
		Expect(err).NotTo(HaveOccurred())
		tokenID = mine.GetTokenId()

		cluster, err := api.ops.CreateCluster(api.as(ctx), &threshv1.CreateClusterRequest{Cluster: &threshv1.Cluster{Name: run, Description: "the aws suite's streaming spec"}})
		Expect(err).NotTo(HaveOccurred())
		clusterID = cluster.GetCluster().GetClusterId()
		created, err := api.ops.CreatePipeline(api.as(ctx), &threshv1.CreatePipelineRequest{Pipeline: &threshv1.Pipeline{
			Slug: run, Name: run, ClusterId: clusterID, Repository: "https://example.invalid/thresh-streaming.git", DefaultBranch: "main",
		}})
		Expect(err).NotTo(HaveOccurred())
		pipeline = created.GetPipeline().GetSlug()
	}, SpecTimeout(2*time.Minute))

	It("streams an event as it happens, and heartbeats a quiet stream past the REST API's idle timeout", func(ctx SpecContext) {
		// The stream mapping serves the streaming procedures under the
		// custom domain's /stream; the client must not time the stream out.
		c := connect.NewClient(connecthttp.NewTransport(&http.Client{}, strings.TrimSuffix(suite.Endpoint, "/")+"/stream"))
		events := threshv1connect.NewEventServiceClient(c)
		sctx, cancel := context.WithCancel(ctx)
		defer cancel()
		opened := time.Now()
		st, err := events.WatchEvents(api.as(sctx), &threshv1.WatchEventsRequest{PipelineSlug: pipeline})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = st.Close() }()

		frames := make(chan frame, 64)
		ended := make(chan error, 1)
		go func() {
			for {
				m, err := st.Receive()
				if err != nil {
					ended <- err
					return
				}
				frames <- frame{at: time.Now(), msg: m}
			}
		}()

		// A build with only a block step needs no agent, and changes the
		// pipeline's otherwise quiet stream.
		time.Sleep(10 * time.Second)
		submitted := time.Now()
		sub, err := api.builds.SubmitBuild(api.as(ctx), &threshv1.SubmitBuildRequest{PipelineSlug: pipeline, Message: "the aws suite's streaming spec", PipelineYaml: "steps:\n  - block: hold\n"})
		Expect(err).NotTo(HaveOccurred())
		build = sub.GetBuild().GetBuildId()

		var got []frame
		var firstEvent time.Time
		deadline := time.After(held - time.Since(opened))
	hold:
		for {
			select {
			case f := <-frames:
				got = append(got, f)
				if firstEvent.IsZero() && f.msg.GetEvent().GetBuild().GetBuildId() == build {
					firstEvent = f.at
				}
			case err := <-ended:
				Fail("the stream ended " + time.Since(opened).Round(time.Second).String() + " after it opened: " + err.Error())
			case <-deadline:
				break hold
			}
		}

		Expect(got).NotTo(BeEmpty(), "no frame in %s", held)
		Expect(firstEvent).NotTo(BeZero(), "no event of the submitted build")
		Expect(firstEvent.Sub(submitted)).To(BeNumerically("<", 15*time.Second), "the build's first event, after its submission")
		last := opened
		for _, f := range got {
			Expect(f.at.Sub(last)).To(BeNumerically("<=", heartbeatEvery+5*time.Second), "the gap before the frame at %s", f.at.Sub(opened).Round(time.Second))
			last = f.at
		}
		Expect(time.Since(last)).To(BeNumerically("<=", heartbeatEvery+5*time.Second), "the gap since the last frame")
		AddReportEntry("frames", len(got))
		AddReportEntry("first event after submission", firstEvent.Sub(submitted).String())
	}, SpecTimeout(held+2*time.Minute))

	It("ends a watch cleanly at the server's limit, through API Gateway, with a cursor a client resumes from without repeats", func(ctx SpecContext) {
		if os.Getenv(streamFullVar) == "" {
			Skip(streamFullVar + " is unset; this spec takes about 15 minutes")
		}
		Expect(build).NotTo(BeEmpty(), "the previous spec's build, whose events the watch replays")
		c := connect.NewClient(connecthttp.NewTransport(&http.Client{}, strings.TrimSuffix(suite.Endpoint, "/")+"/stream"))
		events := threshv1connect.NewEventServiceClient(c)

		opened := time.Now()
		st, err := events.WatchEvents(api.as(ctx), &threshv1.WatchEventsRequest{PipelineSlug: pipeline})
		Expect(err).NotTo(HaveOccurred())
		var cursor string
		seen := map[string]bool{}
		for {
			m, err := st.Receive()
			if errors.Is(err, io.EOF) {
				break
			}
			Expect(err).NotTo(HaveOccurred(), "the stream failed %s after it opened, rather than ending", time.Since(opened).Round(time.Second))
			cursor = m.GetCursor()
			if m.GetEvent() != nil {
				seen[cursor] = true
			}
		}
		Expect(st.Close()).To(Succeed())
		lasted := time.Since(opened)
		Expect(lasted).To(BeNumerically("~", streamMax, 30*time.Second), "the stream's length")
		Expect(cursor).NotTo(BeEmpty(), "the last frame's cursor")
		Expect(seen).NotTo(BeEmpty(), "the replay held the build's events")

		// A client resumes after the last cursor; nothing it saw comes again.
		rctx, cancel := context.WithTimeout(ctx, 2*heartbeatEvery)
		defer cancel()
		again, err := events.WatchEvents(api.as(rctx), &threshv1.WatchEventsRequest{PipelineSlug: pipeline, After: cursor})
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = again.Close() }()
		frames := 0
		for {
			m, err := again.Receive()
			if err != nil {
				Expect(rctx.Err()).To(HaveOccurred(), "the resumed stream failed: %v", err)
				break
			}
			frames++
			if m.GetEvent() != nil {
				Expect(seen).NotTo(HaveKey(m.GetCursor()), "an event the first stream delivered")
			}
		}
		Expect(frames).To(BeNumerically(">", 0), "the resumed stream sent nothing in %s", 2*heartbeatEvery)
		AddReportEntry("stream", lasted.Round(time.Second).String())
		AddReportEntry("events", len(seen))
	}, SpecTimeout(streamMax+5*time.Minute))
})
