package pipelines_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/log"

	"github.com/steading-ai/thresh/internal/creds"
	"github.com/steading-ai/thresh/internal/creds/credstest"
	"github.com/steading-ai/thresh/internal/creds/keys"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/build/buildtest"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/edge/edgetest"
	edgepipelines "github.com/steading-ai/thresh/internal/edge/pipelines"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// agentClient is the pinned agent's API client, sending token to h.
func agentClient(h http.Handler, token string) *api.Client {
	return api.NewClient(logger.Discard, api.Config{
		Endpoint: "http://edge.invalid" + edge.Base + "/", Token: token,
		HTTPClient: &http.Client{Transport: edgetest.Transport(h, token)},
	})
}

// The uuids of the specs' uploads.
const (
	uuid1 = "6f1c0a3e-2b4d-4c5e-8f60-718293a4b5c6"
	uuid2 = "0d9e8f7a-6b5c-4d3e-9f21-0a1b2c3d4e5f"
)

// change is an upload of the steps with the keys named.
func change(uuid string, keys ...string) *api.PipelineChange {
	steps := make([]any, len(keys))
	for i, k := range keys {
		steps[i] = map[string]any{"key": k, "command": "echo " + k}
	}
	return &api.PipelineChange{UUID: uuid, Pipeline: map[string]any{"steps": steps, "notify": []any{map[string]any{"email": "a@example.com"}}}}
}

// locationPattern is how the agent reads the job and uuid from a 202's
// Location (agent/pipeline_uploader.go, extractJobIdUUID, at the pinned
// commit).
var locationPattern = regexp.MustCompile(`jobs/(?P<jobID>[^/]+)/pipelines/(?P<uploadUUID>[^/]+)`)

// upload sends c from jobID and polls its status as the agent does,
// returning the state it ends in and its message.
func upload(ctx context.Context, cl *api.Client, jobID string, c *api.PipelineChange) (string, string) {
	GinkgoHelper()
	resp, err := cl.UploadPipeline(ctx, jobID, c)
	Expect(err).NotTo(HaveOccurred())
	Expect(resp.StatusCode).To(Equal(http.StatusAccepted))
	loc, err := resp.Location()
	Expect(err).NotTo(HaveOccurred())
	m := locationPattern.FindStringSubmatch(loc.String())
	Expect(m).To(Equal([]string{m[0], jobID, c.UUID}), "the agent checks the Location names its job and uuid")
	var st *api.PipelineUploadStatus
	Eventually(func(g Gomega) {
		st, _, err = cl.PipelineUploadStatus(ctx, jobID, c.UUID)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(st.State).NotTo(BeElementOf("pending", "processing"))
	}).WithTimeout(10 * time.Second).WithPolling(20 * time.Millisecond).Should(Succeed())
	return st.State, st.Message
}

var _ = Describe("pipeline.upload and pipeline.upload_status", Label(testsupport.Unit, testsupport.Req(8), testsupport.Op("pipeline.upload"), testsupport.Op("pipeline.upload_status")), func() {
	var (
		ctx     context.Context
		store   *buildtest.Uploads
		uploads *build.Uploads
		svc     *creds.Service
		router  *edge.Router
	)

	// client is the pinned agent's API client with jobID's job token.
	client := func(jobID string) *api.Client {
		GinkgoHelper()
		token, err := svc.IssueJob(ctx, "env-"+jobID, jobID)
		Expect(err).NotTo(HaveOccurred())
		return agentClient(router, token)
	}
	status := func(resp *api.Response, err error) int {
		GinkgoHelper()
		Expect(err).To(HaveOccurred())
		var er *api.ErrorResponse
		Expect(errors.As(err, &er)).To(BeTrue(), err.Error())
		return resp.StatusCode
	}
	// applying applies every pending upload until the spec ends, as the
	// reactor does.
	applying := func() {
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer GinkgoRecover()
			defer close(done)
			for {
				for _, u := range store.Pending() {
					Expect(uploads.Apply(ctx, u.JobID, u.UUID)).To(Succeed())
				}
				select {
				case <-stop:
					return
				case <-time.After(20 * time.Millisecond):
				}
			}
		}()
		DeferCleanup(func() { close(stop); <-done })
	}

	BeforeEach(func() {
		testsupport.ForbidNetwork()
		ctx = context.Background()
		local, err := keys.OpenLocal(filepath.Join(GinkgoT().TempDir(), "signing.pem"))
		Expect(err).NotTo(HaveOccurred())
		svc = &creds.Service{Records: credstest.NewRecords(), Keys: local, SigningKey: local.ID()}
		store = buildtest.NewUploads()
		for _, b := range []struct{ id, yaml string }{
			{"b1", "steps:\n  - {key: j, command: upload}\n  - {key: sibling, command: b}\n  - wait\n  - {key: last, command: c}\n"},
			{"b2", "steps:\n  - {key: k, command: x}\n"},
		} {
			t, err := buildtest.Target(b.id, b.yaml, map[string]state.JobState{"j": state.JobRunning, "sibling": state.JobRunning, "k": state.JobRunning})
			Expect(err).NotTo(HaveOccurred())
			store.AddBuild(t)
		}
		uploads = &build.Uploads{Store: store}
		router = edge.New(edge.Options{Credentials: svc, Log: log.Discard()})
		edgepipelines.Register(router, edgepipelines.Options{Uploads: uploads, Log: log.Discard()})
	})

	It("answers every message without a suffix the agent retries on", func() {
		for _, m := range edgepipelines.Messages {
			Expect(m).NotTo(HaveSuffix("retry"))
		}
	})

	It("takes an upload as the agent sends it, polled until it is applied after the uploading step", func(ctx SpecContext) {
		applying()
		Expect(upload(ctx, client("b1-j"), "b1-j", change(uuid1, "x"))).To(Equal("applied"))
		t := store.Target("b1")
		var top []string
		for _, id := range t.Graph.TopLevel() {
			top = append(top, t.Graph.Nodes[id].Key)
		}
		Expect(top).To(Equal([]string{"j", "x", "sibling", "", "last"}), "x goes directly after j, and before the wait")
	}, SpecTimeout(30*time.Second))

	It("rejects an upload of a pipeline with a cycle, giving the reason", func(ctx SpecContext) {
		applying()
		c := &api.PipelineChange{UUID: uuid1, Pipeline: map[string]any{"steps": []any{
			map[string]any{"key": "a", "command": "a", "depends_on": "b"},
			map[string]any{"key": "b", "command": "b", "depends_on": "a"},
		}}}
		st, msg := upload(ctx, client("b1-j"), "b1-j", c)
		Expect(st).To(Equal("rejected"))
		Expect(msg).To(And(ContainSubstring("cycle"), ContainSubstring(`"a"`), ContainSubstring(`"b"`)))
		Expect(store.Applied).To(BeZero())
	}, SpecTimeout(30*time.Second))

	It("rejects an upload whose graph the store can't hold, naming the limit", func(ctx SpecContext) {
		store.ApplyErr = fmt.Errorf("%w: the build's graph would take 400000 bytes; with no store bucket Thresh stores at most 307200", build.ErrUploadTooLarge)
		applying()
		st, msg := upload(ctx, client("b1-j"), "b1-j", change(uuid1, "x"))
		Expect(st).To(Equal("rejected"))
		Expect(msg).To(ContainSubstring("Thresh stores at most 307200"))
		Expect(store.Applied).To(BeZero())
	}, SpecTimeout(30*time.Second))

	It("answers three concurrent identical uploads with the same 202 and Location, and makes one change", func() {
		c := client("b1-j")
		var wg sync.WaitGroup
		resps := make([]*api.Response, 3)
		errs := make([]error, 3)
		for i := range 3 {
			wg.Go(func() { resps[i], errs[i] = c.UploadPipeline(ctx, "b1-j", change(uuid1, "x")) })
		}
		wg.Wait()
		for i := range 3 {
			Expect(errs[i]).NotTo(HaveOccurred())
			Expect(resps[i].StatusCode).To(Equal(http.StatusAccepted))
			Expect(resps[i].Header.Get("Location")).To(Equal(edge.Base + "/jobs/b1-j/pipelines/" + uuid1))
			Expect(resps[i].Header.Get("Retry-After")).To(Equal("1"))
		}
		Expect(store.Creates).To(Equal(1))
	})

	It("refuses the uuid of an accepted upload with another pipeline", func() {
		c := client("b1-j")
		_, err := c.UploadPipeline(ctx, "b1-j", change(uuid1, "x"))
		Expect(err).NotTo(HaveOccurred())
		resp, err := c.UploadPipeline(ctx, "b1-j", change(uuid1, "y"))
		Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
		Expect(err).To(MatchError(ContainSubstring(edgepipelines.MsgReused)))
	})

	It("refuses a body that isn't the pipeline change the agent sends", func() {
		c := client("b1-j")
		resp, err := c.UploadPipeline(ctx, "b1-j", &api.PipelineChange{UUID: "not-a-uuid", Pipeline: map[string]any{"steps": []any{}}})
		Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
		resp, err = c.UploadPipeline(ctx, "b1-j", &api.PipelineChange{UUID: uuid1, Pipeline: "steps: []"})
		Expect(status(resp, err)).To(Equal(http.StatusUnprocessableEntity))
	})

	It("reports a pending upload with a Retry-After, then its outcome", func() {
		c := client("b1-j")
		_, err := c.UploadPipeline(ctx, "b1-j", change(uuid1, "x"))
		Expect(err).NotTo(HaveOccurred())
		st, resp, err := c.PipelineUploadStatus(ctx, "b1-j", uuid1)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.State).To(Equal("pending"))
		Expect(resp.Header.Get("Retry-After")).To(Equal("1"))
		Expect(uploads.Apply(ctx, "b1-j", uuid1)).To(Succeed())
		st, _, err = c.PipelineUploadStatus(ctx, "b1-j", uuid1)
		Expect(err).NotTo(HaveOccurred())
		Expect(st.State).To(Equal("applied"))
	})

	Describe("isolation", Label(testsupport.Req(25)), func() {
		It("refuses an upload with another build's job token as 403", func() {
			resp, err := client("b2-k").UploadPipeline(ctx, "b1-j", change(uuid1, "x"))
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
			Expect(store.Creates).To(BeZero())
		})

		It("refuses an upload from a job that has ended as 401", func() {
			c := client("b1-j")
			store.SetJobState("b1", "b1-j", state.JobFinished)
			resp, err := c.UploadPipeline(ctx, "b1-j", change(uuid1, "x"))
			Expect(status(resp, err)).To(Equal(http.StatusUnauthorized))
		})

		It("answers a status request for another job's upload as 403, and for an upload its own job never made as 404", func() {
			_, err := client("b2-k").UploadPipeline(ctx, "b2-k", change(uuid2, "x"))
			Expect(err).NotTo(HaveOccurred())
			mine := client("b1-j")
			_, resp, err := mine.PipelineUploadStatus(ctx, "b1-j", uuid2)
			Expect(status(resp, err)).To(Equal(http.StatusNotFound))
			_, resp, err = mine.PipelineUploadStatus(ctx, "b2-k", uuid2)
			Expect(status(resp, err)).To(Equal(http.StatusForbidden))
		})
	})
})
