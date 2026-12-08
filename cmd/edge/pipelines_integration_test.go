package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	domainbuild "github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/edge"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// uploadedBuild holds every job behind its first step, a block step, so
// nothing runs: j uploads, and sibling was released with it.
const uploadedBuild = `steps:
  - block: hold
    key: hold
  - {key: j, command: "synthetic:normal:1s:1kbps"}
  - {key: sibling, command: "synthetic:normal:1s:1kbps"}
  - wait
  - {key: last, command: "synthetic:normal:1s:1kbps"}
`

var _ = Describe("Pipeline uploads through the wired edge, applied by the stack's reactor", Ordered, Label(testsupport.Integration, testsupport.Req(8), testsupport.Op("pipeline.upload"), testsupport.Op("pipeline.upload_status")), func() {
	var (
		w       wiredEdge
		builds  items.Builds
		buildID string
		jobID   string
		token   string
	)

	BeforeAll(func(ctx SpecContext) {
		w = wire(ctx, "reactor")
		builds = items.Builds{Table: w.table}
		// The global limit is the stack's (compose.yaml, THRESH_GLOBAL_ENV_LIMIT).
		f, err := config.Parse([]byte(`
global: {environments: 10, spending_micros: 1000000}
clusters:
  - name: uploads
    queues:
      - {key: default, default: true, image: agent, milli_cpu: 1000, memory_mib: 1024, disk_mib: 1024, arch: arm64}
pipelines:
  - {slug: uploads, cluster: uploads, repository: git://git/fixture.git, default_branch: main}
`))
		Expect(err).NotTo(HaveOccurred())
		cfg := items.Config{Table: w.table}
		Expect((&config.Service{Store: cfg}).Seed(ctx, f)).To(Succeed())
		// Placement reads a cluster's queues from the by_parent index,
		// which is eventually consistent: wait until it shows the queue.
		Eventually(ctx, func(g Gomega) {
			p, err := cfg.PipelineSlugged(ctx, "uploads")
			g.Expect(err).NotTo(HaveOccurred())
			qs, err := cfg.Queues(ctx, p.ClusterID)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(qs).NotTo(BeEmpty())
		}).WithTimeout(10 * time.Second).Should(Succeed())
		u := &domainbuild.Submitter{Store: items.Submissions{Table: w.table}, NewID: func() string { return ids.ULID(time.Now()) }}
		out, err := u.Submit(ctx, domainbuild.Submission{PipelineSlug: "uploads", Branch: "main", Message: "pipelines_integration_test.go", YAML: uploadedBuild})
		Expect(err).NotTo(HaveOccurred())
		buildID, jobID = out.BuildID, out.JobIDs[1]
		DeferCleanup(func(ctx SpecContext) {
			c := &cancel.Service{Store: builds}
			Expect(c.CancelBuild(ctx, buildID, domainbuild.Cancel{Reason: "spec ended", Actor: "pipelines_integration_test.go"}, nil)).To(Succeed())
		})
		token, err = w.tokens.IssueJob(ctx, "env-"+jobID, jobID)
		Expect(err).NotTo(HaveOccurred())
	})

	// send makes a request as the agent does, with bearer, and returns its
	// status, headers and body.
	send := func(ctx SpecContext, method, path, bearer string, body []byte) (int, http.Header, string) {
		GinkgoHelper()
		req, err := http.NewRequestWithContext(ctx, method, w.srv.URL+edge.Base+path, bytes.NewReader(body))
		Expect(err).NotTo(HaveOccurred())
		req.Header.Set("Authorization", "Token "+bearer)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		raw, err := io.ReadAll(resp.Body)
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.Body.Close()).To(Succeed())
		return resp.StatusCode, resp.Header, string(raw)
	}
	body := func(uuid string, steps ...map[string]any) []byte {
		GinkgoHelper()
		raw, err := json.Marshal(map[string]any{"uuid": uuid, "pipeline": map[string]any{"steps": steps, "unknown_key": true}})
		Expect(err).NotTo(HaveOccurred())
		return raw
	}
	// settled polls the upload's status until it leaves pending.
	settled := func(ctx SpecContext, uuid string) (string, string) {
		GinkgoHelper()
		var st struct{ State, Message string }
		Eventually(ctx, func(g Gomega) {
			code, _, raw := send(ctx, http.MethodGet, "/jobs/"+jobID+"/pipelines/"+uuid, token, nil)
			g.Expect(code).To(Equal(http.StatusOK), raw)
			g.Expect(json.Unmarshal([]byte(raw), &st)).To(Succeed())
			g.Expect(st.State).NotTo(Equal("pending"))
		}).WithTimeout(time.Minute).WithPolling(250 * time.Millisecond).Should(Succeed())
		return st.State, st.Message
	}
	topLevel := func(ctx SpecContext) []string {
		GinkgoHelper()
		snap, err := builds.Snapshot(ctx, buildID)
		Expect(err).NotTo(HaveOccurred())
		var out []string
		for _, id := range snap.Graph.TopLevel() {
			n := snap.Graph.Nodes[id]
			out = append(out, cmp.Or(n.Key, string(n.Kind)))
		}
		return out
	}

	It("answers three concurrent identical uploads with one 202 and Location, and inserts their 60 steps once, after j", func(ctx SpecContext) {
		const uuid = "3e1a5b7c-9d2f-4a6b-8c0d-1e2f3a4b5c6d"
		steps := make([]map[string]any, 60)
		for i := range steps {
			steps[i] = map[string]any{"key": fmt.Sprintf("u%02d", i), "command": "synthetic:normal:1s:1kbps"}
		}
		b := body(uuid, steps...)
		var wg sync.WaitGroup
		codes := make([]int, 3)
		headers := make([]http.Header, 3)
		for i := range 3 {
			wg.Go(func() {
				defer GinkgoRecover()
				codes[i], headers[i], _ = send(ctx, http.MethodPost, "/jobs/"+jobID+"/pipelines?async=true", token, b)
			})
		}
		wg.Wait()
		for i := range 3 {
			Expect(codes[i]).To(Equal(http.StatusAccepted))
			Expect(headers[i].Get("Location")).To(Equal(edge.Base + "/jobs/" + jobID + "/pipelines/" + uuid))
		}
		st, msg := settled(ctx, uuid)
		Expect(st).To(Equal("applied"), msg)

		want := []string{"hold", "j"}
		for i := range 60 {
			want = append(want, fmt.Sprintf("u%02d", i))
		}
		Expect(topLevel(ctx)).To(Equal(append(want, "sibling", "wait", "last")))
		snap, err := builds.Snapshot(ctx, buildID)
		Expect(err).NotTo(HaveOccurred())
		jobs := 0
		for _, js := range snap.Jobs {
			jobs += len(js)
		}
		Expect(jobs).To(Equal(4+60), "each uploaded step has one job, created once")
		for _, n := range snap.Graph.Nodes {
			if strings.HasPrefix(n.Key, "u") {
				Expect(snap.Jobs[n.ID]).To(ConsistOf(HaveField("State", BeElementOf(state.JobPending, state.JobWaiting))))
				Expect(n.Deps).To(ConsistOf(HaveField("To", snapKey(snap.Graph, "hold"))), "an uploaded step follows the block before j")
			}
		}

		code, headers2, _ := send(ctx, http.MethodPost, "/jobs/"+jobID+"/pipelines?async=true", token, b)
		Expect(code).To(Equal(http.StatusAccepted), "a retry after the change was applied")
		Expect(headers2.Get("Location")).To(Equal(headers[0].Get("Location")))
		code, _, raw := send(ctx, http.MethodPost, "/jobs/"+jobID+"/pipelines?async=true", token, body(uuid, steps[0]))
		Expect(code).To(Equal(http.StatusUnprocessableEntity), raw)
	})

	It("rejects a pipeline with a cycle, naming its keys, and creates no job", func(ctx SpecContext) {
		const uuid = "5a6b7c8d-9e0f-4a1b-8c2d-3e4f5a6b7c8d"
		before := topLevel(ctx)
		code, _, raw := send(ctx, http.MethodPost, "/jobs/"+jobID+"/pipelines?async=true", token, body(uuid,
			map[string]any{"key": "a", "command": "a", "depends_on": "b"},
			map[string]any{"key": "b", "command": "b", "depends_on": "a"}))
		Expect(code).To(Equal(http.StatusAccepted), raw)
		st, msg := settled(ctx, uuid)
		Expect(st).To(Equal("rejected"))
		Expect(msg).To(And(ContainSubstring("cycle"), ContainSubstring(`"a"`), ContainSubstring(`"b"`)))
		Expect(topLevel(ctx)).To(Equal(before))
	})

	It("rejects an upload of 501 steps, naming the limit", func(ctx SpecContext) {
		const uuid = "7c8d9e0f-1a2b-4c3d-8e4f-5a6b7c8d9e0f"
		steps := make([]map[string]any, 501)
		for i := range steps {
			steps[i] = map[string]any{"command": "true"}
		}
		code, _, raw := send(ctx, http.MethodPost, "/jobs/"+jobID+"/pipelines?async=true", token, body(uuid, steps...))
		Expect(code).To(Equal(http.StatusAccepted), raw)
		st, msg := settled(ctx, uuid)
		Expect(st).To(Equal("rejected"))
		Expect(msg).To(ContainSubstring("limit of 500 per upload"))
	})

	It("refuses an upload or a status request with another job's token as 403, and answers one for an upload its own job never made as 404", Label(testsupport.Req(25)), func(ctx SpecContext) {
		other, err := w.tokens.IssueJob(ctx, "env-other", "job-of-another-build")
		Expect(err).NotTo(HaveOccurred())
		code, _, _ := send(ctx, http.MethodPost, "/jobs/"+jobID+"/pipelines?async=true", other, body("9e0f1a2b-3c4d-4e5f-8a6b-7c8d9e0f1a2b", map[string]any{"command": "x"}))
		Expect(code).To(Equal(http.StatusForbidden))
		code, _, _ = send(ctx, http.MethodGet, "/jobs/"+jobID+"/pipelines/3e1a5b7c-9d2f-4a6b-8c0d-1e2f3a4b5c6d", other, nil)
		Expect(code).To(Equal(http.StatusForbidden))
		code, _, _ = send(ctx, http.MethodGet, "/jobs/"+jobID+"/pipelines/0b1c2d3e-4f5a-4b6c-8d7e-8f9a0b1c2d3e", token, nil)
		Expect(code).To(Equal(http.StatusNotFound))
	})
})

// snapKey returns the ID of the step with key in g.
func snapKey(g *dag.Graph, key string) dag.ID {
	GinkgoHelper()
	for _, n := range g.Nodes {
		if n.Key == key && !n.Removed {
			return n.ID
		}
	}
	Fail("no step has key " + key)
	return dag.None
}
