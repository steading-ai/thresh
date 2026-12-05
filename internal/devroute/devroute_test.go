package devroute_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/idempotency"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/domain/targeting"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type oneCluster struct{ created int }

func (o *oneCluster) PipelineSlugged(_ context.Context, slug string) (config.Pipeline, error) {
	if slug != "hello" {
		return config.Pipeline{}, config.ErrNotFound
	}
	return config.Pipeline{ID: "p1", ClusterID: "c1", Slug: slug}, nil
}

func (o *oneCluster) Cluster(_ context.Context, id string) (targeting.Cluster, error) {
	return targeting.Cluster{ID: id, Queues: []config.Queue{{ID: "q1", ClusterID: id, Key: "default", Default: true}}}, nil
}

func (o *oneCluster) Create(context.Context, build.NewBuild, func(uint64) (idempotency.Write, error)) (uint64, error) {
	o.created++
	return uint64(o.created), nil
}

type snapshots map[string]build.Snapshot

func (s snapshots) Snapshot(_ context.Context, id string) (build.Snapshot, error) {
	if snap, ok := s[id]; ok {
		return snap, nil
	}
	return build.Snapshot{}, build.ErrNotFound
}

func (s snapshots) Job(_ context.Context, id string) (build.Job, error) {
	for _, snap := range s {
		for _, jobs := range snap.Jobs {
			for _, j := range jobs {
				if j.ID == id {
					return j, nil
				}
			}
		}
	}
	return build.Job{}, build.ErrNotFound
}

// acts records the cancellations and unblocks the route asks for.
type acts struct{ calls []string }

func (a *acts) CancelBuild(_ context.Context, id string, by build.Cancel, _ build.Receipt[state.BuildState]) error {
	if id != "b1" {
		return build.ErrNotFound
	}
	a.calls = append(a.calls, "cancel build "+id+" by "+by.Actor+": "+by.Reason)
	return nil
}

func (a *acts) CancelJob(_ context.Context, id string, by build.Cancel) error {
	a.calls = append(a.calls, "cancel job "+id+" by "+by.Actor+": "+by.Reason)
	return nil
}

func (a *acts) Unblock(_ context.Context, id string, values map[string]string, _ build.Receipt[string]) error {
	if id == "j1" {
		return build.ErrNotBlocked
	}
	if values["release"] == "" {
		return build.FieldErrors{{Key: "release", Message: "is required"}}
	}
	a.calls = append(a.calls, "unblock "+id+" release="+values["release"])
	return nil
}

type logPage struct{}

func (logPage) Read(_ context.Context, _ string, from, _ uint64) (logs.Page, error) {
	data := []byte("hello\n")[from:]
	next := from + uint64(len(data))
	return logs.Page{Data: data, Next: next, Length: 6, Cursor: "at-" + strconv.FormatUint(next, 10)}, nil
}

func (p logPage) ReadFrom(ctx context.Context, jobID, cursor string, limit uint64) (logs.Page, error) {
	from, ok := strings.CutPrefix(cursor, "at-")
	if !ok {
		return logs.Page{}, logs.ErrCursor
	}
	n, _ := strconv.ParseUint(from, 10, 64)
	return p.Read(ctx, jobID, n, limit)
}

var _ = Describe("the development route", Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	var (
		srv   *httptest.Server
		store *oneCluster
		acted *acts
	)

	BeforeEach(func() {
		store = &oneCluster{}
		acted = &acts{}
		n := 0
		h := &devroute.Handler{
			Token:     "dev-secret",
			Submitter: &build.Submitter{Store: store, NewID: func() string { n++; return strings.Repeat("x", n) }},
			Builds: snapshots{"b1": {
				BuildID: "b1", State: state.BuildRunning, Graph: &dag.Graph{Nodes: []dag.Node{{ID: 0}, {ID: 1}}},
				Jobs: map[dag.ID][]build.Job{0: {{ID: "j1", State: state.JobFinished, ExitStatus: "0", Version: 7}}, 1: {{ID: "j2", State: state.JobRunnable}}},
			}},
			Logs:      logPage{},
			Canceler:  acted,
			Unblocker: acted,
		}
		srv = httptest.NewServer(h.Routes())
		DeferCleanup(srv.Close)
	})

	call := func(method, path, token, body string) (int, string, http.Header) {
		GinkgoHelper()
		req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		Expect(err).NotTo(HaveOccurred())
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		res, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		defer func() { _ = res.Body.Close() }()
		b, err := io.ReadAll(res.Body)
		Expect(err).NotTo(HaveOccurred())
		return res.StatusCode, string(b), res.Header
	}
	submit := func(yaml string) string {
		b, err := json.Marshal(devroute.SubmitRequest{Pipeline: "hello", Commit: "HEAD", Branch: "main", YAML: yaml})
		Expect(err).NotTo(HaveOccurred())
		return string(b)
	}

	It("submits a build of two command steps, answering its ID and its jobs'", func() {
		status, body, _ := call("POST", "/dev/v1/builds", "dev-secret", submit("steps:\n  - command: a\n  - command: b\n"))
		Expect(status).To(Equal(http.StatusCreated), body)
		var out devroute.SubmitResponse
		Expect(json.Unmarshal([]byte(body), &out)).To(Succeed())
		Expect(out.BuildID).NotTo(BeEmpty())
		Expect(out.JobIDs).To(HaveLen(2))
		Expect(store.created).To(Equal(1))
	})

	It("refuses a step submission doesn't take with 422, naming why", func() {
		status, body, _ := call("POST", "/dev/v1/builds", "dev-secret", submit("steps:\n  - command: a\n  - command: b\n    parallelism: 2\n"))
		Expect(status).To(Equal(http.StatusUnprocessableEntity))
		Expect(body).To(ContainSubstring("a matrix or parallel step"))
		Expect(store.created).To(BeZero())
	})

	It("answers 404 for a pipeline that doesn't exist", func() {
		b, err := json.Marshal(devroute.SubmitRequest{Pipeline: "nope", YAML: "steps:\n  - command: a\n"})
		Expect(err).NotTo(HaveOccurred())
		status, _, _ := call("POST", "/dev/v1/builds", "dev-secret", string(b))
		Expect(status).To(Equal(http.StatusNotFound))
	})

	DescribeTable("refuses a request without the development token with 401",
		func(token string) {
			status, _, _ := call("POST", "/dev/v1/builds", token, submit("steps:\n  - command: a\n"))
			Expect(status).To(Equal(http.StatusUnauthorized))
			status, _, _ = call("GET", "/dev/v1/builds/b1", token, "")
			Expect(status).To(Equal(http.StatusUnauthorized))
			Expect(store.created).To(BeZero())
		},
		Entry("no token", ""),
		Entry("an agent token", "an-agent-access-token"),
		Entry("a token that only starts like the development token", "dev-secret-and-more"),
	)

	It("reports a build's state and its jobs' in their steps' order", func() {
		status, body, _ := call("GET", "/dev/v1/builds/b1", "dev-secret", "")
		Expect(status).To(Equal(http.StatusOK))
		var out devroute.BuildResponse
		Expect(json.Unmarshal([]byte(body), &out)).To(Succeed())
		Expect(out).To(Equal(devroute.BuildResponse{BuildID: "b1", State: "running", Jobs: []devroute.Job{
			{ID: "j1", State: "finished", ExitStatus: "0", Version: 7}, {ID: "j2", State: "runnable"},
		}}))
		status, _, _ = call("GET", "/dev/v1/builds/nope", "dev-secret", "")
		Expect(status).To(Equal(http.StatusNotFound))
	})

	It("reports a job's state, exit status and version", func() {
		status, body, _ := call("GET", "/dev/v1/jobs/j1", "dev-secret", "")
		Expect(status).To(Equal(http.StatusOK))
		Expect(body).To(MatchJSON(`{"id": "j1", "state": "finished", "exit_status": "0", "version": 7}`))
		status, _, _ = call("GET", "/dev/v1/jobs/nope", "dev-secret", "")
		Expect(status).To(Equal(http.StatusNotFound))
	})

	It("reads a job's log from an offset, naming where the next read starts", func() {
		status, body, h := call("GET", "/dev/v1/jobs/j1/log?offset=2", "dev-secret", "")
		Expect(status).To(Equal(http.StatusOK))
		Expect(body).To(Equal("llo\n"))
		Expect(h.Get(devroute.HeaderNextOffset)).To(Equal("6"))
		Expect(h.Get(devroute.HeaderLength)).To(Equal("6"))
		Expect(h.Get(devroute.HeaderCursor)).To(Equal("at-6"))
	})

	It("resumes a log read from the cursor the last read returned, and refuses any other", func() {
		status, body, h := call("GET", "/dev/v1/jobs/j1/log?cursor=at-4", "dev-secret", "")
		Expect(status).To(Equal(http.StatusOK))
		Expect(body).To(Equal("o\n"))
		Expect(h.Get(devroute.HeaderNextOffset)).To(Equal("6"))
		status, _, _ = call("GET", "/dev/v1/jobs/j1/log?cursor=forged", "dev-secret", "")
		Expect(status).To(Equal(http.StatusBadRequest))
	})

	It("cancels a build or a job, with an optional reason, as the route's actor", Label(testsupport.Req(22)), func() {
		code, _, _ := call("POST", "/dev/v1/builds/b1/cancel", "dev-secret", `{"reason":"superseded"}`)
		Expect(code).To(Equal(http.StatusNoContent))
		code, _, _ = call("POST", "/dev/v1/jobs/j2/cancel", "dev-secret", "")
		Expect(code).To(Equal(http.StatusNoContent))
		code, body, _ := call("POST", "/dev/v1/builds/nope/cancel", "dev-secret", "")
		Expect(code).To(Equal(http.StatusNotFound), body)
		code, _, _ = call("POST", "/dev/v1/jobs/j2/cancel", "", "")
		Expect(code).To(Equal(http.StatusUnauthorized))
		Expect(acted.calls).To(Equal([]string{"cancel build b1 by dev route: superseded", "cancel job j2 by dev route: "}))
	})

	It("unblocks a job with its fields' values, and names why it can't", func() {
		code, _, _ := call("POST", "/dev/v1/jobs/j2/unblock", "dev-secret", `{"fields":{"release":"v1"}}`)
		Expect(code).To(Equal(http.StatusNoContent))
		code, body, _ := call("POST", "/dev/v1/jobs/j2/unblock", "dev-secret", "")
		Expect(code).To(Equal(http.StatusUnprocessableEntity))
		Expect(body).To(ContainSubstring("release is required"))
		code, _, _ = call("POST", "/dev/v1/jobs/j1/unblock", "dev-secret", `{"fields":{"release":"v1"}}`)
		Expect(code).To(Equal(http.StatusUnprocessableEntity))
		code, _, _ = call("POST", "/dev/v1/jobs/j2/unblock", "dev-secret", `{"field":{}}`)
		Expect(code).To(Equal(http.StatusBadRequest))
		Expect(acted.calls).To(Equal([]string{"unblock j2 release=v1"}))
	})
})
