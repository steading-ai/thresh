package main

import (
	"bytes"
	"context"
	"net/http/httptest"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/pipeline/dag"
	"github.com/steading-ai/thresh/internal/testsupport"
)

type submitted struct{}

func (submitted) Submit(context.Context, build.Submission) (build.Submitted, error) {
	return build.Submitted{BuildID: "b1", Number: 1, JobIDs: []string{"j1"}}, nil
}

// running is a build whose one job writes its log in two parts and ends
// once both are read.
type running struct {
	mu    sync.Mutex
	reads int
}

func (r *running) Snapshot(context.Context, string) (build.Snapshot, error) {
	j, err := r.Job(context.Background(), "j1")
	bs := state.BuildRunning
	if j.State == state.JobFinished {
		bs = state.BuildPassed
	}
	return build.Snapshot{BuildID: "b1", State: bs, Graph: &dag.Graph{Nodes: []dag.Node{{ID: 0}}}, Jobs: map[dag.ID][]build.Job{0: {j}}}, err
}

func (r *running) Job(context.Context, string) (build.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reads >= 3 {
		return build.Job{ID: "j1", State: state.JobFinished, ExitStatus: "0"}, nil
	}
	return build.Job{ID: "j1", State: state.JobRunning}, nil
}

func (r *running) Read(_ context.Context, _ string, from, _ uint64) (logs.Page, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads++
	log := "one\n"
	if r.reads >= 3 {
		log = "one\ntwo\n"
	}
	data := []byte(log)[from:]
	return logs.Page{Data: data, Next: from + uint64(len(data)), Length: uint64(len(log))}, nil
}

var _ = Describe("thresh-dev", Label(testsupport.Unit, testsupport.Req(30), testsupport.Op("pipeline.upload")), func() {
	var (
		env map[string]string
		r   *running
	)

	BeforeEach(func() {
		r = &running{}
		h := &devroute.Handler{Token: DefaultToken, Submitter: submitted{}, Builds: r, Logs: r}
		srv := httptest.NewServer(h.Routes())
		DeferCleanup(srv.Close)
		env = map[string]string{"THRESH_GATEWAY_URL": srv.URL}
	})

	cli := func(ctx context.Context, args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		code := run(ctx, args, func(k string) string { return env[k] }, &out, &errOut)
		return code, out.String(), errOut.String()
	}

	It("submits a pipeline file and prints the build's ID", func(ctx SpecContext) {
		code, out, errOut := cli(ctx, "submit", "../../testdata/one-step.yml")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("b1\n"))
	})

	It("follows a job's log until the job ends, missing nothing written before its finish", func(ctx SpecContext) {
		code, out, errOut := cli(ctx, "logs", "-follow", "j1")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("one\ntwo\n"))
	})

	It("waits for a build to end and prints its jobs", func(ctx SpecContext) {
		go func() {
			defer GinkgoRecover()
			_, _, _ = cli(ctx, "logs", "-follow", "j1")
		}()
		code, out, errOut := cli(ctx, "wait", "b1")
		Expect(code).To(BeZero(), errOut)
		Expect(out).To(Equal("build b1 passed\n  job j1 finished exit 0\n"))
	})

	It("names the route's refusal", func(ctx SpecContext) {
		env["THRESH_DEV_TOKEN"] = "wrong"
		code, _, errOut := cli(ctx, "status", "b1")
		Expect(code).To(Equal(1))
		Expect(errOut).To(ContainSubstring("401"))
	})
})
